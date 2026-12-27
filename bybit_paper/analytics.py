"""
Paper Trading Performance Analytics Engine.

Computes consistent, clearly defined performance metrics from persisted SQLite
journal trades, equity snapshots, funding payments, and live account summary:
  - Total PnL, Realized PnL, Unrealized PnL, Net PnL (after fees & funding)
  - Total / Winning / Losing Trades, Win Rate %, Avg Win, Avg Loss, Profit Factor,
    Expectancy, Average Risk-to-Reward (realized Avg Win / Avg Loss)
  - Max Drawdown (% & $), Sharpe Ratio (annualized daily returns), Sortino Ratio
  - Daily / Weekly / Monthly PnL + Daily PnL series
  - Equity Curve & Underwater Drawdown Curve
  - Instrument-wise & Strategy-wise Forward-Test Breakdown
"""

import math
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

from bybit_paper.account_ledger import PaperAccountLedger
from bybit_paper.execution_engine import PaperExecutionEngine

IST_OFFSET = 19800


def _ist_date(ts_ms: int) -> str:
    return datetime.fromtimestamp((ts_ms / 1000.0) + IST_OFFSET, tz=timezone.utc).date().isoformat()


def _ist_label(ts_ms: int) -> str:
    return datetime.fromtimestamp((ts_ms / 1000.0) + IST_OFFSET, tz=timezone.utc).strftime("%m-%d %H:%M")


def compute_performance_dashboard(ledger: PaperAccountLedger, engine: PaperExecutionEngine) -> Dict[str, Any]:
    acct = engine.get_account_summary()
    journal = ledger.get_journal_entries(limit=5000)
    snapshots = ledger.get_equity_snapshots(limit=5000)
    init_bal = float(acct["initial_balance"] or 100_000.0)

    # Trade-level statistics (from closed trade journal rows -> exact net_pnl after fees & funding)
    n = len(journal)
    wins = [t for t in journal if float(t["net_pnl"]) > 0]
    losses = [t for t in journal if float(t["net_pnl"]) <= 0]
    gross_wins = sum(float(t["net_pnl"]) for t in wins)
    gross_losses = abs(sum(float(t["net_pnl"]) for t in losses))

    win_rate = (100.0 * len(wins) / n) if n else 0.0
    avg_win = (gross_wins / len(wins)) if wins else 0.0
    avg_loss = (gross_losses / len(losses)) if losses else 0.0
    profit_factor = (gross_wins / gross_losses) if gross_losses > 0 else (9.99 if gross_wins > 0 else 0.0)
    expectancy = (sum(float(t["net_pnl"]) for t in journal) / n) if n else 0.0
    avg_rr = (avg_win / avg_loss) if avg_loss > 0 else (9.99 if avg_win > 0 else 0.0)

    # Daily / Weekly / Monthly PnL (IST calendar windows from closed trades + funding)
    now_ist = datetime.fromtimestamp(datetime.now(timezone.utc).timestamp() + IST_OFFSET, tz=timezone.utc).date()
    today_str = now_ist.isoformat()
    week_ago_str = (now_ist - timedelta(days=6)).isoformat()
    month_ago_str = (now_ist - timedelta(days=29)).isoformat()

    daily_map: Dict[str, float] = {}
    for t in journal:
        d = _ist_date(int(t["close_ts_ms"]))
        daily_map[d] = daily_map.get(d, 0.0) + float(t["net_pnl"])

    daily_pnl = daily_map.get(today_str, 0.0)
    weekly_pnl = sum(v for d, v in daily_map.items() if d >= week_ago_str)
    monthly_pnl = sum(v for d, v in daily_map.items() if d >= month_ago_str)
    daily_pnl_series = [{"date": d, "pnl": round(daily_map[d], 2)} for d in sorted(daily_map.keys())[-60:]]

    # Equity Curve, Underwater Drawdown, Sharpe & Sortino
    eq_pts = []
    dd_pts = []
    peak = init_bal
    max_dd_pct = 0.0
    max_dd_usd = 0.0
    day_end_eq: Dict[str, float] = {}

    for s in snapshots:
        eq = float(s["equity"])
        ts = int(s["ts_ms"])
        if eq > peak:
            peak = eq
        dd_usd = max(0.0, peak - eq)
        dd_pct = (dd_usd / peak * 100.0) if peak > 0 else 0.0
        if dd_pct > max_dd_pct:
            max_dd_pct = dd_pct
        if dd_usd > max_dd_usd:
            max_dd_usd = dd_usd
        lbl = _ist_label(ts)
        eq_pts.append({"ts_ms": ts, "label": lbl, "equity": round(eq, 2), "wallet": round(float(s["wallet_balance"]), 2)})
        dd_pts.append({"ts_ms": ts, "label": lbl, "dd_pct": round(-dd_pct, 3)})
        day_end_eq[_ist_date(ts)] = eq

    # Include live current point
    cur_eq = float(acct["equity"])
    if cur_eq > peak:
        peak = cur_eq
    cur_dd_usd = max(0.0, peak - cur_eq)
    cur_dd_pct = (cur_dd_usd / peak * 100.0) if peak > 0 else 0.0
    max_dd_pct = max(max_dd_pct, cur_dd_pct)
    max_dd_usd = max(max_dd_usd, cur_dd_usd)
    day_end_eq[today_str] = cur_eq

    # Daily returns for annualized Sharpe & Sortino (sqrt(365) for 24/7 crypto)
    sorted_days = sorted(day_end_eq.keys())
    eq_vals = [init_bal] + [day_end_eq[d] for d in sorted_days]
    daily_rets = [
        (eq_vals[i] - eq_vals[i - 1]) / eq_vals[i - 1]
        for i in range(1, len(eq_vals))
        if eq_vals[i - 1] > 0
    ]
    sharpe = 0.0
    sortino = 0.0
    if len(daily_rets) >= 2:
        mu = sum(daily_rets) / len(daily_rets)
        var = sum((r - mu) ** 2 for r in daily_rets) / (len(daily_rets) - 1)
        sd = math.sqrt(var)
        neg = [r for r in daily_rets if r < 0]
        dsd = math.sqrt(sum(r * r for r in neg) / len(daily_rets)) if neg else 0.0
        sharpe = (mu / sd) * math.sqrt(365.0) if sd > 1e-12 else 0.0
        sortino = (mu / dsd) * math.sqrt(365.0) if dsd > 1e-12 else 0.0

    # Instrument-wise performance breakdown
    by_sym: Dict[str, Dict[str, Any]] = {}
    for t in journal:
        sym = t["symbol"]
        b = by_sym.setdefault(sym, {"symbol": sym, "trades": 0, "wins": 0, "gross_pnl": 0.0, "fees": 0.0, "funding": 0.0, "net_pnl": 0.0, "g_win": 0.0, "g_loss": 0.0})
        npnl = float(t["net_pnl"])
        b["trades"] += 1
        if npnl > 0:
            b["wins"] += 1
            b["g_win"] += npnl
        else:
            b["g_loss"] += abs(npnl)
        b["gross_pnl"] += float(t["gross_pnl"])
        b["fees"] += float(t["fees"])
        b["funding"] += float(t["funding"])
        b["net_pnl"] += npnl

    instrument_rows = []
    for sym, b in sorted(by_sym.items(), key=lambda kv: kv[1]["net_pnl"], reverse=True):
        pf = (b["g_win"] / b["g_loss"]) if b["g_loss"] > 0 else (9.99 if b["g_win"] > 0 else 0.0)
        instrument_rows.append({
            "symbol": sym,
            "trades": b["trades"],
            "win_rate": round(100.0 * b["wins"] / b["trades"], 1) if b["trades"] else 0.0,
            "gross_pnl": round(b["gross_pnl"], 2),
            "fees": round(b["fees"], 2),
            "funding": round(b["funding"], 2),
            "net_pnl": round(b["net_pnl"], 2),
            "profit_factor": round(pf, 2),
        })

    # Strategy-wise forward-testing breakdown (keeps MANUAL & each orderflow strategy separate!)
    by_strat: Dict[str, Dict[str, Any]] = {}
    for t in journal:
        sk = t.get("strategy_key") or "MANUAL"
        b = by_strat.setdefault(sk, {"strategy_key": sk, "trades": 0, "wins": 0, "net_pnl": 0.0, "fees": 0.0, "g_win": 0.0, "g_loss": 0.0})
        npnl = float(t["net_pnl"])
        b["trades"] += 1
        if npnl > 0:
            b["wins"] += 1
            b["g_win"] += npnl
        else:
            b["g_loss"] += abs(npnl)
        b["net_pnl"] += npnl
        b["fees"] += float(t["fees"])

    strategy_rows = []
    for sk, b in sorted(by_strat.items(), key=lambda kv: kv[1]["net_pnl"], reverse=True):
        pf = (b["g_win"] / b["g_loss"]) if b["g_loss"] > 0 else (9.99 if b["g_win"] > 0 else 0.0)
        strategy_rows.append({
            "strategy_key": sk,
            "trades": b["trades"],
            "win_rate": round(100.0 * b["wins"] / b["trades"], 1) if b["trades"] else 0.0,
            "fees": round(b["fees"], 2),
            "net_pnl": round(b["net_pnl"], 2),
            "profit_factor": round(pf, 2),
            "expectancy": round(b["net_pnl"] / b["trades"], 2) if b["trades"] else 0.0,
        })

    # Downsample equity curve gracefully for fast charting if > 400 points
    stride = max(1, len(eq_pts) // 350)
    eq_sampled = eq_pts[::stride]
    dd_sampled = dd_pts[::stride]
    if eq_pts and (not eq_sampled or eq_sampled[-1]["ts_ms"] != eq_pts[-1]["ts_ms"]):
        eq_sampled.append(eq_pts[-1])
        dd_sampled.append(dd_pts[-1])

    total_pnl = float(acct["realized_pnl"]) + float(acct["unrealized_pnl"])
    net_after_all = total_pnl - float(acct["total_fees_paid"]) + float(acct["net_funding"])

    return {
        "summary": {
            "total_pnl": round(total_pnl, 2),
            "realized_pnl": round(float(acct["realized_pnl"]), 2),
            "unrealized_pnl": round(float(acct["unrealized_pnl"]), 2),
            "total_fees": round(float(acct["total_fees_paid"]), 2),
            "net_funding": round(float(acct["net_funding"]), 2),
            "net_pnl": round(net_after_all, 2),
            "total_trades": n,
            "winning_trades": len(wins),
            "losing_trades": len(losses),
            "win_rate_pct": round(win_rate, 2),
            "avg_win": round(avg_win, 2),
            "avg_loss": round(avg_loss, 2),
            "profit_factor": round(profit_factor, 2),
            "expectancy": round(expectancy, 2),
            "avg_rr": round(avg_rr, 2),
            "max_drawdown_pct": round(max_dd_pct, 2),
            "max_drawdown_usd": round(max_dd_usd, 2),
            "sharpe_ratio": round(sharpe, 2),
            "sortino_ratio": round(sortino, 2),
            "daily_pnl": round(daily_pnl, 2),
            "weekly_pnl": round(weekly_pnl, 2),
            "monthly_pnl": round(monthly_pnl, 2),
        },
        "equity_curve": eq_sampled,
        "drawdown_curve": dd_sampled,
        "daily_pnl_series": daily_pnl_series,
        "by_instrument": instrument_rows,
        "by_strategy": strategy_rows,
    }
