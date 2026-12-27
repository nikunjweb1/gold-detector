"""
Paper Trading & Algorithmic Forward-Testing Performance Analytics Engine (v10).

Single source of truth: computes all metrics strictly from the verified SQLite
ledger (`journal_entries`, `equity_snapshots`, `funding_payments`, `executions`,
and live `PaperExecutionEngine.get_account_summary()`).

Includes:
  - Portfolio & Per-Algo metrics: Total/Win/Loss trades, Win Rate, Gross Profit,
    Gross Loss, Net Profit, Profit Factor, Avg Win/Loss, Avg R:R, Expectancy,
    CAGR (when >= 3 days of history), Sharpe, Sortino, Calmar, Max DD (% & $),
    Recovery Factor, Max Consecutive Wins/Losses, Avg Hold Time (min), Fees, Funding
  - Daily / Weekly / Monthly PnL + Equity Curve + Underwater Drawdown Curve
  - Backtest vs. Live Forward-Test Variance Comparison per Algorithm
"""

import math
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from bybit_paper.account_ledger import PaperAccountLedger
from bybit_paper.execution_engine import PaperExecutionEngine

IST_OFFSET = 19800


def _ist_date(ts_ms: int) -> str:
    return datetime.fromtimestamp((ts_ms / 1000.0) + IST_OFFSET, tz=timezone.utc).date().isoformat()


def _ist_label(ts_ms: int) -> str:
    return datetime.fromtimestamp((ts_ms / 1000.0) + IST_OFFSET, tz=timezone.utc).strftime("%m-%d %H:%M")


def _compute_trade_stats(trades: List[Dict[str, Any]], ref_capital: float) -> Dict[str, Any]:
    """Consistent trade-level & risk-ratio formulas shared by portfolio and per-algo views."""
    # Sort chronologically ascending for streaks, equity curve & drawdown
    ordered = sorted(trades, key=lambda t: int(t["close_ts_ms"]))
    n = len(ordered)
    wins = [t for t in ordered if float(t["net_pnl"]) > 0]
    losses = [t for t in ordered if float(t["net_pnl"]) <= 0]

    gross_profit = sum(float(t["gross_pnl"]) for t in ordered if float(t["gross_pnl"]) > 0)
    gross_loss = abs(sum(float(t["gross_pnl"]) for t in ordered if float(t["gross_pnl"]) <= 0))
    net_wins = sum(float(t["net_pnl"]) for t in wins)
    net_losses = abs(sum(float(t["net_pnl"]) for t in losses))
    net_profit = sum(float(t["net_pnl"]) for t in ordered)
    total_fees = sum(float(t["fees"]) for t in ordered)
    total_funding = sum(float(t["funding"]) for t in ordered)

    win_rate = (100.0 * len(wins) / n) if n else 0.0
    avg_win = (net_wins / len(wins)) if wins else 0.0
    avg_loss = (net_losses / len(losses)) if losses else 0.0
    profit_factor = (net_wins / net_losses) if net_losses > 0 else (9.99 if net_wins > 0 else 0.0)
    expectancy = (net_profit / n) if n else 0.0
    avg_rr = (avg_win / avg_loss) if avg_loss > 0 else (9.99 if avg_win > 0 else 0.0)

    # Consecutive wins / losses & average hold duration
    max_cw = max_cl = cw = cl = 0
    hold_mins = []
    for t in ordered:
        if float(t["net_pnl"]) > 0:
            cw += 1
            cl = 0
            max_cw = max(max_cw, cw)
        else:
            cl += 1
            cw = 0
            max_cl = max(max_cl, cl)
        open_ts = int(t.get("open_ts_ms") or t["close_ts_ms"])
        close_ts = int(t["close_ts_ms"])
        hold_mins.append(max(0.0, (close_ts - open_ts) / 60000.0))
    avg_hold_min = (sum(hold_mins) / len(hold_mins)) if hold_mins else 0.0

    # Cumulative equity & drawdown curve from closed trades (for per-algo isolation)
    cap = max(float(ref_capital), 1.0)
    eq = cap
    peak = cap
    max_dd_usd = 0.0
    max_dd_pct = 0.0
    eq_curve = []
    dd_curve = []
    daily_pnl_map: Dict[str, float] = {}
    day_end_eq: Dict[str, float] = {}

    for t in ordered:
        npnl = float(t["net_pnl"])
        ts = int(t["close_ts_ms"])
        eq = max(1.0, eq + npnl)
        if eq > peak:
            peak = eq
        dd_usd = max(0.0, peak - eq)
        dd_pct = (dd_usd / peak * 100.0) if peak > 0 else 0.0
        max_dd_usd = max(max_dd_usd, dd_usd)
        max_dd_pct = max(max_dd_pct, dd_pct)
        lbl = _ist_label(ts)
        eq_curve.append({"ts_ms": ts, "label": lbl, "equity": round(eq, 2), "cum_pnl": round(eq - cap, 2)})
        dd_curve.append({"ts_ms": ts, "label": lbl, "dd_pct": round(-dd_pct, 3)})
        d_str = _ist_date(ts)
        daily_pnl_map[d_str] = daily_pnl_map.get(d_str, 0.0) + npnl
        day_end_eq[d_str] = eq

    # Daily / Weekly / Monthly PnL (IST)
    now_ist = datetime.fromtimestamp(datetime.now(timezone.utc).timestamp() + IST_OFFSET, tz=timezone.utc).date()
    today_str = now_ist.isoformat()
    week_ago = (now_ist - timedelta(days=6)).isoformat()
    month_ago = (now_ist - timedelta(days=29)).isoformat()
    daily_pnl = daily_pnl_map.get(today_str, 0.0)
    weekly_pnl = sum(v for d, v in daily_pnl_map.items() if d >= week_ago)
    monthly_pnl = sum(v for d, v in daily_pnl_map.items() if d >= month_ago)

    # CAGR (only reported once >= 3 calendar days of live history exist to avoid noisy extrapolation)
    cagr_pct = None
    if n >= 2:
        span_days = max(0.0, (int(ordered[-1]["close_ts_ms"]) - int(ordered[0]["open_ts_ms"])) / 86_400_000.0)
        if span_days >= 3.0 and eq > 0:
            yrs = span_days / 365.0
            raw_cagr = ((eq / cap) ** (1.0 / yrs) - 1.0) * 100.0
            cagr_pct = round(max(-99.9, min(999.9, raw_cagr)), 2)

    # Sharpe & Sortino from daily returns (annualized sqrt(365) for 24/7 crypto)
    sorted_days = sorted(day_end_eq.keys())
    eq_vals = [cap] + [day_end_eq[d] for d in sorted_days]
    daily_rets = [
        (eq_vals[i] - eq_vals[i - 1]) / eq_vals[i - 1]
        for i in range(1, len(eq_vals))
        if eq_vals[i - 1] > 0
    ]
    sharpe = sortino = 0.0
    if len(daily_rets) >= 2:
        mu = sum(daily_rets) / len(daily_rets)
        var = sum((r - mu) ** 2 for r in daily_rets) / (len(daily_rets) - 1)
        sd = math.sqrt(var)
        neg = [r for r in daily_rets if r < 0]
        dsd = math.sqrt(sum(r * r for r in neg) / len(daily_rets)) if neg else 0.0
        sharpe = (mu / sd) * math.sqrt(365.0) if sd > 1e-12 else 0.0
        sortino = (mu / dsd) * math.sqrt(365.0) if dsd > 1e-12 else 0.0

    calmar = round(cagr_pct / max_dd_pct, 2) if (cagr_pct is not None and max_dd_pct > 0.01) else 0.0
    recovery_factor = round(net_profit / max_dd_usd, 2) if max_dd_usd > 0.01 else (9.99 if net_profit > 0 else 0.0)

    return {
        "total_trades": n,
        "winning_trades": len(wins),
        "losing_trades": len(losses),
        "win_rate_pct": round(win_rate, 2),
        "gross_profit": round(gross_profit, 2),
        "gross_loss": round(gross_loss, 2),
        "net_pnl": round(net_profit, 2),
        "profit_factor": round(profit_factor, 2),
        "avg_win": round(avg_win, 2),
        "avg_loss": round(avg_loss, 2),
        "avg_rr": round(avg_rr, 2),
        "expectancy": round(expectancy, 2),
        "cagr_pct": cagr_pct,
        "sharpe_ratio": round(sharpe, 2),
        "sortino_ratio": round(sortino, 2),
        "calmar_ratio": calmar,
        "max_drawdown_pct": round(max_dd_pct, 2),
        "max_drawdown_usd": round(max_dd_usd, 2),
        "recovery_factor": recovery_factor,
        "max_consec_wins": max_cw,
        "max_consec_losses": max_cl,
        "avg_hold_min": round(avg_hold_min, 1),
        "total_fees": round(total_fees, 2),
        "net_funding": round(total_funding, 2),
        "daily_pnl": round(daily_pnl, 2),
        "weekly_pnl": round(weekly_pnl, 2),
        "monthly_pnl": round(monthly_pnl, 2),
        "equity_curve": eq_curve,
        "drawdown_curve": dd_curve,
        "daily_pnl_series": [{"date": d, "pnl": round(daily_pnl_map[d], 2)} for d in sorted(daily_pnl_map.keys())[-60:]],
    }


def compute_algo_performance(
    ledger: PaperAccountLedger,
    engine: PaperExecutionEngine,
    algo_id: str,
) -> Dict[str, Any]:
    """Detailed standalone performance breakdown for a single algorithm."""
    algo = ledger.get_algo_config(algo_id)
    acct = engine.get_account_summary()
    init_bal = float(acct["initial_balance"] or 100_000.0)
    trades = ledger.get_journal_entries(limit=5000, algo_id=algo_id)
    funding_rows = ledger.get_funding_history(limit=2000, algo_id=algo_id)
    open_pos = [p for p in (acct.get("positions") or []) if str(p.get("algo_id")) == str(algo_id)]
    open_upnl = sum(float(p.get("unrealized_pnl") or 0.0) for p in open_pos)

    stats = _compute_trade_stats(trades, init_bal)
    fund_rec = sum(float(f["payment_usd"]) for f in funding_rows if float(f["payment_usd"]) > 0)
    fund_paid = abs(sum(float(f["payment_usd"]) for f in funding_rows if float(f["payment_usd"]) < 0))
    stats["unrealized_pnl"] = round(open_upnl, 2)
    stats["funding_received"] = round(fund_rec, 2)
    stats["funding_paid"] = round(fund_paid, 2)
    stats["open_positions_count"] = len(open_pos)

    # Instrument-wise breakdown inside this algo
    by_sym: Dict[str, List[Dict[str, Any]]] = {}
    for t in trades:
        by_sym.setdefault(t["symbol"], []).append(t)
    inst_rows = []
    for sym, tlist in sorted(by_sym.items()):
        s = _compute_trade_stats(tlist, init_bal)
        inst_rows.append({
            "symbol": sym,
            "trades": s["total_trades"],
            "win_rate": s["win_rate_pct"],
            "profit_factor": s["profit_factor"],
            "fees": s["total_fees"],
            "net_pnl": s["net_pnl"],
        })
    inst_rows.sort(key=lambda r: r["net_pnl"], reverse=True)

    return {
        "algo": algo,
        "summary": {k: v for k, v in stats.items() if k not in ("equity_curve", "drawdown_curve", "daily_pnl_series")},
        "equity_curve": stats["equity_curve"],
        "drawdown_curve": stats["drawdown_curve"],
        "daily_pnl_series": stats["daily_pnl_series"],
        "open_positions": open_pos,
        "by_instrument": inst_rows,
        "recent_trades": trades[:100],
    }


def build_bt_vs_fwd_comparison(
    ledger: PaperAccountLedger,
    engine: PaperExecutionEngine,
) -> List[Dict[str, Any]]:
    """
    Side-by-side Backtest Baseline vs. Live Paper Forward-Test Variance Table.
    Helps identify strategies that looked strong historically but degrade in live markets.
    """
    acct = engine.get_account_summary()
    init_bal = float(acct["initial_balance"] or 100_000.0)
    algos = ledger.get_algo_configs()
    rows = []

    for a in algos:
        aid = a["algo_id"]
        bt = a.get("backtest_baseline") or {}
        trades = ledger.get_journal_entries(limit=5000, algo_id=aid)
        fwd = _compute_trade_stats(trades, init_bal)

        bt_trades = int(bt.get("trades") or 0)
        bt_wr = float(bt["win_rate"]) if bt.get("win_rate") is not None else None
        bt_exp = float(bt["expectancy"]) if bt.get("expectancy") is not None else None
        bt_dd = float(bt["max_dd_pct"]) if bt.get("max_dd_pct") is not None else None
        bt_hold = float(bt["avg_hold_min"]) if bt.get("avg_hold_min") is not None else None
        bt_fee_pt = (float(bt["total_fees"]) / bt_trades) if (bt.get("total_fees") is not None and bt_trades > 0) else None

        fwd_n = fwd["total_trades"]
        fwd_fee_pt = round(fwd["total_fees"] / fwd_n, 2) if fwd_n > 0 else 0.0

        d_wr = round(fwd["win_rate_pct"] - bt_wr, 2) if (bt_wr is not None and fwd_n > 0) else None
        d_exp = round(fwd["expectancy"] - bt_exp, 2) if (bt_exp is not None and fwd_n > 0) else None
        d_dd = round(fwd["max_drawdown_pct"] - bt_dd, 2) if (bt_dd is not None and fwd_n > 0) else None
        d_hold = round(fwd["avg_hold_min"] - bt_hold, 1) if (bt_hold is not None and fwd_n > 0) else None
        d_cost = round(fwd_fee_pt - bt_fee_pt, 2) if (bt_fee_pt is not None and fwd_n > 0) else None

        if fwd_n < 5:
            verdict, v_col = f"Warming Up ({fwd_n}/5 trades)", "mut"
        elif bt_exp is None:
            verdict, v_col = ("Live Profitable" if fwd["net_pnl"] > 0 else "Live Negative"), ("grn" if fwd["net_pnl"] > 0 else "red")
        elif fwd["expectancy"] >= bt_exp * 0.9 and fwd["net_pnl"] > 0:
            verdict, v_col = "Tracking / Beating BT", "grn"
        elif fwd["net_pnl"] > 0:
            verdict, v_col = "Positive (Below BT)", "amb"
        else:
            verdict, v_col = "Degrading vs. BT", "red"

        rows.append({
            "algo_id": aid,
            "name": a["name"],
            "strategy_key": a["strategy_key"],
            "status": a["status"],
            "has_baseline": bool(bt),
            "bt_trades": bt_trades,
            "fwd_trades": fwd_n,
            "bt_win_rate": bt_wr,
            "fwd_win_rate": fwd["win_rate_pct"],
            "delta_win_rate": d_wr,
            "bt_expectancy": bt_exp,
            "fwd_expectancy": fwd["expectancy"],
            "delta_expectancy": d_exp,
            "bt_cost_per_trade": round(bt_fee_pt, 2) if bt_fee_pt is not None else None,
            "fwd_cost_per_trade": fwd_fee_pt,
            "delta_cost_per_trade": d_cost,
            "bt_max_dd_pct": bt_dd,
            "fwd_max_dd_pct": fwd["max_drawdown_pct"],
            "delta_dd_pct": d_dd,
            "bt_avg_hold_min": bt_hold,
            "fwd_avg_hold_min": fwd["avg_hold_min"],
            "delta_hold_min": d_hold,
            "fwd_net_pnl": fwd["net_pnl"],
            "verdict": verdict,
            "verdict_color": v_col,
        })
    return rows


def compute_performance_dashboard(ledger: PaperAccountLedger, engine: PaperExecutionEngine) -> Dict[str, Any]:
    acct = engine.get_account_summary()
    journal = ledger.get_journal_entries(limit=5000)
    snapshots = ledger.get_equity_snapshots(limit=5000)
    init_bal = float(acct["initial_balance"] or 100_000.0)

    tstats = _compute_trade_stats(journal, init_bal)

    # Full continuous Equity & Drawdown curve from `equity_snapshots` (captures MTM drawdown!)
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
        max_dd_pct = max(max_dd_pct, dd_pct)
        max_dd_usd = max(max_dd_usd, dd_usd)
        lbl = _ist_label(ts)
        eq_pts.append({"ts_ms": ts, "label": lbl, "equity": round(eq, 2), "wallet": round(float(s["wallet_balance"]), 2)})
        dd_pts.append({"ts_ms": ts, "label": lbl, "dd_pct": round(-dd_pct, 3)})
        day_end_eq[_ist_date(ts)] = eq

    today_str = datetime.fromtimestamp(datetime.now(timezone.utc).timestamp() + IST_OFFSET, tz=timezone.utc).date().isoformat()
    cur_eq = float(acct["equity"])
    if cur_eq > peak:
        peak = cur_eq
    cur_dd_usd = max(0.0, peak - cur_eq)
    cur_dd_pct = (cur_dd_usd / peak * 100.0) if peak > 0 else 0.0
    max_dd_pct = max(max_dd_pct, cur_dd_pct)
    max_dd_usd = max(max_dd_usd, cur_dd_usd)
    day_end_eq[today_str] = cur_eq

    sorted_days = sorted(day_end_eq.keys())
    eq_vals = [init_bal] + [day_end_eq[d] for d in sorted_days]
    daily_rets = [
        (eq_vals[i] - eq_vals[i - 1]) / eq_vals[i - 1]
        for i in range(1, len(eq_vals))
        if eq_vals[i - 1] > 0
    ]
    sharpe = sortino = 0.0
    if len(daily_rets) >= 2:
        mu = sum(daily_rets) / len(daily_rets)
        var = sum((r - mu) ** 2 for r in daily_rets) / (len(daily_rets) - 1)
        sd = math.sqrt(var)
        neg = [r for r in daily_rets if r < 0]
        dsd = math.sqrt(sum(r * r for r in neg) / len(daily_rets)) if neg else 0.0
        sharpe = (mu / sd) * math.sqrt(365.0) if sd > 1e-12 else 0.0
        sortino = (mu / dsd) * math.sqrt(365.0) if dsd > 1e-12 else 0.0

    # Instrument-wise breakdown
    by_sym: Dict[str, List[Dict[str, Any]]] = {}
    for t in journal:
        by_sym.setdefault(t["symbol"], []).append(t)
    instrument_rows = []
    for sym, tlist in sorted(by_sym.items()):
        s = _compute_trade_stats(tlist, init_bal)
        instrument_rows.append({
            "symbol": sym,
            "trades": s["total_trades"],
            "win_rate": s["win_rate_pct"],
            "gross_pnl": round(sum(float(x["gross_pnl"]) for x in tlist), 2),
            "fees": s["total_fees"],
            "funding": s["net_funding"],
            "net_pnl": s["net_pnl"],
            "profit_factor": s["profit_factor"],
        })
    instrument_rows.sort(key=lambda r: r["net_pnl"], reverse=True)

    # Strategy / Algo-wise breakdown (separates MANUAL and every Algo independently!)
    algo_names = {a["algo_id"]: a["name"] for a in ledger.get_algo_configs()}
    by_algo: Dict[str, List[Dict[str, Any]]] = {}
    for t in journal:
        aid = str(t.get("algo_id") or t.get("strategy_key") or "MANUAL")
        by_algo.setdefault(aid, []).append(t)
    strategy_rows = []
    for aid, tlist in by_algo.items():
        s = _compute_trade_stats(tlist, init_bal)
        strategy_rows.append({
            "algo_id": aid,
            "strategy_key": algo_names.get(aid, tlist[0].get("strategy_key") or aid),
            "trades": s["total_trades"],
            "win_rate": s["win_rate_pct"],
            "fees": s["total_fees"],
            "funding": s["net_funding"],
            "net_pnl": s["net_pnl"],
            "profit_factor": s["profit_factor"],
            "expectancy": s["expectancy"],
            "max_dd_pct": s["max_drawdown_pct"],
            "avg_hold_min": s["avg_hold_min"],
        })
    strategy_rows.sort(key=lambda r: r["net_pnl"], reverse=True)

    stride = max(1, len(eq_pts) // 350)
    eq_sampled = eq_pts[::stride]
    dd_sampled = dd_pts[::stride]
    if eq_pts and (not eq_sampled or eq_sampled[-1]["ts_ms"] != eq_pts[-1]["ts_ms"]):
        eq_sampled.append(eq_pts[-1])
        dd_sampled.append(dd_pts[-1])

    total_pnl = float(acct["realized_pnl"]) + float(acct["unrealized_pnl"])
    net_after_all = total_pnl - float(acct["total_fees_paid"]) + float(acct["net_funding"])
    calmar = round(tstats["cagr_pct"] / max_dd_pct, 2) if (tstats["cagr_pct"] is not None and max_dd_pct > 0.01) else 0.0
    rec_factor = round(net_after_all / max_dd_usd, 2) if max_dd_usd > 0.01 else (9.99 if net_after_all > 0 else 0.0)

    return {
        "summary": {
            "total_pnl": round(total_pnl, 2),
            "realized_pnl": round(float(acct["realized_pnl"]), 2),
            "unrealized_pnl": round(float(acct["unrealized_pnl"]), 2),
            "gross_profit": tstats["gross_profit"],
            "gross_loss": tstats["gross_loss"],
            "total_fees": round(float(acct["total_fees_paid"]), 2),
            "funding_received": round(float(acct["funding_received"]), 2),
            "funding_paid": round(float(acct["funding_paid"]), 2),
            "net_funding": round(float(acct["net_funding"]), 2),
            "net_pnl": round(net_after_all, 2),
            "total_trades": tstats["total_trades"],
            "winning_trades": tstats["winning_trades"],
            "losing_trades": tstats["losing_trades"],
            "win_rate_pct": tstats["win_rate_pct"],
            "avg_win": tstats["avg_win"],
            "avg_loss": tstats["avg_loss"],
            "profit_factor": tstats["profit_factor"],
            "expectancy": tstats["expectancy"],
            "avg_rr": tstats["avg_rr"],
            "cagr_pct": tstats["cagr_pct"],
            "max_drawdown_pct": round(max_dd_pct, 2),
            "max_drawdown_usd": round(max_dd_usd, 2),
            "recovery_factor": rec_factor,
            "sharpe_ratio": round(sharpe, 2),
            "sortino_ratio": round(sortino, 2),
            "calmar_ratio": calmar,
            "max_consec_wins": tstats["max_consec_wins"],
            "max_consec_losses": tstats["max_consec_losses"],
            "avg_hold_min": tstats["avg_hold_min"],
            "daily_pnl": tstats["daily_pnl"],
            "weekly_pnl": tstats["weekly_pnl"],
            "monthly_pnl": tstats["monthly_pnl"],
        },
        "equity_curve": eq_sampled,
        "drawdown_curve": dd_sampled,
        "daily_pnl_series": tstats["daily_pnl_series"],
        "by_instrument": instrument_rows,
        "by_strategy": strategy_rows,
        "bt_vs_fwd": build_bt_vs_fwd_comparison(ledger, engine),
    }
