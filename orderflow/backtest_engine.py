import csv
import glob
import io
import json
import math
import os
from datetime import datetime, timezone
import duckdb

from orderflow.data_builder import BARS_DIR, VP_PATH
from orderflow.strategies import STRATEGY_FUNCS, STRATEGY_META

IST_OFFSET = 19800


def _ist_str(ts: int) -> str:
    return datetime.fromtimestamp(ts + IST_OFFSET, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")


def load_bars(symbol: str, days: int = 30):
    sym = symbol.upper()
    files = sorted(glob.glob(os.path.join(BARS_DIR, f"{sym}_*.parquet")))
    if not files:
        return []
    if days and len(files) > days:
        files = files[-days:]
    vp = json.load(open(VP_PATH, encoding="utf-8")) if os.path.exists(VP_PATH) else {}
    sql_files = "[" + ",".join("'" + f.replace("'", "''") + "'" for f in files) + "]"
    con = duckdb.connect(":memory:")
    rows = con.execute(
        f"SELECT ts,o,h,l,c,vol,bvol,svol,delta,pv,buy_imb,sell_imb,stk_buy,stk_sell "
        f"FROM read_parquet({sql_files}) ORDER BY ts"
    ).fetchall()
    con.close()

    bars, cur_day, prev_day = [], None, None
    cum_pv = cum_v = cvd = 0.0
    for i, r in enumerate(rows):
        ts, o, h, l, c, vol, bvol, svol, delta, pv, bi, si, sb, ss = r
        d_str = datetime.fromtimestamp(ts, tz=timezone.utc).date().isoformat()
        if d_str != cur_day:
            prev_day, cur_day = cur_day, d_str
            cum_pv = cum_v = cvd = 0.0
        cum_pv += pv
        cum_v += vol
        cvd += delta
        vwap = cum_pv / cum_v if cum_v > 0 else c
        tr = max(h - l, abs(h - rows[i - 1][4]), abs(l - rows[i - 1][4])) if i > 0 else (h - l)
        bars.append({
            "ts": int(ts), "day": d_str, "o": o, "h": h, "l": l, "c": c, "vol": vol,
            "delta": delta, "cvd": cvd, "vwap": vwap, "tr": tr, "sb": sb, "ss": ss,
            "pvp": vp.get(f"{sym}|{prev_day}") if prev_day else None,
        })

    for i, b in enumerate(bars):
        w20 = bars[max(0, i - 19):i + 1]
        b["atr"] = sum(x["tr"] for x in w20[-14:]) / min(14, len(w20))
        b["vma"] = sum(x["vol"] for x in w20) / len(w20)
        b["dabs"] = sum(abs(x["delta"]) for x in w20) / len(w20)
        b["cvd15"] = (
            b["cvd"] - bars[i - 15]["cvd"]
            if i >= 15 and bars[i - 15]["day"] == b["day"]
            else 0.0
        )
        w30 = bars[max(0, i - 29):i + 1]
        sv30 = sum(x["vol"] for x in w30)
        b["vpin"] = sum(abs(x["delta"]) for x in w30) / sv30 if sv30 > 0 else 0.0
        if i >= 240:
            p4 = bars[i - 240:i]
            b["hi4"] = max(x["h"] for x in p4)
            b["lo4"] = min(x["l"] for x in p4)
        else:
            b["hi4"] = b["lo4"] = None
    return bars


def _verdict(n, gross, net, pf, sh, max_dd):
    if n < 5:
        return ("Too Few Trades", "muted")
    if net > 0 and pf >= 1.3 and sh >= 1.0 and max_dd <= 20:
        return ("Edge Confirmed", "green")
    if net > 0 and max_dd > 20:
        return ("High Pain / Deep DD", "amber")
    if net > 0:
        return ("Marginal Edge", "blue")
    if gross > 0 and net <= 0:
        return ("Killed by Fees", "amber")
    return ("No Edge", "red")


def _compute_metrics(trades, day_eq, eq_pts, start_cap):
    n = len(trades)
    wins = [t["net"] for t in trades if t["net"] > 0]
    losses = [t["net"] for t in trades if t["net"] <= 0]
    gross_pnl = sum(t["gross"] for t in trades)
    total_fees = sum(t["fee"] for t in trades)
    net_pnl = sum(t["net"] for t in trades)
    wr = (100.0 * len(wins) / n) if n else 0.0
    avg_win = (sum(wins) / len(wins)) if wins else 0.0
    avg_loss = (abs(sum(losses)) / len(losses)) if losses else 0.0
    pf = (sum(wins) / abs(sum(losses))) if losses and abs(sum(losses)) > 0 else (9.99 if wins else 0.0)
    rr = (avg_win / avg_loss) if avg_loss > 0 else (9.99 if avg_win > 0 else 0.0)
    best_t = max((t["net"] for t in trades), default=0.0)
    worst_t = min((t["net"] for t in trades), default=0.0)
    exp_t = (net_pnl / n) if n else 0.0
    avg_hold = (sum(t["hold_min"] for t in trades) / n) if n else 0.0

    mw = ml = cw = cl = 0
    for t in trades:
        if t["net"] > 0:
            cw += 1
            cl = 0
            mw = max(mw, cw)
        else:
            cl += 1
            cw = 0
            ml = max(ml, cl)

    days = sorted(day_eq.keys())
    eqs = [start_cap] + [day_eq[d] for d in days]
    rets = [(eqs[j] - eqs[j - 1]) / eqs[j - 1] for j in range(1, len(eqs))] if len(eqs) > 1 else []
    tot_ret = ((eqs[-1] / start_cap) - 1.0) if eqs else 0.0
    yrs = max(len(rets) / 365.0, 1.0 / 365.0)
    cagr = ((eqs[-1] / start_cap) ** (1.0 / yrs) - 1.0) if eqs[-1] > 0 and rets else 0.0
    cagr = max(-0.999, min(99.99, cagr))

    pk = start_cap
    pk_ts = eq_pts[0]["ts"] if eq_pts else 0
    max_dd = max_dd_amt = max_dd_days = 0.0
    dds = []
    for p in eq_pts:
        v = p["eq"]
        if v >= pk:
            pk, pk_ts = v, p["ts"]
        dd = (pk - v) / pk if pk > 0 else 0.0
        dds.append(dd)
        if dd > max_dd:
            max_dd, max_dd_amt = dd, pk - v
        if v < pk:
            max_dd_days = max(max_dd_days, (p["ts"] - pk_ts) / 86400.0)
    avg_dd = (sum(dds) / len(dds)) if dds else 0.0

    mu = (sum(rets) / len(rets)) if rets else 0.0
    var = (sum((r - mu) ** 2 for r in rets) / max(1, len(rets) - 1)) if len(rets) > 1 else 0.0
    sd = math.sqrt(var)
    neg = [r for r in rets if r < 0]
    dsd = math.sqrt(sum(r * r for r in neg) / len(rets)) if neg and rets else 0.0
    sh = (mu / sd) * math.sqrt(365.0) if sd > 0 else 0.0
    so = (mu / dsd) * math.sqrt(365.0) if dsd > 0 else 0.0
    cal = (cagr / max_dd) if max_dd > 0 else 0.0

    longs = [t for t in trades if t["side"] == "LONG"]
    shorts = [t for t in trades if t["side"] == "SHORT"]
    v_lbl, v_col = _verdict(n, gross_pnl, net_pnl, pf, sh, max_dd * 100.0)

    return {
        "trades": n,
        "win_rate": round(wr, 2),
        "profit_factor": round(pf, 2),
        "gross_pnl": round(gross_pnl, 2),
        "total_fees": round(total_fees, 2),
        "net_pnl": round(net_pnl, 2),
        "net_ret_pct": round(tot_ret * 100.0, 2),
        "cagr_pct": round(cagr * 100.0, 1),
        "max_dd_pct": round(max_dd * 100.0, 2),
        "max_dd_amt": round(max_dd_amt, 2),
        "avg_dd_pct": round(avg_dd * 100.0, 2),
        "longest_dd_days": round(max_dd_days, 1),
        "sharpe": round(sh, 2),
        "sortino": round(so, 2),
        "calmar": round(cal, 2),
        "avg_win": round(avg_win, 2),
        "avg_loss": round(avg_loss, 2),
        "rr_ratio": round(rr, 2),
        "best_trade": round(best_t, 2),
        "worst_trade": round(worst_t, 2),
        "expectancy": round(exp_t, 2),
        "max_win_streak": mw,
        "max_loss_streak": ml,
        "avg_hold_min": round(avg_hold, 1),
        "long_stats": {
            "n": len(longs),
            "wr": round(100 * sum(1 for t in longs if t["net"] > 0) / len(longs), 1) if longs else 0,
            "pnl": round(sum(t["net"] for t in longs), 2),
        },
        "short_stats": {
            "n": len(shorts),
            "wr": round(100 * sum(1 for t in shorts if t["net"] > 0) / len(shorts), 1) if shorts else 0,
            "pnl": round(sum(t["net"] for t in shorts), 2),
        },
        "verdict": v_lbl,
        "verdict_color": v_col,
    }


def simulate_strategy(bars, strat_key: str, cfg: dict):
    fn = STRATEGY_FUNCS[strat_key]
    start_cap = float(cfg["capital"])
    risk_pct = float(cfg["risk_pct"]) / 100.0
    max_lev = float(cfg["leverage"])
    fee_rt = float(cfg["fee_rt"])
    eq = start_cap
    pos = None
    trades, eq_pts, day_eq = [], [], {}
    hourly = [0.0] * 24
    base_px = bars[241]["o"] if len(bars) > 241 else (bars[0]["o"] if bars else 1.0)
    pk = start_cap

    for i in range(241, len(bars) - 1):
        b = bars[i]
        if pos is not None:
            side, ent_ts, ent_px, sl, tp, notional, exp_i, reason = pos
            hit_sl = (b["l"] <= sl) if side == 1 else (b["h"] >= sl)
            hit_tp = (b["h"] >= tp) if side == 1 else (b["l"] <= tp)
            exit_px, ex_why = None, None
            if hit_sl:
                exit_px, ex_why = sl, "SL"
            elif hit_tp:
                exit_px, ex_why = tp, "TP"
            elif i >= exp_i:
                exit_px, ex_why = b["c"], "TIME"
            if exit_px is not None:
                gross = side * (exit_px - ent_px) / ent_px * notional
                fee = notional * fee_rt
                net = gross - fee
                eq = max(1.0, eq + net)
                hr = datetime.fromtimestamp(ent_ts + IST_OFFSET, tz=timezone.utc).hour
                hourly[hr] += net
                trades.append({
                    "id": len(trades) + 1,
                    "entry_ts": ent_ts,
                    "exit_ts": b["ts"],
                    "entry_ist": _ist_str(ent_ts),
                    "exit_ist": _ist_str(b["ts"]),
                    "side": "LONG" if side == 1 else "SHORT",
                    "entry_px": round(ent_px, 2),
                    "exit_px": round(exit_px, 2),
                    "sl": round(sl, 2),
                    "tp": round(tp, 2),
                    "exit_reason": ex_why,
                    "hold_min": round((b["ts"] - ent_ts) / 60.0, 1),
                    "gross": round(gross, 2),
                    "fee": round(fee, 2),
                    "net": round(net, 2),
                    "ret_pct": round(100.0 * net / max(eq - net, 1.0), 3),
                    "reason": reason,
                })
                pos = None

        if pos is None:
            sig = fn(bars, i, cfg)
            if sig is not None:
                side, sl_m, tp_m, hold, reason = sig
                ent = bars[i + 1]["o"]
                dist = max(b["atr"] * sl_m, ent * 0.0012)
                sl = ent - side * dist
                tp = ent + side * max(b["atr"] * tp_m, dist * 1.5)
                notional = min((eq * risk_pct) / (dist / ent), eq * max_lev)
                pos = (side, bars[i + 1]["ts"], ent, sl, tp, notional, i + hold, reason)

        if eq > pk:
            pk = eq
        if i % 30 == 0 or i == len(bars) - 2:
            bh = start_cap * (b["c"] / base_px)
            dd_pct = -100.0 * (pk - eq) / pk if pk > 0 else 0.0
            eq_pts.append({
                "ts": b["ts"],
                "t": _ist_str(b["ts"])[5:],
                "eq": round(eq, 2),
                "bh": round(bh, 2),
                "dd": round(dd_pct, 2),
            })
        day_eq[b["day"]] = eq

    step = max(1, len(eq_pts) // 260)
    sampled = eq_pts[::step]
    if eq_pts and sampled[-1] != eq_pts[-1]:
        sampled.append(eq_pts[-1])
    m = _compute_metrics(trades, day_eq, eq_pts, start_cap)
    return {
        "metrics": m,
        "equity_curve": sampled,
        "hourly_pnl": [round(x, 2) for x in hourly],
        "trade_rets": [t["ret_pct"] for t in trades],
        "trades": trades,
    }


def run_all_backtests(symbol: str, days: int, cfg: dict):
    bars = load_bars(symbol, days=days)
    if len(bars) < 260:
        return {
            "ok": False,
            "detail": f"Need at least 2 days of cached tick data for {symbol}. Click '1. Sync Tick Data' first.",
        }
    results = {}
    for meta in STRATEGY_META:
        res = simulate_strategy(bars, meta["key"], cfg)
        results[meta["key"]] = {**meta, **res}
    return {
        "ok": True,
        "symbol": symbol.upper(),
        "bar_count": len(bars),
        "start_ist": _ist_str(bars[0]["ts"]),
        "end_ist": _ist_str(bars[-1]["ts"]),
        "strategies": results,
    }


def get_trade_window(symbol: str, entry_ts: int, exit_ts: int):
    bars = load_bars(symbol, days=90)
    lo_ts, hi_ts = entry_ts - 3600, exit_ts + 2400
    win = [b for b in bars if lo_ts <= b["ts"] <= hi_ts][:240]
    pvp = next((b["pvp"] for b in win if b["ts"] >= entry_ts and b["pvp"]), None)
    return {
        "pvp": pvp,
        "candles": [
            {
                "time": b["ts"] + IST_OFFSET,
                "open": b["o"],
                "high": b["h"],
                "low": b["l"],
                "close": b["c"],
                "vwap": round(b["vwap"], 2),
                "delta": round(b["delta"], 3),
            }
            for b in win
        ],
    }


def trades_to_csv(trades: list) -> str:
    buf = io.StringIO()
    cols = [
        "id", "entry_ist", "exit_ist", "side", "entry_px", "exit_px",
        "sl", "tp", "exit_reason", "hold_min", "gross", "fee", "net", "ret_pct", "reason",
    ]
    w = csv.DictWriter(buf, fieldnames=cols)
    w.writeheader()
    for t in trades:
        w.writerow({k: t.get(k, "") for k in cols})
    return buf.getvalue()
