import csv
import glob
import io
import json
import math
import os
import threading
from collections import deque
from datetime import datetime, timezone

from orderflow.data_builder import BARS_DIR, COMPACT_BARS_DIR, FAST_BARS_DIR, FAST_VP_PATH, VP_PATH
from orderflow.funding_history import calc_position_funding_pnl, load_funding_history
from orderflow.stats_utils import compute_deflated_sharpe_ratio, monte_carlo_stress_test, return_moments
from orderflow.strategies import STRATEGY_FUNCS, STRATEGY_META

try:
    from bybit_paper.risk_math import get_spec, round_to_step
except Exception:
    get_spec = None
    round_to_step = None

IST_OFFSET = 19800
VALID_TFS = (1, 5, 15, 30, 60, 120, 240)

# Realistic default half-spread/entry-impact penalty (bps) per liquid tier on Bybit USDT Perps
DEFAULT_SPREAD_BPS = {
    "BTCUSDT": 1.0, "ETHUSDT": 1.0,
    "SOLUSDT": 2.0, "XRPUSDT": 2.0, "BNBUSDT": 2.0,
    "DOGEUSDT": 3.0, "SUIUSDT": 3.0, "ADAUSDT": 3.0, "AVAXUSDT": 3.0, "LINKUSDT": 3.0,
}

_CACHE_LOCK = threading.Lock()
_BARS_CACHE = {}
_MAX_CACHE_ENTRIES = 12


def clear_bars_cache():
    with _CACHE_LOCK:
        _BARS_CACHE.clear()


def _ist_str(ts: int) -> str:
    return datetime.fromtimestamp(ts + IST_OFFSET, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")


def _ema_series(vals, period):
    out = [None] * len(vals)
    if len(vals) < period:
        return out
    k = 2.0 / (period + 1.0)
    ema = sum(vals[:period]) / period
    out[period - 1] = ema
    for i in range(period, len(vals)):
        ema = vals[i] * k + ema * (1.0 - k)
        out[i] = ema
    return out


def get_default_spread_bps(sym: str) -> float:
    return float(DEFAULT_SPREAD_BPS.get(sym.upper(), 2.5))


def load_bars(symbol: str, days: int = 365, tf_min: int = 60, source: str = "tick"):
    """
    Loads & enriches exact Bybit tick-derived 1m footprint bars (`bars_compact/{SYM}.parquet`).
    Strictly causal (zero lookahead):
      - `pvp`: strictly prior UTC day's Volume Profile
      - `hi_sw` / `lo_sw`: strictly prior swing window before bar i
      - `vwap_up` / `vwap_dn`: uses typical price (h+l+c)/3 variance (fixes close-only bias)
    """
    import duckdb

    sym = symbol.upper()
    tf_min = tf_min if tf_min in VALID_TFS else 60
    src = "tick" if str(source).lower() != "fast_1m" else "fast_1m"
    vp_file = VP_PATH if src == "tick" else FAST_VP_PATH
    if src == "tick":
        daily_files = sorted(glob.glob(os.path.join(BARS_DIR, f"{sym}_*.parquet")))
        compact_path = os.path.join(COMPACT_BARS_DIR, f"{sym}.parquet")
        use_compact = False
        if os.path.exists(compact_path):
            if not daily_files:
                use_compact = True
            else:
                newest_daily_mt = max(os.path.getmtime(f) for f in daily_files[-3:])
                if os.path.getmtime(compact_path) >= newest_daily_mt - 1.0:
                    use_compact = True
        if use_compact:
            files = [compact_path]
        else:
            files = daily_files[-days:] if (days and len(daily_files) > days) else daily_files
    else:
        files = sorted(glob.glob(os.path.join(FAST_BARS_DIR, f"{sym}_*.parquet")))
    if not files:
        return []

    sig_mtime = (len(files), os.path.basename(files[-1]), int(os.path.getmtime(files[-1])))
    cache_key = (sym, src, int(days), tf_min, sig_mtime)
    with _CACHE_LOCK:
        cached = _BARS_CACHE.get(cache_key)
        if cached is not None:
            return cached

    vp = json.load(open(vp_file, encoding="utf-8")) if os.path.exists(vp_file) else {}
    sql_files = "[" + ",".join("'" + f.replace("'", "''") + "'" for f in files) + "]"
    tf_sec = tf_min * 60
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='250MB'; SET threads=1;")
    try:
        max_ts_row = con.execute(f"SELECT MAX(ts) FROM read_parquet({sql_files})").fetchone()
        if not max_ts_row or max_ts_row[0] is None:
            return []
        cutoff_ts = int(max_ts_row[0]) - int(days) * 86400 if days else 0
        if tf_min == 1:
            rows = con.execute(
                f"SELECT ts,o,h,l,c,vol,bvol,svol,delta,pv,buy_imb,sell_imb,stk_buy,stk_sell "
                f"FROM read_parquet({sql_files}) WHERE ts >= {cutoff_ts} ORDER BY ts"
            ).fetchall()
        else:
            rows = con.execute(
                f"""
                SELECT
                    CAST(FLOOR(ts / {tf_sec}) * {tf_sec} AS BIGINT) AS bts,
                    arg_min(o, ts) AS o,
                    MAX(h) AS h,
                    MIN(l) AS l,
                    arg_max(c, ts) AS c,
                    SUM(vol) AS vol,
                    SUM(bvol) AS bvol,
                    SUM(svol) AS svol,
                    SUM(delta) AS delta,
                    SUM(pv) AS pv,
                    SUM(buy_imb) AS buy_imb,
                    SUM(sell_imb) AS sell_imb,
                    MAX(stk_buy) AS stk_buy,
                    MAX(stk_sell) AS stk_sell
                FROM read_parquet({sql_files})
                WHERE ts >= {cutoff_ts}
                GROUP BY 1
                ORDER BY 1
                """
            ).fetchall()
    finally:
        con.close()

    if not rows:
        return []

    bars = []
    cur_day = prev_day = None
    cum_pv = cum_v = cum_p2v = cvd = 0.0
    prev_c = rows[0][4]

    bars_per_hr = max(1, 60 // tf_min) if tf_min <= 60 else 1
    sw_win = max(6, 6 * bars_per_hr) if tf_min <= 60 else max(6, 360 // tf_min)
    cvd_win = max(2, min(15, 60 // tf_min)) if tf_min <= 60 else 3

    tr_q, vol_q, dabs_q = deque(), deque(), deque()
    tr_sum = vol_sum = dabs_sum = 0.0
    hi_dq, lo_dq = deque(), deque()

    for i, r in enumerate(rows):
        ts, o, h, l, c, vol, bvol, svol, delta, pv, bi, si, sb, ss = r
        d_str = datetime.fromtimestamp(ts, tz=timezone.utc).date().isoformat()
        if d_str != cur_day:
            prev_day, cur_day = cur_day, d_str
            cum_pv = cum_v = cum_p2v = cvd = 0.0
        typ_px = (h + l + c) / 3.0
        cum_pv += pv
        cum_v += vol
        cum_p2v += (typ_px * typ_px) * vol  # Fixed: typical price instead of close-only
        cvd += delta
        vwap = cum_pv / cum_v if cum_v > 0 else c
        var_vwap = max(0.0, (cum_p2v / cum_v) - (vwap * vwap)) if cum_v > 0 else 0.0
        std_vwap = math.sqrt(var_vwap)
        tr = max(h - l, abs(h - prev_c), abs(l - prev_c)) if i > 0 else (h - l)
        prev_c = c

        tr_q.append(tr)
        tr_sum += tr
        if len(tr_q) > 14:
            tr_sum -= tr_q.popleft()

        vol_q.append(vol)
        vol_sum += vol
        if len(vol_q) > 20:
            vol_sum -= vol_q.popleft()

        ad = abs(delta)
        dabs_q.append(ad)
        dabs_sum += ad
        if len(dabs_q) > 20:
            dabs_sum -= dabs_q.popleft()

        while hi_dq and hi_dq[0][0] < i - sw_win:
            hi_dq.popleft()
        while lo_dq and lo_dq[0][0] < i - sw_win:
            lo_dq.popleft()
        hi_sw = hi_dq[0][1] if (i >= sw_win and hi_dq) else None
        lo_sw = lo_dq[0][1] if (i >= sw_win and lo_dq) else None

        cvd_slope = (
            cvd - bars[i - cvd_win]["cvd"]
            if i >= cvd_win and bars[i - cvd_win]["day"] == d_str
            else delta
        )

        bars.append({
            "ts": int(ts), "day": d_str, "o": o, "h": h, "l": l, "c": c, "vol": vol,
            "delta": delta, "cvd": cvd, "vwap": vwap,
            "vwap_up": vwap + 1.8 * std_vwap if std_vwap > 0 else None,
            "vwap_dn": vwap - 1.8 * std_vwap if std_vwap > 0 else None,
            "tr": tr, "bi": bi, "si": si, "sb": sb, "ss": ss,
            "atr": tr_sum / len(tr_q),
            "vma": vol_sum / len(vol_q),
            "dabs": dabs_sum / len(dabs_q),
            "vpin": (dabs_sum / vol_sum) if vol_sum > 0 else 0.0,
            "cvd_slope": cvd_slope,
            "hi_sw": hi_sw,
            "lo_sw": lo_sw,
            "pvp": vp.get(f"{sym}|{prev_day}") if prev_day else None,
        })

        while hi_dq and hi_dq[-1][1] <= h:
            hi_dq.pop()
        hi_dq.append((i, h))
        while lo_dq and lo_dq[-1][1] >= l:
            lo_dq.pop()
        lo_dq.append((i, l))

    closes = [b["c"] for b in bars]
    ema_fast_p = max(8, 8 * bars_per_hr) if tf_min <= 60 else 8
    ema_slow_p = max(21, 21 * bars_per_hr) if tf_min <= 60 else 21
    ema_fast = _ema_series(closes, ema_fast_p)
    ema_slow = _ema_series(closes, ema_slow_p)
    for i, b in enumerate(bars):
        b["ema_fast"] = ema_fast[i]
        b["ema_slow"] = ema_slow[i]

    with _CACHE_LOCK:
        if len(_BARS_CACHE) >= _MAX_CACHE_ENTRIES:
            _BARS_CACHE.pop(next(iter(_BARS_CACHE)))
        _BARS_CACHE[cache_key] = bars
    return bars


def _verdict(n, gross, net, pf, sh, max_dd):
    if n < 10:
        return ("Low Sample (<10)", "muted")
    if net > 0 and pf >= 1.3 and sh >= 1.0 and max_dd <= 20:
        return ("Edge Confirmed", "green")
    if net > 0 and max_dd > 20:
        return ("High Pain / Deep DD", "amber")
    if net > 0:
        return ("Marginal Edge", "blue")
    if gross > 0 and net <= 0:
        return ("Killed by Fees/Fund", "amber")
    return ("No Edge", "red")


def _compute_metrics(trades, day_eq, eq_pts, start_cap, n_trials: int = 1, trial_sr_std=None, run_mc: bool = True):
    n = len(trades)
    wins = [t["net"] for t in trades if t["net"] > 0]
    losses = [t["net"] for t in trades if t["net"] <= 0]
    gross_pnl = sum(t["gross"] for t in trades)
    total_fees = sum(t["fee"] for t in trades)
    total_funding = sum(t.get("funding", 0.0) for t in trades)
    total_slip = sum(t.get("slip_usd", 0.0) for t in trades)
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
    rets = [(eqs[j] - eqs[j - 1]) / eqs[j - 1] for j in range(1, len(eqs)) if eqs[j - 1] > 0] if len(eqs) > 1 else []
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

    moms = return_moments(rets)
    sr_daily = moms["sr_per_period"]
    sh = sr_daily * math.sqrt(365.0)
    neg = [r for r in rets if r < 0]
    dsd = math.sqrt(sum(r * r for r in neg) / len(rets)) if neg and rets else 0.0
    so = (moms["mean"] / dsd) * math.sqrt(365.0) if dsd > 0 else 0.0
    cal = (cagr / max_dd) if max_dd > 0 else 0.0

    dsr_info = compute_deflated_sharpe_ratio(
        sr_per_period=sr_daily,
        t_obs=len(rets),
        skew=moms["skew"],
        pearson_kurt=moms["pearson_kurt"],
        n_trials=n_trials,
        trial_sr_std=trial_sr_std,
        annualization_factor=365.0,
    )

    mc_info = {"mc_dd_95": 0.0, "mc_dd_99": 0.0, "prob_loss_pct": 0.0}
    if run_mc and n >= 5 and "ret_pct" in trades[0]:
        mc_info = monte_carlo_stress_test([t["ret_pct"] for t in trades], n_sims=1000, fee_drag_extra_pct=0.02)

    longs = [t for t in trades if t["side"] == "LONG"]
    shorts = [t for t in trades if t["side"] == "SHORT"]
    v_lbl, v_col = _verdict(n, gross_pnl, net_pnl, pf, sh, max_dd * 100.0)

    return {
        "trades": n,
        "win_rate": round(wr, 2),
        "profit_factor": round(pf, 2),
        "gross_pnl": round(gross_pnl, 2),
        "total_fees": round(total_fees, 2),
        "total_funding": round(total_funding, 2),
        "stop_slippage_usd": round(total_slip, 2),
        "net_pnl": round(net_pnl, 2),
        "net_ret_pct": round(tot_ret * 100.0, 2),
        "cagr_pct": round(cagr * 100.0, 1),
        "max_dd_pct": round(max_dd * 100.0, 2),
        "max_dd_amt": round(max_dd_amt, 2),
        "avg_dd_pct": round(avg_dd * 100.0, 2),
        "longest_dd_days": round(max_dd_days, 1),
        "sharpe": round(sh, 2),
        "sr_daily": round(sr_daily, 5),
        "sortino": round(so, 2),
        "calmar": round(cal, 2),
        "dsr": dsr_info["dsr"],
        "dsr_pct": dsr_info["dsr_pct"],
        "dsr_label": dsr_info["label"],
        "mc_dd_95": mc_info["mc_dd_95"],
        "mc_dd_99": mc_info["mc_dd_99"],
        "prob_loss_pct": mc_info["prob_loss_pct"],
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


def simulate_strategy(
    bars,
    strat_key: str,
    cfg: dict,
    light: bool = False,
    funding_ts=None,
    funding_rates=None,
):
    """
    Fast causal bar-level simulator used ONLY inside Optimizer Stage 1/2 rapid screening.
    Final displayed numbers ALWAYS come from `orderflow.tick_engine.run_tick_backtest_sync`.
    Applies: realistic fees, half-spread entry/stop slippage, Bybit contract rounding,
    and historical Bybit V5 funding settlements when provided.
    """
    fn = STRATEGY_FUNCS[strat_key]
    sym = str(cfg.get("symbol") or "BTCUSDT").upper()
    start_cap = float(cfg["capital"])
    risk_pct = float(cfg["risk_pct"]) / 100.0
    max_lev = float(cfg["leverage"])
    fee_rt = float(cfg["fee_rt"])
    tf_min = int(cfg.get("tf_min") or 60)
    use_trail = bool(cfg.get("use_trail", True))
    cooldown_bars = int(cfg.get("cooldown") if cfg.get("cooldown") is not None else 4)
    half_spread = float(cfg.get("spread_bps") if cfg.get("spread_bps") is not None else get_default_spread_bps(sym)) / 10000.0
    tp_buf = 0.0

    spec = get_spec(sym) if get_spec is not None else None
    if spec is not None:
        tp_buf = spec.tick_size

    warmup = max(22, (240 // tf_min) + 1) if tf_min <= 60 else 22
    if len(bars) <= warmup + 2:
        return {
            "metrics": _compute_metrics([], {}, [], start_cap, run_mc=False),
            "equity_curve": [], "hourly_pnl": [0.0] * 24,
            "trade_rets": [], "trades": [], "day_eq": {},
        }

    eq = start_cap
    pos = None
    last_exit_i = -999
    trades, eq_pts, day_eq = [], [], {}
    hourly = [0.0] * 24
    base_px = bars[warmup]["o"]
    pk = start_cap
    sample_stride = max(1, (len(bars) - warmup) // 240)
    min_sl_pct = max(0.0035, fee_rt * 3.0)

    for i in range(warmup, len(bars) - 1):
        b = bars[i]
        if pos is not None:
            side, ent_ts, ent_px, sl, tp, init_dist, notional, exp_i, reason, be_done = pos
            hit_sl = (b["l"] <= sl) if side == 1 else (b["h"] >= sl)
            hit_tp = (b["h"] >= tp + tp_buf) if side == 1 else (b["l"] <= tp - tp_buf)
            exit_px, ex_why, slip_pct = None, None, 0.0
            if hit_sl:
                # Conservative gap-aware stop fill + half-spread adverse slippage
                raw_sl_px = min(b["o"], sl) if side == 1 else max(b["o"], sl)
                exit_px = raw_sl_px * (1.0 - side * half_spread)
                slip_pct = half_spread
                ex_why = "TRAIL/BE" if be_done else "SL"
            elif hit_tp:
                exit_px, ex_why = tp, "TP"
            elif i >= exp_i:
                exit_px = b["c"] * (1.0 - side * half_spread)
                slip_pct = half_spread
                ex_why = "TIME"

            if exit_px is not None:
                gross = side * (exit_px - ent_px) / ent_px * notional
                fee = notional * fee_rt
                fund_usd = 0.0
                if funding_ts and funding_rates:
                    fund_usd, _ = calc_position_funding_pnl(
                        funding_ts, funding_rates, side, notional, ent_ts * 1000, b["ts"] * 1000
                    )
                net = gross - fee + fund_usd
                prev_eq = eq
                eq = max(1.0, eq + net)
                ret_pct = 100.0 * net / max(prev_eq, 1.0)
                if light:
                    trades.append({
                        "side": "LONG" if side == 1 else "SHORT",
                        "hold_min": (b["ts"] - ent_ts) / 60.0,
                        "gross": gross, "fee": fee, "funding": fund_usd,
                        "slip_usd": slip_pct * notional, "net": net, "ret_pct": ret_pct,
                    })
                else:
                    hr = datetime.fromtimestamp(ent_ts + IST_OFFSET, tz=timezone.utc).hour
                    hourly[hr] += net
                    trades.append({
                        "id": len(trades) + 1, "entry_ts": ent_ts, "exit_ts": b["ts"],
                        "entry_ist": _ist_str(ent_ts), "exit_ist": _ist_str(b["ts"]),
                        "side": "LONG" if side == 1 else "SHORT",
                        "entry_px": round(ent_px, 4 if ent_px < 50 else 2),
                        "exit_px": round(exit_px, 4 if ent_px < 50 else 2),
                        "sl": round(sl, 4 if ent_px < 50 else 2),
                        "tp": round(tp, 4 if ent_px < 50 else 2),
                        "exit_reason": ex_why,
                        "hold_min": round((b["ts"] - ent_ts) / 60.0, 1),
                        "gross": round(gross, 2), "fee": round(fee, 2),
                        "funding": round(fund_usd, 2), "slip_usd": round(slip_pct * notional, 2),
                        "net": round(net, 2), "ret_pct": round(ret_pct, 3), "reason": reason,
                    })
                pos = None
                last_exit_i = i
            elif use_trail:
                fav = (b["h"] - ent_px) if side == 1 else (ent_px - b["l"])
                new_sl, new_be = sl, be_done
                if fav >= 1.2 * init_dist:
                    be_px = ent_px * (1.0 + side * max(fee_rt * 1.15, 0.0005))
                    if (side == 1 and be_px > new_sl) or (side == -1 and be_px < new_sl):
                        new_sl, new_be = be_px, True
                if fav >= 1.8 * init_dist and b["atr"] > 0:
                    tr_px = (b["c"] - 1.4 * b["atr"]) if side == 1 else (b["c"] + 1.4 * b["atr"])
                    if (side == 1 and tr_px > new_sl) or (side == -1 and tr_px < new_sl):
                        new_sl, new_be = tr_px, True
                pos = (side, ent_ts, ent_px, new_sl, tp, init_dist, notional, exp_i, reason, new_be)

        if pos is None and (i - last_exit_i) >= cooldown_bars:
            sig = fn(bars, i, cfg)
            if sig is not None:
                side, sl_m, tp_m, hold, custom_sl, reason = sig
                # Apply adverse entry half-spread penalty (realistic Market fill)
                ent = bars[i + 1]["o"] * (1.0 + side * half_spread)
                if custom_sl is not None and ((side == 1 and custom_sl < ent) or (side == -1 and custom_sl > ent)):
                    raw_dist = abs(ent - custom_sl)
                    max_struct_dist = max(b["atr"] * max(sl_m * 1.35, 1.5), ent * min_sl_pct)
                    dist = max(min(raw_dist, max_struct_dist), ent * min_sl_pct)
                else:
                    dist = max(b["atr"] * sl_m, ent * min_sl_pct)
                dist = min(dist, ent * 0.025)
                tp_dist = min(max(b["atr"] * tp_m, dist * 1.25), dist * 3.0)
                if fee_rt > 0 and (tp_dist / ent) < (fee_rt * 5.0):
                    pass
                else:
                    sl = ent - side * dist
                    tp = ent + side * tp_dist
                    eff_risk_pct = (dist / ent) + fee_rt
                    raw_notional = min((eq * risk_pct) / eff_risk_pct, eq * max_lev)
                    if spec is not None and round_to_step is not None:
                        qty = round_to_step(raw_notional / ent, spec.qty_step, mode="down")
                        if qty < spec.min_order_qty:
                            continue
                        notional = qty * ent
                    else:
                        notional = raw_notional
                    pos = (side, bars[i + 1]["ts"], ent, sl, tp, dist, notional, i + hold, reason, False)

        if eq > pk:
            pk = eq
        if (i - warmup) % sample_stride == 0 or i == len(bars) - 2:
            if light:
                eq_pts.append({"ts": b["ts"], "eq": eq})
            else:
                bh = start_cap * (b["c"] / base_px)
                dd_pct = -100.0 * (pk - eq) / pk if pk > 0 else 0.0
                eq_pts.append({"ts": b["ts"], "t": _ist_str(b["ts"])[5:], "eq": round(eq, 2), "bh": round(bh, 2), "dd": round(dd_pct, 2)})
        day_eq[b["day"]] = eq

    m = _compute_metrics(trades, day_eq, eq_pts, start_cap, run_mc=(not light))
    return {
        "metrics": m,
        "equity_curve": [] if light else eq_pts,
        "hourly_pnl": [] if light else [round(x, 2) for x in hourly],
        "trade_rets": [] if light else [t["ret_pct"] for t in trades],
        "trades": [] if light else trades,
        "day_eq": day_eq,
    }


def combine_portfolio_day_eq(day_eq_list, start_cap: float):
    if not day_eq_list:
        return None
    all_days = sorted({d for de in day_eq_list for d in de.keys()})
    if len(all_days) < 2:
        return None
    k = len(day_eq_list)
    prev_vals = [start_cap] * k
    eq = pk = start_cap
    max_dd = 0.0
    rets = []
    for d in all_days:
        day_r = 0.0
        for idx, de in enumerate(day_eq_list):
            v = de.get(d, prev_vals[idx])
            if prev_vals[idx] > 0:
                day_r += (v - prev_vals[idx]) / prev_vals[idx]
            prev_vals[idx] = v
        port_r = day_r / k
        rets.append(port_r)
        eq = max(1.0, eq * (1.0 + port_r))
        if eq > pk:
            pk = eq
        dd = (pk - eq) / pk if pk > 0 else 0.0
        if dd > max_dd:
            max_dd = dd

    yrs = max(len(rets) / 365.0, 1.0 / 365.0)
    cagr = max(-0.999, min(99.99, ((eq / start_cap) ** (1.0 / yrs) - 1.0) if eq > 0 else -0.999))
    moms = return_moments(rets)
    sh = moms["sr_per_period"] * math.sqrt(365.0)
    cal = (cagr / max_dd) if max_dd > 0 else 0.0
    return {
        "strategy_count": k,
        "net_pnl": round(eq - start_cap, 2),
        "net_ret_pct": round(((eq / start_cap) - 1.0) * 100.0, 2),
        "cagr_pct": round(cagr * 100.0, 1),
        "max_dd_pct": round(max_dd * 100.0, 2),
        "sharpe": round(sh, 2),
        "calmar": round(cal, 2),
    }


def run_all_backtests(symbol: str, days: int, cfg: dict):
    """Legacy wrapper — kept for compatibility; UI routes through unified tick engine."""
    from orderflow.tick_engine import run_tick_backtest_sync
    return run_tick_backtest_sync({**cfg, "symbol": symbol, "days": days, "strategy": "ALL"})


def get_trade_window(symbol: str, entry_ts: int, exit_ts: int, tf_min: int = 60, source: str = "tick"):
    tf_min = tf_min if tf_min in VALID_TFS else 60
    bars = load_bars(symbol, days=730, tf_min=tf_min, source="tick")
    pad = max(3600, tf_min * 60 * 35)
    lo_ts, hi_ts = entry_ts - pad, exit_ts + pad // 2
    win = [b for b in bars if lo_ts <= b["ts"] <= hi_ts][:240]
    pvp = next((b["pvp"] for b in win if b["ts"] >= entry_ts and b["pvp"]), None)
    return {
        "pvp": pvp,
        "candles": [
            {
                "time": b["ts"] + IST_OFFSET,
                "open": b["o"], "high": b["h"], "low": b["l"], "close": b["c"],
                "vwap": round(b["vwap"], 4 if b["c"] < 50 else 2),
                "delta": round(b["delta"], 3),
            }
            for b in win
        ],
    }


def trades_to_csv(trades: list) -> str:
    buf = io.StringIO()
    cols = [
        "id", "entry_ist", "exit_ist", "side", "qty", "entry_px", "exit_px",
        "sl", "tp", "exit_reason", "hold_min", "gross", "fee", "funding",
        "slip_usd", "net", "ret_pct", "reason",
    ]
    w = csv.DictWriter(buf, fieldnames=cols)
    w.writeheader()
    for t in trades:
        w.writerow({k: t.get(k, "") for k in cols})
    return buf.getvalue()
