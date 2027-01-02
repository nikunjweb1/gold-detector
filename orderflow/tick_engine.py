"""
Gold Detector — Unified True Millisecond Tick-by-Tick Backtest Engine (v11)

Single Source of Truth for BOTH:
  1. Normal Backtester (`/api/orderflow/run`)
  2. Autonomous Discovery Engine Stage-4 Finalist Verification (`optimizer.py`)

Design guarantees:
  - Uses ONE shared signal kernel (`orderflow.strategies.STRATEGY_FUNCS`) identical to
    live forward-testing in `bybit_paper/algo/strategy_registry.py`.
    (Removes the old divergent `intrabar` detector that dropped 300% footprint checks!)
  - Replays real Bybit millisecond sweep ticks (`ticks_merged/{SYM}.parquet`) chronologically:
      * Configurable reaction latency (`latency_ms`, default 250 ms after signal candle close)
      * Adversarial Market entry half-spread / impact penalty (`spread_bps` per coin tier)
      * Bybit contract rounding (`qty_step`, `tick_size`, `min_order_qty`)
      * Conservative trade-through Take-Profit (`tp_through_ticks`, default 1 tick past TP)
      * Exact millisecond SL vs. TP ordering, +1.2R Breakeven, +1.8R continuous 1.4x ATR Trail
      * Actual adverse stop-market fill price & slippage deducted directly from trade PnL
      * Real historical Bybit V5 funding settlements across every `(open_ts_ms, close_ts_ms]`
  - Strictly clamps bar context end-date to `tick_dates[-1]` and reports data gaps honestly.
  - Zero silent fallback to non-Bybit Binance klines!
"""

import glob
import os
import shutil
import subprocess
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import numpy as np

from orderflow.backtest_engine import (
    IST_OFFSET,
    VALID_TFS,
    _compute_metrics,
    get_default_spread_bps,
    load_bars,
)
from orderflow.data_builder import BIN_MAP, MERGED_TICKS_DIR, TICKS_DIR
from orderflow.funding_history import calc_position_funding_pnl, load_funding_history
from orderflow.strategies import STRATEGY_FUNCS, STRATEGY_META
from orderflow.tick_compactor import (
    MIN_FREE_DISK_GB,
    load_merged_meta,
    merge_symbol_ticks,
    pull_and_merge_symbol,
    save_merged_meta,
)

try:
    from bybit_paper.risk_math import get_spec, round_to_step
except Exception:
    get_spec = None
    round_to_step = None

_SYNC_LOCK = threading.Lock()
_RUN_LOCK = threading.Lock()
_CANCEL_EVENT = threading.Event()

TICK_SYNC_STATE: Dict[str, Any] = {
    "running": False, "symbol": "", "remote": "gdrive5tb",
    "done_files": 0, "total_files": 0, "msg": "Idle", "error": "",
}

TICK_RUN_STATE: Dict[str, Any] = {
    "running": False, "done_days": 0, "total_days": 0,
    "ticks_processed": 0, "msg": "Idle", "error": "", "result": None,
}


def _ist_ms_str(ts_ms: int) -> str:
    sec = ts_ms // 1000
    ms = ts_ms % 1000
    base = datetime.fromtimestamp(sec + IST_OFFSET, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    return f"{base}.{ms:03d}"


def _ist_short_str(ts_sec: int) -> str:
    return datetime.fromtimestamp(ts_sec + IST_OFFSET, tz=timezone.utc).strftime("%m-%d %H:%M")


def _disk_free_gb(path: str) -> float:
    os.makedirs(path, exist_ok=True)
    return round(shutil.disk_usage(path).free / (1024 ** 3), 2)


def _utc_day_bounds_ms(d_str: str) -> Tuple[int, int]:
    dt = datetime.fromisoformat(d_str).replace(tzinfo=timezone.utc)
    start_ms = int(dt.timestamp() * 1000)
    return start_ms, start_ms + 86_400_000


def get_local_ticks_status() -> Dict[str, Any]:
    os.makedirs(TICKS_DIR, exist_ok=True)
    os.makedirs(MERGED_TICKS_DIR, exist_ok=True)
    meta = load_merged_meta()
    per_sym = {}
    total_gb = 0.0
    merged_count = 0

    for sym in BIN_MAP:
        merged_fp = os.path.join(MERGED_TICKS_DIR, f"{sym}.parquet")
        m = meta.get(sym)
        if os.path.exists(merged_fp):
            sz_gb = round(os.path.getsize(merged_fp) / (1024 ** 3), 3)
            total_gb += sz_gb
            merged_count += 1
            per_sym[sym] = {
                "merged": True,
                "sweep_collapsed": bool((m or {}).get("sweep_collapsed")),
                "days": int((m or {}).get("days") or 365),
                "rows": int((m or {}).get("rows") or 0),
                "size_gb": sz_gb,
                "start": (m or {}).get("start"),
                "end": (m or {}).get("end"),
            }
        else:
            sdir = os.path.join(TICKS_DIR, sym)
            files = sorted(glob.glob(os.path.join(sdir, f"{sym}_*_ticks.parquet"))) if os.path.isdir(sdir) else []
            sz_gb = round(sum(os.path.getsize(f) for f in files) / (1024 ** 3), 3)
            total_gb += sz_gb
            dates = [os.path.basename(f).replace(f"{sym}_", "").replace("_ticks.parquet", "") for f in files]
            per_sym[sym] = {
                "merged": False, "days": len(files), "rows": 0, "size_gb": sz_gb,
                "start": dates[0] if dates else None, "end": dates[-1] if dates else None,
            }
    return {
        "free_disk_gb": _disk_free_gb(MERGED_TICKS_DIR),
        "total_ticks_gb": round(total_gb, 3),
        "merged_coins": merged_count,
        "symbols": per_sym,
        "sync": dict(TICK_SYNC_STATE),
    }


def start_local_tick_sync(symbol: str, remote: str = "gdrive5tb", vault_root: str = "orderflow_tick_vault") -> bool:
    sym = symbol.upper()
    if sym != "ALL" and sym not in BIN_MAP:
        raise ValueError(f"Unsupported symbol: {sym}")
    free_gb = _disk_free_gb(MERGED_TICKS_DIR)
    if free_gb < MIN_FREE_DISK_GB:
        raise RuntimeError(f"Low SSD space ({free_gb:.2f} GB free). Keep >= {MIN_FREE_DISK_GB:.1f} GB free.")
    if not _SYNC_LOCK.acquire(blocking=False):
        return False

    targets = list(BIN_MAP.keys()) if sym == "ALL" else [sym]
    TICK_SYNC_STATE.update({
        "running": True, "symbol": sym, "remote": remote,
        "done_files": 0, "total_files": len(targets),
        "msg": f"Pulling lossless ticks for {sym} from {remote}:...", "error": "",
    })

    def _worker():
        try:
            for idx, coin in enumerate(targets, 1):
                pull_and_merge_symbol(
                    coin, remote=remote, vault_root=vault_root, cleanup_daily=True,
                    progress_cb=lambda m_txt, c=coin, i=idx: TICK_SYNC_STATE.__setitem__(
                        "msg", f"[{i}/{len(targets)} {c}] {m_txt}"
                    ),
                )
                TICK_SYNC_STATE["done_files"] = idx
            TICK_SYNC_STATE["msg"] = f"Pulled & verified {len(targets)} lossless coin archive(s) on VM SSD!"
        except Exception as exc:
            TICK_SYNC_STATE["error"] = str(exc)
            TICK_SYNC_STATE["msg"] = f"Sync error: {exc}"
        finally:
            TICK_SYNC_STATE["running"] = False
            _SYNC_LOCK.release()

    threading.Thread(target=_worker, daemon=True).start()
    return True


def clear_local_ticks(symbol: str) -> Dict[str, Any]:
    sym = symbol.upper()
    if sym not in BIN_MAP:
        raise ValueError(f"Unsupported symbol: {sym}")
    if TICK_SYNC_STATE["running"] and TICK_SYNC_STATE["symbol"] in (sym, "ALL"):
        raise RuntimeError(f"Cannot clear {sym} while sync is running.")

    removed = 0
    merged_fp = os.path.join(MERGED_TICKS_DIR, f"{sym}.parquet")
    if os.path.exists(merged_fp):
        try:
            os.remove(merged_fp)
            removed += 1
        except OSError:
            pass
    meta = load_merged_meta()
    if sym in meta:
        meta.pop(sym, None)
        save_merged_meta(meta)

    sdir = os.path.join(TICKS_DIR, sym)
    if os.path.isdir(sdir):
        for f in glob.glob(os.path.join(sdir, f"{sym}_*_ticks.parquet")):
            try:
                os.remove(f)
                removed += 1
            except OSError:
                pass
    return {"removed_files": removed, **get_local_ticks_status()}


# ---------------------------------------------------------------------------
# Vectorized Exact Millisecond Exit Scanner (Zero Lookahead, Trade-Through TP)
# ---------------------------------------------------------------------------

def _scan_full(
    pos: Dict[str, Any],
    ts_ms: np.ndarray,
    prices: np.ndarray,
    start_idx: int,
    use_trail: bool,
    fee_rt: float,
    exit_half_spread: float = 0.0,
    tp_through_buf: float = 0.0,
) -> Tuple[Optional[Tuple[int, float, str, float]], Dict[str, Any]]:
    """
    Replays every raw millisecond tick chronologically starting at `start_idx`.
    - TP requires price to trade through by `tp_through_buf` (eliminates optimistic touch-fill).
    - Stop/Trail fills at the actual triggering tick price penalized by `exit_half_spread`.
    - Trailing stop (`+1.8R`) uses strictly causal `prev_peak` (no same-tick lookahead).
    """
    n = len(prices)
    if start_idx >= n:
        return None, pos

    side: int = pos["side"]
    ent_px: float = pos["ent_px"]
    sl: float = pos["sl"]
    tp: float = pos["tp"]
    tp_trig: float = (tp + tp_through_buf) if side == 1 else (tp - tp_through_buf)
    init_dist: float = pos["init_dist"]
    exp_ts_ms: int = pos["exp_ts_ms"]
    atr: float = pos["atr"]
    be_done: bool = pos["be_done"]
    tr_active: bool = pos["tr_active"]
    peak_px: float = pos["peak_px"]

    exp_idx = int(np.searchsorted(ts_ms, exp_ts_ms, side="left"))
    end_idx = min(n, exp_idx + 1) if exp_idx < n else n
    if start_idx >= end_idx:
        if ts_ms[start_idx] >= exp_ts_ms:
            fill_px = float(prices[start_idx]) * (1.0 - side * exit_half_spread)
            return (start_idx, fill_px, "TIME", exit_half_spread), pos
        return None, pos

    cur = start_idx
    be_trig = ent_px + side * (1.2 * init_dist)
    tr_trig = ent_px + side * (1.8 * init_dist)
    be_px = ent_px * (1.0 + side * max(fee_rt * 1.15, 0.0005))

    def _first_true(mask: np.ndarray) -> int:
        if mask.size == 0 or not mask.any():
            return -1
        return int(np.argmax(mask))

    # Stage A: Before Breakeven triggers (or static SL/TP when use_trail=False)
    if (not use_trail) or (not be_done):
        P = prices[cur:end_idx]
        if side == 1:
            i_sl = _first_true(P <= sl)
            i_tp = _first_true(P >= tp_trig)
            i_be = _first_true(P >= be_trig) if use_trail else -1
        else:
            i_sl = _first_true(P >= sl)
            i_tp = _first_true(P <= tp_trig)
            i_be = _first_true(P <= be_trig) if use_trail else -1

        events = []
        if i_sl >= 0:
            events.append((i_sl, 0, "SL"))
        if i_tp >= 0:
            events.append((i_tp, 1, "TP"))
        if i_be >= 0:
            events.append((i_be, 2, "BE"))
        events.sort(key=lambda x: (x[0], x[1]))

        if not events:
            if exp_idx < n:
                fill_px = float(prices[exp_idx]) * (1.0 - side * exit_half_spread)
                return (exp_idx, fill_px, "TIME", exit_half_spread), pos
            return None, pos

        ev_rel, _, ev_kind = events[0]
        ev_abs = cur + ev_rel
        if ev_kind == "SL":
            fill_px = float(prices[ev_abs]) * (1.0 - side * exit_half_spread)
            slip_pct = max(0.0, (sl - fill_px) / ent_px) if side == 1 else max(0.0, (fill_px - sl) / ent_px)
            return (ev_abs, fill_px, "SL", slip_pct), pos
        if ev_kind == "TP":
            return (ev_abs, float(tp), "TP", 0.0), pos

        be_done = True
        if (side == 1 and be_px > sl) or (side == -1 and be_px < sl):
            sl = be_px
        peak_px = float(prices[ev_abs])
        pos = {**pos, "sl": sl, "be_done": True, "peak_px": peak_px}
        cur = ev_abs + 1
        if cur >= end_idx:
            if exp_idx < n and ev_abs >= exp_idx:
                fill_px = float(prices[exp_idx]) * (1.0 - side * exit_half_spread)
                return (exp_idx, fill_px, "TIME", exit_half_spread), pos
            return None, pos

    # Stage B: After Breakeven, before Trailing Stop (+1.8R) activates
    if use_trail and be_done and (not tr_active):
        P = prices[cur:end_idx]
        if side == 1:
            i_sl = _first_true(P <= sl)
            i_tp = _first_true(P >= tp_trig)
            i_tr = _first_true(P >= tr_trig) if atr > 0 else -1
        else:
            i_sl = _first_true(P >= sl)
            i_tp = _first_true(P <= tp_trig)
            i_tr = _first_true(P <= tr_trig) if atr > 0 else -1

        events = []
        if i_sl >= 0:
            events.append((i_sl, 0, "BE_EXIT"))
        if i_tp >= 0:
            events.append((i_tp, 1, "TP"))
        if i_tr >= 0:
            events.append((i_tr, 2, "TR_ON"))
        events.sort(key=lambda x: (x[0], x[1]))

        if not events:
            if exp_idx < n:
                fill_px = float(prices[exp_idx]) * (1.0 - side * exit_half_spread)
                return (exp_idx, fill_px, "TIME", exit_half_spread), pos
            return None, pos

        ev_rel, _, ev_kind = events[0]
        ev_abs = cur + ev_rel
        if ev_kind == "BE_EXIT":
            fill_px = float(prices[ev_abs]) * (1.0 - side * exit_half_spread)
            slip_pct = max(0.0, (sl - fill_px) / ent_px) if side == 1 else max(0.0, (fill_px - sl) / ent_px)
            return (ev_abs, fill_px, "TRAIL/BE", slip_pct), pos
        if ev_kind == "TP":
            return (ev_abs, float(tp), "TP", 0.0), pos

        tr_active = True
        peak_px = max(peak_px, float(prices[ev_abs])) if side == 1 else min(peak_px, float(prices[ev_abs]))
        cand_sl = (peak_px - 1.4 * atr) if side == 1 else (peak_px + 1.4 * atr)
        if (side == 1 and cand_sl > sl) or (side == -1 and cand_sl < sl):
            sl = cand_sl
        pos = {**pos, "sl": sl, "tr_active": True, "peak_px": peak_px}
        cur = ev_abs + 1
        if cur >= end_idx:
            if exp_idx < n and ev_abs >= exp_idx:
                fill_px = float(prices[exp_idx]) * (1.0 - side * exit_half_spread)
                return (exp_idx, fill_px, "TIME", exit_half_spread), pos
            return None, pos

    # Stage C: Active Continuous Millisecond ATR Trailing Stop (strictly causal prev_peak)
    if use_trail and tr_active and cur < end_idx:
        P = prices[cur:end_idx]
        if side == 1:
            prev_peak = np.array([peak_px], dtype=np.float64) if len(P) == 1 else np.maximum.accumulate(np.concatenate(([peak_px], P[:-1])))
            trail_sl_arr = np.maximum(sl, prev_peak - 1.4 * atr)
            i_sl = _first_true(P <= trail_sl_arr)
            i_tp = _first_true(P >= tp_trig)
        else:
            prev_peak = np.array([peak_px], dtype=np.float64) if len(P) == 1 else np.minimum.accumulate(np.concatenate(([peak_px], P[:-1])))
            trail_sl_arr = np.minimum(sl, prev_peak + 1.4 * atr)
            i_sl = _first_true(P >= trail_sl_arr)
            i_tp = _first_true(P <= tp_trig)

        events = []
        if i_sl >= 0:
            events.append((i_sl, 0, "TRAIL"))
        if i_tp >= 0:
            events.append((i_tp, 1, "TP"))
        events.sort(key=lambda x: (x[0], x[1]))

        if not events:
            new_peak = max(peak_px, float(P.max())) if side == 1 else min(peak_px, float(P.min()))
            cand_sl = (new_peak - 1.4 * atr) if side == 1 else (new_peak + 1.4 * atr)
            new_sl = max(sl, cand_sl) if side == 1 else min(sl, cand_sl)
            pos = {**pos, "sl": new_sl, "peak_px": new_peak}
            if exp_idx < n:
                fill_px = float(prices[exp_idx]) * (1.0 - side * exit_half_spread)
                return (exp_idx, fill_px, "TIME", exit_half_spread), pos
            return None, pos

        ev_rel, _, ev_kind = events[0]
        ev_abs = cur + ev_rel
        if ev_kind == "TRAIL":
            trig_sl = float(trail_sl_arr[ev_rel])
            fill_px = float(prices[ev_abs]) * (1.0 - side * exit_half_spread)
            slip_pct = max(0.0, (trig_sl - fill_px) / ent_px) if side == 1 else max(0.0, (fill_px - trig_sl) / ent_px)
            return (ev_abs, fill_px, "TRAIL/BE", slip_pct), pos
        return (ev_abs, float(tp), "TP", 0.0), pos

    if exp_idx < n:
        fill_px = float(prices[exp_idx]) * (1.0 - side * exit_half_spread)
        return (exp_idx, fill_px, "TIME", exit_half_spread), pos
    return None, pos


_SCAN_CHUNK = 20_000


def _scan_ticks_for_exit(pos, ts_ms, prices, start_idx, use_trail, fee_rt,
                         exit_half_spread=0.0, tp_through_buf=0.0):
    n, lo, size = len(prices), start_idx, _SCAN_CHUNK
    while lo < n:
        hi = min(n, lo + size)
        ex, pos = _scan_full(pos, ts_ms[:hi], prices[:hi], lo, use_trail, fee_rt,
                             exit_half_spread=exit_half_spread, tp_through_buf=tp_through_buf)
        if ex is not None:
            return ex, pos
        lo, size = hi, size * 2
    return None, pos


def _read_day_ticks_from_con(con: Any, merged_fp: Optional[str], daily_fp: Optional[str], d_str: str) -> Tuple[np.ndarray, np.ndarray]:
    """Column-pruned fast read of ONLY (ts_ms, price) for exact chronological replay."""
    if daily_fp is not None:
        q = f"SELECT ts_ms, price FROM read_parquet('{daily_fp}')"
    else:
        s_ms, e_ms = _utc_day_bounds_ms(d_str)
        q = f"SELECT ts_ms, price FROM read_parquet('{merged_fp}') WHERE ts_ms >= {s_ms} AND ts_ms < {e_ms}"
    cols = con.execute(q).fetchnumpy()
    ts_ms = np.asarray(cols["ts_ms"], dtype=np.int64)
    prices = np.asarray(cols["price"], dtype=np.float64)
    if len(ts_ms) > 1 and np.any(ts_ms[1:] < ts_ms[:-1]):
        order = np.argsort(ts_ms, kind="mergesort")
        ts_ms = ts_ms[order]
        prices = prices[order]
    return ts_ms, prices


def get_available_tick_dates(sym: str, days: int = 365) -> Tuple[str, str, List[str]]:
    """Returns (first_day_iso, last_day_iso, sorted_date_list) from local SSD tick vault without scanning tick rows."""
    import duckdb
    sym = sym.upper()
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='200MB'; SET threads=1;")
    try:
        _, _, tick_dates, _ = _resolve_tick_source(sym, days, con)
        return tick_dates[0], tick_dates[-1], tick_dates
    finally:
        con.close()


def _filter_dates_window(
    tick_dates: List[str],
    days: int,
    start_day: Optional[str] = None,
    end_day: Optional[str] = None,
) -> List[str]:
    if not tick_dates:
        return []
    out = list(tick_dates)
    if end_day:
        out = [d for d in out if d <= end_day]
    if start_day:
        out = [d for d in out if d >= start_day]
    elif days and len(out) > days:
        out = out[-days:]
    return out


def _resolve_tick_source(
    sym: str,
    days: int,
    con: Any,
    start_day: Optional[str] = None,
    end_day: Optional[str] = None,
) -> Tuple[Optional[str], Dict[str, str], List[str], int]:
    merged_fp = os.path.join(MERGED_TICKS_DIR, f"{sym}.parquet")
    if os.path.exists(merged_fp):
        meta = load_merged_meta().get(sym)
        if meta and meta.get("start") and meta.get("end"):
            d_start = datetime.fromisoformat(meta["start"]).date()
            d_end = datetime.fromisoformat(meta["end"]).date()
            total_rows = int(meta.get("rows") or 0)
        else:
            row_cnt, min_ts, max_ts = con.execute(
                f"SELECT COUNT(*), MIN(ts_ms), MAX(ts_ms) FROM read_parquet('{merged_fp}')"
            ).fetchone()
            if not row_cnt or min_ts is None or max_ts is None:
                raise RuntimeError(f"Merged tick file for {sym} is empty.")
            d_start = datetime.fromtimestamp(int(min_ts) / 1000.0, tz=timezone.utc).date()
            d_end = datetime.fromtimestamp(int(max_ts) / 1000.0, tz=timezone.utc).date()
            total_rows = int(row_cnt)

        daily_map: Dict[str, str] = {}
        sdir = os.path.join(TICKS_DIR, sym)
        if os.path.isdir(sdir):
            end_iso = d_end.isoformat()
            for f in sorted(glob.glob(os.path.join(sdir, f"{sym}_*_ticks.parquet"))):
                d_tag = os.path.basename(f).replace(f"{sym}_", "").replace("_ticks.parquet", "")
                if d_tag > end_iso:
                    daily_map[d_tag] = f
                    d_end = max(d_end, datetime.fromisoformat(d_tag).date())

        all_dates = [(d_start + timedelta(days=k)).isoformat() for k in range((d_end - d_start).days + 1)]
        tick_dates = _filter_dates_window(all_dates, days, start_day=start_day, end_day=end_day)
        if not tick_dates:
            raise RuntimeError(f"No tick dates available for {sym} in requested window ({start_day}..{end_day}).")
        return merged_fp, daily_map, tick_dates, total_rows

    sdir = os.path.join(TICKS_DIR, sym)
    all_daily = sorted(glob.glob(os.path.join(sdir, f"{sym}_*_ticks.parquet"))) if os.path.isdir(sdir) else []
    if not all_daily:
        raise RuntimeError(
            f"No Bybit raw ticks on VM SSD for {sym}. Click 'Pull & Merge' or check 'Auto-Fetch & Delete VM Copy'."
        )
    daily_map = {}
    all_dates = []
    for f in all_daily:
        d = os.path.basename(f).replace(f"{sym}_", "").replace("_ticks.parquet", "")
        daily_map[d] = f
        all_dates.append(d)
    tick_dates = _filter_dates_window(all_dates, days, start_day=start_day, end_day=end_day)
    if not tick_dates:
        raise RuntimeError(f"No daily tick files available for {sym} in requested window ({start_day}..{end_day}).")
    return None, daily_map, tick_dates, 0


def run_tick_backtest_sync(
    payload: Dict[str, Any],
    bars_override: Optional[List[Dict[str, Any]]] = None,
    n_trials_override: int = 1,
    trial_sr_std_override: Optional[float] = None,
    progress_cb=None,
    start_day: Optional[str] = None,
    end_day: Optional[str] = None,
    cancel_event: Optional[threading.Event] = None,
) -> Dict[str, Any]:
    """
    Executes the SINGLE Unified True Millisecond Tick-by-Tick Backtest.
    Used identically by Normal Backtester and Optimizer Stage-4 Finalist Verification.
    """
    import duckdb

    t0 = time.time()
    _CANCEL_EVENT.clear()

    sym = str(payload.get("symbol") or "BTCUSDT").upper()
    if sym not in BIN_MAP:
        raise ValueError(f"Unsupported symbol: {sym}")

    days = max(1, min(365, int(payload.get("days") or 365)))
    tf_min = int(payload.get("tf_min") or 60)
    tf_min = tf_min if tf_min in VALID_TFS else 60
    tf_sec = tf_min * 60
    strat_scope = str(payload.get("strategy") or "ALL")

    fee_rt = float(payload.get("fee_rt") if payload.get("fee_rt") is not None else 0.0011)
    latency_ms = max(0, min(5000, int(payload.get("latency_ms") if payload.get("latency_ms") is not None else 250)))
    spread_bps = max(0.0, min(50.0, float(payload.get("spread_bps") if payload.get("spread_bps") is not None else get_default_spread_bps(sym))))
    half_spread = spread_bps / 10000.0
    tp_through_ticks = max(0, min(10, int(payload.get("tp_through_ticks") if payload.get("tp_through_ticks") is not None else 1)))
    use_funding = bool(payload.get("use_funding", True))
    use_contract_rounding = bool(payload.get("use_contract_rounding", True))

    spec = get_spec(sym) if get_spec is not None else None
    tp_through_buf = (spec.tick_size * tp_through_ticks) if spec is not None else 0.0

    cfg = {
        "symbol": sym,
        "source": "tick",
        "tf_min": tf_min,
        "capital": float(payload.get("capital") or 100000),
        "risk_pct": float(payload.get("risk_pct") or 1.0),
        "leverage": float(payload.get("leverage") or 2.0),
        "fee_rt": fee_rt,
        "sl_mult": float(payload.get("sl_mult") or 1.0),
        "tp_mult": float(payload.get("tp_mult") or 1.8),
        "vol_mult": float(payload.get("vol_mult") or 1.6),
        "cooldown": int(payload.get("cooldown") if payload.get("cooldown") is not None else 4),
        "hold_bars": int(payload.get("hold_bars") or 0) or None,
        "use_trail": bool(payload.get("use_trail", True)),
        "direction": str(payload.get("direction") or "BOTH").upper(),
        "sig_thresh": float(payload["sig_thresh"]) if payload.get("sig_thresh") not in (None, "") else None,
        "spread_bps": spread_bps,
        "latency_ms": latency_ms,
        "tp_through_ticks": tp_through_ticks,
    }

    auto_fetch_cleanup = bool(payload.get("auto_fetch_cleanup", False))
    remote_name = str(payload.get("remote") or "gdrive5tb")
    fetched_ephemerally = False

    merged_check = os.path.join(MERGED_TICKS_DIR, f"{sym}.parquet")
    daily_check = glob.glob(os.path.join(TICKS_DIR, sym, f"{sym}_*_ticks.parquet"))
    if auto_fetch_cleanup and (not os.path.exists(merged_check)) and (not daily_check):
        if progress_cb:
            progress_cb(f"Zero-SSD Mode: pulling {sym} lossless archive from {remote_name}:...")
        pull_and_merge_symbol(sym, remote=remote_name, cleanup_daily=True)
        fetched_ephemerally = True

    funding_ts, funding_rates, fund_meta = ([], [], {"synced": False, "count": 0})
    if use_funding:
        funding_ts, funding_rates, fund_meta = load_funding_history(sym)

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='300MB'; SET threads=2;")
    try:
        merged_fp, daily_map, tick_dates, _ = _resolve_tick_source(sym, days, con, start_day=start_day, end_day=end_day)
        date_set = set(tick_dates)
        first_day, last_day = tick_dates[0], tick_dates[-1]

        bars = bars_override if bars_override is not None else load_bars(sym, days=max((datetime.now(timezone.utc).date() - datetime.fromisoformat(first_day).date()).days + 10, 45), tf_min=tf_min, source="tick")
        # Strictly clamp bar context end-date to last tick date (fixes mismatch bug!)
        bars = [b for b in bars if b["day"] <= last_day]
        warmup = max(22, (240 // tf_min) + 1) if tf_min <= 60 else 22
        if len(bars) <= warmup + 5:
            raise RuntimeError(
                f"Insufficient local Bybit 1m footprint cache (`bars_compact/{sym}.parquet`). Click 'Sync Footprints & Funding' first."
            )

        selected_metas = (
            STRATEGY_META if strat_scope == "ALL"
            else [m for m in STRATEGY_META if m["key"] == strat_scope]
        ) or STRATEGY_META

        first_idx = next((idx for idx, b in enumerate(bars) if b["day"] >= first_day), warmup)
        start_bar_i = max(warmup, first_idx)

        bars_by_day: Dict[str, List[int]] = {}
        for idx in range(start_bar_i, len(bars)):
            if bars[idx]["day"] in date_set:
                bars_by_day.setdefault(bars[idx]["day"], []).append(idx)

        # Single Source of Truth signal generation — exact `orderflow.strategies.STRATEGY_FUNCS`
        sigs_by_day: Dict[str, Dict[str, List[Tuple[int, int, float, float, int, Optional[float], str, float]]]] = {}
        for meta in selected_metas:
            skey = meta["key"]
            fn = STRATEGY_FUNCS[skey]
            day_map: Dict[str, List] = {}
            for idx in range(start_bar_i, len(bars) - 1):
                b = bars[idx]
                next_b = bars[idx + 1]
                if next_b["day"] not in date_set:
                    continue
                sig = fn(bars, idx, cfg)
                if sig is not None:
                    side, sl_m, tp_m, hold, custom_sl, reason = sig
                    # Entry triggers strictly AFTER candle close + reaction latency
                    trig_ms = (int(next_b["ts"]) * 1000) + latency_ms
                    day_map.setdefault(next_b["day"], []).append((
                        trig_ms, side, sl_m, tp_m, hold, custom_sl, reason, float(b["atr"]),
                    ))
            sigs_by_day[skey] = day_map

        start_cap = cfg["capital"]
        risk_pct = cfg["risk_pct"] / 100.0
        max_lev = cfg["leverage"]
        use_trail = cfg["use_trail"]
        cooldown_ms = int(cfg["cooldown"]) * tf_sec * 1000
        min_sl_pct = max(0.0035, fee_rt * 3.0)

        st_state: Dict[str, Dict[str, Any]] = {}
        for meta in selected_metas:
            st_state[meta["key"]] = {
                "eq": start_cap, "pk": start_cap, "pos": None, "last_exit_ms": -1,
                "trades": [], "eq_pts": [], "day_eq": {}, "hourly": [0.0] * 24,
                "slippage_usd": 0.0, "funding_usd": 0.0, "funding_cnt": 0,
                "exit_counts": {"TP": 0, "SL": 0, "TRAIL/BE": 0, "TIME": 0},
            }

        TICK_RUN_STATE["total_days"] = len(tick_dates)
        TICK_RUN_STATE["done_days"] = 0
        TICK_RUN_STATE["ticks_processed"] = 0
        base_px = last_known_px = None
        first_ts_sec = last_ts_sec = None
        total_ticks = 0
        skipped_days = 0
        empty_days = 0

        def _open_position(st, ent_ts_ms, raw_tick_px, side, sl_m, tp_m, hold, custom_sl, reason, atr):
            # Adversarial entry half-spread penalty (Market fill crosses spread)
            ent_px = raw_tick_px * (1.0 + side * half_spread)
            if custom_sl is not None and ((side == 1 and custom_sl < ent_px) or (side == -1 and custom_sl > ent_px)):
                raw_dist = abs(ent_px - custom_sl)
                max_struct_dist = max(atr * max(sl_m * 1.35, 1.5), ent_px * min_sl_pct)
                dist = max(min(raw_dist, max_struct_dist), ent_px * min_sl_pct)
            else:
                dist = max(atr * sl_m, ent_px * min_sl_pct)
            dist = min(dist, ent_px * 0.025)
            tp_dist = min(max(atr * tp_m, dist * 1.25), dist * 3.0)
            if fee_rt > 0 and (tp_dist / ent_px) < (fee_rt * 5.0):
                return False
            sl = ent_px - side * dist
            tp = ent_px + side * tp_dist
            if spec is not None and round_to_step is not None:
                sl = round_to_step(sl, spec.tick_size, mode="nearest")
                tp = round_to_step(tp, spec.tick_size, mode="nearest")
            eff_risk_pct = (dist / ent_px) + fee_rt
            raw_notional = min((st["eq"] * risk_pct) / max(eff_risk_pct, 1e-6), st["eq"] * max_lev)
            if use_contract_rounding and spec is not None and round_to_step is not None:
                qty = round_to_step(raw_notional / ent_px, spec.qty_step, mode="down")
                if qty < spec.min_order_qty:
                    return False
                notional = qty * ent_px
            else:
                qty = raw_notional / ent_px
                notional = raw_notional
            exp_ts_ms = ent_ts_ms + hold * tf_sec * 1000
            st["pos"] = {
                "side": side, "ent_ts_ms": ent_ts_ms, "ent_px": ent_px, "raw_ent_px": raw_tick_px,
                "qty": qty, "sl": sl, "tp": tp, "init_dist": dist, "notional": notional,
                "exp_ts_ms": exp_ts_ms, "reason": reason, "atr": atr,
                "be_done": False, "tr_active": False, "peak_px": raw_tick_px,
                "entry_slip_usd": abs(ent_px - raw_tick_px) * qty,
            }
            return True

        def _close_position(st, exit_ts_ms, exit_px, ex_why, slip_pct):
            pos = st["pos"]
            side, ent_px, notional = pos["side"], pos["ent_px"], pos["notional"]
            gross = side * (exit_px - ent_px) / ent_px * notional
            fee = notional * fee_rt
            fund_usd = 0.0
            f_cnt = 0
            if use_funding and funding_ts:
                fund_usd, f_cnt = calc_position_funding_pnl(
                    funding_ts, funding_rates, side, notional, pos["ent_ts_ms"], exit_ts_ms
                )
            net = gross - fee + fund_usd
            slip_usd = (slip_pct * notional) + pos.get("entry_slip_usd", 0.0)
            prev_eq = st["eq"]
            st["eq"] = max(1.0, st["eq"] + net)
            st["slippage_usd"] += slip_usd
            st["funding_usd"] += fund_usd
            st["funding_cnt"] += f_cnt
            st["exit_counts"][ex_why] = st["exit_counts"].get(ex_why, 0) + 1
            ent_sec = pos["ent_ts_ms"] // 1000
            ex_sec = exit_ts_ms // 1000
            hr = datetime.fromtimestamp(ent_sec + IST_OFFSET, tz=timezone.utc).hour
            st["hourly"][hr] += net
            p_dec = 4 if ent_px < 50 else 2
            st["trades"].append({
                "id": len(st["trades"]) + 1,
                "entry_ts": ent_sec, "exit_ts": ex_sec,
                "entry_ist": _ist_ms_str(pos["ent_ts_ms"]),
                "exit_ist": _ist_ms_str(exit_ts_ms),
                "side": "LONG" if side == 1 else "SHORT",
                "qty": round(pos["qty"], 6),
                "entry_px": round(ent_px, p_dec),
                "exit_px": round(exit_px, p_dec),
                "sl": round(pos["sl"], p_dec),
                "tp": round(pos["tp"], p_dec),
                "exit_reason": ex_why,
                "hold_min": round((exit_ts_ms - pos["ent_ts_ms"]) / 60000.0, 2),
                "gross": round(gross, 2), "fee": round(fee, 2),
                "funding": round(fund_usd, 2), "slip_usd": round(slip_usd, 2),
                "net": round(net, 2),
                "ret_pct": round(100.0 * net / max(prev_eq, 1.0), 3),
                "reason": pos["reason"],
            })
            st["pos"] = None
            st["last_exit_ms"] = exit_ts_ms

        for day_i, d_str in enumerate(tick_dates, 1):
            if _CANCEL_EVENT.is_set() or (cancel_event is not None and cancel_event.is_set()):
                raise RuntimeError("Backtest cancelled by user.")

            any_active = any(
                (st_state[m["key"]]["pos"] is not None) or bool(sigs_by_day[m["key"]].get(d_str))
                for m in selected_metas
            )
            day_bars = bars_by_day.get(d_str, ())
            if not any_active:
                skipped_days += 1
                if day_bars:
                    if base_px is None:
                        base_px = float(bars[day_bars[0]]["o"])
                        first_ts_sec = int(bars[day_bars[0]]["ts"])
                    day_close_px = float(bars[day_bars[-1]]["c"])
                    day_last_sec = int(bars[day_bars[-1]]["ts"]) + tf_sec - 1
                    last_known_px, last_ts_sec = day_close_px, day_last_sec
                elif last_known_px is not None:
                    day_close_px = last_known_px
                    day_last_sec = int(_utc_day_bounds_ms(d_str)[1] // 1000) - 1
                    last_ts_sec = day_last_sec
                else:
                    empty_days += 1
                    continue

                bh = start_cap * (day_close_px / base_px) if base_px else start_cap
                for meta in selected_metas:
                    st = st_state[meta["key"]]
                    mtm_eq = st["eq"]
                    if mtm_eq > st["pk"]:
                        st["pk"] = mtm_eq
                    dd_pct = -100.0 * (st["pk"] - mtm_eq) / st["pk"] if st["pk"] > 0 else 0.0
                    st["day_eq"][d_str] = mtm_eq
                    st["eq_pts"].append({"ts": day_last_sec, "t": _ist_short_str(day_last_sec), "eq": round(mtm_eq, 2), "bh": round(bh, 2), "dd": round(dd_pct, 2)})
            else:
                ts_ms, prices = _read_day_ticks_from_con(con, merged_fp, daily_map.get(d_str), d_str)
                n_ticks = len(ts_ms)
                if n_ticks == 0:
                    empty_days += 1
                    continue

                total_ticks += n_ticks
                if base_px is None:
                    base_px = float(prices[0])
                    first_ts_sec = int(ts_ms[0] // 1000)
                last_ts_sec = int(ts_ms[-1] // 1000)
                day_close_px = float(prices[-1])
                last_known_px = day_close_px

                for meta in selected_metas:
                    skey = meta["key"]
                    st = st_state[skey]
                    cur_idx = 0

                    if st["pos"] is not None:
                        ex, updated_pos = _scan_ticks_for_exit(
                            st["pos"], ts_ms, prices, 0, use_trail, fee_rt,
                            exit_half_spread=half_spread, tp_through_buf=tp_through_buf,
                        )
                        st["pos"] = updated_pos
                        if ex is not None:
                            ex_idx, ex_px, ex_why, slip_pct = ex
                            _close_position(st, int(ts_ms[ex_idx]), ex_px, ex_why, slip_pct)
                            cur_idx = ex_idx + 1
                        else:
                            cur_idx = n_ticks

                    if cur_idx < n_ticks:
                        for sig_row in sigs_by_day[skey].get(d_str, ()):
                            trig_ms, side, sl_m, tp_m, hold, custom_sl, reason, atr = sig_row
                            if st["pos"] is not None:
                                continue
                            if st["last_exit_ms"] >= 0 and (trig_ms - st["last_exit_ms"]) < cooldown_ms:
                                continue
                            ent_idx = int(np.searchsorted(ts_ms, trig_ms, side="left"))
                            if ent_idx < cur_idx or ent_idx >= n_ticks:
                                continue
                            opened = _open_position(
                                st, int(ts_ms[ent_idx]), float(prices[ent_idx]),
                                side, sl_m, tp_m, hold, custom_sl, reason, atr,
                            )
                            if not opened:
                                continue
                            ex, updated_pos = _scan_ticks_for_exit(
                                st["pos"], ts_ms, prices, ent_idx + 1, use_trail, fee_rt,
                                exit_half_spread=half_spread, tp_through_buf=tp_through_buf,
                            )
                            st["pos"] = updated_pos
                            if ex is not None:
                                ex_idx, ex_px, ex_why, slip_pct = ex
                                _close_position(st, int(ts_ms[ex_idx]), ex_px, ex_why, slip_pct)
                                cur_idx = ex_idx + 1
                            else:
                                cur_idx = n_ticks
                                break

                    mtm_eq = st["eq"]
                    if st["pos"] is not None:
                        p = st["pos"]
                        unrl = p["side"] * (day_close_px - p["ent_px"]) / p["ent_px"] * p["notional"]
                        mtm_eq = max(1.0, st["eq"] + unrl)
                    if mtm_eq > st["pk"]:
                        st["pk"] = mtm_eq
                    dd_pct = -100.0 * (st["pk"] - mtm_eq) / st["pk"] if st["pk"] > 0 else 0.0
                    bh = start_cap * (day_close_px / base_px)
                    st["day_eq"][d_str] = mtm_eq
                    st["eq_pts"].append({"ts": last_ts_sec, "t": _ist_short_str(last_ts_sec), "eq": round(mtm_eq, 2), "bh": round(bh, 2), "dd": round(dd_pct, 2)})

            if progress_cb is None:
                TICK_RUN_STATE["done_days"] = day_i
                TICK_RUN_STATE["ticks_processed"] = total_ticks
                if day_i == 1 or day_i % 5 == 0 or day_i == len(tick_dates):
                    el = time.time() - t0
                    TICK_RUN_STATE["msg"] = (
                        f"Tick-Exact Replay {sym} {tf_min}m • Day {day_i}/{len(tick_dates)} ({d_str}) • "
                        f"{total_ticks/1e6:.1f}M ticks • {el:.1f}s"
                    )
                    time.sleep(0.001)
    finally:
        con.close()
        if fetched_ephemerally:
            try:
                clear_local_ticks(sym)
            except Exception:
                pass

    for st in st_state.values():
        if st["pos"] is not None and last_known_px is not None:
            px = last_known_px * (1.0 - st["pos"]["side"] * half_spread)
            _close_position(st, int(last_ts_sec) * 1000, px, "TIME", half_spread)

    results = {}
    for meta in selected_metas:
        skey = meta["key"]
        st = st_state[skey]
        m = _compute_metrics(
            st["trades"], st["day_eq"], st["eq_pts"], start_cap,
            n_trials=n_trials_override, trial_sr_std=trial_sr_std_override, run_mc=True,
        )
        m["exit_counts"] = st["exit_counts"]
        m["funding_events_cnt"] = st["funding_cnt"]
        results[skey] = {
            **meta,
            "metrics": m,
            "equity_curve": st["eq_pts"],
            "hourly_pnl": [round(x, 2) for x in st["hourly"]],
            "trade_rets": [t["ret_pct"] for t in st["trades"]],
            "trades": st["trades"],
            "day_eq": st["day_eq"],
        }

    elapsed = round(time.time() - t0, 2)
    tf_lbl = f"{tf_min//60}H" if tf_min >= 60 else f"{tf_min}m"
    run_sig = (
        f"{sym} • {tf_lbl} • {len(tick_dates)}d • Fee {fee_rt*100:.3f}% • "
        f"Lat {latency_ms}ms • Spr {spread_bps}bps • TP+{tp_through_ticks}t • "
        f"{'Trail ON' if use_trail else 'Trail OFF'} • Fund {'ON' if (use_funding and fund_meta.get('synced')) else 'NO CACHE'}"
    )
    return {
        "ok": True,
        "engine": "unified_tick",
        "symbol": sym,
        "tf_min": tf_min,
        "source": "tick",
        "days": len(tick_dates),
        "days_skipped_idle": skipped_days,
        "empty_days": empty_days,
        "ticks_processed": total_ticks,
        "bar_count": total_ticks,
        "elapsed_sec": elapsed,
        "start_ist": _ist_ms_str((first_ts_sec or 0) * 1000)[:16],
        "end_ist": _ist_ms_str((last_ts_sec or 0) * 1000)[:16],
        "run_signature": run_sig,
        "friction": {
            "fee_rt_pct": round(fee_rt * 100.0, 4),
            "latency_ms": latency_ms,
            "spread_bps": spread_bps,
            "tp_through_ticks": tp_through_ticks,
            "funding_applied": bool(use_funding and fund_meta.get("synced")),
            "funding_records": fund_meta.get("count", 0),
            "contract_rounding": use_contract_rounding,
        },
        "limitations": [
            "Uses Bybit Last-Trade ticks (historical Mark-Price ticks & L2 order-book depth are not in public daily CSVs).",
            "Does not simulate your own order market impact or hidden iceberg queue positions.",
            "Funding uses settled historical Bybit rates applied to entry notional (slight variance vs. live Mark Price).",
            "Reported slippage is an informational breakdown already baked inside Gross PnL (do not subtract twice from Net PnL).",
        ],
        "strategies": results,
    }


def start_unified_backtest(payload: Dict[str, Any]) -> bool:
    if not _RUN_LOCK.acquire(blocking=False):
        return False
    _CANCEL_EVENT.clear()
    TICK_RUN_STATE.update({
        "running": True, "done_days": 0, "total_days": int(payload.get("days") or 365),
        "ticks_processed": 0, "msg": "Starting unified true tick-by-tick backtest...", "error": "",
    })

    def _worker():
        try:
            res = run_tick_backtest_sync(payload)
            # Strip heavy day_eq before storing for UI JSON
            for sv in res["strategies"].values():
                sv.pop("day_eq", None)
            TICK_RUN_STATE["result"] = res
            TICK_RUN_STATE["msg"] = (
                f"Done (Tick-Exact): {res['ticks_processed']/1e6:.1f}M ticks across "
                f"{res['days']}d in {res['elapsed_sec']}s"
            )
        except Exception as exc:
            TICK_RUN_STATE["error"] = str(exc)
            TICK_RUN_STATE["msg"] = f"{exc}"
        finally:
            TICK_RUN_STATE["running"] = False
            _RUN_LOCK.release()

    threading.Thread(target=_worker, daemon=True).start()
    return True


def cancel_unified_backtest() -> bool:
    if TICK_RUN_STATE["running"]:
        _CANCEL_EVENT.set()
        TICK_RUN_STATE["msg"] = "Stopping backtest..."
        return True
    return False


def get_unified_backtest_status() -> Dict[str, Any]:
    return {
        "running": TICK_RUN_STATE["running"],
        "done_days": TICK_RUN_STATE["done_days"],
        "total_days": TICK_RUN_STATE["total_days"],
        "ticks_processed": TICK_RUN_STATE["ticks_processed"],
        "msg": TICK_RUN_STATE["msg"],
        "error": TICK_RUN_STATE["error"],
        "has_result": TICK_RUN_STATE["result"] is not None,
        "result": TICK_RUN_STATE["result"],
    }


# Backwards-compat aliases
start_tick_backtest = start_unified_backtest
cancel_tick_backtest = cancel_unified_backtest
get_tick_backtest_status = get_unified_backtest_status
