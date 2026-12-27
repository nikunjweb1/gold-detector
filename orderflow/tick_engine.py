"""
Gold Detector — Fast Raw Millisecond Tick-by-Tick Backtest Engine (v7)

Speed upgrades over v6 (100% identical millisecond execution fidelity):
  1. Reads ONE merged Parquet file per coin (`orderflow/cache/ticks_merged/{SYM}.parquet`,
     ROW_GROUP_SIZE=122880, chronologically sorted) via a SINGLE DuckDB connection.
     Falls back automatically to daily files (`ticks/{SYM}/*.parquet`) if unmerged.
  2. Row-group min/max pruning (`WHERE ts_ms >= day_start AND ts_ms < day_end`) skips >99%
     of the file per day with zero sorting overhead.
  3. Column projection pruning in Hybrid mode: reads ONLY `(ts_ms, price)` — cutting Parquet
     decompression work in half (skips `size` and `side`).
  4. Idle-Day Fast Skip in Hybrid mode: skips reading raw ticks on days where no selected
     strategy has an open position or scheduled entry signal, using bar close for daily MTM.
  5. Web UI `1. Pull Raw Ticks to SSD` automatically pulls AND compacts to 1 file/coin
     (supports single coin or `ALL` 10 coins).
"""

import glob
import os
import shutil
import subprocess
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import duckdb
import numpy as np

from orderflow.backtest_engine import (
    IST_OFFSET,
    VALID_TFS,
    _compute_metrics,
    load_bars,
    simulate_strategy,
)
from orderflow.data_builder import BIN_MAP, MERGED_TICKS_DIR, TICKS_DIR
from orderflow.strategies import STRATEGY_FUNCS, STRATEGY_META
from orderflow.tick_compactor import (
    MIN_FREE_DISK_GB,
    load_merged_meta,
    merge_symbol_ticks,
    pull_and_merge_symbol,
    save_merged_meta,
)

_SYNC_LOCK = threading.Lock()
_RUN_LOCK = threading.Lock()
_CANCEL_EVENT = threading.Event()

TICK_SYNC_STATE: Dict[str, Any] = {
    "running": False,
    "symbol": "",
    "remote": "gdrive5tb",
    "done_files": 0,
    "total_files": 0,
    "msg": "Idle",
    "error": "",
}

TICK_RUN_STATE: Dict[str, Any] = {
    "running": False,
    "done_days": 0,
    "total_days": 0,
    "ticks_processed": 0,
    "msg": "Idle",
    "error": "",
    "result": None,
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
    du = shutil.disk_usage(path)
    return round(du.free / (1024 ** 3), 2)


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
            sz_bytes = sum(os.path.getsize(f) for f in files)
            sz_gb = round(sz_bytes / (1024 ** 3), 3)
            total_gb += sz_gb
            dates = [
                os.path.basename(f).replace(f"{sym}_", "").replace("_ticks.parquet", "")
                for f in files
            ]
            per_sym[sym] = {
                "merged": False,
                "days": len(files),
                "rows": 0,
                "size_gb": sz_gb,
                "start": dates[0] if dates else None,
                "end": dates[-1] if dates else None,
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
        raise RuntimeError(
            f"Low SSD space ({free_gb:.2f} GB free). Keep at least {MIN_FREE_DISK_GB:.1f} GB free before syncing raw ticks."
        )
    if not _SYNC_LOCK.acquire(blocking=False):
        return False

    targets = list(BIN_MAP.keys()) if sym == "ALL" else [sym]
    TICK_SYNC_STATE.update({
        "running": True,
        "symbol": sym,
        "remote": remote,
        "done_files": 0,
        "total_files": len(targets) * 365 if sym == "ALL" else 365,
        "msg": f"Pulling & compacting raw ticks for {sym} to VM SSD...",
        "error": "",
    })

    def _worker():
        try:
            if sym == "ALL":
                TICK_SYNC_STATE["total_files"] = len(targets)
                for idx, coin in enumerate(targets, 1):
                    def _cb(m_txt: str, c=coin, i=idx):
                        TICK_SYNC_STATE["msg"] = f"[{i}/{len(targets)} {c}] {m_txt}"
                    pull_and_merge_symbol(coin, remote=remote, vault_root=vault_root, cleanup_daily=True, progress_cb=_cb)
                    TICK_SYNC_STATE["done_files"] = idx
                TICK_SYNC_STATE["msg"] = f"All {len(targets)} coins pulled & merged into 1 fast file/coin on VM SSD!"
            else:
                # Fast v8 path: pull 1 lossless archive file (+ any monthly/staging deltas) directly!
                from orderflow.tick_compactor import _pull_v8_cloud_layout
                v8_res = _pull_v8_cloud_layout(
                    sym, remote=remote, vault_root=vault_root,
                    progress_cb=lambda m_txt: TICK_SYNC_STATE.__setitem__("msg", m_txt),
                )
                if v8_res is not None:
                    TICK_SYNC_STATE["done_files"] = TICK_SYNC_STATE["total_files"]
                    TICK_SYNC_STATE["msg"] = (
                        f"Ready (v8 Lossless 1-File): {sym} • {v8_res['days']}d • "
                        f"{v8_res['rows']:,} sweep ticks ({v8_res['size_gb']:.2f} GB)"
                    )
                    return

                # Legacy fallback: live progress bar during 365-file rclone copy + merge
                dst_dir = os.path.join(TICKS_DIR, sym)
                os.makedirs(dst_dir, exist_ok=True)
                src_remote = f"{remote}:{vault_root}/{sym}"
                ls_proc = subprocess.run(
                    ["rclone", "lsf", "--files-only", src_remote],
                    capture_output=True, text=True, timeout=60, check=False,
                )
                if ls_proc.returncode == 0:
                    rem_files = [ln.strip() for ln in ls_proc.stdout.splitlines() if ln.strip().endswith("_ticks.parquet")]
                    if rem_files:
                        TICK_SYNC_STATE["total_files"] = len(rem_files)

                cmd = [
                    "rclone", "copy", src_remote, dst_dir,
                    "--include", f"{sym}_*_ticks.parquet",
                    "--transfers", "8",
                    "--checkers", "16",
                    "--retries", "3",
                    "--contimeout", "30s",
                    "--timeout", "180s",
                ]
                proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                while proc.poll() is None:
                    done = len(glob.glob(os.path.join(dst_dir, f"{sym}_*_ticks.parquet")))
                    TICK_SYNC_STATE["done_files"] = done
                    TICK_SYNC_STATE["msg"] = (
                        f"Pulling {sym} raw ticks: {done}/{TICK_SYNC_STATE['total_files']} days "
                        f"({_disk_free_gb(MERGED_TICKS_DIR):.1f} GB free)"
                    )
                    if _disk_free_gb(MERGED_TICKS_DIR) < MIN_FREE_DISK_GB - 1.0:
                        proc.terminate()
                        raise RuntimeError("Stopped tick sync early to protect VM free disk space.")
                    time.sleep(1.5)

                _, err = proc.communicate(timeout=30)
                if proc.returncode != 0:
                    raise RuntimeError((err or f"rclone exit {proc.returncode}").strip()[:240])

                TICK_SYNC_STATE["msg"] = f"Compacting {sym} into 1 fast merged Parquet file..."
                info = merge_symbol_ticks(
                    sym, cleanup_daily=True,
                    progress_cb=lambda m_txt: TICK_SYNC_STATE.__setitem__("msg", m_txt),
                )
                TICK_SYNC_STATE["done_files"] = TICK_SYNC_STATE["total_files"]
                TICK_SYNC_STATE["msg"] = (
                    f"Ready (1 Merged File): {sym} • {info['days']}d • {info['rows']:,} ticks ({info['size_gb']:.2f} GB)"
                )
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
# Vectorized Exact Millisecond Exit Scanner (Zero-Lookahead, Multi-Day Safe)
# ---------------------------------------------------------------------------

def _scan_ticks_for_exit(
    pos: Dict[str, Any],
    ts_ms: np.ndarray,
    prices: np.ndarray,
    start_idx: int,
    use_trail: bool,
    fee_rt: float,
) -> Tuple[Optional[Tuple[int, float, str, float]], Dict[str, Any]]:
    """
    Replays every single raw tick chronologically starting at start_idx.
    Returns:
      - (exit_idx, exit_px, exit_reason, slippage_pct) if exited inside this day
      - (None, updated_pos) if still open at end of day (preserving exact BE/Trail/peak state)
    """
    n = len(prices)
    if start_idx >= n:
        return None, pos

    side: int = pos["side"]
    ent_px: float = pos["ent_px"]
    sl: float = pos["sl"]
    tp: float = pos["tp"]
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
            return (start_idx, float(prices[start_idx]), "TIME", 0.0), pos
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
            i_tp = _first_true(P >= tp)
            i_be = _first_true(P >= be_trig) if use_trail else -1
        else:
            i_sl = _first_true(P >= sl)
            i_tp = _first_true(P <= tp)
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
                return (exp_idx, float(prices[exp_idx]), "TIME", 0.0), pos
            return None, pos

        ev_rel, _, ev_kind = events[0]
        ev_abs = cur + ev_rel
        if ev_kind == "SL":
            fill_px = float(prices[ev_abs])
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
                return (exp_idx, float(prices[exp_idx]), "TIME", 0.0), pos
            return None, pos

    # Stage B: After Breakeven, before Trailing Stop (+1.8R) activates
    if use_trail and be_done and (not tr_active):
        P = prices[cur:end_idx]
        if side == 1:
            i_sl = _first_true(P <= sl)
            i_tp = _first_true(P >= tp)
            i_tr = _first_true(P >= tr_trig) if atr > 0 else -1
        else:
            i_sl = _first_true(P >= sl)
            i_tp = _first_true(P <= tp)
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
                return (exp_idx, float(prices[exp_idx]), "TIME", 0.0), pos
            return None, pos

        ev_rel, _, ev_kind = events[0]
        ev_abs = cur + ev_rel
        if ev_kind == "BE_EXIT":
            fill_px = float(prices[ev_abs])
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
                return (exp_idx, float(prices[exp_idx]), "TIME", 0.0), pos
            return None, pos

    # Stage C: Active Continuous Millisecond Trailing Stop (strictly causal prev_peak!)
    if use_trail and tr_active and cur < end_idx:
        P = prices[cur:end_idx]
        if side == 1:
            if len(P) == 1:
                prev_peak = np.array([peak_px], dtype=np.float64)
            else:
                prev_peak = np.maximum.accumulate(np.concatenate(([peak_px], P[:-1])))
            trail_sl_arr = np.maximum(sl, prev_peak - 1.4 * atr)
            i_sl = _first_true(P <= trail_sl_arr)
            i_tp = _first_true(P >= tp)
        else:
            if len(P) == 1:
                prev_peak = np.array([peak_px], dtype=np.float64)
            else:
                prev_peak = np.minimum.accumulate(np.concatenate(([peak_px], P[:-1])))
            trail_sl_arr = np.minimum(sl, prev_peak + 1.4 * atr)
            i_sl = _first_true(P >= trail_sl_arr)
            i_tp = _first_true(P <= tp)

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
                return (exp_idx, float(prices[exp_idx]), "TIME", 0.0), pos
            return None, pos

        ev_rel, _, ev_kind = events[0]
        ev_abs = cur + ev_rel
        if ev_kind == "TRAIL":
            trig_sl = float(trail_sl_arr[ev_rel])
            fill_px = float(prices[ev_abs])
            slip_pct = max(0.0, (trig_sl - fill_px) / ent_px) if side == 1 else max(0.0, (fill_px - trig_sl) / ent_px)
            return (ev_abs, fill_px, "TRAIL/BE", slip_pct), pos
        return (ev_abs, float(tp), "TP", 0.0), pos

    if exp_idx < n:
        return (exp_idx, float(prices[exp_idx]), "TIME", 0.0), pos
    return None, pos


# ---------------------------------------------------------------------------
# Intrabar Developing-Candle Micro-Slice Builder (Vectorized 1-Second Buckets)
# ---------------------------------------------------------------------------

def _build_intrabar_snapshots(
    ts_ms: np.ndarray,
    prices: np.ndarray,
    sizes: np.ndarray,
    sides: np.ndarray,
    tf_sec: int,
) -> Dict[str, np.ndarray]:
    n = len(ts_ms)
    if n == 0:
        return {}
    ts_sec = ts_ms // 1000
    change = np.empty(n, dtype=np.bool_)
    change[0] = True
    change[1:] = ts_sec[1:] != ts_sec[:-1]
    starts = np.flatnonzero(change)
    ends = np.empty_like(starts)
    ends[:-1] = starts[1:] - 1
    ends[-1] = n - 1

    s_sec = ts_sec[starts]
    s_bar_ts = (s_sec // tf_sec) * tf_sec

    s_o = prices[starts]
    s_c = prices[ends]
    s_h = np.maximum.reduceat(prices, starts)
    s_l = np.minimum.reduceat(prices, starts)
    s_vol = np.add.reduceat(sizes, starts)
    buy_sz = np.where(sides > 0, sizes, 0.0)
    s_bvol = np.add.reduceat(buy_sz, starts)
    s_svol = s_vol - s_bvol
    s_delta = s_bvol - s_svol
    s_pv = np.add.reduceat(prices * sizes, starts)

    m = len(s_sec)
    b_change = np.empty(m, dtype=np.bool_)
    b_change[0] = True
    b_change[1:] = s_bar_ts[1:] != s_bar_ts[:-1]
    b_starts = np.flatnonzero(b_change)
    b_ids = np.cumsum(b_change) - 1

    dev_o = s_o[b_starts][b_ids]
    dev_c = s_c

    def _seg_cumsum(arr: np.ndarray) -> np.ndarray:
        cs = np.cumsum(arr)
        offsets = np.zeros(len(b_starts), dtype=arr.dtype)
        if len(b_starts) > 1:
            offsets[1:] = cs[b_starts[1:] - 1]
        return cs - offsets[b_ids]

    dev_vol = _seg_cumsum(s_vol)
    dev_bvol = _seg_cumsum(s_bvol)
    dev_svol = _seg_cumsum(s_svol)
    dev_delta = _seg_cumsum(s_delta)

    dev_h = np.empty(m, dtype=np.float64)
    dev_l = np.empty(m, dtype=np.float64)
    b_ends = np.append(b_starts[1:], m)
    for bs, be in zip(b_starts, b_ends):
        dev_h[bs:be] = np.maximum.accumulate(s_h[bs:be])
        dev_l[bs:be] = np.minimum.accumulate(s_l[bs:be])

    day_pv = np.cumsum(s_pv)
    day_vol = np.cumsum(s_vol)
    day_vwap = np.where(day_vol > 0, day_pv / day_vol, dev_c)
    day_cvd = np.cumsum(s_delta)

    return {
        "sec": s_sec,
        "bar_ts": s_bar_ts,
        "end_tick_idx": ends,
        "o": dev_o,
        "h": dev_h,
        "l": dev_l,
        "c": dev_c,
        "vol": dev_vol,
        "bvol": dev_bvol,
        "svol": dev_svol,
        "delta": dev_delta,
        "vwap": day_vwap,
        "cvd": day_cvd,
    }


def _find_intrabar_trigger_for_bar(
    strat_key: str,
    snap: Dict[str, np.ndarray],
    s_lo: int,
    s_hi: int,
    prev_bar: Dict[str, Any],
    cfg: Dict[str, Any],
) -> Optional[Tuple[int, int, float, float, int, Optional[float], str]]:
    if s_lo >= s_hi:
        return None
    vma = prev_bar["vma"]
    atr = prev_bar["atr"]
    dabs = prev_bar["dabs"]
    if vma <= 0 or atr <= 0:
        return None

    o = snap["o"][s_lo:s_hi]
    h = snap["h"][s_lo:s_hi]
    l = snap["l"][s_lo:s_hi]
    c = snap["c"][s_lo:s_hi]
    vol = snap["vol"][s_lo:s_hi]
    bvol = snap["bvol"][s_lo:s_hi]
    svol = snap["svol"][s_lo:s_hi]
    delta = snap["delta"][s_lo:s_hi]
    vwap = snap["vwap"][s_lo:s_hi]
    cvd = snap["cvd"][s_lo:s_hi]
    end_idx = snap["end_tick_idx"][s_lo:s_hi]

    direction = str(cfg.get("direction") or "BOTH").upper()
    allow_long = direction in ("BOTH", "LONG")
    allow_short = direction in ("BOTH", "SHORT")
    vol_mult = float(cfg["vol_mult"])
    sl_mult = float(cfg["sl_mult"])
    tp_mult = float(cfg["tp_mult"])

    vol_ok = vol >= (vol_mult * vma)
    dr = np.where(vol > 0, np.abs(delta) / vol, 0.0)
    rng = np.maximum(h - l, 1e-9)
    up_wick = (h - np.maximum(o, c)) / rng
    dn_wick = (np.minimum(o, c) - l) / rng

    long_mask = np.zeros(len(c), dtype=np.bool_)
    short_mask = np.zeros(len(c), dtype=np.bool_)
    sl_m_val = 1.6 * sl_mult
    tp_m_val = 3.2 * tp_mult
    hold_val = int(cfg.get("hold_bars") or 32)
    use_wick_sl = False

    if strat_key == "raw_ignition":
        min_dr = float(cfg.get("sig_thresh") or 0.14)
        sl_m_val, tp_m_val, hold_val = 1.5 * sl_mult, 2.8 * tp_mult, int(cfg.get("hold_bars") or 24)
        if allow_long:
            long_mask = vol_ok & (bvol >= 2.2 * np.maximum(svol, 1e-9)) & (delta > 0) & (c > o) & (dr >= min_dr)
        if allow_short:
            short_mask = vol_ok & (svol >= 2.2 * np.maximum(bvol, 1e-9)) & (delta < 0) & (c < o) & (dr >= min_dr)

    elif strat_key == "raw_rdelta":
        if dabs <= 0:
            return None
        d_mult = float(cfg.get("sig_thresh") or 2.0)
        sl_m_val, tp_m_val, hold_val = 1.5 * sl_mult, 2.8 * tp_mult, int(cfg.get("hold_bars") or 24)
        if allow_short:
            short_mask = vol_ok & (delta > d_mult * dabs) & (c < o)
        if allow_long:
            long_mask = vol_ok & (delta < -d_mult * dabs) & (c > o)

    elif strat_key == "mtf_ignition":
        vp = prev_bar.get("pvp")
        ef, es = prev_bar.get("ema_fast"), prev_bar.get("ema_slow")
        if not vp or ef is None or es is None:
            return None
        min_dr = float(cfg.get("sig_thresh") or 0.14)
        sl_m_val, tp_m_val, hold_val = 1.8 * sl_mult, 3.8 * tp_mult, int(cfg.get("hold_bars") or 36)
        vwap_ok = np.abs(c - vwap) <= (3.5 * atr)
        cvd_ref = prev_bar["cvd"] if prev_bar["day"] == datetime.fromtimestamp(int(snap["sec"][s_lo]), tz=timezone.utc).date().isoformat() else 0.0
        if allow_long and ef >= es:
            long_mask = vol_ok & vwap_ok & (c > ef) & (c > vp["vah"]) & (c > vwap) & (cvd > cvd_ref) & (bvol >= 1.9 * np.maximum(svol, 1e-9)) & (delta > 0) & (c > o) & (dr >= min_dr)
        if allow_short and ef <= es:
            short_mask = vol_ok & vwap_ok & (c < ef) & (c < vp["val"]) & (c < vwap) & (cvd < cvd_ref) & (svol >= 1.9 * np.maximum(bvol, 1e-9)) & (delta < 0) & (c < o) & (dr >= min_dr)

    elif strat_key == "mtf_absorption":
        vp = prev_bar.get("pvp")
        if not vp or dabs <= 0:
            return None
        wick_min = float(cfg.get("sig_thresh") or 0.25)
        sl_m_val, tp_m_val, hold_val = 1.6 * sl_mult, 3.2 * tp_mult, int(cfg.get("hold_bars") or 32)
        use_wick_sl = True
        tol = max(atr * 0.65, prev_bar["c"] * 0.0025)
        at_hi = (np.abs(h - vp["vah"]) <= tol) | (np.abs(h - vp["hi"]) <= tol)
        if prev_bar.get("vwap_up") is not None:
            at_hi = at_hi | (h >= prev_bar["vwap_up"])
        at_lo = (np.abs(l - vp["val"]) <= tol) | (np.abs(l - vp["lo"]) <= tol)
        if prev_bar.get("vwap_dn") is not None:
            at_lo = at_lo | (l <= prev_bar["vwap_dn"])
        if allow_short:
            short_mask = vol_ok & at_hi & (delta > 1.25 * dabs) & (c < o) & (up_wick >= wick_min)
        if allow_long:
            long_mask = vol_ok & at_lo & (delta < -1.25 * dabs) & (c > o) & (dn_wick >= wick_min)

    elif strat_key == "mtf_liqsweep":
        hi_sw, lo_sw = prev_bar.get("hi_sw"), prev_bar.get("lo_sw")
        if hi_sw is None or lo_sw is None:
            return None
        wick_min = float(cfg.get("sig_thresh") or 0.32)
        sl_m_val, tp_m_val, hold_val = 1.7 * sl_mult, 3.4 * tp_mult, int(cfg.get("hold_bars") or 32)
        use_wick_sl = True
        if allow_short:
            short_mask = vol_ok & (h > hi_sw) & (c < hi_sw) & (c < o) & (delta < 0) & (up_wick >= wick_min)
        if allow_long:
            long_mask = vol_ok & (l < lo_sw) & (c > lo_sw) & (c > o) & (delta > 0) & (dn_wick >= wick_min)

    elif strat_key == "mtf_vpin":
        ef, es = prev_bar.get("ema_fast"), prev_bar.get("ema_slow")
        vpin_min = float(cfg.get("sig_thresh") or 0.20)
        if ef is None or es is None or prev_bar.get("vpin", 0.0) < vpin_min:
            return None
        sl_m_val, tp_m_val, hold_val = 1.8 * sl_mult, 3.6 * tp_mult, int(cfg.get("hold_bars") or 40)
        v_ok = vol >= (max(1.0, vol_mult * 0.75) * vma)
        cvd_ref = prev_bar["cvd"] if prev_bar["day"] == datetime.fromtimestamp(int(snap["sec"][s_lo]), tz=timezone.utc).date().isoformat() else 0.0
        if allow_long and ef > es:
            long_mask = v_ok & (l <= vwap + 0.55 * atr) & (c > vwap) & (cvd > cvd_ref) & (delta > 0) & (c > o)
        if allow_short and ef < es:
            short_mask = v_ok & (h >= vwap - 0.55 * atr) & (c < vwap) & (cvd < cvd_ref) & (delta < 0) & (c < o)

    il = int(np.argmax(long_mask)) if long_mask.any() else -1
    ish = int(np.argmax(short_mask)) if short_mask.any() else -1
    if il < 0 and ish < 0:
        return None
    if il >= 0 and (ish < 0 or il <= ish):
        idx, side = il, 1
    else:
        idx, side = ish, -1

    custom_sl = None
    if use_wick_sl:
        custom_sl = float(l[idx] - 0.5 * atr * sl_mult) if side == 1 else float(h[idx] + 0.5 * atr * sl_mult)

    reason = (
        f"[INTRABAR TICK] Triggered mid-candle ({vol[idx]/vma:.1f}x vol, "
        f"delta {delta[idx]:+.1f}, {dr[idx]*100:.0f}% imb) -> filled on next raw trade tick."
    )
    return (int(end_idx[idx]), side, sl_m_val, tp_m_val, hold_val, custom_sl, reason)


# ---------------------------------------------------------------------------
# Fast Single-Connection DuckDB Tick Reader (Merged 1-File OR Daily Fallback)
# ---------------------------------------------------------------------------

def _read_day_ticks_from_con(
    con: Any,
    merged_fp: Optional[str],
    daily_fp: Optional[str],
    d_str: str,
    need_flow_cols: bool,
) -> Tuple[np.ndarray, np.ndarray, Optional[np.ndarray], Optional[np.ndarray]]:
    """
    Reads one UTC day's ticks using a persistent DuckDB connection.
    - Column pruning: reads ONLY (ts_ms, price) when `need_flow_cols=False` (Hybrid mode).
    - Row-group pruning: filters `ts_ms >= start AND ts_ms < end` on sorted merged Parquet.
    """
    col_sql = "ts_ms, price, size, side" if need_flow_cols else "ts_ms, price"
    if daily_fp is not None:
        q = f"SELECT {col_sql} FROM read_parquet('{daily_fp}')"
    else:
        s_ms, e_ms = _utc_day_bounds_ms(d_str)
        q = f"SELECT {col_sql} FROM read_parquet('{merged_fp}') WHERE ts_ms >= {s_ms} AND ts_ms < {e_ms}"

    cols = con.execute(q).fetchnumpy()
    ts_ms = np.asarray(cols["ts_ms"], dtype=np.int64)
    prices = np.asarray(cols["price"], dtype=np.float64)
    sizes = np.asarray(cols["size"], dtype=np.float64) if need_flow_cols else None
    sides = np.asarray(cols["side"], dtype=np.int8) if need_flow_cols else None

    # Verify strict monotonic ordering in O(N) C-speed NumPy (usually already sorted -> no sort needed!)
    if len(ts_ms) > 1 and np.any(ts_ms[1:] < ts_ms[:-1]):
        order = np.argsort(ts_ms, kind="mergesort")
        ts_ms = ts_ms[order]
        prices = prices[order]
        if sizes is not None:
            sizes = sizes[order]
        if sides is not None:
            sides = sides[order]

    return ts_ms, prices, sizes, sides


def _resolve_tick_source(sym: str, days: int, con: Any) -> Tuple[Optional[str], Dict[str, str], List[str], int]:
    """
    Returns (merged_fp_or_none, daily_map, tick_dates, total_known_rows).
    Prefers 1 merged file (`ticks_merged/{SYM}.parquet`) when present.
    """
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

        # Include any newer local daily catch-up files written after merged_end
        daily_map: Dict[str, str] = {}
        sdir = os.path.join(TICKS_DIR, sym)
        if os.path.isdir(sdir):
            end_iso = d_end.isoformat()
            for f in sorted(glob.glob(os.path.join(sdir, f"{sym}_*_ticks.parquet"))):
                d_tag = os.path.basename(f).replace(f"{sym}_", "").replace("_ticks.parquet", "")
                if d_tag > end_iso:
                    daily_map[d_tag] = f
                    d_end = max(d_end, datetime.fromisoformat(d_tag).date())

        eff_start = max(d_start, d_end - timedelta(days=days - 1))
        tick_dates = [
            (eff_start + timedelta(days=k)).isoformat()
            for k in range((d_end - eff_start).days + 1)
        ]
        return merged_fp, daily_map, tick_dates, total_rows

    # Fallback: daily files
    sdir = os.path.join(TICKS_DIR, sym)
    all_daily = sorted(glob.glob(os.path.join(sdir, f"{sym}_*_ticks.parquet"))) if os.path.isdir(sdir) else []
    if not all_daily:
        raise RuntimeError(
            f"No raw ticks on VM SSD for {sym}. Click '1. Pull Raw Ticks to SSD' or run tick_compactor first."
        )
    chosen = all_daily[-days:]
    daily_map = {}
    tick_dates = []
    for f in chosen:
        d = os.path.basename(f).replace(f"{sym}_", "").replace("_ticks.parquet", "")
        daily_map[d] = f
        tick_dates.append(d)
    return None, daily_map, tick_dates, 0


def run_tick_backtest_sync(payload: Dict[str, Any]) -> Dict[str, Any]:
    t0 = time.time()
    _CANCEL_EVENT.clear()

    sym = str(payload.get("symbol") or "ETHUSDT").upper()
    if sym not in BIN_MAP:
        raise ValueError(f"Unsupported symbol: {sym}")

    days = max(1, min(365, int(payload.get("days") or 365)))
    tf_min = int(payload.get("tf_min") or 15)
    tf_min = tf_min if tf_min in VALID_TFS else 15
    tf_sec = tf_min * 60
    tick_mode = "intrabar" if str(payload.get("tick_mode") or "hybrid").lower() == "intrabar" else "hybrid"
    strat_scope = str(payload.get("strategy") or "ALL")

    cfg = {
        "source": "tick",
        "tf_min": tf_min,
        "capital": float(payload.get("capital") or 100000),
        "risk_pct": float(payload.get("risk_pct") or 1.0),
        "leverage": float(payload.get("leverage") or 1.0),
        "fee_rt": float(payload.get("fee_rt") if payload.get("fee_rt") is not None else 0.00075),
        "sl_mult": float(payload.get("sl_mult") or 1.0),
        "tp_mult": float(payload.get("tp_mult") or 1.8),
        "vol_mult": float(payload.get("vol_mult") or 1.6),
        "cooldown": int(payload.get("cooldown") if payload.get("cooldown") is not None else 4),
        "use_trail": bool(payload.get("use_trail", True)),
        "direction": str(payload.get("direction") or "BOTH").upper(),
        "sig_thresh": float(payload["sig_thresh"]) if payload.get("sig_thresh") not in (None, "") else None,
    }

    auto_fetch_cleanup = bool(payload.get("auto_fetch_cleanup", False))
    remote_name = str(payload.get("remote") or "gdrive5tb")
    fetched_ephemerally = False

    # Zero-SSD Mode: auto-fetch single lossless archive from Drive if coin isn't on SSD yet
    merged_check = os.path.join(MERGED_TICKS_DIR, f"{sym}.parquet")
    daily_check = glob.glob(os.path.join(TICKS_DIR, sym, f"{sym}_*_ticks.parquet"))
    if auto_fetch_cleanup and (not os.path.exists(merged_check)) and (not daily_check):
        TICK_RUN_STATE["msg"] = f"Zero-SSD Mode: pulling {sym} from {remote_name}: (1 fast archive file)..."
        pull_and_merge_symbol(
            sym, remote=remote_name, cleanup_daily=True,
            progress_cb=lambda m_txt: TICK_RUN_STATE.__setitem__("msg", f"Zero-SSD Pull: {m_txt}"),
        )
        fetched_ephemerally = True

    # Persistent single DuckDB connection for the entire backtest run
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='300MB'; SET threads=2;")
    try:
        merged_fp, daily_map, tick_dates, _ = _resolve_tick_source(sym, days, con)
        date_set = set(tick_dates)
        src_label = "Merged 1-File" if merged_fp else "Daily Files"

        TICK_RUN_STATE["msg"] = f"Loading {sym} {tf_min}m footprint context & baseline ({src_label})..."
        bars = load_bars(sym, days=max(days + 5, 30), tf_min=tf_min, source="tick")
        if len(bars) < 40:
            raise RuntimeError(f"Insufficient local footprint context for {sym}. Ensure 1m tick footprints exist.")

        warmup = max(22, (240 // tf_min) + 1) if tf_min <= 60 else 22
        selected_metas = (
            STRATEGY_META if strat_scope == "ALL"
            else [m for m in STRATEGY_META if m["key"] == strat_scope]
        )
        if not selected_metas:
            selected_metas = STRATEGY_META

        first_day = tick_dates[0]
        first_idx = next((idx for idx, b in enumerate(bars) if b["day"] >= first_day), warmup)
        start_bar_i = max(warmup, first_idx)
        bars_aligned = bars[max(0, start_bar_i - warmup):]

        candle_baseline = {}
        for meta in selected_metas:
            candle_baseline[meta["key"]] = simulate_strategy(bars_aligned, meta["key"], cfg, light=True)["metrics"]

        bars_by_day: Dict[str, List[int]] = {}
        bar_by_ts: Dict[int, int] = {}
        for idx in range(start_bar_i, len(bars)):
            b = bars[idx]
            if b["day"] in date_set:
                bars_by_day.setdefault(b["day"], []).append(idx)
                bar_by_ts[b["ts"]] = idx

        hybrid_sigs_by_day: Dict[str, Dict[str, List[Tuple[int, int, float, float, int, Optional[float], str, float]]]] = {}
        if tick_mode == "hybrid":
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
                        day_map.setdefault(next_b["day"], []).append((
                            int(next_b["ts"]) * 1000,
                            side, sl_m, tp_m, hold, custom_sl, reason, float(b["atr"]),
                        ))
                hybrid_sigs_by_day[skey] = day_map

        start_cap = cfg["capital"]
        risk_pct = cfg["risk_pct"] / 100.0
        max_lev = cfg["leverage"]
        fee_rt = cfg["fee_rt"]
        use_trail = cfg["use_trail"]
        cooldown_ms = int(cfg["cooldown"]) * tf_sec * 1000
        min_sl_pct = max(0.0035, fee_rt * 3.0)

        st_state: Dict[str, Dict[str, Any]] = {}
        for meta in selected_metas:
            st_state[meta["key"]] = {
                "eq": start_cap,
                "pk": start_cap,
                "pos": None,
                "last_exit_ms": -1,
                "trades": [],
                "eq_pts": [],
                "day_eq": {},
                "hourly": [0.0] * 24,
                "slippage_usd": 0.0,
                "exit_counts": {"TP": 0, "SL": 0, "TRAIL/BE": 0, "TIME": 0},
            }

        TICK_RUN_STATE["total_days"] = len(tick_dates)
        TICK_RUN_STATE["done_days"] = 0
        TICK_RUN_STATE["ticks_processed"] = 0
        base_px = None
        last_known_px = None
        first_ts_sec = None
        last_ts_sec = None

        def _open_position(st, ent_ts_ms, ent_px, side, sl_m, tp_m, hold, custom_sl, reason, atr):
            if custom_sl is not None and ((side == 1 and custom_sl < ent_px) or (side == -1 and custom_sl > ent_px)):
                dist = max(abs(ent_px - custom_sl), ent_px * min_sl_pct)
            else:
                dist = max(atr * sl_m, ent_px * min_sl_pct)
            tp_dist = max(atr * tp_m, dist * 1.8)
            if fee_rt > 0 and (tp_dist / ent_px) < (fee_rt * 5.0):
                return False
            sl = ent_px - side * dist
            tp = ent_px + side * tp_dist
            eff_risk_pct = (dist / ent_px) + fee_rt
            notional = min((st["eq"] * risk_pct) / eff_risk_pct, st["eq"] * max_lev)
            exp_ts_ms = ent_ts_ms + hold * tf_sec * 1000
            st["pos"] = {
                "side": side,
                "ent_ts_ms": ent_ts_ms,
                "ent_px": ent_px,
                "sl": sl,
                "tp": tp,
                "init_dist": dist,
                "notional": notional,
                "exp_ts_ms": exp_ts_ms,
                "reason": reason,
                "atr": atr,
                "be_done": False,
                "tr_active": False,
                "peak_px": ent_px,
            }
            return True

        def _close_position(st, exit_ts_ms, exit_px, ex_why, slip_pct):
            pos = st["pos"]
            side = pos["side"]
            ent_px = pos["ent_px"]
            notional = pos["notional"]
            gross = side * (exit_px - ent_px) / ent_px * notional
            fee = notional * fee_rt
            net = gross - fee
            slip_usd = slip_pct * notional
            prev_eq = st["eq"]
            st["eq"] = max(1.0, st["eq"] + net)
            st["slippage_usd"] += slip_usd
            st["exit_counts"][ex_why] = st["exit_counts"].get(ex_why, 0) + 1
            ent_sec = pos["ent_ts_ms"] // 1000
            ex_sec = exit_ts_ms // 1000
            hr = datetime.fromtimestamp(ent_sec + IST_OFFSET, tz=timezone.utc).hour
            st["hourly"][hr] += net
            st["trades"].append({
                "id": len(st["trades"]) + 1,
                "entry_ts": ent_sec,
                "exit_ts": ex_sec,
                "entry_ist": _ist_ms_str(pos["ent_ts_ms"]),
                "exit_ist": _ist_ms_str(exit_ts_ms),
                "side": "LONG" if side == 1 else "SHORT",
                "entry_px": round(ent_px, 4 if ent_px < 50 else 2),
                "exit_px": round(exit_px, 4 if ent_px < 50 else 2),
                "sl": round(pos["sl"], 4 if ent_px < 50 else 2),
                "tp": round(pos["tp"], 4 if ent_px < 50 else 2),
                "exit_reason": ex_why,
                "hold_min": round((exit_ts_ms - pos["ent_ts_ms"]) / 60000.0, 2),
                "gross": round(gross, 2),
                "fee": round(fee, 2),
                "net": round(net, 2),
                "slip_usd": round(slip_usd, 2),
                "ret_pct": round(100.0 * net / max(prev_eq, 1.0), 3),
                "reason": pos["reason"],
            })
            st["pos"] = None
            st["last_exit_ms"] = exit_ts_ms

        total_ticks = 0
        skipped_days = 0
        need_flow = (tick_mode == "intrabar")

        for day_i, d_str in enumerate(tick_dates, 1):
            if _CANCEL_EVENT.is_set():
                raise RuntimeError("Tick-by-tick backtest cancelled by user.")

            # Hybrid Idle-Day Fast Skip: if NO strategy has an open trade AND NO strategy has
            # any signal today, skip reading raw ticks completely and mark-to-market via bar close!
            any_active_today = True
            if tick_mode == "hybrid":
                any_active_today = any(
                    (st_state[m["key"]]["pos"] is not None)
                    or bool(hybrid_sigs_by_day[m["key"]].get(d_str))
                    for m in selected_metas
                )

            day_bars = bars_by_day.get(d_str, ())
            if not any_active_today:
                skipped_days += 1
                if day_bars:
                    if base_px is None:
                        base_px = float(bars[day_bars[0]]["o"])
                        first_ts_sec = int(bars[day_bars[0]]["ts"])
                    day_close_px = float(bars[day_bars[-1]]["c"])
                    day_last_sec = int(bars[day_bars[-1]]["ts"]) + tf_sec - 1
                    last_known_px = day_close_px
                    last_ts_sec = day_last_sec
                elif last_known_px is not None:
                    day_close_px = last_known_px
                    day_last_sec = int(_utc_day_bounds_ms(d_str)[1] // 1000) - 1
                    last_ts_sec = day_last_sec
                else:
                    continue

                bh = start_cap * (day_close_px / base_px) if base_px else start_cap
                for meta in selected_metas:
                    st = st_state[meta["key"]]
                    mtm_eq = st["eq"]
                    if mtm_eq > st["pk"]:
                        st["pk"] = mtm_eq
                    dd_pct = -100.0 * (st["pk"] - mtm_eq) / st["pk"] if st["pk"] > 0 else 0.0
                    st["day_eq"][d_str] = mtm_eq
                    st["eq_pts"].append({
                        "ts": day_last_sec,
                        "t": _ist_short_str(day_last_sec),
                        "eq": round(mtm_eq, 2),
                        "bh": round(bh, 2),
                        "dd": round(dd_pct, 2),
                    })
            else:
                ts_ms, prices, sizes, sides = _read_day_ticks_from_con(
                    con, merged_fp, daily_map.get(d_str), d_str, need_flow_cols=need_flow
                )
                n_ticks = len(ts_ms)
                if n_ticks == 0:
                    continue

                total_ticks += n_ticks
                if base_px is None:
                    base_px = float(prices[0])
                    first_ts_sec = int(ts_ms[0] // 1000)
                last_ts_sec = int(ts_ms[-1] // 1000)
                day_close_px = float(prices[-1])
                last_known_px = day_close_px

                snap = None
                snap_bar_ranges = None
                if tick_mode == "intrabar":
                    snap = _build_intrabar_snapshots(ts_ms, prices, sizes, sides, tf_sec)
                    if snap:
                        bt = snap["bar_ts"]
                        m = len(bt)
                        chg = np.empty(m, dtype=np.bool_)
                        chg[0] = True
                        chg[1:] = bt[1:] != bt[:-1]
                        bs = np.flatnonzero(chg)
                        be = np.append(bs[1:], m)
                        snap_bar_ranges = [(int(bt[s]), int(s), int(e)) for s, e in zip(bs, be)]

                for meta in selected_metas:
                    skey = meta["key"]
                    st = st_state[skey]
                    cur_idx = 0

                    if st["pos"] is not None:
                        ex, updated_pos = _scan_ticks_for_exit(st["pos"], ts_ms, prices, 0, use_trail, fee_rt)
                        st["pos"] = updated_pos
                        if ex is not None:
                            ex_idx, ex_px, ex_why, slip_pct = ex
                            _close_position(st, int(ts_ms[ex_idx]), ex_px, ex_why, slip_pct)
                            cur_idx = ex_idx + 1
                        else:
                            cur_idx = n_ticks

                    if cur_idx < n_ticks:
                        if tick_mode == "hybrid":
                            for sig_row in hybrid_sigs_by_day[skey].get(d_str, ()):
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
                                    side, sl_m, tp_m, hold, custom_sl,
                                    f"[TICK-EXACT] {reason}", atr,
                                )
                                if not opened:
                                    continue
                                ex, updated_pos = _scan_ticks_for_exit(st["pos"], ts_ms, prices, ent_idx + 1, use_trail, fee_rt)
                                st["pos"] = updated_pos
                                if ex is not None:
                                    ex_idx, ex_px, ex_why, slip_pct = ex
                                    _close_position(st, int(ts_ms[ex_idx]), ex_px, ex_why, slip_pct)
                                    cur_idx = ex_idx + 1
                                else:
                                    cur_idx = n_ticks
                                    break
                        else:
                            for b_ts, s_lo, s_hi in (snap_bar_ranges or ()):
                                if cur_idx >= n_ticks or st["pos"] is not None:
                                    break
                                b_idx = bar_by_ts.get(b_ts)
                                if b_idx is None or b_idx <= 0:
                                    continue
                                min_allowed_ms = max(
                                    int(ts_ms[cur_idx]),
                                    (st["last_exit_ms"] + cooldown_ms) if st["last_exit_ms"] >= 0 else 0,
                                )
                                if int(snap["sec"][s_hi - 1]) * 1000 < min_allowed_ms:
                                    continue
                                eff_lo = s_lo
                                while eff_lo < s_hi and int(snap["sec"][eff_lo]) * 1000 < min_allowed_ms:
                                    eff_lo += 1
                                if eff_lo >= s_hi:
                                    continue
                                prev_bar = bars[b_idx - 1]
                                trig = _find_intrabar_trigger_for_bar(skey, snap, eff_lo, s_hi, prev_bar, cfg)
                                if trig is None:
                                    continue
                                trig_tick_idx, side, sl_m, tp_m, hold, custom_sl, reason = trig
                                ent_idx = min(n_ticks - 1, trig_tick_idx + 1)
                                if ent_idx < cur_idx:
                                    continue
                                opened = _open_position(
                                    st, int(ts_ms[ent_idx]), float(prices[ent_idx]),
                                    side, sl_m, tp_m, hold, custom_sl, reason, float(prev_bar["atr"]),
                                )
                                if not opened:
                                    continue
                                ex, updated_pos = _scan_ticks_for_exit(st["pos"], ts_ms, prices, ent_idx + 1, use_trail, fee_rt)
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
                    st["eq_pts"].append({
                        "ts": last_ts_sec,
                        "t": _ist_short_str(last_ts_sec),
                        "eq": round(mtm_eq, 2),
                        "bh": round(bh, 2),
                        "dd": round(dd_pct, 2),
                    })

            TICK_RUN_STATE["done_days"] = day_i
            TICK_RUN_STATE["ticks_processed"] = total_ticks
            if day_i == 1 or day_i % 5 == 0 or day_i == len(tick_dates):
                el = time.time() - t0
                skip_note = f" ({skipped_days} idle skipped)" if skipped_days else ""
                TICK_RUN_STATE["msg"] = (
                    f"Replaying {sym} [{src_label} • {tick_mode}] • Day {day_i}/{len(tick_dates)} ({d_str}){skip_note} • "
                    f"{total_ticks / 1e6:.1f}M ticks • {el:.1f}s"
                )
                time.sleep(0.001)
    finally:
        con.close()
        if auto_fetch_cleanup:
            try:
                clear_local_ticks(sym)
            except Exception:
                pass

    results = {}
    comparison = []
    for meta in selected_metas:
        skey = meta["key"]
        st = st_state[skey]
        m = _compute_metrics(st["trades"], st["day_eq"], st["eq_pts"], start_cap)
        m["stop_slippage_usd"] = round(st["slippage_usd"], 2)
        m["exit_counts"] = st["exit_counts"]

        cm = candle_baseline[skey]
        comparison.append({
            "key": skey,
            "name": meta["name"],
            "candle_trades": cm["trades"],
            "tick_trades": m["trades"],
            "candle_wr": cm["win_rate"],
            "tick_wr": m["win_rate"],
            "candle_pnl": cm["net_pnl"],
            "tick_pnl": m["net_pnl"],
            "pnl_diff": round(m["net_pnl"] - cm["net_pnl"], 2),
            "candle_dd": cm["max_dd_pct"],
            "tick_dd": m["max_dd_pct"],
            "candle_sharpe": cm["sharpe"],
            "tick_sharpe": m["sharpe"],
            "stop_slippage_usd": round(st["slippage_usd"], 2),
            "exit_counts": st["exit_counts"],
        })

        results[skey] = {
            **meta,
            "metrics": m,
            "equity_curve": st["eq_pts"],
            "hourly_pnl": [round(x, 2) for x in st["hourly"]],
            "trade_rets": [t["ret_pct"] for t in st["trades"]],
            "trades": st["trades"],
        }

    comparison.sort(key=lambda r: r["tick_pnl"], reverse=True)
    elapsed = round(time.time() - t0, 2)
    return {
        "ok": True,
        "engine": "raw_tick",
        "tick_mode": tick_mode,
        "storage_mode": ("zero_ssd_cleaned" if auto_fetch_cleanup else ("merged_1file" if merged_fp else "daily_files")),
        "fetched_ephemerally": fetched_ephemerally,
        "auto_cleaned_ssd": auto_fetch_cleanup,
        "symbol": sym,
        "tf_min": tf_min,
        "source": "tick",
        "days": len(tick_dates),
        "days_skipped_idle": skipped_days,
        "ticks_processed": total_ticks,
        "elapsed_sec": elapsed,
        "bar_count": total_ticks,
        "start_ist": _ist_ms_str((first_ts_sec or 0) * 1000)[:16],
        "end_ist": _ist_ms_str((last_ts_sec or 0) * 1000)[:16],
        "comparison": comparison,
        "strategies": results,
    }


def start_tick_backtest(payload: Dict[str, Any]) -> bool:
    if not _RUN_LOCK.acquire(blocking=False):
        return False
    _CANCEL_EVENT.clear()
    TICK_RUN_STATE.update({
        "running": True,
        "done_days": 0,
        "total_days": int(payload.get("days") or 365),
        "ticks_processed": 0,
        "msg": "Initializing fast single-file raw tick-by-tick engine...",
        "error": "",
    })

    def _worker():
        try:
            res = run_tick_backtest_sync(payload)
            TICK_RUN_STATE["result"] = res
            skip_note = f", skipped {res['days_skipped_idle']} idle days" if res.get("days_skipped_idle") else ""
            TICK_RUN_STATE["msg"] = (
                f"Done ({res['storage_mode']}): replayed {res['ticks_processed']/1e6:.1f}M raw ticks across "
                f"{res['days']}d{skip_note} in {res['elapsed_sec']}s ({res['tick_mode']} mode)"
            )
        except Exception as exc:
            TICK_RUN_STATE["error"] = str(exc)
            TICK_RUN_STATE["msg"] = f"{exc}"
        finally:
            TICK_RUN_STATE["running"] = False
            _RUN_LOCK.release()

    threading.Thread(target=_worker, daemon=True).start()
    return True


def cancel_tick_backtest() -> bool:
    if TICK_RUN_STATE["running"]:
        _CANCEL_EVENT.set()
        TICK_RUN_STATE["msg"] = "Stopping tick-by-tick replay..."
        return True
    return False


def get_tick_backtest_status() -> Dict[str, Any]:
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
