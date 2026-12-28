"""
Historical Bybit V5 Linear Perpetual Funding Rate Fetcher & Cache.

Uses official public endpoint:
  GET https://api.bybit.com/v5/market/funding/history?category=linear&symbol={SYM}&endTime={MS}&limit=200
Note: Bybit V5 rejects requests specifying only `startTime`, so pagination walks
strictly backwards using `endTime` from `now` until `start_ms` is covered.

Zero Lookahead:
  Only funding timestamps strictly inside `(open_ts_ms, close_ts_ms]` are applied
  to an open position (positions closed before settlement pay/receive nothing).
"""

import bisect
import json
import os
import threading
import time
import urllib.request
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from orderflow.data_builder import BASE_DIR, BIN_MAP, atomic_json_write

FUNDING_DIR = os.path.join(BASE_DIR, "cache", "funding")
BYBIT_REST_BASE = "https://api.bybit.com"
_LOCK = threading.Lock()


def _get_rest_base() -> str:
    try:
        from config import get_bybit_worker_base
        b = (get_bybit_worker_base() or "").strip().rstrip("/")
        if b.startswith("http"):
            return b
    except Exception:
        pass
    return BYBIT_REST_BASE


def _funding_path(sym: str) -> str:
    return os.path.join(FUNDING_DIR, f"{sym.upper()}.json")


def _http_get_json(url: str, timeout: int = 15) -> Optional[Dict[str, Any]]:
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "Mozilla/5.0 GoldDetector-Orderflow/11", "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


def load_funding_history(sym: str) -> Tuple[List[int], List[float], Dict[str, Any]]:
    """
    Returns (sorted_ts_ms_list, rates_list, meta_dict).
    If cache does not exist yet, returns ([], [], {"synced": False}).
    """
    fp = _funding_path(sym)
    if not os.path.exists(fp):
        return [], [], {"symbol": sym.upper(), "synced": False, "count": 0}
    try:
        with open(fp, encoding="utf-8") as fh:
            data = json.load(fh)
        rows = data.get("rates") or []
        ts_list = [int(r[0]) for r in rows]
        rt_list = [float(r[1]) for r in rows]
        return ts_list, rt_list, {
            "symbol": sym.upper(),
            "synced": bool(ts_list),
            "count": len(ts_list),
            "start": data.get("start"),
            "end": data.get("end"),
            "updated_utc": data.get("updated_utc"),
        }
    except Exception:
        return [], [], {"symbol": sym.upper(), "synced": False, "count": 0}


def get_all_funding_status() -> Dict[str, Any]:
    out = {}
    for sym in BIN_MAP:
        _, _, meta = load_funding_history(sym)
        out[sym] = meta
    return out


def sync_funding_history(sym: str, days: int = 400) -> Dict[str, Any]:
    """
    Fetches & caches settled funding rates for `sym` covering the last `days` days.
    Walks backwards with `endTime` (200 records/page). Safe to run incrementally.
    """
    sym = sym.upper()
    if sym not in BIN_MAP:
        raise ValueError(f"Unsupported symbol: {sym}")
    os.makedirs(FUNDING_DIR, exist_ok=True)
    base = _get_rest_base()
    now_ms = int(time.time() * 1000)
    target_start_ms = now_ms - int(days) * 86_400_000

    # Load existing cache to merge cleanly
    merged: Dict[int, float] = {}
    prev_ts, prev_rt, _ = load_funding_history(sym)
    for t, r in zip(prev_ts, prev_rt):
        merged[int(t)] = float(r)

    end_cursor = now_ms
    pages = 0
    max_pages = 60  # Plenty even for 1h funding contracts over 400d (9600/200 = 48)
    while pages < max_pages and end_cursor > target_start_ms:
        url = f"{base}/v5/market/funding/history?category=linear&symbol={sym}&endTime={end_cursor}&limit=200"
        resp = _http_get_json(url, timeout=15)
        if not resp or resp.get("retCode") != 0:
            break
        items = (resp.get("result") or {}).get("list") or []
        if not items:
            break
        oldest = end_cursor
        added_new = 0
        for it in items:
            t_ms = int(it.get("fundingRateTimestamp") or 0)
            rate = float(it.get("fundingRate") or 0.0)
            if t_ms <= 0:
                continue
            if t_ms not in merged:
                added_new += 1
            merged[t_ms] = rate
            if t_ms < oldest:
                oldest = t_ms
        pages += 1
        if oldest <= target_start_ms or oldest >= end_cursor:
            break
        # Incremental early stop if we already have older cached data cleanly bridged
        if added_new == 0 and prev_ts and prev_ts[0] <= target_start_ms:
            break
        end_cursor = oldest - 1
        time.sleep(0.12)

    if not merged:
        return {"symbol": sym, "synced": False, "count": 0, "error": "No funding records returned from Bybit API."}

    ordered = sorted(merged.items(), key=lambda kv: kv[0])
    start_d = datetime.fromtimestamp(ordered[0][0] / 1000.0, tz=timezone.utc).date().isoformat()
    end_d = datetime.fromtimestamp(ordered[-1][0] / 1000.0, tz=timezone.utc).date().isoformat()
    payload = {
        "symbol": sym,
        "start": start_d,
        "end": end_d,
        "count": len(ordered),
        "updated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "rates": [[t, r] for t, r in ordered],
    }
    with _LOCK:
        atomic_json_write(_funding_path(sym), payload)
    return {"symbol": sym, "synced": True, "count": len(ordered), "start": start_d, "end": end_d}


def calc_position_funding_pnl(
    ts_list: List[int],
    rates_list: List[float],
    side: int,
    notional: float,
    open_ts_ms: int,
    close_ts_ms: int,
) -> Tuple[float, int]:
    """
    Computes exact signed funding cash flow for a position held across settled timestamps
    strictly in `(open_ts_ms, close_ts_ms]`.
      - Positive funding rate: Longs (+1) PAY (-), Shorts (-1) RECEIVE (+)
      - Negative funding rate: Longs (+1) RECEIVE (+), Shorts (-1) PAY (-)
    Note: Uses fixed entry notional as clean approximation when historical Mark-Price ticks
    aren't archived; returns (signed_funding_usd, settlement_count).
    """
    if not ts_list or close_ts_ms <= open_ts_ms or notional <= 0:
        return 0.0, 0
    lo = bisect.bisect_right(ts_list, int(open_ts_ms))
    hi = bisect.bisect_right(ts_list, int(close_ts_ms))
    if lo >= hi:
        return 0.0, 0
    total_rate = sum(rates_list[lo:hi])
    cnt = hi - lo
    # Long pays positive rate => -side * notional * total_rate
    signed_usd = -float(side) * float(notional) * total_rate
    return signed_usd, cnt
