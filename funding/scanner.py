"""
Funding Rate Arbitrage Scanner (Delta Exchange India vs. Bybit Perpetuals)
- Normalizes 1h, 4h, and 8h intervals to a common 8h spread % & APR %
- Handles 1000x / k coin prefix scaling safely
- Hybrid Speed: Top N (10 / 20 / 50) tick-by-tick (1s) + All Other Coins (5s / 10s)
"""

from concurrent.futures import ThreadPoolExecutor
import re
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from config import (
    DELTA_PRODUCTS_URL,
    DELTA_TICKERS_URL,
    SESSION,
    bybit_request_json,
    ist_str,
    safe_float,
)

# Exact Round-Trip Fees (Entry + Exit on both exchanges)
# Delta India: Maker 0.02% + 18% GST = 0.0236% | Taker 0.05% + 18% GST = 0.0590%
# Bybit VIP 0: Maker 0.0200%                   | Taker 0.0550%
MAKER_ROUND_TRIP_PCT = (0.0236 + 0.0200) * 2.0  # 0.0872%
TAKER_ROUND_TRIP_PCT = (0.0590 + 0.0550) * 2.0  # 0.2280%

PREFIX_1000_RE = re.compile(r"^(1000000|10000|1000|100|K)([A-Z0-9]+)$")


def normalize_base_symbol(raw_base: str) -> Tuple[str, float]:
    """
    Normalize 1000PEPE / kSHIB -> ('PEPE', 1000.0) so per-coin prices align cleanly.
    """
    b = raw_base.strip().upper()
    if b in ("1INCH", "1MBABYDOGE"):
        if b == "1MBABYDOGE":
            return "BABYDOGE", 1000000.0
        return b, 1.0
    m = PREFIX_1000_RE.match(b)
    if m:
        pref, coin = m.groups()
        mult = 1000.0 if pref == "K" else float(pref)
        return coin, mult
    return b, 1.0


def _next_settlement_seconds(interval_hours: int, next_ts_ms: float = 0.0) -> int:
    now = time.time()
    if next_ts_ms > 0:
        sec = int((next_ts_ms / 1000.0) - now)
        if sec > 0:
            return sec
    iv = max(1, interval_hours) * 3600
    return int(iv - (now % iv))


def format_countdown(sec: int) -> str:
    sec = max(0, int(sec))
    h = sec // 3600
    m = (sec % 3600) // 60
    s = sec % 60
    return f"{h:02d}:{m:02d}:{s:02d}"


# ---------------------------------------------------------------------------
# 15-minute Product Specs Cache (funding interval & contract value)
# ---------------------------------------------------------------------------

_SPECS_LOCK = threading.Lock()
_SPECS_CACHE: Dict[str, Any] = {
    "ts": 0.0,
    "delta_specs": {},
    "bybit_specs": {},
}


def get_perpetual_specs(force: bool = False) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Dict[str, Any]]]:
    now = time.time()
    with _SPECS_LOCK:
        if not force and (now - _SPECS_CACHE["ts"]) < 900.0 and (_SPECS_CACHE["delta_specs"] or _SPECS_CACHE["bybit_specs"]):
            return _SPECS_CACHE["delta_specs"], _SPECS_CACHE["bybit_specs"]

    delta_specs: Dict[str, Dict[str, Any]] = {}
    bybit_specs: Dict[str, Dict[str, Any]] = {}

    def _load_delta() -> None:
        resp = SESSION.get(DELTA_PRODUCTS_URL, params={"contract_types": "perpetual_futures"}, timeout=6.0)
        resp.raise_for_status()
        for item in (resp.json().get("result") or []):
            sym = str(item.get("symbol") or "").upper()
            if not sym:
                continue
            # Delta funding_period or funding_interval in seconds/hours
            iv_sec = safe_float(item.get("funding_period"), 28800.0)
            iv_hr = int(round(iv_sec / 3600.0)) if iv_sec > 24 else int(max(1, iv_sec))
            if iv_hr not in (1, 4, 8):
                iv_hr = 8
            delta_specs[sym] = {
                "interval_hr": iv_hr,
                "contract_value": safe_float(item.get("contract_value"), 1.0),
            }

    def _load_bybit() -> None:
        payload = bybit_request_json("/v5/market/instruments-info", {"category": "linear", "limit": 1000}, timeout=6.0)
        for item in ((payload.get("result") or {}).get("list") or []):
            sym = str(item.get("symbol") or "").upper()
            if not sym:
                continue
            iv_min = safe_float(item.get("fundingInterval"), 480.0)
            iv_hr = int(max(1, round(iv_min / 60.0)))
            bybit_specs[sym] = {
                "interval_hr": iv_hr,
            }

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_load_delta)
        f2 = pool.submit(_load_bybit)
        for f in (f1, f2):
            try:
                f.result()
            except Exception:
                pass

    with _SPECS_LOCK:
        _SPECS_CACHE["ts"] = time.time()
        if delta_specs:
            _SPECS_CACHE["delta_specs"] = delta_specs
        if bybit_specs:
            _SPECS_CACHE["bybit_specs"] = bybit_specs
        return _SPECS_CACHE["delta_specs"], _SPECS_CACHE["bybit_specs"]


def fetch_delta_perpetuals(delta_specs: Dict[str, Dict[str, Any]], timeout: float = 5.0) -> Dict[str, Dict[str, Any]]:
    resp = SESSION.get(DELTA_TICKERS_URL, params={"contract_types": "perpetual_futures"}, timeout=timeout)
    resp.raise_for_status()
    items = (resp.json().get("result") or []) if isinstance(resp.json(), dict) else []

    parsed: Dict[str, Dict[str, Any]] = {}
    for item in items:
        sym = str(item.get("symbol") or "").upper()
        if not sym.endswith("USD") and not sym.endswith("USDT"):
            continue
        raw_base = sym[:-4] if sym.endswith("USDT") else sym[:-3]
        base, mult = normalize_base_symbol(raw_base)
        quotes = item.get("quotes") or {}
        bid = safe_float(quotes.get("best_bid"))
        ask = safe_float(quotes.get("best_ask"))
        bid_sz = safe_float(quotes.get("bid_size"))
        ask_sz = safe_float(quotes.get("ask_size"))
        mark = safe_float(item.get("mark_price"))
        fr_raw = safe_float(item.get("funding_rate"))
        fr_pct = fr_raw
        spec = delta_specs.get(sym) or {}
        iv_hr = spec.get("interval_hr", 8)
        c_val = safe_float(spec.get("contract_value"), 1.0)
        vol_usd = safe_float(item.get("turnover_usd")) or (safe_float(item.get("volume")) * mark)
        bid_sz_usd = bid_sz * c_val * bid if (bid_sz > 0 and bid > 0) else 0.0
        ask_sz_usd = ask_sz * c_val * ask if (ask_sz > 0 and ask > 0) else 0.0

        parsed[base] = {
            "symbol": sym,
            "base": base,
            "mult": mult,
            "bid": bid / mult if mult > 1 else bid,
            "ask": ask / mult if mult > 1 else ask,
            "bid_size_usd": round(bid_sz_usd, 2),
            "ask_size_usd": round(ask_sz_usd, 2),
            "mark": mark / mult if mult > 1 else mark,
            "funding_pct": fr_pct,
            "interval_hr": iv_hr,
            "next_sec": _next_settlement_seconds(iv_hr),
            "vol_24h": vol_usd,
        }
    return parsed


def fetch_bybit_perpetuals(bybit_specs: Dict[str, Dict[str, Any]], timeout: float = 5.0) -> Dict[str, Dict[str, Any]]:
    payload = bybit_request_json("/v5/market/tickers", {"category": "linear"}, timeout=timeout)
    items = (payload.get("result") or {}).get("list") or []

    parsed: Dict[str, Dict[str, Any]] = {}
    for item in items:
        sym = str(item.get("symbol") or "").upper()
        if not sym.endswith("USDT"):
            continue
        raw_base = sym[:-4]
        base, mult = normalize_base_symbol(raw_base)
        bid = safe_float(item.get("bid1Price"))
        ask = safe_float(item.get("ask1Price"))
        bid_sz = safe_float(item.get("bid1Size"))
        ask_sz = safe_float(item.get("ask1Size"))
        mark = safe_float(item.get("markPrice"))
        # Bybit v5 fundingRate is a decimal (e.g. "0.0001" = 0.01%) -> multiply by 100 for %
        fr_pct = safe_float(item.get("fundingRate")) * 100.0
        iv_hr = safe_float(item.get("fundingIntervalHour")) or (bybit_specs.get(sym) or {}).get("interval_hr", 8)
        iv_hr = int(max(1, iv_hr))
        next_ms = safe_float(item.get("nextFundingTime"))
        vol_usd = safe_float(item.get("turnover24h"))
        bid_sz_usd = bid_sz * bid if (bid_sz > 0 and bid > 0) else 0.0
        ask_sz_usd = ask_sz * ask if (ask_sz > 0 and ask > 0) else 0.0

        parsed[base] = {
            "symbol": sym,
            "base": base,
            "mult": mult,
            "bid": bid / mult if mult > 1 else bid,
            "ask": ask / mult if mult > 1 else ask,
            "bid_size_usd": round(bid_sz_usd, 2),
            "ask_size_usd": round(ask_sz_usd, 2),
            "mark": mark / mult if mult > 1 else mark,
            "funding_pct": fr_pct,
            "interval_hr": iv_hr,
            "next_sec": _next_settlement_seconds(iv_hr, next_ms),
            "vol_24h": vol_usd,
        }
    return parsed


def compute_funding_rows(
    delta_map: Dict[str, Dict[str, Any]],
    bybit_map: Dict[str, Dict[str, Any]],
    min_spread_8h: float = 0.0,
    min_vol_usd: float = 0.0,
    fee_mode: str = "MAKER",
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    common = set(delta_map.keys()) & set(bybit_map.keys())
    rt_fee_pct = MAKER_ROUND_TRIP_PCT if fee_mode.upper() == "MAKER" else TAKER_ROUND_TRIP_PCT

    for coin in common:
        d = delta_map[coin]
        b = bybit_map[coin]
        if d["bid"] <= 0 or d["ask"] <= 0 or b["bid"] <= 0 or b["ask"] <= 0:
            continue

        min_vol = min(d["vol_24h"], b["vol_24h"])
        if min_vol < min_vol_usd:
            continue

        # Normalize both rates to 8-hour equivalent (%)
        d_8h = d["funding_pct"] * (8.0 / d["interval_hr"])
        b_8h = b["funding_pct"] * (8.0 / b["interval_hr"])

        # Direction A: Long Delta, Short Bybit => earn (-d_8h + b_8h)
        spread_a = b_8h - d_8h
        # Direction B: Long Bybit, Short Delta => earn (-b_8h + d_8h)
        spread_b = d_8h - b_8h

        if spread_a >= spread_b:
            net_8h = spread_a
            long_ex, short_ex = "Delta", "Bybit"
            long_sym, short_sym = d["symbol"], b["symbol"]
            long_ask, short_bid = d["ask"], b["bid"]
            long_bid, short_ask = d["bid"], b["ask"]
            long_fr, short_fr = d["funding_pct"], b["funding_pct"]
            long_iv, short_iv = d["interval_hr"], b["interval_hr"]
        else:
            net_8h = spread_b
            long_ex, short_ex = "Bybit", "Delta"
            long_sym, short_sym = b["symbol"], d["symbol"]
            long_ask, short_bid = b["ask"], d["bid"]
            long_bid, short_ask = b["bid"], d["ask"]
            long_fr, short_fr = b["funding_pct"], d["funding_pct"]
            long_iv, short_iv = b["interval_hr"], d["interval_hr"]

        if net_8h < min_spread_8h:
            continue

        basis_pct = ((short_bid - long_ask) / long_ask) * 100.0 if long_ask > 0 else 0.0
        apr_pct = net_8h * 3.0 * 365.0

        # Breakeven hours = (round-trip fee %) / (hourly net spread %)
        hourly_spread = net_8h / 8.0
        if hourly_spread > 0:
            breakeven_hrs = round(rt_fee_pct / hourly_spread, 1)
        else:
            breakeven_hrs = 9999.0

        next_sec = min(d["next_sec"], b["next_sec"])
        book_sizes = [
            safe_float(d.get("bid_size_usd")),
            safe_float(d.get("ask_size_usd")),
            safe_float(b.get("bid_size_usd")),
            safe_float(b.get("ask_size_usd")),
        ]
        pos_sizes = [x for x in book_sizes if x > 0]
        book_liq_usd = min(pos_sizes) if pos_sizes else 0.0
        d_slip = ((d["ask"] - d["bid"]) / d["bid"]) * 100.0 if d["bid"] > 0 else 0.0
        b_slip = ((b["ask"] - b["bid"]) / b["bid"]) * 100.0 if b["bid"] > 0 else 0.0
        max_spread_slip_pct = max(0.0, d_slip, b_slip)

        rows.append({
            "coin": coin,
            "long_ex": long_ex,
            "short_ex": short_ex,
            "long_symbol": long_sym,
            "short_symbol": short_sym,
            "delta_symbol": d["symbol"],
            "bybit_symbol": b["symbol"],
            "delta_fr": round(d["funding_pct"], 4),
            "delta_iv": d["interval_hr"],
            "delta_8h": round(d_8h, 4),
            "bybit_fr": round(b["funding_pct"], 4),
            "bybit_iv": b["interval_hr"],
            "bybit_8h": round(b_8h, 4),
            "long_fr": round(long_fr, 4),
            "long_iv": long_iv,
            "short_fr": round(short_fr, 4),
            "short_iv": short_iv,
            "long_ask": round(long_ask, 6),
            "short_bid": round(short_bid, 6),
            "long_bid": round(long_bid, 6),
            "short_ask": round(short_ask, 6),
            "delta_mark": round(d["mark"], 6),
            "bybit_mark": round(b["mark"], 6),
            "net_8h": round(net_8h, 4),
            "apr_pct": round(apr_pct, 2),
            "basis_pct": round(basis_pct, 4),
            "rt_fee_pct": round(rt_fee_pct, 4),
            "breakeven_hrs": breakeven_hrs,
            "next_sec": next_sec,
            "countdown": format_countdown(next_sec),
            "min_vol_24h": round(min_vol, 0),
            "book_liq_usd": round(book_liq_usd, 2),
            "max_spread_slip_pct": round(max_spread_slip_pct, 4),
        })

    rows.sort(key=lambda r: r["net_8h"], reverse=True)
    return rows


# ---------------------------------------------------------------------------
# Hybrid Cache: Top N (10 / 20 / 50) Tick-by-Tick (1s) + All Others (5s / 10s)
# ---------------------------------------------------------------------------

_FUND_LOCK = threading.Lock()
_FUND_CACHE: Dict[str, Any] = {
    "last_full_ts": 0.0,
    "last_fast_ts": 0.0,
    "delta_map": {},
    "bybit_map": {},
    "warnings": [],
    "top_coins": [],
}


def get_funding_scan(
    top_n: int = 10,
    bg_interval: int = 5,
    min_spread_8h: float = 0.0,
    min_vol_usd: float = 0.0,
    fee_mode: str = "MAKER",
) -> Dict[str, Any]:
    top_n = top_n if top_n in (10, 20, 50) else 10
    bg_interval = 10 if bg_interval >= 10 else 5
    now = time.time()

    with _FUND_LOCK:
        need_full = (now - _FUND_CACHE["last_full_ts"]) >= bg_interval or not _FUND_CACHE["delta_map"]
        need_fast = (now - _FUND_CACHE["last_fast_ts"]) >= 1.0

    if need_full or need_fast:
        delta_specs, bybit_specs = get_perpetual_specs()
        warnings: List[str] = []
        d_map: Dict[str, Dict[str, Any]] = {}
        b_map: Dict[str, Dict[str, Any]] = {}

        with ThreadPoolExecutor(max_workers=2) as pool:
            f_d = pool.submit(fetch_delta_perpetuals, delta_specs)
            f_b = pool.submit(fetch_bybit_perpetuals, bybit_specs)
            try:
                d_map = f_d.result()
            except Exception as exc:
                warnings.append(f"Delta Perps: {exc}")
            try:
                b_map = f_b.result()
            except Exception as exc:
                warnings.append(f"Bybit Perps: {exc}")

        with _FUND_LOCK:
            if d_map:
                _FUND_CACHE["delta_map"] = d_map
            if b_map:
                _FUND_CACHE["bybit_map"] = b_map
            _FUND_CACHE["warnings"] = warnings
            _FUND_CACHE["last_fast_ts"] = time.time()
            if need_full:
                _FUND_CACHE["last_full_ts"] = time.time()

    with _FUND_LOCK:
        d_map = dict(_FUND_CACHE["delta_map"])
        b_map = dict(_FUND_CACHE["bybit_map"])
        warnings = list(_FUND_CACHE["warnings"])

    all_rows = compute_funding_rows(
        delta_map=d_map,
        bybit_map=b_map,
        min_spread_8h=min_spread_8h,
        min_vol_usd=min_vol_usd,
        fee_mode=fee_mode,
    )

    top_rows = all_rows[:top_n]
    for r in top_rows:
        r["tier_speed"] = f"TICK_TOP_{top_n}"
    other_rows = all_rows[top_n:]
    for r in other_rows:
        r["tier_speed"] = f"BG_{bg_interval}S"

    return {
        "timestamp": ist_str(),
        "top_n": top_n,
        "bg_interval": bg_interval,
        "delta_perps": len(d_map),
        "bybit_perps": len(b_map),
        "matched_pairs": len(all_rows),
        "warnings": warnings,
        "top_rows": top_rows,
        "other_rows": other_rows,
        "rows": all_rows,
    }
