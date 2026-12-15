import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
import csv
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import io
import json
import math
import os
from pathlib import Path
import re
import secrets
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlencode
import uuid

from fastapi import Body, FastAPI, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
import requests
import uvicorn

BASE_DIR = Path(__file__).resolve().parent
LEDGER_PATH = BASE_DIR / "paper_ledger.json"
VAULT_PATH = BASE_DIR / "live_vault.json"
MASTER_KEY_PATH = BASE_DIR / "vault_master.key"

DELTA_TICKERS_URL = "https://api.india.delta.exchange/v2/tickers"
DELTA_MAINNET_URL = "https://api.india.delta.exchange"
DELTA_TESTNET_URL = "https://cdn-ind.testnet.deltaex.org"
BYBIT_TICKERS_URL = "https://api.bybit.com/v5/market/tickers"
DEFAULT_RELAY_URL = ""

IST = timezone(timedelta(hours=5, minutes=30))

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json, text/plain, */*"})

MONTH_MAP = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

SUPPORTED_ASSETS = ("BTC", "ETH", "XAUT")
DELTA_RE = re.compile(r"^([CP])-(BTC|ETH|XAUT)-(\d+(?:\.\d+)?)-(\d{6})$")
BYBIT_RE = re.compile(r"^(BTC|ETH|XAUT)-(\d{1,2})([A-Z]{3})(\d{2})-(\d+(?:\.\d+)?)-([CP])(?:-(?:USDT|USDC))?$")


def safe_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        f = float(val)
        return f if math.isfinite(f) else default
    except (TypeError, ValueError):
        return default


def now_ist_str() -> str:
    return datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")


def to_ist_str(ts_str: str) -> str:
    s = str(ts_str or "").strip()
    if not s:
        return now_ist_str()
    if s.endswith("IST"):
        return s
    if s.endswith("UTC"):
        try:
            dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)
            return dt.astimezone(IST).strftime("%Y-%m-%d %H:%M:%S IST")
        except Exception:
            return s
    return s


def delta_multiplier(asset: str) -> float:
    return 1000.0 if asset.upper() == "BTC" else 100.0


def parse_delta_symbol(symbol: str) -> Optional[Tuple[str, str, str, float]]:
    m = DELTA_RE.match(symbol.strip().upper())
    if not m:
        return None
    opt_type, asset, strike_str, ddmmyy = m.groups()
    day = int(ddmmyy[0:2])
    month = int(ddmmyy[2:4])
    year = 2000 + int(ddmmyy[4:6])
    try:
        expiry_iso = datetime(year, month, day).strftime("%Y-%m-%d")
    except ValueError:
        return None
    return asset, opt_type, expiry_iso, float(strike_str)


def parse_bybit_symbol(symbol: str) -> Optional[Tuple[str, str, str, float]]:
    m = BYBIT_RE.match(symbol.strip().upper())
    if not m:
        return None
    asset, day_str, mon_str, yy_str, strike_str, opt_type = m.groups()
    month = MONTH_MAP.get(mon_str)
    if not month:
        return None
    year = 2000 + int(yy_str)
    try:
        expiry_iso = datetime(year, month, int(day_str)).strftime("%Y-%m-%d")
    except ValueError:
        return None
    return asset, opt_type, expiry_iso, float(strike_str)

_BYBIT_CACHE_LOCK = threading.Lock()
_BYBIT_CACHE: Dict[str, Dict[str, Any]] = {}
BYBIT_CACHE_TTL_SEC = 2.5
BYBIT_STALE_GRACE_SEC = 25.0
BYBIT_RELAY_URL = DEFAULT_RELAY_URL


def get_bybit_relay_url() -> str:
    return BYBIT_RELAY_URL


def set_bybit_relay_url(url: str) -> str:
    global BYBIT_RELAY_URL
    cleaned = str(url or "").strip()
    if cleaned and not cleaned.startswith(("http://", "https://")):
        cleaned = "https://" + cleaned
    BYBIT_RELAY_URL = cleaned
    return BYBIT_RELAY_URL


def fetch_delta_options(assets: Tuple[str, ...] = SUPPORTED_ASSETS, timeout: float = 6.0) -> Dict[Tuple[str, str, str, float], Dict[str, Any]]:
    params = {
        "contract_types": "call_options,put_options",
        "underlying_asset_symbols": ",".join(assets),
    }
    resp = SESSION.get(DELTA_TICKERS_URL, params=params, timeout=timeout)
    resp.raise_for_status()
    payload = resp.json()
    items = payload.get("result", []) if isinstance(payload, dict) else []

    parsed: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}
    for item in items:
        symbol = item.get("symbol", "")
        key = parse_delta_symbol(symbol)
        if not key:
            continue
        quotes = item.get("quotes") or {}
        bid = safe_float(quotes.get("best_bid"))
        ask = safe_float(quotes.get("best_ask"))
        bid_size = safe_float(quotes.get("bid_size"))
        ask_size = safe_float(quotes.get("ask_size"))
        mark = safe_float(item.get("mark_price"))
        if mark <= 0 and bid > 0 and ask > 0:
            mark = (bid + ask) / 2.0
        spot = safe_float(item.get("spot_price"))

        parsed[key] = {
            "symbol": symbol,
            "bid": bid,
            "ask": ask,
            "bid_size": bid_size,
            "ask_size": ask_size,
            "mark": mark,
            "spot": spot,
        }
    return parsed


def _fetch_bybit_coin_raw(base_coin: str, timeout: float = 6.0) -> Dict[Tuple[str, str, str, float], Dict[str, Any]]:
    params = {"category": "option", "baseCoin": base_coin}
    relay = get_bybit_relay_url()
    endpoints = [relay, BYBIT_TICKERS_URL] if relay else [BYBIT_TICKERS_URL]

    last_exc: Optional[Exception] = None
    payload: Any = None
    for url in endpoints:
        try:
            resp = SESSION.get(url, params=params, timeout=timeout)
            if resp.status_code in (403, 429, 451, 502, 503):
                last_exc = RuntimeError(f"{resp.status_code} from {url}")
                continue
            resp.raise_for_status()
            payload = resp.json()
            break
        except Exception as exc:
            last_exc = exc
            continue

    if payload is None:
        raise RuntimeError(str(last_exc or "Bybit request failed"))

    if isinstance(payload, dict) and payload.get("retCode", 0) != 0:
        raise RuntimeError(f"Bybit ({base_coin}) retCode={payload.get('retCode')} retMsg={payload.get('retMsg')}")

    items = (payload.get("result") or {}).get("list", []) if isinstance(payload, dict) else []
    parsed: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}
    for item in items:
        symbol = item.get("symbol", "")
        key = parse_bybit_symbol(symbol)
        if not key:
            continue
        bid = safe_float(item.get("bid1Price"))
        ask = safe_float(item.get("ask1Price"))
        bid_size = safe_float(item.get("bid1Size"))
        ask_size = safe_float(item.get("ask1Size"))
        mark = safe_float(item.get("markPrice"))
        if mark <= 0 and bid > 0 and ask > 0:
            mark = (bid + ask) / 2.0
        index_price = safe_float(item.get("indexPrice"))

        existing = parsed.get(key)
        if existing and (existing["bid_size"] + existing["ask_size"]) >= (bid_size + ask_size):
            continue

        parsed[key] = {
            "symbol": symbol,
            "bid": bid,
            "ask": ask,
            "bid_size": bid_size,
            "ask_size": ask_size,
            "mark": mark,
            "spot": index_price,
        }
    return parsed


def fetch_bybit_options_for_coin(base_coin: str, timeout: float = 6.0) -> Dict[Tuple[str, str, str, float], Dict[str, Any]]:
    now = time.time()
    with _BYBIT_CACHE_LOCK:
        entry = _BYBIT_CACHE.get(base_coin)
        if entry and (now - entry["ts"]) < BYBIT_CACHE_TTL_SEC and entry.get("data"):
            return entry["data"]

    try:
        data = _fetch_bybit_coin_raw(base_coin, timeout=timeout)
        with _BYBIT_CACHE_LOCK:
            _BYBIT_CACHE[base_coin] = {"ts": time.time(), "data": data}
        return data
    except Exception as exc:
        with _BYBIT_CACHE_LOCK:
            entry = _BYBIT_CACHE.get(base_coin)
            if entry and entry.get("data") and (now - entry["ts"]) < BYBIT_STALE_GRACE_SEC:
                return entry["data"]
        raise exc


def fetch_bybit_options(assets: Tuple[str, ...] = SUPPORTED_ASSETS, timeout: float = 6.0) -> Tuple[Dict[Tuple[str, str, str, float], Dict[str, Any]], List[str]]:
    combined: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}
    warnings: List[str] = []
    with ThreadPoolExecutor(max_workers=len(assets)) as pool:
        futures = {pool.submit(fetch_bybit_options_for_coin, coin, timeout): coin for coin in assets}
        for fut, coin in futures.items():
            try:
                coin_data = fut.result()
                combined.update(coin_data)
            except Exception as exc:
                warnings.append(f"Bybit ({coin}): {exc}")
    return combined, warnings

def calc_option_fee_usd(
    option_price_usd: float,
    spot_usd: float,
    qty: float,
    notional_pct: float,
    premium_cap_pct: float,
    gst_pct: float = 18.0,
) -> float:
    """
    Real exchange option fee formula:
      min(notional_pct% * spot_usd, premium_cap_pct% * option_price_usd) * qty * (1 + gst_pct/100)
    """
    if qty <= 0 or option_price_usd <= 0:
        return 0.0
    notional_fee = (max(0.0, notional_pct) / 100.0) * max(0.0, spot_usd)
    cap_fee = (max(0.0, premium_cap_pct) / 100.0) * option_price_usd
    base_unit_fee = min(notional_fee, cap_fee) if spot_usd > 0 else cap_fee
    gst_mult = 1.0 + (max(0.0, gst_pct) / 100.0)
    return round(base_unit_fee * qty * gst_mult, 4)


def calculate_dynamic_trade_size(
    asset: str,
    delta_contracts_avail: float,
    bybit_units_avail: float,
    buy_price_usd: float,
    sell_price_usd: float,
    spot_usd: float,
    liquidity_usage_pct: float,
    min_qty: float,
    max_trade_inr: float,
    delta_rate: float,
    shark_rate: float,
    delta_fee_pct: float = 0.010,
    delta_fee_cap_pct: float = 3.5,
    shark_fee_pct: float = 0.012,
    shark_fee_cap_pct: float = 12.5,
    gst_pct: float = 18.0,
) -> Dict[str, Any]:
    mult = delta_multiplier(asset)
    delta_units = delta_contracts_avail / mult
    bybit_units = bybit_units_avail
    bottleneck = min(delta_units, bybit_units)

    if bottleneck >= 0.50:
        tier = "GOOD"
    elif bottleneck >= 0.10:
        tier = "MODERATE"
    else:
        tier = "THIN"

    raw_qty = bottleneck * (max(1.0, min(100.0, liquidity_usage_pct)) / 100.0)
    unit_d_fee = calc_option_fee_usd(buy_price_usd, spot_usd, 1.0, delta_fee_pct, delta_fee_cap_pct, gst_pct)
    unit_s_fee = calc_option_fee_usd(sell_price_usd, spot_usd, 1.0, shark_fee_pct, shark_fee_cap_pct, gst_pct)
    unit_capital_inr = ((buy_price_usd + unit_d_fee) * delta_rate) + max((sell_price_usd * 1.5 + unit_s_fee) * shark_rate, 1.0)
    max_qty_by_cap = max_trade_inr / unit_capital_inr if unit_capital_inr > 0 else 0.0

    capped_qty = min(raw_qty, max_qty_by_cap)
    sized_qty = math.floor((capped_qty * 100.0) + 1e-9) / 100.0
    if sized_qty < min_qty:
        sized_qty = 0.0

    return {
        "delta_units": round(delta_units, 4),
        "bybit_units": round(bybit_units, 4),
        "bottleneck_units": round(bottleneck, 4),
        "liquidity_tier": tier,
        "suggested_qty": round(sized_qty, 2),
    }


def compute_trade_breakdown(
    qty: float,
    buy_price_usd: float,
    sell_price_usd: float,
    spot_usd: float = 0.0,
    delta_rate: float = 85.0,
    shark_rate: float = 102.0,
    delta_fee_pct: float = 0.010,
    delta_fee_cap_pct: float = 3.5,
    shark_fee_pct: float = 0.012,
    shark_fee_cap_pct: float = 12.5,
    gst_pct: float = 18.0,
) -> Dict[str, float]:
    buy_gross_usd = buy_price_usd * qty
    sell_gross_usd = sell_price_usd * qty
    fee_delta_usd = calc_option_fee_usd(buy_price_usd, spot_usd, qty, delta_fee_pct, delta_fee_cap_pct, gst_pct)
    fee_shark_usd = calc_option_fee_usd(sell_price_usd, spot_usd, qty, shark_fee_pct, shark_fee_cap_pct, gst_pct)
    total_fees_usd = fee_delta_usd + fee_shark_usd

    gross_spread_usd = sell_gross_usd - buy_gross_usd
    net_profit_usd = gross_spread_usd - total_fees_usd

    buy_gross_inr = buy_gross_usd * delta_rate
    sell_gross_inr = sell_gross_usd * shark_rate
    fee_delta_inr = fee_delta_usd * delta_rate
    fee_shark_inr = fee_shark_usd * shark_rate
    total_fees_inr = fee_delta_inr + fee_shark_inr

    buy_total_inr = buy_gross_inr + fee_delta_inr
    sell_net_inr = sell_gross_inr - fee_shark_inr
    fx_bonus_inr = (sell_gross_usd - fee_shark_usd) * (shark_rate - delta_rate)
    net_profit_inr = sell_net_inr - buy_total_inr

    return {
        "buy_gross_usd": round(buy_gross_usd, 2),
        "sell_gross_usd": round(sell_gross_usd, 2),
        "fee_delta_usd": round(fee_delta_usd, 4),
        "fee_shark_usd": round(fee_shark_usd, 4),
        "total_fees_usd": round(total_fees_usd, 4),
        "gross_spread_usd": round(gross_spread_usd, 2),
        "net_profit_usd": round(net_profit_usd, 2),
        "buy_gross_inr": round(buy_gross_inr, 2),
        "sell_gross_inr": round(sell_gross_inr, 2),
        "fee_delta_inr": round(fee_delta_inr, 2),
        "fee_shark_inr": round(fee_shark_inr, 2),
        "total_fees_inr": round(total_fees_inr, 2),
        "buy_total_inr": round(buy_total_inr, 2),
        "sell_net_inr": round(sell_net_inr, 2),
        "fx_bonus_inr": round(fx_bonus_inr, 2),
        "net_profit_inr": round(net_profit_inr, 2),
    }


def compute_arbitrage_rows(
    delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
    bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
    asset_filter: str = "ALL",
    min_return_pct: float = 0.0,
    option_type: str = "ALL",
    direction: str = "SELL_COINSWITCH_BUY_DELTA",
    only_liquid: bool = True,
    liquidity_usage_pct: float = 50.0,
    min_qty: float = 0.01,
    max_trade_inr: float = 20000.0,
    delta_rate: float = 85.0,
    shark_rate: float = 102.0,
    delta_fee_pct: float = 0.010,
    delta_fee_cap_pct: float = 3.5,
    shark_fee_pct: float = 0.012,
    shark_fee_cap_pct: float = 12.5,
    gst_pct: float = 18.0,
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    common_keys = set(delta_map.keys()) & set(bybit_map.keys())

    for key in common_keys:
        asset, opt_code, expiry_iso, strike = key
        if asset_filter != "ALL" and asset != asset_filter:
            continue
        opt_label = "CALL" if opt_code == "C" else "PUT"
        if option_type != "ALL" and opt_label != option_type:
            continue

        d = delta_map[key]
        b = bybit_map[key]

        if direction in ("SELL_COINSWITCH_BUY_DELTA", "SELL_SHARK_BUY_DELTA"):
            buy_ex = "Delta"
            sell_ex = "CoinSwitch / Shark"
            buy_price = d["ask"]
            delta_avail = d["ask_size"]
            sell_price = b["bid"]
            bybit_avail = b["bid_size"]
        else:
            buy_ex = "CoinSwitch / Shark"
            sell_ex = "Delta"
            buy_price = b["ask"]
            bybit_avail = b["ask_size"]
            sell_price = d["bid"]
            delta_avail = d["bid_size"]

        if only_liquid and (buy_price <= 0 or sell_price <= 0 or delta_avail <= 0 or bybit_avail <= 0):
            continue
        if buy_price <= 0:
            continue

        spot_usd = safe_float(d.get("spot") or b.get("spot"), 0.0)
        spread_usd = sell_price - buy_price
        return_pct = (spread_usd / buy_price) * 100.0

        if return_pct < min_return_pct:
            continue

        sizing = calculate_dynamic_trade_size(
            asset=asset,
            delta_contracts_avail=delta_avail,
            bybit_units_avail=bybit_avail,
            buy_price_usd=buy_price,
            sell_price_usd=sell_price,
            spot_usd=spot_usd,
            liquidity_usage_pct=liquidity_usage_pct,
            min_qty=min_qty,
            max_trade_inr=max_trade_inr,
            delta_rate=delta_rate,
            shark_rate=shark_rate,
            delta_fee_pct=delta_fee_pct,
            delta_fee_cap_pct=delta_fee_cap_pct,
            shark_fee_pct=shark_fee_pct,
            shark_fee_cap_pct=shark_fee_cap_pct,
            gst_pct=gst_pct,
        )

        unit_bd = compute_trade_breakdown(
            qty=1.0, buy_price_usd=buy_price, sell_price_usd=sell_price, spot_usd=spot_usd,
            delta_rate=delta_rate, shark_rate=shark_rate,
            delta_fee_pct=delta_fee_pct, delta_fee_cap_pct=delta_fee_cap_pct,
            shark_fee_pct=shark_fee_pct, shark_fee_cap_pct=shark_fee_cap_pct, gst_pct=gst_pct,
        )

        rows.append({
            "asset": asset,
            "type": opt_label,
            "strike": strike,
            "expiry": expiry_iso,
            "delta_symbol": d["symbol"],
            "bybit_symbol": b["symbol"],
            "delta_bid": d["bid"],
            "delta_ask": d["ask"],
            "delta_mark": d.get("mark", 0.0),
            "delta_ask_size": d["ask_size"],
            "bybit_bid": b["bid"],
            "bybit_ask": b["ask"],
            "bybit_mark": b.get("mark", 0.0),
            "bybit_bid_size": b["bid_size"],
            "buy_exchange": buy_ex,
            "sell_exchange": sell_ex,
            "buy_price": round(buy_price, 2),
            "sell_price": round(sell_price, 2),
            "spread_usd": round(spread_usd, 2),
            "net_spread_usd": round(unit_bd["net_profit_usd"], 2),
            "return_pct": round(return_pct, 2),
            "spot": round(spot_usd, 2),
            **sizing,
        })

    rows.sort(key=lambda r: r["return_pct"], reverse=True)
    return rows

def _send_telegram(token: str, chat_id: str, text: str) -> None:
    if not token or not chat_id:
        return
    try:
        url = f"https://api.telegram.org/bot{token.strip()}/sendMessage"
        SESSION.post(url, json={"chat_id": chat_id.strip(), "text": text, "parse_mode": "HTML"}, timeout=5.0)
    except Exception:
        pass


def _normalize_history_point(pt: Any, fallback_d: float = 0.0, fallback_b: float = 0.0, fallback_spot: float = 0.0) -> Optional[Dict[str, Any]]:
    if isinstance(pt, (list, tuple)) and len(pt) >= 3:
        t_str = to_ist_str(str(pt[0]))
        inr = safe_float(pt[1], 0.0)
        usd = safe_float(pt[2], 0.0)
        d_val = safe_float(pt[3], fallback_d) if len(pt) > 3 else fallback_d
        b_val = safe_float(pt[4], fallback_b) if len(pt) > 4 else fallback_b
        s_val = safe_float(pt[5], fallback_spot) if len(pt) > 5 else fallback_spot
        return {"t": t_str, "inr": round(inr, 2), "usd": round(usd, 2), "d": round(d_val, 2), "b": round(b_val, 2), "s": round(s_val, 2)}
    if isinstance(pt, dict):
        t_str = to_ist_str(str(pt.get("t") or pt.get("time") or now_ist_str()))
        inr = safe_float(pt.get("inr"), 0.0)
        usd = safe_float(pt.get("usd"), 0.0)
        d_val = safe_float(pt.get("d"), fallback_d)
        b_val = safe_float(pt.get("b"), fallback_b)
        s_val = safe_float(pt.get("s"), fallback_spot)
        return {"t": t_str, "inr": round(inr, 2), "usd": round(usd, 2), "d": round(d_val, 2), "b": round(b_val, 2), "s": round(s_val, 2)}
    return None


def _normalize_trade_record(t: Dict[str, Any]) -> Dict[str, Any]:
    t["opened_at"] = to_ist_str(t.get("opened_at", ""))
    if "closed_at" in t and t["closed_at"]:
        t["closed_at"] = to_ist_str(t["closed_at"])
    d_fb = safe_float(t.get("current_delta_bid") or t.get("entry_buy_usd"), 0.0)
    b_fb = safe_float(t.get("current_bybit_ask") or t.get("entry_sell_usd"), 0.0)
    s_fb = safe_float(t.get("entry_spot"), 0.0)
    raw_hist = t.get("pnl_history") or []
    clean_hist: List[Dict[str, Any]] = []
    for item in raw_hist:
        np_item = _normalize_history_point(item, d_fb, b_fb, s_fb)
        if np_item is not None:
            clean_hist.append(np_item)
    if not clean_hist:
        init_inr = safe_float(t.get("unrealized_inr", t.get("realized_inr", 0.0)), 0.0)
        init_usd = safe_float(t.get("unrealized_usd", t.get("realized_usd", 0.0)), 0.0)
        clean_hist.append({
            "t": t["opened_at"],
            "inr": round(init_inr, 2),
            "usd": round(init_usd, 2),
            "d": round(safe_float(t.get("entry_buy_usd"), 0.0), 2),
            "b": round(safe_float(t.get("entry_sell_usd"), 0.0), 2),
            "s": round(s_fb, 2),
        })
    t["pnl_history"] = clean_hist[-2000:]
    if "max_profit_inr" not in t or not math.isfinite(safe_float(t.get("max_profit_inr"), float("nan"))):
        t["max_profit_inr"] = max(p["inr"] for p in clean_hist)
    if "max_drawdown_inr" not in t or not math.isfinite(safe_float(t.get("max_drawdown_inr"), float("nan"))):
        t["max_drawdown_inr"] = min(p["inr"] for p in clean_hist)
    if "max_profit_at" not in t:
        best_p = max(clean_hist, key=lambda p: p["inr"])
        t["max_profit_at"] = best_p["t"]
    if "max_drawdown_at" not in t:
        worst_p = min(clean_hist, key=lambda p: p["inr"])
        t["max_drawdown_at"] = worst_p["t"]
    t.setdefault("note", "")
    return t


class PaperTradingEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self._last_save_ts = 0.0
        self.reset(starting_capital_inr=100000.0, save=False)
        self.load_from_disk()

    def _default_config(self) -> Dict[str, Any]:
        return {
            "assets": "ALL",
            "min_return_pct": 50.0,
            "max_open_trades": 3,
            "liquidity_usage_pct": 50.0,
            "min_qty": 0.01,
            "max_alloc_pct": 20.0,
            "delta_rate": 85.0,
            "shark_rate": 102.0,
            "delta_fee_pct": 0.010,
            "delta_fee_cap_pct": 3.5,
            "shark_fee_pct": 0.012,
            "shark_fee_cap_pct": 12.5,
            "gst_pct": 18.0,
            "mtm_mode": "MARK_PRICE",
            "tg_token": "",
            "tg_chat_id": "",
            "relay_url": get_bybit_relay_url(),
        }

    def reset(self, starting_capital_inr: float = 100000.0, save: bool = True) -> None:
        with self.lock:
            half = round(starting_capital_inr / 2.0, 2)
            self.algo_enabled = False
            self.starting_capital_inr = starting_capital_inr
            self.delta_cash_inr = half
            self.shark_cash_inr = half
            if not hasattr(self, "config") or not isinstance(self.config, dict):
                self.config = self._default_config()
            self.open_positions: List[Dict[str, Any]] = []
            self.closed_trades: List[Dict[str, Any]] = []
            if save:
                self._save_locked(force=True)

    def _save_locked(self, force: bool = False) -> None:
        now = time.time()
        if not force and (now - self._last_save_ts) < 30.0:
            return
        self._last_save_ts = now
        data = {
            "algo_enabled": self.algo_enabled,
            "starting_capital_inr": self.starting_capital_inr,
            "delta_cash_inr": self.delta_cash_inr,
            "shark_cash_inr": self.shark_cash_inr,
            "config": self.config,
            "open_positions": self.open_positions,
            "closed_trades": self.closed_trades[:1000],
        }
        tmp = LEDGER_PATH.with_suffix(".tmp")
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False)
            os.replace(tmp, LEDGER_PATH)
        except Exception:
            pass

    def load_from_disk(self) -> None:
        if not LEDGER_PATH.exists():
            return
        try:
            with open(LEDGER_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            with self.lock:
                self.algo_enabled = bool(data.get("algo_enabled", False))
                self.starting_capital_inr = safe_float(data.get("starting_capital_inr"), 100000.0)
                self.delta_cash_inr = safe_float(data.get("delta_cash_inr"), 50000.0)
                self.shark_cash_inr = safe_float(data.get("shark_cash_inr"), 50000.0)
                cfg = self._default_config()
                saved_cfg = data.get("config") or {}
                for k, v in saved_cfg.items():
                    if k in cfg and v is not None:
                        cfg[k] = v
                self.config = cfg
                if cfg.get("relay_url"):
                    set_bybit_relay_url(str(cfg["relay_url"]))
                self.open_positions = [_normalize_trade_record(p) for p in (data.get("open_positions") or [])]
                self.closed_trades = [_normalize_trade_record(c) for c in (data.get("closed_trades") or [])]
        except Exception:
            pass

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            float_keys = (
                "min_return_pct", "liquidity_usage_pct", "min_qty", "max_alloc_pct",
                "delta_rate", "shark_rate", "delta_fee_pct", "delta_fee_cap_pct",
                "shark_fee_pct", "shark_fee_cap_pct", "gst_pct",
            )
            for k in float_keys:
                if k in updates and updates[k] is not None:
                    self.config[k] = safe_float(updates[k], self.config[k])
            if "assets" in updates and updates["assets"] is not None:
                self.config["assets"] = str(updates["assets"]).upper()
            if "max_open_trades" in updates and updates["max_open_trades"] is not None:
                self.config["max_open_trades"] = max(1, int(safe_float(updates["max_open_trades"], 3)))
            if "mtm_mode" in updates and updates["mtm_mode"] in ("MARK_PRICE", "LIQUIDATION_BID_ASK"):
                self.config["mtm_mode"] = updates["mtm_mode"]
            if "tg_token" in updates and updates["tg_token"] is not None:
                self.config["tg_token"] = str(updates["tg_token"]).strip()
            if "tg_chat_id" in updates and updates["tg_chat_id"] is not None:
                self.config["tg_chat_id"] = str(updates["tg_chat_id"]).strip()
            if "relay_url" in updates and updates["relay_url"] is not None:
                self.config["relay_url"] = set_bybit_relay_url(str(updates["relay_url"]))
            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])

            # Immediately recalculate MTM for open positions when mode or rates change
            for pos in self.open_positions:
                u_inr, u_usd = self._compute_mtm(
                    pos,
                    safe_float(pos.get("current_delta_bid"), pos["entry_buy_usd"]),
                    safe_float(pos.get("current_bybit_ask"), pos["entry_sell_usd"]),
                    safe_float(pos.get("current_delta_mark"), pos["entry_buy_usd"]),
                    safe_float(pos.get("current_bybit_mark"), pos["entry_sell_usd"]),
                )
                pos["unrealized_inr"] = u_inr
                pos["unrealized_usd"] = u_usd

            self._save_locked(force=True)
            return dict(self.config)

    def _compute_mtm(
        self,
        pos: Dict[str, Any],
        cur_d_bid: float,
        cur_b_ask: float,
        cur_d_mark: float = 0.0,
        cur_b_mark: float = 0.0,
    ) -> Tuple[float, float]:
        qty = safe_float(pos.get("qty"), 0.0)
        d_rate = safe_float(pos.get("delta_rate"), 85.0)
        s_rate = safe_float(pos.get("shark_rate"), 102.0)
        mode = str(self.config.get("mtm_mode", "MARK_PRICE"))

        if mode == "MARK_PRICE":
            d_val = cur_d_mark if cur_d_mark > 0 else (cur_d_bid if cur_d_bid > 0 else safe_float(pos.get("entry_buy_usd"), 0.0))
            b_val = cur_b_mark if cur_b_mark > 0 else (cur_b_ask if cur_b_ask > 0 else safe_float(pos.get("entry_sell_usd"), 0.0))
        else:
            d_val = cur_d_bid
            b_val = cur_b_ask

        delta_mtm_inr = (d_val * qty * d_rate) - safe_float(pos.get("buy_cost_inr"), 0.0)
        shark_mtm_inr = safe_float(pos.get("sell_credit_inr"), 0.0) - (b_val * qty * s_rate)
        mtm_inr = delta_mtm_inr + shark_mtm_inr

        entry_fees = safe_float(pos.get("entry_fees_usd"), 0.0)
        mtm_usd = (
            (d_val - safe_float(pos.get("entry_buy_usd"), 0.0)) * qty
            + (safe_float(pos.get("entry_sell_usd"), 0.0) - b_val) * qty
            - entry_fees
        )
        return round(mtm_inr, 2), round(mtm_usd, 2)

    def _record_history_point(self, pos: Dict[str, Any], u_inr: float, u_usd: float, d_px: float, b_px: float, spot: float) -> None:
        ts_ist = now_ist_str()
        hist = pos.setdefault("pnl_history", [])
        pt = {
            "t": ts_ist,
            "inr": round(safe_float(u_inr, 0.0), 2),
            "usd": round(safe_float(u_usd, 0.0), 2),
            "d": round(safe_float(d_px, 0.0), 2),
            "b": round(safe_float(b_px, 0.0), 2),
            "s": round(safe_float(spot, 0.0), 2),
        }
        # Always keep entry point, and avoid flooding identical consecutive ticks faster than 15s unless P&L changed meaningfully
        if not hist:
            hist.append(pt)
        else:
            last = hist[-1]
            if abs(pt["inr"] - safe_float(last.get("inr"), 0.0)) >= 0.5 or len(hist) < 2:
                hist.append(pt)
            else:
                # Throttle identical flat points to ~1 per 20s by checking string second difference
                if pt["t"][:16] != str(last.get("t", ""))[:16]:
                    hist.append(pt)
        if len(hist) > 2000:
            pos["pnl_history"] = [hist[0]] + hist[-1999:]

        if u_inr > safe_float(pos.get("max_profit_inr"), -1e18):
            pos["max_profit_inr"] = round(u_inr, 2)
            pos["max_profit_at"] = ts_ist
        if u_inr < safe_float(pos.get("max_drawdown_inr"), 1e18):
            pos["max_drawdown_inr"] = round(u_inr, 2)
            pos["max_drawdown_at"] = ts_ist

    def _open_trade_locked(self, row: Dict[str, Any], qty: float, source_mode: str = "AUTO") -> Optional[Dict[str, Any]]:
        if qty <= 0:
            return None
        d_rate = float(self.config["delta_rate"])
        s_rate = float(self.config["shark_rate"])
        d_fp = float(self.config["delta_fee_pct"])
        d_fc = float(self.config["delta_fee_cap_pct"])
        s_fp = float(self.config["shark_fee_pct"])
        s_fc = float(self.config["shark_fee_cap_pct"])
        gst = float(self.config["gst_pct"])

        buy_price = float(row["buy_price"])
        sell_price = float(row["sell_price"])
        spot_usd = safe_float(row.get("spot"), 0.0)

        breakdown = compute_trade_breakdown(
            qty, buy_price, sell_price, spot_usd, d_rate, s_rate, d_fp, d_fc, s_fp, s_fc, gst
        )

        buy_cost_inr = breakdown["buy_total_inr"]
        sell_credit_inr = breakdown["sell_net_inr"]
        margin_locked_inr = round(max(sell_price * qty * s_rate * 1.5, 500.0), 2)

        if buy_cost_inr > self.delta_cash_inr or margin_locked_inr > self.shark_cash_inr:
            return None

        self.delta_cash_inr = round(self.delta_cash_inr - buy_cost_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr - margin_locked_inr, 2)

        cur_d_bid = float(row.get("delta_bid") or buy_price)
        cur_b_ask = float(row.get("bybit_ask") or sell_price)
        cur_d_mark = float(row.get("delta_mark") or ((cur_d_bid + buy_price) / 2.0))
        cur_b_mark = float(row.get("bybit_mark") or ((sell_price + cur_b_ask) / 2.0))
        ts_ist = now_ist_str()

        pos: Dict[str, Any] = {
            "id": str(uuid.uuid4())[:8],
            "opened_at": ts_ist,
            "mode": source_mode,
            "asset": row["asset"],
            "type": row["type"],
            "strike": row["strike"],
            "expiry": row["expiry"],
            "qty": qty,
            "delta_lots": int(round(qty * delta_multiplier(row["asset"]))),
            "cs_lots": int(round((qty * delta_multiplier(row["asset"])) / 10.0)),
            "entry_buy_usd": buy_price,
            "entry_sell_usd": sell_price,
            "entry_spot": spot_usd,
            "expected_profit_usd": breakdown["net_profit_usd"],
            "expected_profit_inr": breakdown["net_profit_inr"],
            "fx_bonus_inr": breakdown["fx_bonus_inr"],
            "return_pct_entry": row["return_pct"],
            "liquidity_tier": row.get("liquidity_tier", "MODERATE"),
            "bottleneck_units": row.get("bottleneck_units", qty),
            "delta_rate": d_rate,
            "shark_rate": s_rate,
            "delta_fee_pct": d_fp,
            "delta_fee_cap_pct": d_fc,
            "shark_fee_pct": s_fp,
            "shark_fee_cap_pct": s_fc,
            "gst_pct": gst,
            "entry_fees_usd": breakdown["total_fees_usd"],
            "entry_fees_inr": breakdown["total_fees_inr"],
            "buy_cost_inr": buy_cost_inr,
            "sell_credit_inr": sell_credit_inr,
            "margin_locked_inr": margin_locked_inr,
            "current_delta_bid": cur_d_bid,
            "current_bybit_ask": cur_b_ask,
            "current_delta_mark": cur_d_mark,
            "current_bybit_mark": cur_b_mark,
            "unrealized_inr": 0.0,
            "unrealized_usd": 0.0,
            "max_profit_inr": 0.0,
            "max_profit_at": ts_ist,
            "max_drawdown_inr": 0.0,
            "max_drawdown_at": ts_ist,
            "note": "",
            "pnl_history": [],
        }
        u_inr, u_usd = self._compute_mtm(pos, cur_d_bid, cur_b_ask, cur_d_mark, cur_b_mark)
        pos["unrealized_inr"] = u_inr
        pos["unrealized_usd"] = u_usd
        pos["max_profit_inr"] = u_inr
        pos["max_drawdown_inr"] = u_inr
        d_px = cur_d_mark if self.config.get("mtm_mode") == "MARK_PRICE" else cur_d_bid
        b_px = cur_b_mark if self.config.get("mtm_mode") == "MARK_PRICE" else cur_b_ask
        self._record_history_point(pos, u_inr, u_usd, d_px, b_px, spot_usd)
        self.open_positions.append(pos)
        self._save_locked(force=True)

        _send_telegram(
            self.config.get("tg_token", ""),
            self.config.get("tg_chat_id", ""),
            f"📈 <b>PAPER OPEN ({source_mode})</b>\n{pos['asset']} {pos['expiry']} ${pos['strike']} {pos['type']}\nQty: {qty} | Buy ${buy_price} | Sell ${sell_price}\nExp Profit: ₹{breakdown['net_profit_inr']}",
        )
        return pos

    def open_manual_trade(self, row: Dict[str, Any], qty: Optional[float] = None) -> Tuple[Optional[Dict[str, Any]], str]:
        with self.lock:
            use_qty = float(qty) if (qty is not None and float(qty) > 0) else float(row.get("suggested_qty") or 0.0)
            if use_qty <= 0:
                return None, "Insufficient liquidity or capital for minimum trade size."
            pos = self._open_trade_locked(row, use_qty, source_mode="MANUAL")
            if pos is None:
                return None, "Insufficient virtual cash/margin on Delta or CoinSwitch/Shark."
            return pos, "OK"

    def _close_position_locked(
        self,
        pos: Dict[str, Any],
        delta_exit_usd: float,
        shark_exit_usd: float,
        reason: str,
        exit_fee_legs: int = 1,
        spot_exit: float = 0.0,
    ) -> Dict[str, Any]:
        qty = float(pos["qty"])
        d_rate = float(pos["delta_rate"])
        s_rate = float(pos["shark_rate"])
        d_fp = float(pos.get("delta_fee_pct", self.config["delta_fee_pct"]))
        d_fc = float(pos.get("delta_fee_cap_pct", self.config["delta_fee_cap_pct"]))
        s_fp = float(pos.get("shark_fee_pct", self.config["shark_fee_pct"]))
        s_fc = float(pos.get("shark_fee_cap_pct", self.config["shark_fee_cap_pct"]))
        gst = float(pos.get("gst_pct", self.config["gst_pct"]))
        spot_use = spot_exit if spot_exit > 0 else safe_float(pos.get("entry_spot"), 0.0)

        # $0 settlement fee if option expires OTM (worthless)
        delta_exit_fee_usd = calc_option_fee_usd(delta_exit_usd, spot_use, qty, d_fp, d_fc, gst) if (exit_fee_legs >= 1 and delta_exit_usd > 0) else 0.0
        shark_exit_fee_usd = calc_option_fee_usd(shark_exit_usd, spot_use, qty, s_fp, s_fc, gst) if (exit_fee_legs >= 2 and shark_exit_usd > 0) else 0.0

        delta_exit_fee_inr = delta_exit_fee_usd * d_rate
        shark_exit_fee_inr = shark_exit_fee_usd * s_rate

        delta_proceeds_inr = (delta_exit_usd * qty * d_rate) - delta_exit_fee_inr
        shark_buyback_inr = (shark_exit_usd * qty * s_rate) + shark_exit_fee_inr

        self.delta_cash_inr = round(self.delta_cash_inr + delta_proceeds_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr + pos["margin_locked_inr"] + pos["sell_credit_inr"] - shark_buyback_inr, 2)

        realized_inr = round((delta_proceeds_inr - pos["buy_cost_inr"]) + (pos["sell_credit_inr"] - shark_buyback_inr), 2)
        total_fees_usd = safe_float(pos.get("entry_fees_usd"), 0.0) + delta_exit_fee_usd + shark_exit_fee_usd
        realized_usd = round(
            (delta_exit_usd - pos["entry_buy_usd"]) * qty
            + (pos["entry_sell_usd"] - shark_exit_usd) * qty
            - total_fees_usd,
            2,
        )

        self._record_history_point(pos, realized_inr, realized_usd, delta_exit_usd, shark_exit_usd, spot_use)
        ts_closed = now_ist_str()
        closed = {
            "id": pos["id"],
            "opened_at": to_ist_str(pos["opened_at"]),
            "closed_at": ts_closed,
            "reason": reason,
            "mode": pos["mode"],
            "asset": pos["asset"],
            "type": pos["type"],
            "strike": pos["strike"],
            "expiry": pos["expiry"],
            "qty": qty,
            "entry_buy_usd": pos["entry_buy_usd"],
            "entry_sell_usd": pos["entry_sell_usd"],
            "entry_spot": safe_float(pos.get("entry_spot"), 0.0),
            "exit_delta_usd": round(delta_exit_usd, 2),
            "exit_shark_usd": round(shark_exit_usd, 2),
            "total_fees_usd": round(total_fees_usd, 4),
            "realized_usd": realized_usd,
            "realized_inr": realized_inr,
            "max_profit_inr": round(safe_float(pos.get("max_profit_inr"), realized_inr), 2),
            "max_profit_at": pos.get("max_profit_at", ts_closed),
            "max_drawdown_inr": round(safe_float(pos.get("max_drawdown_inr"), realized_inr), 2),
            "max_drawdown_at": pos.get("max_drawdown_at", ts_closed),
            "note": pos.get("note", ""),
            "pnl_history": list(pos.get("pnl_history") or []),
        }
        self.closed_trades.insert(0, closed)
        self._save_locked(force=True)

        _send_telegram(
            self.config.get("tg_token", ""),
            self.config.get("tg_chat_id", ""),
            f"🏁 <b>PAPER CLOSED ({reason})</b>\n{closed['asset']} {closed['expiry']} ${closed['strike']} {closed['type']}\nRealized: ₹{realized_inr} (${realized_usd})",
        )
        return closed

    def close_trade_by_id(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for idx, pos in enumerate(self.open_positions):
                if pos["id"] == trade_id:
                    self.open_positions.pop(idx)
                    return self._close_position_locked(
                        pos,
                        delta_exit_usd=float(pos.get("current_delta_bid") or pos["entry_buy_usd"]),
                        shark_exit_usd=float(pos.get("current_bybit_ask") or pos["entry_sell_usd"]),
                        reason="MANUAL_CLOSE",
                        exit_fee_legs=2,
                    )
            return None

    def get_trade_by_id(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for p in self.open_positions:
                if p["id"] == trade_id:
                    return _normalize_trade_record(dict(p))
            for c in self.closed_trades:
                if c["id"] == trade_id:
                    return _normalize_trade_record(dict(c))
            return None

    def update_trade_note(self, trade_id: str, note: str) -> bool:
        with self.lock:
            for p in self.open_positions:
                if p["id"] == trade_id:
                    p["note"] = str(note)[:1000]
                    self._save_locked(force=True)
                    return True
            for c in self.closed_trades:
                if c["id"] == trade_id:
                    c["note"] = str(note)[:1000]
                    self._save_locked(force=True)
                    return True
            return False

    def process_tick(
        self,
        delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
        bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
    ) -> None:
        now_utc = datetime.now(timezone.utc)
        with self.lock:
            remaining: List[Dict[str, Any]] = []
            for pos in self.open_positions:
                opt_code = "C" if pos["type"] == "CALL" else "P"
                key = (pos["asset"], opt_code, pos["expiry"], float(pos["strike"]))
                d_quote = delta_map.get(key)
                b_quote = bybit_map.get(key)

                cur_d_bid = d_quote["bid"] if d_quote and d_quote["bid"] > 0 else safe_float(pos.get("current_delta_bid"), pos["entry_buy_usd"])
                cur_b_ask = b_quote["ask"] if b_quote and b_quote["ask"] > 0 else safe_float(pos.get("current_bybit_ask"), pos["entry_sell_usd"])
                cur_d_mark = d_quote["mark"] if d_quote and d_quote.get("mark", 0) > 0 else safe_float(pos.get("current_delta_mark"), cur_d_bid)
                cur_b_mark = b_quote["mark"] if b_quote and b_quote.get("mark", 0) > 0 else safe_float(pos.get("current_bybit_mark"), cur_b_ask)
                spot_now = safe_float((b_quote or d_quote or {}).get("spot"), safe_float(pos.get("entry_spot"), 0.0))

                pos["current_delta_bid"] = cur_d_bid
                pos["current_bybit_ask"] = cur_b_ask
                pos["current_delta_mark"] = cur_d_mark
                pos["current_bybit_mark"] = cur_b_mark

                expiry_dt = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                if now_utc >= expiry_dt:
                    intrinsic = 0.0
                    if spot_now > 0:
                        if pos["type"] == "CALL":
                            intrinsic = max(0.0, spot_now - float(pos["strike"]))
                        else:
                            intrinsic = max(0.0, float(pos["strike"]) - spot_now)
                    self._close_position_locked(
                        pos,
                        delta_exit_usd=cur_d_mark if cur_d_mark > 0 else cur_d_bid,
                        shark_exit_usd=intrinsic,
                        reason="1:30PM_IST_EXPIRY",
                        exit_fee_legs=1,
                        spot_exit=spot_now,
                    )
                else:
                    u_inr, u_usd = self._compute_mtm(pos, cur_d_bid, cur_b_ask, cur_d_mark, cur_b_mark)
                    pos["unrealized_inr"] = u_inr
                    pos["unrealized_usd"] = u_usd
                    d_px = cur_d_mark if self.config.get("mtm_mode") == "MARK_PRICE" else cur_d_bid
                    b_px = cur_b_mark if self.config.get("mtm_mode") == "MARK_PRICE" else cur_b_ask
                    self._record_history_point(pos, u_inr, u_usd, d_px, b_px, spot_now)
                    remaining.append(pos)
            self.open_positions = remaining

            if not self.algo_enabled:
                self._save_locked(force=False)
                return
            if len(self.open_positions) >= int(self.config["max_open_trades"]):
                self._save_locked(force=False)
                return

            open_keys = {(p["asset"], p["type"], p["expiry"], float(p["strike"])) for p in self.open_positions}
            d_rate = float(self.config["delta_rate"])
            s_rate = float(self.config["shark_rate"])
            locked_inr = sum(p["buy_cost_inr"] + p["margin_locked_inr"] for p in self.open_positions)
            unrealized_inr = sum(p["unrealized_inr"] for p in self.open_positions)
            equity_inr = self.delta_cash_inr + self.shark_cash_inr + locked_inr + unrealized_inr
            max_trade_inr = equity_inr * (float(self.config["max_alloc_pct"]) / 100.0)

            candidates = compute_arbitrage_rows(
                delta_map=delta_map,
                bybit_map=bybit_map,
                asset_filter=str(self.config["assets"]),
                min_return_pct=float(self.config["min_return_pct"]),
                option_type="ALL",
                direction="SELL_COINSWITCH_BUY_DELTA",
                only_liquid=True,
                liquidity_usage_pct=float(self.config["liquidity_usage_pct"]),
                min_qty=float(self.config["min_qty"]),
                max_trade_inr=max_trade_inr,
                delta_rate=d_rate,
                shark_rate=s_rate,
                delta_fee_pct=float(self.config["delta_fee_pct"]),
                delta_fee_cap_pct=float(self.config["delta_fee_cap_pct"]),
                shark_fee_pct=float(self.config["shark_fee_pct"]),
                shark_fee_cap_pct=float(self.config["shark_fee_cap_pct"]),
                gst_pct=float(self.config["gst_pct"]),
            )

            for row in candidates:
                if len(self.open_positions) >= int(self.config["max_open_trades"]):
                    break
                r_key = (row["asset"], row["type"], row["expiry"], float(row["strike"]))
                if r_key in open_keys:
                    continue
                if row.get("net_spread_usd", 0.0) <= 0:
                    continue
                if row["suggested_qty"] >= float(self.config["min_qty"]):
                    opened = self._open_trade_locked(row, row["suggested_qty"], source_mode="AUTO")
                    if opened:
                        open_keys.add(r_key)
            self._save_locked(force=False)

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            d_rate = float(self.config["delta_rate"])
            s_rate = float(self.config["shark_rate"])
            locked_inr = sum(p["buy_cost_inr"] + p["margin_locked_inr"] for p in self.open_positions)
            unrealized_inr = sum(p["unrealized_inr"] for p in self.open_positions)
            unrealized_usd = sum(p["unrealized_usd"] for p in self.open_positions)
            realized_inr = sum(t["realized_inr"] for t in self.closed_trades)
            realized_usd = sum(t["realized_usd"] for t in self.closed_trades)
            equity_inr = self.delta_cash_inr + self.shark_cash_inr + locked_inr + unrealized_inr
            avg_rate = (d_rate + s_rate) / 2.0

            # Portfolio analytics across all closed trades
            chron = list(reversed(self.closed_trades))
            cum = 0.0
            peak = 0.0
            max_dd_inr = 0.0
            wins = 0
            gross_win = 0.0
            gross_loss = 0.0
            equity_curve: List[Dict[str, Any]] = []
            for idx, tr in enumerate(chron, start=1):
                r_inr = safe_float(tr.get("realized_inr"), 0.0)
                cum += r_inr
                if cum > peak:
                    peak = cum
                dd = cum - peak
                if dd < max_dd_inr:
                    max_dd_inr = dd
                if r_inr > 0:
                    wins += 1
                    gross_win += r_inr
                elif r_inr < 0:
                    gross_loss += abs(r_inr)
                equity_curve.append({
                    "n": idx,
                    "id": tr["id"],
                    "t": to_ist_str(tr.get("closed_at", "")),
                    "pnl": round(r_inr, 2),
                    "cum": round(cum, 2),
                    "dd": round(dd, 2),
                })

            total_closed = len(chron)
            win_rate = round((wins / total_closed) * 100.0, 1) if total_closed else 0.0
            profit_factor = round(gross_win / gross_loss, 2) if gross_loss > 0 else (99.0 if gross_win > 0 else 0.0)
            avg_mfe = round(sum(safe_float(t.get("max_profit_inr"), 0.0) for t in chron) / total_closed, 2) if total_closed else 0.0
            avg_mae = round(sum(safe_float(t.get("max_drawdown_inr"), 0.0) for t in chron) / total_closed, 2) if total_closed else 0.0

            open_summary = []
            for p in self.open_positions:
                p_copy = {k: v for k, v in p.items() if k != "pnl_history"}
                p_copy["opened_at"] = to_ist_str(p.get("opened_at", ""))
                p_copy["history_len"] = len(p.get("pnl_history") or [])
                open_summary.append(p_copy)

            closed_summary = []
            for c in self.closed_trades[:1000]:
                c_copy = {k: v for k, v in c.items() if k != "pnl_history"}
                c_copy["opened_at"] = to_ist_str(c.get("opened_at", ""))
                c_copy["closed_at"] = to_ist_str(c.get("closed_at", ""))
                c_copy["history_len"] = len(c.get("pnl_history") or [])
                closed_summary.append(c_copy)

            return {
                "algo_enabled": self.algo_enabled,
                "starting_capital_inr": round(self.starting_capital_inr, 2),
                "starting_capital_usd": round(self.starting_capital_inr / avg_rate, 2),
                "delta_cash_inr": round(self.delta_cash_inr, 2),
                "delta_cash_usd": round(self.delta_cash_inr / d_rate, 2),
                "shark_cash_inr": round(self.shark_cash_inr, 2),
                "shark_cash_usd": round(self.shark_cash_inr / s_rate, 2),
                "equity_inr": round(equity_inr, 2),
                "equity_usd": round(equity_inr / avg_rate, 2),
                "realized_pnl_inr": round(realized_inr, 2),
                "realized_pnl_usd": round(realized_usd, 2),
                "unrealized_pnl_inr": round(unrealized_inr, 2),
                "unrealized_pnl_usd": round(unrealized_usd, 2),
                "stats": {
                    "total_closed": total_closed,
                    "win_rate_pct": win_rate,
                    "profit_factor": profit_factor,
                    "max_dd_inr": round(max_dd_inr, 2),
                    "avg_mfe_inr": avg_mfe,
                    "avg_mae_inr": avg_mae,
                },
                "equity_curve": equity_curve[-2000:],
                "config": dict(self.config),
                "open_positions": open_summary,
                "closed_trades": closed_summary,
            }

class LiveTradingEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.master_key = self._load_or_create_master_key()
        self.pin_hash = ""
        self.pin_salt = ""
        self.sessions: Dict[str, float] = {}
        self.secrets_plain: Dict[str, str] = {
            "delta_api_key": "",
            "delta_api_secret": "",
            "coinswitch_api_key": "",
            "coinswitch_api_secret": "",
            "coinswitch_base_url": "https://coinswitch.co",
            "shark_api_key": "",
            "shark_api_secret": "",
            "shark_base_url": "https://api.sharkexchange.in",
        }
        self.config: Dict[str, Any] = {
            "live_enabled": False,
            "execution_mode": "DRY_RUN",
            "sell_venue": "SHARK",
            "delta_testnet": False,
            "assets": "ALL",
            "min_return_pct": 50.0,
            "max_trade_usd": 200.0,
            "max_open_trades": 2,
            "daily_loss_limit_usd": 100.0,
            "cooldown_sec": 30,
        }
        self.kill_switch = False
        self.live_orders: List[Dict[str, Any]] = []
        self.load_vault()

    def _load_or_create_master_key(self) -> bytes:
        if MASTER_KEY_PATH.exists():
            try:
                raw = MASTER_KEY_PATH.read_bytes().strip()
                if len(raw) >= 32:
                    return hashlib.sha256(raw).digest()
            except Exception:
                pass
        key = secrets.token_bytes(32)
        try:
            MASTER_KEY_PATH.write_bytes(key)
            os.chmod(MASTER_KEY_PATH, 0o600)
        except Exception:
            pass
        return hashlib.sha256(key).digest()

    def _xor_stream(self, data: bytes, nonce: bytes) -> bytes:
        out = bytearray()
        counter = 0
        while len(out) < len(data):
            block = hashlib.sha256(self.master_key + nonce + counter.to_bytes(4, "big")).digest()
            out.extend(block)
            counter += 1
        return bytes(a ^ b for a, b in zip(data, out[:len(data)]))

    def _encrypt_secrets(self, plain_dict: Dict[str, str]) -> str:
        raw = json.dumps(plain_dict).encode("utf-8")
        nonce = secrets.token_bytes(16)
        ct = self._xor_stream(raw, nonce)
        mac = hmac.new(self.master_key, nonce + ct, hashlib.sha256).digest()
        return base64.b64encode(nonce + mac + ct).decode("ascii")

    def _decrypt_secrets(self, token_str: str) -> Dict[str, str]:
        if not token_str:
            return {}
        blob = base64.b64decode(token_str.encode("ascii"))
        if len(blob) < 48:
            return {}
        nonce, mac, ct = blob[:16], blob[16:48], blob[48:]
        expected = hmac.new(self.master_key, nonce + ct, hashlib.sha256).digest()
        if not hmac.compare_digest(mac, expected):
            return {}
        raw = self._xor_stream(ct, nonce)
        return json.loads(raw.decode("utf-8"))

    def _save_vault_locked(self) -> None:
        data = {
            "pin_hash": self.pin_hash,
            "pin_salt": self.pin_salt,
            "config": self.config,
            "kill_switch": self.kill_switch,
            "live_orders": self.live_orders[:300],
            "encrypted_secrets": self._encrypt_secrets(self.secrets_plain),
        }
        tmp = VAULT_PATH.with_suffix(".tmp")
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False)
            os.chmod(tmp, 0o600)
            os.replace(tmp, VAULT_PATH)
        except Exception:
            pass

    def load_vault(self) -> None:
        if not VAULT_PATH.exists():
            return
        try:
            with open(VAULT_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            with self.lock:
                self.pin_hash = str(data.get("pin_hash", ""))
                self.pin_salt = str(data.get("pin_salt", ""))
                self.kill_switch = bool(data.get("kill_switch", False))
                self.live_orders = list(data.get("live_orders") or [])
                cfg = dict(self.config)
                for k, v in (data.get("config") or {}).items():
                    if k in cfg and v is not None:
                        cfg[k] = v
                self.config = cfg
                dec = self._decrypt_secrets(str(data.get("encrypted_secrets", "")))
                for k in self.secrets_plain:
                    if k in dec and dec[k] is not None:
                        self.secrets_plain[k] = str(dec[k])
        except Exception:
            pass

    def has_pin(self) -> bool:
        return bool(self.pin_hash and self.pin_salt)

    def set_pin(self, pin: str) -> None:
        clean = str(pin or "").strip()
        if len(clean) < 4:
            raise ValueError("PIN must be at least 4 characters.")
        with self.lock:
            salt = secrets.token_hex(16)
            dk = hashlib.pbkdf2_hmac("sha256", clean.encode("utf-8"), salt.encode("utf-8"), 120000).hex()
            self.pin_salt = salt
            self.pin_hash = dk
            self._save_vault_locked()

    def verify_pin(self, pin: str) -> Optional[str]:
        with self.lock:
            if not self.has_pin():
                return "no_pin"
            dk = hashlib.pbkdf2_hmac("sha256", str(pin or "").strip().encode("utf-8"), self.pin_salt.encode("utf-8"), 120000).hex()
            if hmac.compare_digest(dk, self.pin_hash):
                tok = secrets.token_urlsafe(32)
                self.sessions[tok] = time.time() + 43200
                return tok
            return None

    def is_authorized(self, request: Request) -> bool:
        if not self.has_pin():
            return True
        tok = request.cookies.get("gd_live_session", "")
        if not tok:
            return False
        exp = self.sessions.get(tok, 0.0)
        return time.time() < exp

    def update_keys(self, payload: Dict[str, Any]) -> None:
        with self.lock:
            for k in self.secrets_plain:
                if k in payload and payload[k] is not None:
                    val = str(payload[k]).strip()
                    if val and not val.startswith("****"):
                        self.secrets_plain[k] = val
            self._save_vault_locked()

    def update_config(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in ("live_enabled", "delta_testnet"):
                if k in payload:
                    self.config[k] = bool(payload[k])
            if "execution_mode" in payload and payload["execution_mode"] in ("DRY_RUN", "LIVE"):
                self.config["execution_mode"] = payload["execution_mode"]
            if "sell_venue" in payload and payload["sell_venue"] in ("SHARK", "COINSWITCH"):
                self.config["sell_venue"] = payload["sell_venue"]
            if "assets" in payload:
                self.config["assets"] = str(payload["assets"]).upper()
            for k in ("min_return_pct", "max_trade_usd", "daily_loss_limit_usd"):
                if k in payload:
                    self.config[k] = safe_float(payload[k], self.config[k])
            for k in ("max_open_trades", "cooldown_sec"):
                if k in payload:
                    self.config[k] = max(1, int(safe_float(payload[k], self.config[k])))
            if "kill_switch" in payload:
                self.kill_switch = bool(payload["kill_switch"])
                if self.kill_switch:
                    self.config["live_enabled"] = False
            self._save_vault_locked()
            return dict(self.config)

    def _mask(self, val: str) -> str:
        if not val:
            return ""
        if len(val) <= 4:
            return "****"
        return "****" + val[-4:]

    def snapshot(self, unlocked: bool = True) -> Dict[str, Any]:
        with self.lock:
            return {
                "pin_required": self.has_pin(),
                "unlocked": unlocked,
                "kill_switch": self.kill_switch,
                "config": dict(self.config),
                "keys_status": {
                    "delta_configured": bool(self.secrets_plain["delta_api_key"] and self.secrets_plain["delta_api_secret"]),
                    "delta_key_masked": self._mask(self.secrets_plain["delta_api_key"]),
                    "coinswitch_configured": bool(self.secrets_plain["coinswitch_api_key"] and self.secrets_plain["coinswitch_api_secret"]),
                    "coinswitch_key_masked": self._mask(self.secrets_plain["coinswitch_api_key"]),
                    "coinswitch_base_url": self.secrets_plain["coinswitch_base_url"],
                    "shark_configured": bool(self.secrets_plain["shark_api_key"] and self.secrets_plain["shark_api_secret"]),
                    "shark_key_masked": self._mask(self.secrets_plain["shark_api_key"]),
                    "shark_base_url": self.secrets_plain["shark_base_url"],
                },
                "live_orders": list(self.live_orders[:100]),
            }

    def test_connections(self) -> Dict[str, Any]:
        with self.lock:
            d_key = self.secrets_plain["delta_api_key"]
            d_sec = self.secrets_plain["delta_api_secret"]
            cs_key = self.secrets_plain["coinswitch_api_key"]
            cs_sec = self.secrets_plain["coinswitch_api_secret"]
            sh_key = self.secrets_plain["shark_api_key"]
            sh_sec = self.secrets_plain["shark_api_secret"]
            sh_url = self.secrets_plain["shark_base_url"].rstrip("/")
            d_base = DELTA_TESTNET_URL if self.config.get("delta_testnet") else DELTA_MAINNET_URL

        results: Dict[str, Any] = {}
        # Delta Exchange India signed balance check
        if d_key and d_sec:
            try:
                ts = str(int(time.time()))
                path = "/v2/wallet/balances"
                sig_payload = "GET" + ts + path
                sig = hmac.new(d_sec.encode("utf-8"), sig_payload.encode("utf-8"), hashlib.sha256).hexdigest()
                r = SESSION.get(
                    d_base + path,
                    headers={"api-key": d_key, "timestamp": ts, "signature": sig},
                    timeout=6.0,
                )
                results["delta"] = {"ok": r.status_code == 200, "status": r.status_code, "detail": r.text[:250]}
            except Exception as exc:
                results["delta"] = {"ok": False, "detail": str(exc)}
        else:
            results["delta"] = {"ok": False, "detail": "Not configured"}

        # Shark Exchange signed check
        if sh_key and sh_sec:
            try:
                ts_ms = str(int(time.time() * 1000))
                qs = f"timestamp={ts_ms}"
                sig = hmac.new(sh_sec.encode("utf-8"), qs.encode("utf-8"), hashlib.sha256).hexdigest()
                r = SESSION.get(
                    f"{sh_url}/v1/account/balance?{qs}&signature={sig}",
                    headers={"X-API-KEY": sh_key},
                    timeout=6.0,
                )
                results["shark"] = {"ok": r.status_code == 200, "status": r.status_code, "detail": r.text[:250]}
            except Exception as exc:
                results["shark"] = {"ok": False, "detail": str(exc)}
        else:
            results["shark"] = {"ok": False, "detail": "Not configured"}

        # CoinSwitch PRO key presence check
        results["coinswitch"] = {
            "ok": bool(cs_key and cs_sec),
            "detail": "API Key & Secret saved securely" if (cs_key and cs_sec) else "Not configured",
        }
        return results


PAPER_ENGINE = PaperTradingEngine()
LIVE_ENGINE = LiveTradingEngine()

_LAST_BG_TICK: Dict[str, Any] = {"ts": 0.0, "errors": []}


def _background_tick_loop() -> None:
    while True:
        try:
            time.sleep(15.0)
            if PAPER_ENGINE.algo_enabled or PAPER_ENGINE.open_positions:
                d_map = fetch_delta_options(SUPPORTED_ASSETS)
                b_map, b_warn = fetch_bybit_options(SUPPORTED_ASSETS)
                PAPER_ENGINE.process_tick(d_map, b_map)
                _LAST_BG_TICK["ts"] = time.time()
                _LAST_BG_TICK["errors"] = b_warn
        except Exception as exc:
            _LAST_BG_TICK["errors"] = [str(exc)]


@asynccontextmanager
async def lifespan(app_instance: FastAPI):
    t = threading.Thread(target=_background_tick_loop, daemon=True)
    t.start()
    yield


app = FastAPI(title="Gold Detector v6 — Scanner, Paper Algo & Live Vault", lifespan=lifespan)


def _run_market_fetch(asset_upper: str, min_return: float, option_type: str, direction: str, only_liquid: bool) -> Dict[str, Any]:
    started = time.time()
    errors: List[str] = []
    delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}
    bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}

    fetch_assets = SUPPORTED_ASSETS if (asset_upper == "ALL" or PAPER_ENGINE.algo_enabled or PAPER_ENGINE.open_positions) else (asset_upper,)

    with ThreadPoolExecutor(max_workers=2) as pool:
        fut_delta = pool.submit(fetch_delta_options, fetch_assets)
        fut_bybit = pool.submit(fetch_bybit_options, fetch_assets)

        try:
            delta_map = fut_delta.result()
        except Exception as exc:
            errors.append(f"Delta API error: {exc}")

        try:
            bybit_map, bybit_warnings = fut_bybit.result()
            errors.extend(bybit_warnings)
        except Exception as exc:
            errors.append(f"Bybit API error: {exc}")

    PAPER_ENGINE.process_tick(delta_map, bybit_map)
    snap = PAPER_ENGINE.snapshot()
    cfg = snap["config"]
    max_trade_inr = snap["equity_inr"] * (float(cfg["max_alloc_pct"]) / 100.0)

    rows = compute_arbitrage_rows(
        delta_map=delta_map,
        bybit_map=bybit_map,
        asset_filter=asset_upper,
        min_return_pct=min_return,
        option_type=option_type.upper(),
        direction=direction,
        only_liquid=only_liquid,
        liquidity_usage_pct=float(cfg["liquidity_usage_pct"]),
        min_qty=float(cfg["min_qty"]),
        max_trade_inr=max_trade_inr,
        delta_rate=float(cfg["delta_rate"]),
        shark_rate=float(cfg["shark_rate"]),
        delta_fee_pct=float(cfg["delta_fee_pct"]),
        delta_fee_cap_pct=float(cfg["delta_fee_cap_pct"]),
        shark_fee_pct=float(cfg["shark_fee_pct"]),
        shark_fee_cap_pct=float(cfg["shark_fee_cap_pct"]),
        gst_pct=float(cfg["gst_pct"]),
    )

    return {
        "timestamp_ist": now_ist_str(),
        "latency_ms": round((time.time() - started) * 1000),
        "delta_contracts": len(delta_map),
        "bybit_contracts": len(bybit_map),
        "matched_opportunities": len(rows),
        "errors": errors,
        "relay_url": get_bybit_relay_url(),
        "rows": rows,
        "paper": snap,
    }


@app.get("/api/scan")
def scan_market(
    asset: str = Query(default="ALL"),
    min_return: float = Query(default=50.0),
    option_type: str = Query(default="ALL"),
    direction: str = Query(default="SELL_COINSWITCH_BUY_DELTA"),
    only_liquid: bool = Query(default=True),
) -> JSONResponse:
    return JSONResponse(_run_market_fetch(asset.upper(), min_return, option_type, direction, only_liquid))


@app.post("/api/relay")
def update_relay(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    url = set_bybit_relay_url(str(payload.get("relay_url", "")))
    PAPER_ENGINE.update_config({"relay_url": url})
    return JSONResponse({"ok": True, "relay_url": url})


@app.get("/api/paper/tick")
def paper_tick() -> JSONResponse:
    res = _run_market_fetch("ALL", 50.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True)
    res.pop("rows", None)
    return JSONResponse(res)


@app.post("/api/paper/config")
def update_paper_config(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    cfg = PAPER_ENGINE.update_config(payload)
    return JSONResponse({"ok": True, "config": cfg, "paper": PAPER_ENGINE.snapshot()})


@app.post("/api/paper/manual")
def open_paper_manual(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    row = payload.get("row") or {}
    qty = payload.get("qty")
    pos, msg = PAPER_ENGINE.open_manual_trade(row, qty)
    return JSONResponse({"ok": pos is not None, "message": msg, "position": pos, "paper": PAPER_ENGINE.snapshot()})


@app.post("/api/paper/close/{trade_id}")
def close_paper_trade(trade_id: str) -> JSONResponse:
    closed = PAPER_ENGINE.close_trade_by_id(trade_id)
    return JSONResponse({"ok": closed is not None, "closed": closed, "paper": PAPER_ENGINE.snapshot()})


@app.get("/api/paper/trade/{trade_id}")
def get_paper_trade(trade_id: str) -> JSONResponse:
    tr = PAPER_ENGINE.get_trade_by_id(trade_id)
    if tr is None:
        return JSONResponse({"ok": False, "error": "Trade not found"}, status_code=404)
    return JSONResponse({"ok": True, "trade": tr})


@app.post("/api/paper/trade/{trade_id}/note")
def save_paper_note(trade_id: str, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok = PAPER_ENGINE.update_trade_note(trade_id, str(payload.get("note", "")))
    return JSONResponse({"ok": ok})


@app.post("/api/paper/telegram/test")
def test_telegram() -> JSONResponse:
    cfg = PAPER_ENGINE.config
    tok = cfg.get("tg_token", "")
    cid = cfg.get("tg_chat_id", "")
    if not tok or not cid:
        return JSONResponse({"ok": False, "error": "Enter Telegram Bot Token & Chat ID first."})
    _send_telegram(tok, cid, "✅ Gold Detector v6 Telegram Alerts Connected!")
    return JSONResponse({"ok": True})


@app.post("/api/paper/reset")
def reset_paper_account(payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    cap = safe_float(payload.get("starting_capital_inr"), 100000.0)
    PAPER_ENGINE.reset(starting_capital_inr=max(1000.0, cap))
    return JSONResponse({"ok": True, "paper": PAPER_ENGINE.snapshot()})


@app.get("/api/paper/export")
def export_paper_csv() -> PlainTextResponse:
    snap = PAPER_ENGINE.snapshot()
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "ID", "Opened At (IST)", "Closed At (IST)", "Reason", "Mode", "Asset", "Type", "Strike", "Expiry",
        "Qty", "Entry Buy ($)", "Entry Sell ($)", "Exit Delta ($)", "Exit Shark ($)",
        "Total Fees ($)", "Realized ($)", "Realized (INR)", "Max Profit MFE (INR)", "Max DD MAE (INR)", "Note",
    ])
    for t in snap["closed_trades"]:
        writer.writerow([
            t["id"], t["opened_at"], t["closed_at"], t["reason"], t["mode"], t["asset"], t["type"],
            t["strike"], t["expiry"], t["qty"], t["entry_buy_usd"], t["entry_sell_usd"],
            t["exit_delta_usd"], t["exit_shark_usd"], t.get("total_fees_usd", 0),
            t["realized_usd"], t["realized_inr"], t.get("max_profit_inr", 0), t.get("max_drawdown_inr", 0), t.get("note", ""),
        ])
    return PlainTextResponse(output.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=paper_trades.csv"})


@app.get("/api/live/status")
def live_status(request: Request) -> JSONResponse:
    unlocked = LIVE_ENGINE.is_authorized(request)
    if not unlocked:
        return JSONResponse({"pin_required": True, "unlocked": False})
    return JSONResponse(LIVE_ENGINE.snapshot(unlocked=True))


@app.post("/api/live/pin/set")
def live_set_pin(request: Request, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    if LIVE_ENGINE.has_pin() and not LIVE_ENGINE.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Unlock with current PIN first."}, status_code=403)
    try:
        LIVE_ENGINE.set_pin(str(payload.get("pin", "")))
        tok = LIVE_ENGINE.verify_pin(str(payload.get("pin", "")))
        resp = JSONResponse({"ok": True, "live": LIVE_ENGINE.snapshot(unlocked=True)})
        if tok and tok != "no_pin":
            resp.set_cookie("gd_live_session", tok, httponly=True, samesite="lax", max_age=43200)
        return resp
    except ValueError as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)


@app.post("/api/live/pin/verify")
def live_verify_pin(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    tok = LIVE_ENGINE.verify_pin(str(payload.get("pin", "")))
    if not tok:
        return JSONResponse({"ok": False, "error": "Incorrect PIN."}, status_code=403)
    resp = JSONResponse({"ok": True, "live": LIVE_ENGINE.snapshot(unlocked=True)})
    if tok != "no_pin":
        resp.set_cookie("gd_live_session", tok, httponly=True, samesite="lax", max_age=43200)
    return resp


@app.post("/api/live/keys")
def live_save_keys(request: Request, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    if not LIVE_ENGINE.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Locked"}, status_code=403)
    LIVE_ENGINE.update_keys(payload)
    return JSONResponse({"ok": True, "live": LIVE_ENGINE.snapshot(unlocked=True)})


@app.post("/api/live/config")
def live_save_config(request: Request, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    if not LIVE_ENGINE.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Locked"}, status_code=403)
    LIVE_ENGINE.update_config(payload)
    return JSONResponse({"ok": True, "live": LIVE_ENGINE.snapshot(unlocked=True)})


@app.post("/api/live/test")
def live_test_conn(request: Request) -> JSONResponse:
    if not LIVE_ENGINE.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Locked"}, status_code=403)
    return JSONResponse({"ok": True, "results": LIVE_ENGINE.test_connections()})

SHARED_CSS = """
  :root {
    --bg: #0b0f17; --card: #131a26; --border: #232d40; --text: #e6edf7;
    --muted: #8b9bb4; --gold: #f5b731; --green: #22c55e; --red: #ef4444; --blue: #3b82f6;
  }
  * { box-sizing: border-box; }
  body { margin: 0; padding: 18px; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); }
  .container { max-width: 1460px; margin: 0 auto; }
  header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px; margin-bottom: 16px; padding-bottom: 12px; border-bottom: 1px solid var(--border); }
  h1 { margin: 0; font-size: 20px; display: flex; align-items: center; gap: 10px; }
  .nav { display: flex; gap: 8px; flex-wrap: wrap; }
  .nav a { text-decoration: none; color: var(--muted); border: 1px solid var(--border); background: #0e1420; padding: 7px 14px; border-radius: 7px; font-size: 13px; font-weight: 600; }
  .nav a.active { background: var(--gold); color: #111; border-color: var(--gold); }
  .status { font-size: 12.5px; color: var(--muted); display: flex; gap: 14px; align-items: center; flex-wrap: wrap; }
  .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--green); display: inline-block; }
  .dot.paused { background: var(--muted); }
  .card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 15px; margin-bottom: 16px; }
  .controls { display: flex; flex-wrap: wrap; gap: 10px; align-items: end; margin-bottom: 12px; }
  .field { display: flex; flex-direction: column; gap: 4px; font-size: 12px; color: var(--muted); }
  input, select, button, textarea { background: #0e1420; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 6px 9px; font-size: 13px; }
  button { cursor: pointer; font-weight: 600; }
  button.primary { background: var(--gold); color: #111; border-color: var(--gold); }
  button.toggle-on { background: rgba(34, 197, 94, 0.18); border-color: var(--green); color: var(--green); }
  button.danger { background: rgba(239, 68, 68, 0.18); border-color: var(--red); color: #fca5a5; }
  button.mini { padding: 4px 8px; font-size: 11px; }
  table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
  th, td { padding: 8px 6px; text-align: left; border-bottom: 1px solid var(--border); }
  th { color: var(--muted); font-weight: 600; font-size: 11.5px; text-transform: uppercase; }
  tr:hover { background: rgba(255,255,255,0.03); }
  .pill-call { color: #38bdf8; font-weight: 600; }
  .pill-put { color: #f472b6; font-weight: 600; }
  .asset-btc { color: #f7931a; font-weight: 700; }
  .asset-eth { color: #818cf8; font-weight: 700; }
  .asset-xaut { color: var(--gold); font-weight: 700; }
  .tier-good { color: var(--green); font-weight: 700; }
  .tier-mod { color: var(--gold); font-weight: 700; }
  .tier-thin { color: var(--red); font-weight: 700; }
  .ret-high { color: var(--green); font-weight: 700; }
  .ret-neg { color: var(--red); }
  .divider { border-top: 1px solid var(--border); margin: 10px 0; }
  .error-banner { background: rgba(239, 68, 68, 0.15); border: 1px solid var(--red); color: #fca5a5; padding: 10px; border-radius: 8px; margin-bottom: 12px; font-size: 13px; display: none; }
  .relay-banner { background: rgba(59, 130, 246, 0.14); border: 1px solid var(--blue); color: #bfdbfe; padding: 10px; border-radius: 8px; margin-bottom: 12px; font-size: 13px; display: none; }
  .toast { background: rgba(34, 197, 94, 0.15); border: 1px solid var(--green); color: #86efac; padding: 10px; border-radius: 8px; margin-bottom: 12px; font-size: 13px; display: none; }
"""

SCANNER_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Live Scanner</title>
  <style>{SHARED_CSS}
    .grid {{ display: grid; grid-template-columns: 1fr 410px; gap: 16px; align-items: start; }}
    @media (max-width: 1120px) {{ .grid {{ grid-template-columns: 1fr; }} }}
    .math-table {{ width: 100%; border-collapse: collapse; font-size: 12.5px; margin-top: 6px; }}
    .math-table th, .math-table td {{ padding: 6px 4px; border-bottom: 1px solid var(--border); }}
    .math-table th {{ color: var(--muted); font-size: 11px; }}
    .math-table td:nth-child(2), .math-table td:nth-child(3),
    .math-table th:nth-child(2), .math-table th:nth-child(3) {{ text-align: right; }}
    .formula-hint {{ font-size: 11px; color: var(--muted); display: block; }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:18px; flex-wrap:wrap;">
        <h1>Gold Detector v6</h1>
        <div class="nav">
          <a href="/" class="active">1. Live Scanner</a>
          <a href="/paper">2. Paper Trading Algo</a>
          <a href="/live">3. Live Algo & API Vault</a>
        </div>
      </div>
      <div class="status">
        <span><span id="liveDot" class="dot"></span> <span id="statusText">Live (1s)</span></span>
        <span id="metaStats">Contracts: —</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>
    <div id="relayBanner" class="relay-banner">
      <strong>Bybit 403 Fix (Cloudflare Worker Relay):</strong>
      <div style="display:flex; gap:8px; margin-top:6px; flex-wrap:wrap;">
        <input id="relayUrlInput" type="text" placeholder="https://your-worker.workers.dev/" style="flex:1; min-width:260px;" />
        <button class="primary" onclick="saveRelay()">Save &amp; Retry</button>
      </div>
    </div>
    <div id="toastBanner" class="toast"></div>

    <div class="grid">
      <div class="card">
        <div class="controls">
          <div class="field"><label>Asset</label>
            <select id="assetFilter">
              <option value="ALL">All (BTC + ETH + Gold)</option>
              <option value="BTC">BTC Only</option>
              <option value="ETH">ETH Only</option>
              <option value="XAUT">Gold (XAUT) Only</option>
            </select>
          </div>
          <div class="field"><label>Min Return (%)</label><input id="minReturn" type="number" value="50" step="10" style="width:90px;" /></div>
          <div class="field"><label>Option Type</label>
            <select id="optionType">
              <option value="ALL">All</option>
              <option value="CALL">Call</option>
              <option value="PUT">Put</option>
            </select>
          </div>
          <div class="field"><label>Direction</label>
            <select id="direction">
              <option value="SELL_COINSWITCH_BUY_DELTA">Sell CoinSwitch/Shark (1:30 PM) → Buy Delta (5:30 PM)</option>
              <option value="SELL_DELTA_BUY_COINSWITCH">Sell Delta → Buy CoinSwitch/Shark</option>
            </select>
          </div>
          <div class="field"><label>Liquidity</label>
            <select id="onlyLiquid">
              <option value="true">Active Bid &amp; Ask</option>
              <option value="false">All Matches</option>
            </select>
          </div>
          <button id="toggleLiveBtn" class="toggle-on" onclick="toggleLive()">Pause</button>
          <button class="primary" onclick="fetchScan()">Refresh</button>
        </div>

        <div style="overflow-x:auto;">
          <table>
            <thead>
              <tr>
                <th>Asset</th><th>Contract</th><th>Buy (Delta)</th><th>Sell (CS/Shark)</th>
                <th>Spread ($)</th><th>Net ($/unit)</th><th>Return %</th><th>Book Depth</th><th>Tier</th><th>Trade Qty</th><th>Action</th>
              </tr>
            </thead>
            <tbody id="rowsBody"><tr><td colspan="11" style="text-align:center;color:var(--muted);">Loading live options...</td></tr></tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:8px;">
          <strong style="font-size:15px;">Step-by-Step USD &amp; INR Math</strong>
          <span id="calcSymbol" style="font-size:12px; color:var(--gold);">Select a row</span>
        </div>

        <div class="controls">
          <div class="field"><label>Qty (Base Units)</label><input id="calcQty" type="number" value="0.01" step="0.01" min="0.01" style="width:90px;" oninput="recalc()" /></div>
          <div class="field"><label>Delta ₹/USD</label><input id="calcDeltaRate" type="number" value="85" step="0.5" style="width:80px;" oninput="recalc()" /></div>
          <div class="field"><label>Shark ₹/USDT</label><input id="calcSharkRate" type="number" value="102" step="0.5" style="width:80px;" oninput="recalc()" /></div>
          <div class="field"><label>Buy ($)</label><input id="calcBuy" type="number" value="0" step="0.5" style="width:80px;" oninput="recalc()" /></div>
          <div class="field"><label>Sell ($)</label><input id="calcSell" type="number" value="0" step="0.5" style="width:80px;" oninput="recalc()" /></div>
        </div>
        <div style="font-size:11.5px; color:var(--muted); margin-bottom:8px;" id="calcLotsInfo">Delta: — lots | CoinSwitch: — lots | Bottleneck: —</div>

        <table class="math-table">
          <thead><tr><th>Line Item</th><th>USD ($)</th><th>INR (₹)</th></tr></thead>
          <tbody>
            <tr><td>Buy Option (Delta)<span class="formula-hint">Buy Price × Qty × ₹85</span></td><td id="mBuyUsd">—</td><td id="mBuyInr">—</td></tr>
            <tr><td>Sell Option (CS/Shark)<span class="formula-hint">Sell Price × Qty × ₹102</span></td><td id="mSellUsd">—</td><td id="mSellInr">—</td></tr>
            <tr><td>Delta Entry Fee<span class="formula-hint">min(0.01% Spot, 3.5% Prem) + 18% GST</span></td><td id="mFeeDUsd">—</td><td id="mFeeDInr">—</td></tr>
            <tr><td>Shark Entry Fee<span class="formula-hint">min(0.012% Spot, 12.5% Prem) + 18% GST</span></td><td id="mFeeSUsd">—</td><td id="mFeeSInr">—</td></tr>
            <tr><td>FX Rate Bonus<span class="formula-hint">Net Sell USD × (₹102 − ₹85)</span></td><td>—</td><td id="mFxInr" style="color:var(--gold);">—</td></tr>
            <tr style="font-weight:700;"><td>Net Expected Profit</td><td id="mNetUsd">—</td><td id="mNetInr">—</td></tr>
          </tbody>
        </table>

        <div class="divider"></div>
        <div style="display:flex; gap:8px; align-items:center; justify-content:space-between;">
          <button class="primary" style="flex:1;" onclick="openSelectedPaper()">Open Paper Trade with This Qty</button>
          <a href="/paper" style="color:var(--gold); font-size:12.5px; font-weight:600; text-decoration:none;">View Paper Algo →</a>
        </div>
      </div>
    </div>
  </div>

  <script>
    let isLive = true, timer = null, lastRows = [], selectedRow = null, spotSelected = 0;
    const fmt = (n, d=2) => Number(n || 0).toLocaleString("en-IN", {{ minimumFractionDigits: d, maximumFractionDigits: d }});

    function showToast(msg) {{
      const t = document.getElementById("toastBanner");
      t.textContent = msg; t.style.display = "block";
      setTimeout(() => {{ t.style.display = "none"; }}, 4000);
    }}

    async function saveRelay() {{
      const url = document.getElementById("relayUrlInput").value.trim();
      await fetch("/api/relay", {{ method: "POST", headers: {{ "Content-Type": "application/json" }}, body: JSON.stringify({{ relay_url: url }}) }});
      showToast("Relay URL saved.");
      fetchScan();
    }}

    function toggleLive() {{
      isLive = !isLive;
      const btn = document.getElementById("toggleLiveBtn");
      document.getElementById("liveDot").className = isLive ? "dot" : "dot paused";
      document.getElementById("statusText").textContent = isLive ? "Live (1s)" : "Paused";
      btn.textContent = isLive ? "Pause" : "Resume";
      btn.className = isLive ? "toggle-on" : "";
      if (isLive) scheduleNext(); else if (timer) clearTimeout(timer);
    }}
    function scheduleNext() {{ if (timer) clearTimeout(timer); if (isLive) timer = setTimeout(fetchScan, 1000); }}

    function selectRow(idx) {{
      selectedRow = lastRows[idx];
      if (!selectedRow) return;
      spotSelected = Number(selectedRow.spot || 0);
      document.getElementById("calcSymbol").textContent = `${{selectedRow.asset}} ${{selectedRow.expiry}} $${{selectedRow.strike}} ${{selectedRow.type}}`;
      document.getElementById("calcBuy").value = selectedRow.buy_price;
      document.getElementById("calcSell").value = selectedRow.sell_price;
      document.getElementById("calcQty").value = selectedRow.suggested_qty > 0 ? selectedRow.suggested_qty : 0.01;
      recalc();
    }}

    function calcFee(optPx, spot, qty, pct, capPct, gstPct) {{
      if (qty <= 0 || optPx <= 0) return 0;
      const nFee = (pct / 100) * Math.max(0, spot);
      const cFee = (capPct / 100) * optPx;
      const base = spot > 0 ? Math.min(nFee, cFee) : cFee;
      return base * qty * (1 + gstPct / 100);
    }}

    function recalc() {{
      const qty = Math.max(0.01, parseFloat(document.getElementById("calcQty").value) || 0.01);
      const dRate = parseFloat(document.getElementById("calcDeltaRate").value) || 85;
      const sRate = parseFloat(document.getElementById("calcSharkRate").value) || 102;
      const buyP = parseFloat(document.getElementById("calcBuy").value) || 0;
      const sellP = parseFloat(document.getElementById("calcSell").value) || 0;

      const buyUsd = buyP * qty, sellUsd = sellP * qty;
      const feeDUsd = calcFee(buyP, spotSelected, qty, 0.010, 3.5, 18.0);
      const feeSUsd = calcFee(sellP, spotSelected, qty, 0.012, 12.5, 18.0);
      const netUsd = (sellUsd - buyUsd) - (feeDUsd + feeSUsd);

      const buyInr = buyUsd * dRate, sellInr = sellUsd * sRate;
      const feeDInr = feeDUsd * dRate, feeSInr = feeSUsd * sRate;
      const fxInr = (sellUsd - feeSUsd) * (sRate - dRate);
      const netInr = (sellInr - feeSInr) - (buyInr + feeDInr);

      document.getElementById("mBuyUsd").textContent = "$" + fmt(buyUsd);
      document.getElementById("mBuyInr").textContent = "₹" + fmt(buyInr);
      document.getElementById("mSellUsd").textContent = "$" + fmt(sellUsd);
      document.getElementById("mSellInr").textContent = "₹" + fmt(sellInr);
      document.getElementById("mFeeDUsd").textContent = "$" + fmt(feeDUsd, 3);
      document.getElementById("mFeeDInr").textContent = "₹" + fmt(feeDInr);
      document.getElementById("mFeeSUsd").textContent = "$" + fmt(feeSUsd, 3);
      document.getElementById("mFeeSInr").textContent = "₹" + fmt(feeSInr);
      document.getElementById("mFxInr").textContent = "₹" + fmt(fxInr);

      const nu = document.getElementById("mNetUsd"), ni = document.getElementById("mNetInr");
      nu.textContent = (netUsd >= 0 ? "+$" : "-$") + fmt(Math.abs(netUsd));
      ni.textContent = (netInr >= 0 ? "+₹" : "-₹") + fmt(Math.abs(netInr));
      nu.style.color = netUsd >= 0 ? "var(--green)" : "var(--red)";
      ni.style.color = netInr >= 0 ? "var(--green)" : "var(--red)";

      if (selectedRow) {{
        const mult = selectedRow.asset === "BTC" ? 1000 : 100;
        const dLots = Math.round(qty * mult);
        document.getElementById("calcLotsInfo").textContent =
          `Delta: ${{dLots}} lots | CoinSwitch: ${{Math.round(dLots / 10)}} lots | Bottleneck: ${{selectedRow.bottleneck_units}} (${{selectedRow.liquidity_tier}})`;
      }}
    }}

    async function openPaperForRow(idx) {{
      const row = lastRows[idx];
      if (!row) return;
      const res = await fetch("/api/paper/manual", {{
        method: "POST", headers: {{ "Content-Type": "application/json" }},
        body: JSON.stringify({{ row, qty: row.suggested_qty > 0 ? row.suggested_qty : 0.01 }}),
      }});
      const data = await res.json();
      if (data.ok) showToast(`Opened Paper Trade: ${{row.asset}} $${{row.strike}} ${{row.type}} (Qty ${{data.position.qty}})`);
      else showToast("Paper Trade failed: " + (data.message || "Error"));
    }}

    async function openSelectedPaper() {{
      if (!selectedRow) return showToast("Select a row first.");
      const qty = parseFloat(document.getElementById("calcQty").value) || 0.01;
      const res = await fetch("/api/paper/manual", {{
        method: "POST", headers: {{ "Content-Type": "application/json" }},
        body: JSON.stringify({{ row: selectedRow, qty }}),
      }});
      const data = await res.json();
      if (data.ok) showToast(`Opened Paper Trade: ${{selectedRow.asset}} $${{selectedRow.strike}} ${{selectedRow.type}} (Qty ${{qty}})`);
      else showToast("Paper Trade failed: " + (data.message || "Error"));
    }}

    async function fetchScan() {{
      try {{
        const qs = new URLSearchParams({{
          asset: document.getElementById("assetFilter").value,
          min_return: document.getElementById("minReturn").value || 0,
          option_type: document.getElementById("optionType").value,
          direction: document.getElementById("direction").value,
          only_liquid: document.getElementById("onlyLiquid").value,
        }});
        const res = await fetch("/api/scan?" + qs.toString());
        const data = await res.json();
        lastRows = data.rows || [];

        if (data.relay_url && !document.getElementById("relayUrlInput").value) {{
          document.getElementById("relayUrlInput").value = data.relay_url;
        }}

        const eb = document.getElementById("errorBanner");
        const rb = document.getElementById("relayBanner");
        if (data.errors && data.errors.length) {{
          eb.style.display = "block"; eb.textContent = data.errors.join(" | ");
          rb.style.display = data.errors.some(e => e.includes("403")) ? "block" : "none";
        }} else {{
          eb.style.display = "none"; rb.style.display = "none";
        }}

        document.getElementById("metaStats").textContent = `Delta: ${{data.delta_contracts}} | Bybit: ${{data.bybit_contracts}} | Matches: ${{data.matched_opportunities}} | ${{data.latency_ms}}ms`;
        document.getElementById("lastUpdate").textContent = data.timestamp_ist || "—";

        const body = document.getElementById("rowsBody");
        if (!lastRows.length) {{
          body.innerHTML = '<tr><td colspan="11" style="text-align:center;color:var(--muted);">No opportunities match your filter right now.</td></tr>';
        }} else {{
          body.innerHTML = lastRows.map((r, i) => `
            <tr onclick="selectRow(${{i}})" style="cursor:pointer;">
              <td class="asset-${{r.asset.toLowerCase()}}">${{r.asset}}</td>
              <td><span class="pill-${{r.type.toLowerCase()}}">${{r.type}}</span> $${{fmt(r.strike, 0)}} <span style="color:var(--muted);font-size:11px;">(${{r.expiry}})</span></td>
              <td>$${{fmt(r.buy_price)}}</td>
              <td>$${{fmt(r.sell_price)}}</td>
              <td>$${{fmt(r.spread_usd)}}</td>
              <td class="${{r.net_spread_usd >= 0 ? 'ret-high' : 'ret-neg'}}">$${{fmt(r.net_spread_usd)}}</td>
              <td class="${{r.return_pct >= 0 ? 'ret-high' : 'ret-neg'}}">${{fmt(r.return_pct)}}%</td>
              <td style="font-size:11.5px;color:var(--muted);">D:${{fmt(r.delta_units)}} / B:${{fmt(r.bybit_units)}}</td>
              <td class="tier-${{r.liquidity_tier === 'GOOD' ? 'good' : (r.liquidity_tier === 'MODERATE' ? 'mod' : 'thin')}}">${{r.liquidity_tier}}</td>
              <td><strong>${{r.suggested_qty}}</strong></td>
              <td><button class="mini primary" onclick="event.stopPropagation(); openPaperForRow(${{i}})">Paper</button></td>
            </tr>`).join("");
          if (!selectedRow && lastRows.length) selectRow(0);
        }}
      }} catch (e) {{
        console.error(e);
      }} finally {{
        scheduleNext();
      }}
    }}

    ["assetFilter", "minReturn", "optionType", "direction", "onlyLiquid"].forEach(id => {{
      document.getElementById(id).addEventListener("change", fetchScan);
    }});
    fetchScan();
  </script>
</body>
</html>"""

PAPER_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Paper Trading Algo &amp; Graphs</title>
  <style>{SHARED_CSS}
    .kpi-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 12px; margin-bottom: 16px; }}
    .kpi {{ background: #0e1420; border: 1px solid var(--border); border-radius: 8px; padding: 12px; }}
    .kpi-label {{ font-size: 11px; color: var(--muted); text-transform: uppercase; }}
    .kpi-val {{ font-size: 18px; font-weight: 700; margin-top: 4px; }}
    .kpi-sub {{ font-size: 11.5px; color: var(--muted); margin-top: 2px; }}
    .chart-box {{ position: relative; background: #0b101b; border: 1px solid var(--border); border-radius: 8px; padding: 10px; }}
    .modal-bg {{ position: fixed; inset: 0; background: rgba(0,0,0,0.75); display: none; align-items: center; justify-content: center; z-index: 999; padding: 16px; }}
    .modal-card {{ background: var(--card); border: 1px solid var(--border); border-radius: 12px; max-width: 920px; width: 100%; max-height: 92vh; overflow-y: auto; padding: 18px; }}
    .modal-kpis {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 10px; margin: 12px 0; }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:18px; flex-wrap:wrap;">
        <h1>Gold Detector v6 — Paper Algo</h1>
        <div class="nav">
          <a href="/">1. Live Scanner</a>
          <a href="/paper" class="active">2. Paper Trading Algo</a>
          <a href="/live">3. Live Algo &amp; API Vault</a>
        </div>
      </div>
      <div class="status">
        <span><span id="liveDot" class="dot"></span> <span id="statusText">Ticking (2s)</span></span>
        <span id="mtmBadge" style="color:var(--gold); font-weight:600;">MTM: Mark Price</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>
    <div id="toastBanner" class="toast"></div>

    <div class="kpi-grid">
      <div class="kpi"><div class="kpi-label">Total Equity</div><div class="kpi-val" id="kEquity">—</div><div class="kpi-sub" id="kEquityUsd">—</div></div>
      <div class="kpi"><div class="kpi-label">Realized P&amp;L</div><div class="kpi-val" id="kRealized">—</div><div class="kpi-sub" id="kRealizedUsd">—</div></div>
      <div class="kpi"><div class="kpi-label">Unrealized P&amp;L</div><div class="kpi-val" id="kUnrealized">—</div><div class="kpi-sub" id="kUnrealizedUsd">—</div></div>
      <div class="kpi"><div class="kpi-label">Delta / Shark Cash</div><div class="kpi-val" id="kCash" style="font-size:14px;">—</div><div class="kpi-sub" id="kCashUsd">—</div></div>
      <div class="kpi"><div class="kpi-label">Win Rate / PF</div><div class="kpi-val" id="kWinRate">—</div><div class="kpi-sub" id="kPF">—</div></div>
      <div class="kpi"><div class="kpi-label">Max Portfolio DD</div><div class="kpi-val" id="kMaxDD" style="color:var(--red);">—</div><div class="kpi-sub" id="kMfeMae">—</div></div>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:10px;">
        <strong style="font-size:15px;">Algo Rules, MTM Mode &amp; Real Exchange Fees</strong>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button id="algoToggleBtn" onclick="toggleAlgo()">Paper Algo: OFF</button>
          <button class="primary" onclick="saveConfig()">Apply Settings</button>
          <button class="danger" onclick="resetAccount()">Reset ₹1L</button>
          <a href="/api/paper/export" style="text-decoration:none;"><button>Export CSV</button></a>
        </div>
      </div>

      <div class="controls">
        <div class="field"><label>Assets</label>
          <select id="algoAssets">
            <option value="ALL">All (BTC + ETH + Gold)</option>
            <option value="BTC">BTC Only</option>
            <option value="ETH">ETH Only</option>
            <option value="XAUT">Gold (XAUT) Only</option>
          </select>
        </div>
        <div class="field"><label>Min Return (%)</label><input id="algoMinRet" type="number" step="5" style="width:85px;" /></div>
        <div class="field"><label>Max Open</label><input id="algoMaxTrades" type="number" min="1" style="width:75px;" /></div>
        <div class="field"><label>Max Cap/Trade (%)</label><input id="algoMaxAlloc" type="number" step="5" style="width:95px;" /></div>
        <div class="field"><label>Book Usage (%)</label><input id="algoLiqPct" type="number" step="5" style="width:85px;" /></div>
        <div class="field"><label>Min Qty</label><input id="algoMinQty" type="number" step="0.01" style="width:75px;" /></div>
        <div class="field"><label>Delta ₹/$</label><input id="algoDRate" type="number" step="0.5" style="width:75px;" /></div>
        <div class="field"><label>Shark ₹/$</label><input id="algoSRate" type="number" step="0.5" style="width:75px;" /></div>
        <div class="field"><label>Live Unrealized P&amp;L (MTM Mode)</label>
          <select id="algoMtmMode" onchange="saveMtmQuick()">
            <option value="MARK_PRICE">Exchange Mark Price (No Fake Spread Loss)</option>
            <option value="LIQUIDATION_BID_ASK">Worst-Case Liquidation (Bid / Ask)</option>
          </select>
        </div>
      </div>

      <div class="controls" style="margin-bottom:4px;">
        <div class="field"><label>Delta Fee % (Notional)</label><input id="algoDFeePct" type="number" step="0.001" style="width:105px;" /></div>
        <div class="field"><label>Delta Cap % (Prem)</label><input id="algoDFeeCap" type="number" step="0.5" style="width:105px;" /></div>
        <div class="field"><label>Shark Fee % (Notional)</label><input id="algoSFeePct" type="number" step="0.001" style="width:105px;" /></div>
        <div class="field"><label>Shark Cap % (Prem)</label><input id="algoSFeeCap" type="number" step="0.5" style="width:105px;" /></div>
        <div class="field"><label>GST (%)</label><input id="algoGst" type="number" step="1" style="width:70px;" /></div>
        <div class="field"><label>Telegram Bot Token</label><input id="tgToken" type="password" placeholder="Optional" style="width:160px;" /></div>
        <div class="field"><label>Telegram Chat ID</label><input id="tgChat" type="text" placeholder="Optional" style="width:120px;" /></div>
        <button onclick="testTelegram()">Test TG</button>
      </div>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:8px;">
        <strong style="font-size:15px;">Portfolio Cumulative P&amp;L &amp; Drawdown (All Ended Trades)</strong>
        <span id="portHoverInfo" style="font-size:12px; color:var(--gold);">Hover or tap graph to inspect Trade #, Time, P&amp;L &amp; DD</span>
      </div>
      <div class="chart-box">
        <svg id="portfolioSvg" viewBox="0 0 1000 220" style="width:100%; height:220px; display:block;"></svg>
      </div>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:8px;">
        <strong style="font-size:15px;">Open Paper Positions (<span id="openCount">0</span>)</strong>
      </div>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Opened At (IST)</th><th>Asset</th><th>Contract</th><th>Mode</th><th>Qty</th>
              <th>Entry (D / CS)</th><th>Live (D / CS)</th><th>Fees ($)</th><th>Unrealized (₹ / $)</th><th>MFE / MAE</th><th>Actions</th>
            </tr>
          </thead>
          <tbody id="openBody"><tr><td colspan="11" style="text-align:center;color:var(--muted);">No open paper positions.</td></tr></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:8px;">
        <strong style="font-size:15px;">Ended Paper Trades History (<span id="closedCount">0</span>)</strong>
        <div style="display:flex; gap:8px;">
          <select id="histAssetFilter" onchange="renderClosedTable()">
            <option value="ALL">All Assets</option>
            <option value="BTC">BTC</option><option value="ETH">ETH</option><option value="XAUT">XAUT</option>
          </select>
          <select id="histOutcomeFilter" onchange="renderClosedTable()">
            <option value="ALL">All Outcomes</option>
            <option value="WIN">Wins Only</option><option value="LOSS">Losses Only</option>
          </select>
        </div>
      </div>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Opened At (IST)</th><th>Closed At (IST)</th><th>Reason</th><th>Asset</th><th>Contract</th>
              <th>Qty</th><th>Entry (D/CS)</th><th>Exit (D/CS)</th><th>Fees ($)</th><th>Realized (₹ / $)</th><th>Graph &amp; Notes</th>
            </tr>
          </thead>
          <tbody id="closedBody"><tr><td colspan="11" style="text-align:center;color:var(--muted);">No ended trades yet.</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- Per-Trade Graph & Notes Modal -->
  <div id="tradeModal" class="modal-bg" onclick="if(event.target===this) closeTradeModal()">
    <div class="modal-card">
      <div style="display:flex; justify-content:space-between; align-items:center; gap:10px;">
        <div>
          <strong id="mTitle" style="font-size:16px;">Trade Timeline</strong>
          <div id="mSub" style="font-size:12px; color:var(--muted); margin-top:2px;">—</div>
        </div>
        <button class="danger" onclick="closeTradeModal()">✕ Close</button>
      </div>

      <div style="display:flex; justify-content:space-between; align-items:center; margin:12px 0 8px; flex-wrap:wrap; gap:8px;">
        <div style="display:flex; gap:8px;">
          <button id="tabPnlBtn" class="primary" onclick="setModalChartTab('PNL')">P&amp;L Curve (₹ &amp; $)</button>
          <button id="tabPxBtn" onclick="setModalChartTab('PRICES')">Option Prices (Delta vs Bybit/Shark $)</button>
        </div>
        <span id="mPointsBadge" style="font-size:12px; color:var(--muted);">0 points stored</span>
      </div>

      <div class="chart-box">
        <svg id="tradeSvg" viewBox="0 0 860 250" style="width:100%; height:250px; display:block;"></svg>
        <div id="mHoverReadout" style="font-size:12px; color:var(--gold); margin-top:6px; min-height:18px;">Hover or tap chart to inspect Time, P&amp;L, and Prices</div>
      </div>

      <div class="modal-kpis">
        <div class="kpi"><div class="kpi-label">Entry Prices (D / CS)</div><div class="kpi-val" id="mEntryPx" style="font-size:15px;">—</div><div class="kpi-sub" id="mEntrySpot">—</div></div>
        <div class="kpi"><div class="kpi-label">Max Profit (MFE)</div><div class="kpi-val" id="mMfe" style="font-size:15px; color:var(--green);">—</div><div class="kpi-sub" id="mMfeAt">—</div></div>
        <div class="kpi"><div class="kpi-label">Max Drawdown (MAE)</div><div class="kpi-val" id="mMae" style="font-size:15px; color:var(--red);">—</div><div class="kpi-sub" id="mMaeAt">—</div></div>
        <div class="kpi"><div class="kpi-label" id="mFinalLbl">Current / Final P&amp;L</div><div class="kpi-val" id="mFinalVal" style="font-size:15px;">—</div><div class="kpi-sub" id="mFinalSub">—</div></div>
      </div>

      <div class="field" style="margin-top:10px;">
        <label>Trade Strategy Notes (Saved to Server Disk):</label>
        <div style="display:flex; gap:8px; margin-top:4px;">
          <textarea id="mNoteInput" rows="2" style="flex:1;" placeholder="e.g., Entered 14h before expiry; Mark Price MTM stayed steady..."></textarea>
          <button class="primary" onclick="saveTradeNote()">Save Note</button>
        </div>
      </div>
    </div>
  </div>

  <script>
    let latestPaper = null, configLoaded = false, currentModalTrade = null, modalChartTab = "PNL";
    const fmt = (n, d=2) => Number(n || 0).toLocaleString("en-IN", {{ minimumFractionDigits: d, maximumFractionDigits: d }});
    const fmtSigned = (n, sym="₹", d=2) => (n >= 0 ? "+" : "-") + sym + fmt(Math.abs(n), d);

    function showToast(msg) {{
      const t = document.getElementById("toastBanner");
      t.textContent = msg; t.style.display = "block";
      setTimeout(() => {{ t.style.display = "none"; }}, 3500);
    }}

    function populateConfigInputs(cfg) {{
      if (configLoaded || !cfg) return;
      document.getElementById("algoAssets").value = cfg.assets || "ALL";
      document.getElementById("algoMinRet").value = cfg.min_return_pct ?? 50;
      document.getElementById("algoMaxTrades").value = cfg.max_open_trades ?? 3;
      document.getElementById("algoMaxAlloc").value = cfg.max_alloc_pct ?? 20;
      document.getElementById("algoLiqPct").value = cfg.liquidity_usage_pct ?? 50;
      document.getElementById("algoMinQty").value = cfg.min_qty ?? 0.01;
      document.getElementById("algoDRate").value = cfg.delta_rate ?? 85;
      document.getElementById("algoSRate").value = cfg.shark_rate ?? 102;
      document.getElementById("algoMtmMode").value = cfg.mtm_mode || "MARK_PRICE";
      document.getElementById("algoDFeePct").value = cfg.delta_fee_pct ?? 0.010;
      document.getElementById("algoDFeeCap").value = cfg.delta_fee_cap_pct ?? 3.5;
      document.getElementById("algoSFeePct").value = cfg.shark_fee_pct ?? 0.012;
      document.getElementById("algoSFeeCap").value = cfg.shark_fee_cap_pct ?? 12.5;
      document.getElementById("algoGst").value = cfg.gst_pct ?? 18;
      document.getElementById("tgToken").value = cfg.tg_token || "";
      document.getElementById("tgChat").value = cfg.tg_chat_id || "";
      configLoaded = true;
    }}

    async function saveConfig(extra={{}}) {{
      const payload = {{
        assets: document.getElementById("algoAssets").value,
        min_return_pct: parseFloat(document.getElementById("algoMinRet").value) || 0,
        max_open_trades: parseInt(document.getElementById("algoMaxTrades").value) || 3,
        max_alloc_pct: parseFloat(document.getElementById("algoMaxAlloc").value) || 20,
        liquidity_usage_pct: parseFloat(document.getElementById("algoLiqPct").value) || 50,
        min_qty: parseFloat(document.getElementById("algoMinQty").value) || 0.01,
        delta_rate: parseFloat(document.getElementById("algoDRate").value) || 85,
        shark_rate: parseFloat(document.getElementById("algoSRate").value) || 102,
        mtm_mode: document.getElementById("algoMtmMode").value,
        delta_fee_pct: parseFloat(document.getElementById("algoDFeePct").value),
        delta_fee_cap_pct: parseFloat(document.getElementById("algoDFeeCap").value),
        shark_fee_pct: parseFloat(document.getElementById("algoSFeePct").value),
        shark_fee_cap_pct: parseFloat(document.getElementById("algoSFeeCap").value),
        gst_pct: parseFloat(document.getElementById("algoGst").value),
        tg_token: document.getElementById("tgToken").value.trim(),
        tg_chat_id: document.getElementById("tgChat").value.trim(),
        ...extra,
      }};
      const res = await fetch("/api/paper/config", {{
        method: "POST", headers: {{ "Content-Type": "application/json" }}, body: JSON.stringify(payload),
      }});
      const data = await res.json();
      if (data.paper) renderPaper(data.paper);
      showToast("Settings saved.");
    }}

    async function saveMtmQuick() {{
      await saveConfig({{ mtm_mode: document.getElementById("algoMtmMode").value }});
    }}

    async function toggleAlgo() {{
      const next = !(latestPaper && latestPaper.algo_enabled);
      await saveConfig({{ algo_enabled: next }});
    }}

    async function resetAccount() {{
      if (!confirm("Reset virtual ₹1,00,000 Paper Account? This clears open & ended paper trades.")) return;
      const res = await fetch("/api/paper/reset", {{ method: "POST", headers: {{ "Content-Type": "application/json" }}, body: JSON.stringify({{ starting_capital_inr: 100000 }}) }});
      const data = await res.json();
      if (data.paper) renderPaper(data.paper);
      showToast("Paper account reset to ₹1,00,000.");
    }}

    async function closeTrade(id) {{
      const res = await fetch("/api/paper/close/" + encodeURIComponent(id), {{ method: "POST" }});
      const data = await res.json();
      if (data.paper) renderPaper(data.paper);
      showToast("Trade closed.");
    }}

    async function testTelegram() {{
      await saveConfig();
      const res = await fetch("/api/paper/telegram/test", {{ method: "POST" }});
      const data = await res.json();
      showToast(data.ok ? "Telegram test sent!" : (data.error || "Telegram failed"));
    }}

    function renderPortfolioChart(curve) {{
      const svg = document.getElementById("portfolioSvg");
      const pts = (curve || []).filter(p => Number.isFinite(Number(p.cum)) && Number.isFinite(Number(p.dd)));
      if (!pts.length) {{
        svg.innerHTML = '<text x="500" y="115" text-anchor="middle" fill="#8b9bb4" font-size="13">No ended trades yet — portfolio P&amp;L &amp; Drawdown curve will appear here.</text>';
        return;
      }}
      const W = 1000, H = 220, padL = 70, padR = 20, padT = 20, padB = 28;
      const vals = pts.flatMap(p => [Number(p.cum), Number(p.dd), 0]);
      let minV = Math.min(...vals), maxV = Math.max(...vals);
      if (minV === maxV) {{ minV -= 50; maxV += 50; }}
      const xOf = i => padL + (pts.length === 1 ? (W - padL - padR) / 2 : (i / (pts.length - 1)) * (W - padL - padR));
      const yOf = v => padT + ((maxV - v) / (maxV - minV)) * (H - padT - padB);

      const zeroY = yOf(0);
      const cumPath = pts.map((p, i) => `${{i===0?"M":"L"}}${{xOf(i).toFixed(1)}},${{yOf(Number(p.cum)).toFixed(1)}}`).join(" ");
      const ddPath = pts.map((p, i) => `${{i===0?"M":"L"}}${{xOf(i).toFixed(1)}},${{yOf(Number(p.dd)).toFixed(1)}}`).join(" ");

      let html = `
        <line x1="${{padL}}" y1="${{zeroY.toFixed(1)}}" x2="${{W-padR}}" y2="${{zeroY.toFixed(1)}}" stroke="#334155" stroke-dasharray="4 4"/>
        <text x="${{padL-6}}" y="${{padT+8}}" text-anchor="end" fill="#8b9bb4" font-size="11">₹${{fmt(maxV, 0)}}</text>
        <text x="${{padL-6}}" y="${{H-padB}}" text-anchor="end" fill="#8b9bb4" font-size="11">₹${{fmt(minV, 0)}}</text>
        <path d="${{ddPath}}" fill="none" stroke="#ef4444" stroke-width="1.6" stroke-dasharray="3 3"/>
        <path d="${{cumPath}}" fill="none" stroke="#22c55e" stroke-width="2.4"/>
      `;
      pts.forEach((p, i) => {{
        const cx = xOf(i).toFixed(1), cy = yOf(Number(p.cum)).toFixed(1);
        html += `<circle cx="${{cx}}" cy="${{cy}}" r="3.5" fill="${{Number(p.pnl)>=0?'#22c55e':'#ef4444'}}" style="cursor:pointer"
          onmouseover="document.getElementById('portHoverInfo').textContent='Trade #${{p.n}} (${{p.t}}) | Trade P&L: ₹${{fmt(p.pnl)}} | Cum: ₹${{fmt(p.cum)}} | DD: ₹${{fmt(p.dd)}}'" />`;
      }});
      svg.innerHTML = html;
    }}

    function renderClosedTable() {{
      if (!latestPaper) return;
      const af = document.getElementById("histAssetFilter").value;
      const of = document.getElementById("histOutcomeFilter").value;
      const list = (latestPaper.closed_trades || []).filter(t => {{
        if (af !== "ALL" && t.asset !== af) return false;
        if (of === "WIN" && Number(t.realized_inr) <= 0) return false;
        if (of === "LOSS" && Number(t.realized_inr) >= 0) return false;
        return true;
      }});
      document.getElementById("closedCount").textContent = list.length;
      const body = document.getElementById("closedBody");
      if (!list.length) {{
        body.innerHTML = '<tr><td colspan="11" style="text-align:center;color:var(--muted);">No matching ended trades.</td></tr>';
        return;
      }}
      body.innerHTML = list.map(t => `
        <tr>
          <td style="font-size:11.5px;color:var(--muted);">${{t.opened_at}}</td>
          <td style="font-size:11.5px;color:var(--muted);">${{t.closed_at}}</td>
          <td>${{t.reason}}</td>
          <td class="asset-${{t.asset.toLowerCase()}}">${{t.asset}}</td>
          <td><span class="pill-${{t.type.toLowerCase()}}">${{t.type}}</span> $${{fmt(t.strike,0)}} (${{t.expiry}})</td>
          <td>${{t.qty}}</td>
          <td>$${{fmt(t.entry_buy_usd)}} / $${{fmt(t.entry_sell_usd)}}</td>
          <td>$${{fmt(t.exit_delta_usd)}} / $${{fmt(t.exit_shark_usd)}}</td>
          <td>$${{fmt(t.total_fees_usd, 3)}}</td>
          <td class="${{t.realized_inr >= 0 ? 'ret-high' : 'ret-neg'}}">${{fmtSigned(t.realized_inr, "₹")}} <span style="font-size:11px;">(${{fmtSigned(t.realized_usd, "$")}})</span></td>
          <td><button class="mini" onclick="openTradeModal('${{t.id}}')">📈 Graph (${{t.history_len || 1}})</button></td>
        </tr>`).join("");
    }}

    function renderPaper(p) {{
      latestPaper = p;
      populateConfigInputs(p.config);

      const mtmMode = (p.config && p.config.mtm_mode) || "MARK_PRICE";
      document.getElementById("mtmBadge").textContent = mtmMode === "MARK_PRICE" ? "MTM: Mark Price" : "MTM: Liquidation (Bid/Ask)";

      const btn = document.getElementById("algoToggleBtn");
      btn.textContent = p.algo_enabled ? "Paper Algo: ON (24/7)" : "Paper Algo: OFF";
      btn.className = p.algo_enabled ? "toggle-on" : "";

      document.getElementById("kEquity").textContent = "₹" + fmt(p.equity_inr);
      document.getElementById("kEquityUsd").textContent = "$" + fmt(p.equity_usd);
      const kr = document.getElementById("kRealized");
      kr.textContent = fmtSigned(p.realized_pnl_inr, "₹");
      kr.style.color = p.realized_pnl_inr >= 0 ? "var(--green)" : "var(--red)";
      document.getElementById("kRealizedUsd").textContent = fmtSigned(p.realized_pnl_usd, "$");

      const ku = document.getElementById("kUnrealized");
      ku.textContent = fmtSigned(p.unrealized_pnl_inr, "₹");
      ku.style.color = p.unrealized_pnl_inr >= 0 ? "var(--green)" : "var(--red)";
      document.getElementById("kUnrealizedUsd").textContent = fmtSigned(p.unrealized_pnl_usd, "$");

      document.getElementById("kCash").textContent = `₹${{fmt(p.delta_cash_inr,0)}} / ₹${{fmt(p.shark_cash_inr,0)}}`;
      document.getElementById("kCashUsd").textContent = `$${{fmt(p.delta_cash_usd,0)}} / $${{fmt(p.shark_cash_usd,0)}}`;

      const st = p.stats || {{}};
      document.getElementById("kWinRate").textContent = `${{st.win_rate_pct ?? 0}}% (${{st.total_closed ?? 0}})`;
      document.getElementById("kPF").textContent = `Profit Factor: ${{st.profit_factor ?? 0}}`;
      document.getElementById("kMaxDD").textContent = "₹" + fmt(st.max_dd_inr || 0);
      document.getElementById("kMfeMae").textContent = `Avg MFE: ₹${{fmt(st.avg_mfe_inr||0,0)}} | MAE: ₹${{fmt(st.avg_mae_inr||0,0)}}`;

      renderPortfolioChart(p.equity_curve || []);

      const openList = p.open_positions || [];
      document.getElementById("openCount").textContent = openList.length;
      const openBody = document.getElementById("openBody");
      if (!openList.length) {{
        openBody.innerHTML = '<tr><td colspan="11" style="text-align:center;color:var(--muted);">No open paper positions.</td></tr>';
      }} else {{
        openBody.innerHTML = openList.map(pos => `
          <tr>
            <td style="font-size:11.5px;color:var(--muted);">${{pos.opened_at}}</td>
            <td class="asset-${{pos.asset.toLowerCase()}}">${{pos.asset}}</td>
            <td><span class="pill-${{pos.type.toLowerCase()}}">${{pos.type}}</span> $${{fmt(pos.strike,0)}} (${{pos.expiry}})</td>
            <td>${{pos.mode}}</td>
            <td>${{pos.qty}}</td>
            <td>$${{fmt(pos.entry_buy_usd)}} / $${{fmt(pos.entry_sell_usd)}}</td>
            <td>$${{fmt(mtmMode==='MARK_PRICE' ? (pos.current_delta_mark||pos.current_delta_bid) : pos.current_delta_bid)}} / $${{fmt(mtmMode==='MARK_PRICE' ? (pos.current_bybit_mark||pos.current_bybit_ask) : pos.current_bybit_ask)}}</td>
            <td>$${{fmt(pos.entry_fees_usd, 3)}}</td>
            <td class="${{pos.unrealized_inr >= 0 ? 'ret-high' : 'ret-neg'}}">${{fmtSigned(pos.unrealized_inr, "₹")}} <span style="font-size:11px;">(${{fmtSigned(pos.unrealized_usd, "$")}})</span></td>
            <td style="font-size:11.5px;"><span style="color:var(--green);">+₹${{fmt(pos.max_profit_inr||0,0)}}</span> / <span style="color:var(--red);">₹${{fmt(pos.max_drawdown_inr||0,0)}}</span></td>
            <td>
              <button class="mini" onclick="openTradeModal('${{pos.id}}')">📈 Graph (${{pos.history_len || 1}})</button>
              <button class="mini danger" onclick="closeTrade('${{pos.id}}')">Close</button>
            </td>
          </tr>`).join("");
      }}
      renderClosedTable();
    }}

    async function openTradeModal(tradeId) {{
      const res = await fetch("/api/paper/trade/" + encodeURIComponent(tradeId));
      const data = await res.json();
      if (!data.ok || !data.trade) return showToast("Trade not found.");
      currentModalTrade = data.trade;
      const tr = currentModalTrade;
      const isClosed = !!tr.closed_at;
      document.getElementById("mTitle").textContent = `${{tr.asset}} ${{tr.expiry}} $${{fmt(tr.strike,0)}} ${{tr.type}} (Qty: ${{tr.qty}})`;
      document.getElementById("mSub").textContent = `Opened: ${{tr.opened_at}} | Status: ${{isClosed ? 'CLOSED (' + tr.reason + ' at ' + tr.closed_at + ')' : 'OPEN'}}`;
      document.getElementById("mEntryPx").textContent = `$${{fmt(tr.entry_buy_usd)}} / $${{fmt(tr.entry_sell_usd)}}`;
      document.getElementById("mEntrySpot").textContent = `Spot: $${{fmt(tr.entry_spot||0)}}`;
      document.getElementById("mMfe").textContent = fmtSigned(tr.max_profit_inr || 0, "₹", 0);
      document.getElementById("mMfeAt").textContent = tr.max_profit_at || "—";
      document.getElementById("mMae").textContent = fmtSigned(tr.max_drawdown_inr || 0, "₹", 0);
      document.getElementById("mMaeAt").textContent = tr.max_drawdown_at || "—";
      const finInr = isClosed ? tr.realized_inr : tr.unrealized_inr;
      const finUsd = isClosed ? tr.realized_usd : tr.unrealized_usd;
      document.getElementById("mFinalLbl").textContent = isClosed ? "Final Realized P&L" : "Current Unrealized";
      const fv = document.getElementById("mFinalVal");
      fv.textContent = fmtSigned(finInr || 0, "₹", 0);
      fv.style.color = (finInr || 0) >= 0 ? "var(--green)" : "var(--red)";
      document.getElementById("mFinalSub").textContent = fmtSigned(finUsd || 0, "$");
      document.getElementById("mNoteInput").value = tr.note || "";

      document.getElementById("tradeModal").style.display = "flex";
      drawTradeModalChart();
    }}

    function closeTradeModal() {{
      document.getElementById("tradeModal").style.display = "none";
      currentModalTrade = null;
    }}

    function setModalChartTab(tab) {{
      modalChartTab = tab;
      document.getElementById("tabPnlBtn").className = tab === "PNL" ? "primary" : "";
      document.getElementById("tabPxBtn").className = tab === "PRICES" ? "primary" : "";
      drawTradeModalChart();
    }}

    function drawTradeModalChart() {{
      if (!currentModalTrade) return;
      const svg = document.getElementById("tradeSvg");
      const raw = currentModalTrade.pnl_history || [];
      const pts = raw.map(p => ({{
        t: String(p.t || ""),
        inr: Number(p.inr),
        usd: Number(p.usd),
        d: Number(p.d),
        b: Number(p.b),
        s: Number(p.s),
      }})).filter(p => Number.isFinite(p.inr) && Number.isFinite(p.usd));

      document.getElementById("mPointsBadge").textContent = `${{pts.length}} points stored`;
      if (!pts.length) {{
        svg.innerHTML = '<text x="430" y="125" text-anchor="middle" fill="#8b9bb4" font-size="13">No timeline points stored yet.</text>';
        return;
      }}

      const W = 860, H = 250, padL = 72, padR = 24, padT = 22, padB = 34;
      const xOf = i => padL + (pts.length === 1 ? (W - padL - padR) / 2 : (i / (pts.length - 1)) * (W - padL - padR));
      const tStart = pts[0].t.slice(11, 19) || pts[0].t;
      const tMid = pts[Math.floor(pts.length / 2)].t.slice(11, 19) || "";
      const tEnd = pts[pts.length - 1].t.slice(11, 19) || "";

      let html = "";
      if (modalChartTab === "PNL") {{
        const vals = pts.map(p => p.inr).concat([0]);
        let minV = Math.min(...vals), maxV = Math.max(...vals);
        if (minV === maxV) {{ minV -= 20; maxV += 20; }}
        const yOf = v => padT + ((maxV - v) / (maxV - minV)) * (H - padT - padB);
        const zeroY = yOf(0);
        const pathD = pts.map((p, i) => `${{i===0?"M":"L"}}${{xOf(i).toFixed(1)}},${{yOf(p.inr).toFixed(1)}}`).join(" ");
        const lastInr = pts[pts.length - 1].inr;
        const lineCol = lastInr >= 0 ? "#22c55e" : "#ef4444";

        html += `
          <line x1="${{padL}}" y1="${{zeroY.toFixed(1)}}" x2="${{W-padR}}" y2="${{zeroY.toFixed(1)}}" stroke="#334155" stroke-dasharray="4 4"/>
          <text x="${{padL-8}}" y="${{padT+8}}" text-anchor="end" fill="#8b9bb4" font-size="11">₹${{fmt(maxV, 0)}}</text>
          <text x="${{padL-8}}" y="${{H-padB}}" text-anchor="end" fill="#8b9bb4" font-size="11">₹${{fmt(minV, 0)}}</text>
          <path d="${{pathD}}" fill="none" stroke="${{lineCol}}" stroke-width="2.5"/>
        `;
        html += `<circle cx="${{xOf(0).toFixed(1)}}" cy="${{yOf(pts[0].inr).toFixed(1)}}" r="4" fill="#f5b731"/>`;
        html += `<text x="${{xOf(0).toFixed(1)}}" y="${{padT-6}}" fill="#f5b731" font-size="10">ENTRY ${{tStart}}</text>`;
        pts.forEach((p, i) => {{
          const cx = xOf(i).toFixed(1), cy = yOf(p.inr).toFixed(1);
          html += `<rect x="${{(Number(cx)-3).toFixed(1)}}" y="${{padT}}" width="6" height="${{H-padT-padB}}" fill="transparent" style="cursor:crosshair"
            onmouseover="updateHoverReadout(${{i}})" />`;
        }});
      }} else {{
        const pxPts = pts.filter(p => Number.isFinite(p.d) && Number.isFinite(p.b));
        const vals = pxPts.flatMap(p => [p.d, p.b]);
        let minV = vals.length ? Math.min(...vals) : 0, maxV = vals.length ? Math.max(...vals) : 10;
        if (minV === maxV) {{ minV = Math.max(0, minV - 5); maxV += 5; }}
        const yOf = v => padT + ((maxV - v) / (maxV - minV)) * (H - padT - padB);
        const dPath = pxPts.map((p, i) => `${{i===0?"M":"L"}}${{xOf(i).toFixed(1)}},${{yOf(p.d).toFixed(1)}}`).join(" ");
        const bPath = pxPts.map((p, i) => `${{i===0?"M":"L"}}${{xOf(i).toFixed(1)}},${{yOf(p.b).toFixed(1)}}`).join(" ");
        html += `
          <text x="${{padL-8}}" y="${{padT+8}}" text-anchor="end" fill="#8b9bb4" font-size="11">$${{fmt(maxV, 1)}}</text>
          <text x="${{padL-8}}" y="${{H-padB}}" text-anchor="end" fill="#8b9bb4" font-size="11">$${{fmt(minV, 1)}}</text>
          <path d="${{dPath}}" fill="none" stroke="#38bdf8" stroke-width="2.2"/>
          <path d="${{bPath}}" fill="none" stroke="#f5b731" stroke-width="2.2"/>
          <text x="${{padL}}" y="${{padT-6}}" fill="#38bdf8" font-size="10">Delta ($)</text>
          <text x="${{padL+65}}" y="${{padT-6}}" fill="#f5b731" font-size="10">Bybit/Shark ($)</text>
        `;
        pxPts.forEach((p, i) => {{
          const cx = xOf(i).toFixed(1);
          html += `<rect x="${{(Number(cx)-3).toFixed(1)}}" y="${{padT}}" width="6" height="${{H-padT-padB}}" fill="transparent" style="cursor:crosshair"
            onmouseover="updateHoverReadout(${{i}})" />`;
        }});
      }}

      html += `
        <text x="${{padL}}" y="${{H-8}}" fill="#8b9bb4" font-size="11">${{tStart}}</text>
        <text x="${{(W/2).toFixed(1)}}" y="${{H-8}}" text-anchor="middle" fill="#8b9bb4" font-size="11">${{tMid}}</text>
        <text x="${{W-padR}}" y="${{H-8}}" text-anchor="end" fill="#8b9bb4" font-size="11">${{tEnd}}</text>
      `;
      svg.innerHTML = html;
      updateHoverReadout(pts.length - 1);
    }}

    function updateHoverReadout(idx) {{
      if (!currentModalTrade || !currentModalTrade.pnl_history) return;
      const p = currentModalTrade.pnl_history[idx];
      if (!p) return;
      const spread = (Number(p.b || 0) - Number(p.d || 0));
      document.getElementById("mHoverReadout").textContent =
        `Time: ${{p.t}}  |  P&L: ${{fmtSigned(p.inr, "₹", 0)}} (${{fmtSigned(p.usd, "$")}})  |  Delta: $${{fmt(p.d||0)}}  |  Bybit/Shark: $${{fmt(p.b||0)}}  |  Spread: $${{fmt(spread)}}  |  Spot: $${{fmt(p.s||0)}}`;
    }}

    async function saveTradeNote() {{
      if (!currentModalTrade) return;
      const note = document.getElementById("mNoteInput").value;
      const res = await fetch("/api/paper/trade/" + encodeURIComponent(currentModalTrade.id) + "/note", {{
        method: "POST", headers: {{ "Content-Type": "application/json" }}, body: JSON.stringify({{ note }}),
      }});
      const data = await res.json();
      if (data.ok) showToast("Trade note saved to server disk.");
    }}

    async function tickPaper() {{
      try {{
        const res = await fetch("/api/paper/tick");
        const data = await res.json();
        const eb = document.getElementById("errorBanner");
        if (data.errors && data.errors.length) {{
          eb.style.display = "block"; eb.textContent = data.errors.join(" | ");
        }} else {{
          eb.style.display = "none";
        }}
        document.getElementById("lastUpdate").textContent = data.timestamp_ist || "—";
        if (data.paper) renderPaper(data.paper);
      }} catch (e) {{
        console.error(e);
      }} finally {{
        setTimeout(tickPaper, 2000);
      }}
    }}
    tickPaper();
  </script>
</body>
</html>"""

LIVE_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Live Algo &amp; Secure API Vault</title>
  <style>{SHARED_CSS}
    .vault-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 16px; }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:18px; flex-wrap:wrap;">
        <h1>Gold Detector v6 — Live Vault</h1>
        <div class="nav">
          <a href="/">1. Live Scanner</a>
          <a href="/paper">2. Paper Trading Algo</a>
          <a href="/live" class="active">3. Live Algo &amp; API Vault</a>
        </div>
      </div>
      <div class="status">
        <span id="vaultBadge" style="color:var(--gold); font-weight:600;">Checking vault...</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>
    <div id="toastBanner" class="toast"></div>

    <div id="pinLockCard" class="card" style="display:none; max-width:440px;">
      <strong style="font-size:15px;">🔒 Admin PIN Required</strong>
      <p style="font-size:12.5px; color:var(--muted);">Enter your Admin PIN to unlock API keys &amp; live execution controls.</p>
      <div style="display:flex; gap:8px;">
        <input id="unlockPinInput" type="password" placeholder="Enter Admin PIN" style="flex:1;" />
        <button class="primary" onclick="verifyPin()">Unlock</button>
      </div>
    </div>

    <div id="liveContent" style="display:none;">
      <div class="card">
        <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px;">
          <div>
            <strong style="font-size:15px;">🔐 Website Security &amp; Admin PIN Lock</strong>
            <div style="font-size:12px; color:var(--muted);">Keys are encrypted at rest (0600) on your Oracle server and never sent back to browsers.</div>
          </div>
          <div style="display:flex; gap:8px; align-items:center;">
            <input id="newPinInput" type="password" placeholder="Set/Change PIN (min 4 chars)" style="width:200px;" />
            <button class="primary" onclick="setPin()">Set / Update PIN</button>
          </div>
        </div>
      </div>

      <div class="vault-grid">
        <div class="card">
          <strong style="font-size:15px;">1. Delta Exchange India (Buy Leg)</strong>
          <div id="deltaStatus" style="font-size:12px; color:var(--muted); margin:6px 0 10px;">Not configured</div>
          <div class="field" style="margin-bottom:8px;"><label>Delta API Key</label><input id="dKey" type="password" placeholder="Paste Delta API Key" /></div>
          <div class="field" style="margin-bottom:8px;"><label>Delta API Secret</label><input id="dSec" type="password" placeholder="Paste Delta API Secret" /></div>
        </div>

        <div class="card">
          <strong style="font-size:15px;">2. Shark Exchange (Sell Leg)</strong>
          <div id="sharkStatus" style="font-size:12px; color:var(--muted); margin:6px 0 10px;">Not configured</div>
          <div class="field" style="margin-bottom:8px;"><label>Shark API Key</label><input id="shKey" type="password" placeholder="Paste Shark API Key" /></div>
          <div class="field" style="margin-bottom:8px;"><label>Shark API Secret</label><input id="shSec" type="password" placeholder="Paste Shark API Secret" /></div>
          <div class="field"><label>Shark Base URL</label><input id="shUrl" type="text" value="https://api.sharkexchange.in" /></div>
        </div>

        <div class="card">
          <strong style="font-size:15px;">3. CoinSwitch PRO (Sell Leg)</strong>
          <div id="csStatus" style="font-size:12px; color:var(--muted); margin:6px 0 10px;">Not configured</div>
          <div class="field" style="margin-bottom:8px;"><label>CoinSwitch API Key</label><input id="csKey" type="password" placeholder="Paste CoinSwitch API Key" /></div>
          <div class="field" style="margin-bottom:8px;"><label>CoinSwitch API Secret</label><input id="csSec" type="password" placeholder="Paste CoinSwitch Secret" /></div>
          <div class="field"><label>CoinSwitch Base URL</label><input id="csUrl" type="text" value="https://coinswitch.co" /></div>
        </div>
      </div>

      <div class="card" style="display:flex; gap:10px; flex-wrap:wrap; align-items:center;">
        <button class="primary" onclick="saveKeys()">Save Encrypted API Keys</button>
        <button onclick="testConnections()">Test Connection &amp; Balances</button>
        <span id="testResult" style="font-size:12.5px; color:var(--muted);"></span>
      </div>

      <div class="card">
        <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:10px;">
          <strong style="font-size:15px;">Live Execution Controls &amp; Safety Limits</strong>
          <div style="display:flex; gap:8px;">
            <button id="liveToggleBtn" onclick="toggleLiveAlgo()">Live Algo: OFF</button>
            <button class="primary" onclick="saveLiveConfig()">Save Controls</button>
            <button class="danger" onclick="triggerKillSwitch()">🛑 EMERGENCY KILL SWITCH</button>
          </div>
        </div>
        <div class="controls">
          <div class="field"><label>Execution Mode</label>
            <select id="liveExecMode">
              <option value="DRY_RUN">DRY_RUN (Safe Simulation)</option>
              <option value="LIVE">LIVE (Real Money)</option>
            </select>
          </div>
          <div class="field"><label>Sell-Leg Venue</label>
            <select id="liveSellVenue">
              <option value="SHARK">Shark Exchange</option>
              <option value="COINSWITCH">CoinSwitch PRO</option>
            </select>
          </div>
          <div class="field"><label>Delta Environment</label>
            <select id="liveTestnet">
              <option value="false">Mainnet (india.delta.exchange)</option>
              <option value="true">Testnet (Sandbox)</option>
            </select>
          </div>
          <div class="field"><label>Min Return (%)</label><input id="liveMinRet" type="number" style="width:90px;" /></div>
          <div class="field"><label>Max Trade ($ USD)</label><input id="liveMaxUsd" type="number" style="width:100px;" /></div>
          <div class="field"><label>Max Open</label><input id="liveMaxOpen" type="number" style="width:80px;" /></div>
          <div class="field"><label>Daily Loss Limit ($)</label><input id="liveDailyLoss" type="number" style="width:110px;" /></div>
        </div>
      </div>
    </div>
  </div>

  <script>
    let liveSnap = null;
    function showToast(msg) {{
      const t = document.getElementById("toastBanner");
      t.textContent = msg; t.style.display = "block";
      setTimeout(() => {{ t.style.display = "none"; }}, 4000);
    }}

    async function loadLive() {{
      const res = await fetch("/api/live/status");
      const data = await res.json();
      if (data.pin_required && !data.unlocked) {{
        document.getElementById("pinLockCard").style.display = "block";
        document.getElementById("liveContent").style.display = "none";
        document.getElementById("vaultBadge").textContent = "🔒 Vault Locked";
        return;
      }}
      liveSnap = data;
      document.getElementById("pinLockCard").style.display = "none";
      document.getElementById("liveContent").style.display = "block";
      document.getElementById("vaultBadge").textContent = data.pin_required ? "🔓 Vault Unlocked (PIN Protected)" : "⚠️ Unlocked (Set an Admin PIN below)";

      const ks = data.keys_status || {{}};
      document.getElementById("deltaStatus").textContent = ks.delta_configured ? `Configured (${{ks.delta_key_masked}})` : "Not configured";
      document.getElementById("sharkStatus").textContent = ks.shark_configured ? `Configured (${{ks.shark_key_masked}})` : "Not configured";
      document.getElementById("csStatus").textContent = ks.coinswitch_configured ? `Configured (${{ks.coinswitch_key_masked}})` : "Not configured";
      if (ks.shark_base_url) document.getElementById("shUrl").value = ks.shark_base_url;
      if (ks.coinswitch_base_url) document.getElementById("csUrl").value = ks.coinswitch_base_url;

      const cfg = data.config || {{}};
      document.getElementById("liveExecMode").value = cfg.execution_mode || "DRY_RUN";
      document.getElementById("liveSellVenue").value = cfg.sell_venue || "SHARK";
      document.getElementById("liveTestnet").value = String(!!cfg.delta_testnet);
      document.getElementById("liveMinRet").value = cfg.min_return_pct ?? 50;
      document.getElementById("liveMaxUsd").value = cfg.max_trade_usd ?? 200;
      document.getElementById("liveMaxOpen").value = cfg.max_open_trades ?? 2;
      document.getElementById("liveDailyLoss").value = cfg.daily_loss_limit_usd ?? 100;

      const btn = document.getElementById("liveToggleBtn");
      btn.textContent = cfg.live_enabled ? "Live Algo: ON" : "Live Algo: OFF";
      btn.className = cfg.live_enabled ? "toggle-on" : "";
    }}

    async function verifyPin() {{
      const pin = document.getElementById("unlockPinInput").value;
      const res = await fetch("/api/live/pin/verify", {{ method: "POST", headers: {{ "Content-Type": "application/json" }}, body: JSON.stringify({{ pin }}) }});
      const data = await res.json();
      if (!data.ok) return showToast(data.error || "Incorrect PIN");
      loadLive();
    }}

    async function setPin() {{
      const pin = document.getElementById("newPinInput").value;
      const res = await fetch("/api/live/pin/set", {{ method: "POST", headers: {{ "Content-Type": "application/json" }}, body: JSON.stringify({{ pin }}) }});
      const data = await res.json();
      if (!data.ok) return showToast(data.error || "Failed to set PIN");
      document.getElementById("newPinInput").value = "";
      showToast("Admin PIN saved!");
      loadLive();
    }}

    async function saveKeys() {{
      const payload = {{
        delta_api_key: document.getElementById("dKey").value,
        delta_api_secret: document.getElementById("dSec").value,
        shark_api_key: document.getElementById("shKey").value,
        shark_api_secret: document.getElementById("shSec").value,
        shark_base_url: document.getElementById("shUrl").value,
        coinswitch_api_key: document.getElementById("csKey").value,
        coinswitch_api_secret: document.getElementById("csSec").value,
        coinswitch_base_url: document.getElementById("csUrl").value,
      }};
      const res = await fetch("/api/live/keys", {{ method: "POST", headers: {{ "Content-Type": "application/json" }}, body: JSON.stringify(payload) }});
      const data = await res.json();
      if (data.ok) {{
        ["dKey","dSec","shKey","shSec","csKey","csSec"].forEach(id => document.getElementById(id).value = "");
        showToast("API Keys encrypted & saved on server.");
        loadLive();
      }}
    }}

    async function testConnections() {{
      document.getElementById("testResult").textContent = "Testing...";
      const res = await fetch("/api/live/test", {{ method: "POST" }});
      const data = await res.json();
      if (!data.ok) return showToast("Unlock vault first.");
      const r = data.results || {{}};
      document.getElementById("testResult").textContent =
        `Delta: ${{r.delta?.ok ? '✅ OK' : '❌ ' + (r.delta?.detail || 'Fail')}} | Shark: ${{r.shark?.ok ? '✅ OK' : '❌ ' + (r.shark?.detail || 'Fail')}} | CoinSwitch: ${{r.coinswitch?.ok ? '✅ Saved' : '❌ Not set'}}`;
    }}

    async function saveLiveConfig(extra={{}}) {{
      const payload = {{
        execution_mode: document.getElementById("liveExecMode").value,
        sell_venue: document.getElementById("liveSellVenue").value,
        delta_testnet: document.getElementById("liveTestnet").value === "true",
        min_return_pct: parseFloat(document.getElementById("liveMinRet").value) || 50,
        max_trade_usd: parseFloat(document.getElementById("liveMaxUsd").value) || 200,
        max_open_trades: parseInt(document.getElementById("liveMaxOpen").value) || 2,
        daily_loss_limit_usd: parseFloat(document.getElementById("liveDailyLoss").value) || 100,
        ...extra,
      }};
      const res = await fetch("/api/live/config", {{ method: "POST", headers: {{ "Content-Type": "application/json" }}, body: JSON.stringify(payload) }});
      const data = await res.json();
      if (data.ok) {{ showToast("Live controls saved."); loadLive(); }}
    }}

    async function toggleLiveAlgo() {{
      const next = !(liveSnap && liveSnap.config && liveSnap.config.live_enabled);
      await saveLiveConfig({{ live_enabled: next, kill_switch: false }});
    }}

    async function triggerKillSwitch() {{
      await saveLiveConfig({{ live_enabled: false, kill_switch: true }});
      showToast("🛑 KILL SWITCH ACTIVATED — Live Algo stopped.");
    }}

    loadLive();
  </script>
</body>
</html>"""


@app.get("/", response_class=HTMLResponse)
def index_page() -> HTMLResponse:
    return HTMLResponse(SCANNER_HTML)


@app.get("/paper", response_class=HTMLResponse)
def paper_page() -> HTMLResponse:
    return HTMLResponse(PAPER_HTML)


@app.get("/live", response_class=HTMLResponse)
def live_page() -> HTMLResponse:
    return HTMLResponse(LIVE_HTML)


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)

