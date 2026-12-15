"""
Gold Detector v6 — Scanner, 24/7 Paper Algo, Full Graphs, Real Fees & Live API Vault
Compares Delta Exchange India (5:30 PM IST expiry, ₹85/USD) vs. CoinSwitch / Shark / Bybit (1:30 PM IST expiry, ₹102/USDT)
for BTC, ETH, and Gold (XAUT) Call & Put options.

Pages:
    http://localhost:8000/       -> Live Arbitrage Scanner & Step-by-Step USD/INR Calculator
    http://localhost:8000/paper  -> Paper Trading Algo Engine, MTM Mode, Real Fees & Full Graphs
    http://localhost:8000/live   -> Live Trading Engine & PIN-Protected API Vault
"""

import base64
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import io
import json
import math
import os
import re
import secrets
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
import uuid

from fastapi import Body, FastAPI, Query
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
import requests
import uvicorn

app = FastAPI(title="Gold Detector v6 — Scanner, Paper Algo & Live Vault")

DELTA_TICKERS_URL = "https://api.india.delta.exchange/v2/tickers"
BYBIT_DIRECT_URL = "https://api.bybit.com/v5/market/tickers"
DEFAULT_BYBIT_PROXY_URL = "https://blue-frog-fe85.nikunjweb1.workers.dev"

PROXY_CONFIG_PATH = "proxy_config.json"
PAPER_LEDGER_PATH = "paper_ledger.json"
LIVE_VAULT_PATH = "live_vault.json"

IST_TZ = timezone(timedelta(hours=5, minutes=30))

SESSION = requests.Session()
SESSION.headers.update({
    "Accept": "application/json",
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
})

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
        if math.isnan(f) or math.isinf(f):
            return default
        return f
    except (TypeError, ValueError):
        return default


def now_ist_str() -> str:
    return datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M:%S IST")


def to_ist_str(ts_str: str) -> str:
    if not ts_str:
        return now_ist_str()
    s = str(ts_str).strip()
    if s.endswith("IST"):
        return s
    for fmt in ("%Y-%m-%d %H:%M:%S UTC", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%SZ"):
        try:
            dt = datetime.strptime(s, fmt).replace(tzinfo=timezone.utc)
            return dt.astimezone(IST_TZ).strftime("%Y-%m-%d %H:%M:%S IST")
        except ValueError:
            continue
    return s


def delta_multiplier(asset: str) -> float:
    """Delta Exchange contract multiplier: 1000 contracts = 1 BTC; 100 contracts = 1 ETH or 1 XAUT."""
    return 1000.0 if asset.upper() == "BTC" else 100.0


def _atomic_write_json(path: str, data: Any) -> None:
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


PROXY_LOCK = threading.Lock()


def _normalize_proxy_url(url: str) -> str:
    u = (url or "").strip().rstrip("/")
    if not u:
        return ""
    if not u.startswith(("http://", "https://")):
        u = "https://" + u
    return u


def load_bybit_proxy_url() -> str:
    with PROXY_LOCK:
        if os.path.exists(PROXY_CONFIG_PATH):
            try:
                with open(PROXY_CONFIG_PATH, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if "bybit_proxy_url" in data:
                    return _normalize_proxy_url(str(data.get("bybit_proxy_url") or ""))
            except Exception:
                pass
        return DEFAULT_BYBIT_PROXY_URL


def save_bybit_proxy_url(url: str) -> str:
    norm = _normalize_proxy_url(url)
    with PROXY_LOCK:
        _atomic_write_json(PROXY_CONFIG_PATH, {
            "bybit_proxy_url": norm,
            "updated_at": now_ist_str(),
        })
    return norm


def get_bybit_tickers_endpoint() -> Tuple[str, str]:
    proxy = load_bybit_proxy_url()
    if proxy:
        if proxy.endswith("/v5/market/tickers"):
            return proxy, proxy
        return f"{proxy}/v5/market/tickers", proxy
    return BYBIT_DIRECT_URL, ""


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


def fetch_bybit_options_for_coin(base_coin: str, timeout: float = 6.0) -> Dict[Tuple[str, str, str, float], Dict[str, Any]]:
    endpoint, _ = get_bybit_tickers_endpoint()
    params = {
        "category": "option",
        "baseCoin": base_coin,
    }
    resp = SESSION.get(endpoint, params=params, timeout=timeout)
    resp.raise_for_status()
    payload = resp.json()
    if isinstance(payload, dict) and payload.get("retCode", 0) != 0:
        raise RuntimeError(f"Bybit ({base_coin}) retCode={payload.get('retCode')} retMsg={payload.get('retMsg')}")

    items = (payload.get("result") or {}).get("list", []) if isinstance(payload, dict) else []

    parsed: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}
    unparsed_samples: List[str] = []
    for item in items:
        symbol = item.get("symbol", "")
        key = parse_bybit_symbol(symbol)
        if not key:
            if len(unparsed_samples) < 3 and symbol:
                unparsed_samples.append(symbol)
            continue
        bid = safe_float(item.get("bid1Price"))
        ask = safe_float(item.get("ask1Price"))
        bid_size = safe_float(item.get("bid1Size"))
        ask_size = safe_float(item.get("ask1Size"))
        mark = safe_float(item.get("markPrice"))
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

    if items and not parsed:
        raise RuntimeError(f"Bybit ({base_coin}) returned {len(items)} items but none matched symbol format. Samples: {unparsed_samples}")

    return parsed


def fetch_bybit_options(assets: Tuple[str, ...] = SUPPORTED_ASSETS, timeout: float = 6.0) -> Tuple[Dict[Tuple[str, str, str, float], Dict[str, Any]], List[str]]:
    combined: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}
    warnings: List[str] = []
    with ThreadPoolExecutor(max_workers=len(assets)) as pool:
        futures = {pool.submit(fetch_bybit_options_for_coin, coin, timeout): coin for coin in assets}
        for fut, coin in futures.items():
            try:
                coin_data = fut.result()
                combined.update(coin_data)
                if not coin_data:
                    warnings.append(f"Bybit ({coin}): 0 contracts returned")
            except Exception as exc:
                warnings.append(f"Bybit ({coin}): {exc}")
    return combined, warnings


def calculate_exchange_fee_usd(
    qty: float,
    option_price_usd: float,
    spot_price_usd: float,
    notional_fee_pct: float = 0.010,
    premium_cap_pct: float = 3.5,
    apply_gst: bool = True,
) -> float:
    """
    Real exchange options fee formula:
    min(notional_fee_pct% * spot_price, premium_cap_pct% * option_price) * qty * (1.18 if 18% GST)
    """
    if qty <= 0 or option_price_usd <= 0:
        return 0.0
    notional_fee = (max(0.0, notional_fee_pct) / 100.0) * max(0.0, spot_price_usd)
    cap_fee = (max(0.0, premium_cap_pct) / 100.0) * max(0.0, option_price_usd)
    unit_fee = min(notional_fee, cap_fee) if spot_price_usd > 0 else cap_fee
    gst_mult = 1.18 if apply_gst else 1.0
    return round(unit_fee * qty * gst_mult, 4)


def calculate_dynamic_trade_size(
    asset: str,
    delta_contracts_avail: float,
    bybit_units_avail: float,
    buy_price_usd: float,
    sell_price_usd: float,
    liquidity_usage_pct: float,
    min_qty: float,
    max_trade_inr: float,
    delta_rate: float,
    shark_rate: float,
    spot_price_usd: float = 0.0,
    delta_notional_pct: float = 0.010,
    delta_cap_pct: float = 3.5,
    apply_gst: bool = True,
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
    unit_fee_delta = calculate_exchange_fee_usd(
        1.0, buy_price_usd, spot_price_usd, delta_notional_pct, delta_cap_pct, apply_gst
    )
    unit_capital_inr = ((buy_price_usd + unit_fee_delta) * delta_rate) + max(sell_price_usd * shark_rate * 1.5, 1.0)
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
    delta_rate: float = 85.0,
    shark_rate: float = 102.0,
    spot_price_usd: float = 0.0,
    delta_notional_pct: float = 0.010,
    delta_cap_pct: float = 3.5,
    shark_notional_pct: float = 0.012,
    shark_cap_pct: float = 12.5,
    apply_gst: bool = True,
) -> Dict[str, float]:
    buy_gross_usd = buy_price_usd * qty
    sell_gross_usd = sell_price_usd * qty
    fee_delta_usd = calculate_exchange_fee_usd(
        qty, buy_price_usd, spot_price_usd, delta_notional_pct, delta_cap_pct, apply_gst
    )
    fee_shark_usd = calculate_exchange_fee_usd(
        qty, sell_price_usd, spot_price_usd, shark_notional_pct, shark_cap_pct, apply_gst
    )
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
    roi_basis: str = "VIDEO",
    liquidity_usage_pct: float = 50.0,
    min_qty: float = 0.01,
    max_trade_inr: float = 20000.0,
    delta_rate: float = 85.0,
    shark_rate: float = 102.0,
    delta_notional_pct: float = 0.010,
    delta_cap_pct: float = 3.5,
    shark_notional_pct: float = 0.012,
    shark_cap_pct: float = 12.5,
    apply_gst: bool = True,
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
            sell_ex = "CoinSwitch / Bybit"
            buy_price = d["ask"]
            delta_avail = d["ask_size"]
            sell_price = b["bid"]
            bybit_avail = b["bid_size"]
            exit_buy_leg_price = d["bid"]
            exit_sell_leg_price = b["ask"]
        else:
            buy_ex = "CoinSwitch / Bybit"
            sell_ex = "Delta"
            buy_price = b["ask"]
            bybit_avail = b["ask_size"]
            sell_price = d["bid"]
            delta_avail = d["bid_size"]
            exit_buy_leg_price = b["bid"]
            exit_sell_leg_price = d["ask"]

        if only_liquid and (buy_price <= 0 or sell_price <= 0 or delta_avail <= 0 or bybit_avail <= 0):
            continue
        if buy_price <= 0:
            continue

        spot_val = d["spot"] or b["spot"]
        spread_usd = sell_price - buy_price
        return_pct = (spread_usd / buy_price) * 100.0

        # Worst-case early exit ROI % (immediate opposing Bid/Ask liquidation + 4-leg real fees)
        u_bd = compute_trade_breakdown(
            qty=1.0,
            buy_price_usd=buy_price,
            sell_price_usd=sell_price,
            delta_rate=delta_rate,
            shark_rate=shark_rate,
            spot_price_usd=spot_val,
            delta_notional_pct=delta_notional_pct,
            delta_cap_pct=delta_cap_pct,
            shark_notional_pct=shark_notional_pct,
            shark_cap_pct=shark_cap_pct,
            apply_gst=apply_gst,
        )
        exit_d_fee = calculate_exchange_fee_usd(
            1.0, exit_buy_leg_price, spot_val, delta_notional_pct, delta_cap_pct, apply_gst
        )
        exit_s_fee = calculate_exchange_fee_usd(
            1.0, exit_sell_leg_price, spot_val, shark_notional_pct, shark_cap_pct, apply_gst
        )
        if exit_buy_leg_price > 0 and exit_sell_leg_price > 0:
            d_proceeds_inr = (exit_buy_leg_price - exit_d_fee) * delta_rate
            s_buyback_inr = (exit_sell_leg_price + exit_s_fee) * shark_rate
            worst_pnl_inr = (d_proceeds_inr - u_bd["buy_total_inr"]) + (u_bd["sell_net_inr"] - s_buyback_inr)
            unit_cap_inr = u_bd["buy_total_inr"] + max(sell_price * shark_rate * 1.5, 1.0)
            worst_case_roi_pct = (worst_pnl_inr / unit_cap_inr) * 100.0 if unit_cap_inr > 0 else -100.0
        else:
            worst_case_roi_pct = -100.0

        filter_metric = worst_case_roi_pct if roi_basis == "WORST_CASE" else return_pct
        if filter_metric < min_return_pct:
            continue

        sizing = calculate_dynamic_trade_size(
            asset=asset,
            delta_contracts_avail=delta_avail,
            bybit_units_avail=bybit_avail,
            buy_price_usd=buy_price,
            sell_price_usd=sell_price,
            liquidity_usage_pct=liquidity_usage_pct,
            min_qty=min_qty,
            max_trade_inr=max_trade_inr,
            delta_rate=delta_rate,
            shark_rate=shark_rate,
            spot_price_usd=spot_val,
            delta_notional_pct=delta_notional_pct,
            delta_cap_pct=delta_cap_pct,
            apply_gst=apply_gst,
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
            "delta_mark": d["mark"],
            "delta_ask_size": d["ask_size"],
            "bybit_bid": b["bid"],
            "bybit_ask": b["ask"],
            "bybit_mark": b["mark"],
            "bybit_bid_size": b["bid_size"],
            "buy_exchange": buy_ex,
            "sell_exchange": sell_ex,
            "buy_price": round(buy_price, 2),
            "sell_price": round(sell_price, 2),
            "spread_usd": round(spread_usd, 2),
            "return_pct": round(return_pct, 2),
            "worst_case_roi_pct": round(worst_case_roi_pct, 2),
            "net_profit_unit_usd": round(u_bd["net_profit_usd"], 4),
            "net_profit_unit_inr": round(u_bd["net_profit_inr"], 2),
            "spot": round(spot_val, 2),
            **sizing,
        })

    if roi_basis == "WORST_CASE":
        rows.sort(key=lambda r: r["worst_case_roi_pct"], reverse=True)
    else:
        rows.sort(key=lambda r: r["return_pct"], reverse=True)
    return rows

MAX_HISTORY_POINTS = 2000


def _normalize_history_list(raw_hist: Any, fallback_ts: str = "") -> List[Dict[str, Any]]:
    if not isinstance(raw_hist, list):
        return []
    out: List[Dict[str, Any]] = []
    for pt in raw_hist:
        if not isinstance(pt, dict):
            continue
        p_inr = safe_float(pt.get("pnl_inr", pt.get("u_inr", pt.get("inr"))), 0.0)
        p_usd = safe_float(pt.get("pnl_usd", pt.get("u_usd", pt.get("usd"))), 0.0)
        d_pr = safe_float(pt.get("d_price", pt.get("d_bid", pt.get("delta_price"))), 0.0)
        b_pr = safe_float(pt.get("b_price", pt.get("b_ask", pt.get("bybit_price"))), 0.0)
        ts_raw = pt.get("ts_ist") or pt.get("ts") or pt.get("time") or fallback_ts or now_ist_str()
        ts_ist = to_ist_str(str(ts_raw))
        out.append({
            "ts_ist": ts_ist,
            "epoch": int(safe_float(pt.get("epoch"), time.time())),
            "pnl_inr": round(p_inr, 2),
            "pnl_usd": round(p_usd, 2),
            "d_price": round(d_pr, 2),
            "b_price": round(b_pr, 2),
            "d_bid": round(safe_float(pt.get("d_bid"), d_pr), 2),
            "d_ask": round(safe_float(pt.get("d_ask"), d_pr), 2),
            "d_mark": round(safe_float(pt.get("d_mark"), d_pr), 2),
            "b_bid": round(safe_float(pt.get("b_bid"), b_pr), 2),
            "b_ask": round(safe_float(pt.get("b_ask"), b_pr), 2),
            "b_mark": round(safe_float(pt.get("b_mark"), b_pr), 2),
            "spot": round(safe_float(pt.get("spot"), 0.0), 2),
        })
    return out[-MAX_HISTORY_POINTS:]


def _append_history_point(hist: List[Dict[str, Any]], pt: Dict[str, Any]) -> None:
    if len(hist) < MAX_HISTORY_POINTS:
        hist.append(pt)
        return
    # Keep entry point (index 0) and downsample middle if exceeding MAX_HISTORY_POINTS
    hist.pop(1)
    hist.append(pt)


class PaperTradingEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self._last_disk_save = 0.0
        self._dirty = False
        self._default_config = {
            "min_return_pct": 50.0,
            "assets": "ALL",
            "max_open_trades": 5,
            "max_alloc_pct": 20.0,
            "liquidity_usage_pct": 50.0,
            "min_qty": 0.01,
            "delta_rate": 85.0,
            "shark_rate": 102.0,
            "mtm_mode": "MARK",
            "delta_notional_pct": 0.010,
            "delta_cap_pct": 3.5,
            "shark_notional_pct": 0.012,
            "shark_cap_pct": 12.5,
            "apply_gst": True,
            "hedge_enabled": False,
            "hedge_otm_pct": 10.0,
            "hedge_max_cost_pct": 20.0,
        }
        if not self._load_from_disk():
            self.reset(starting_capital_inr=100000.0)

    def _load_from_disk(self) -> bool:
        if not os.path.exists(PAPER_LEDGER_PATH):
            return False
        try:
            with open(PAPER_LEDGER_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            with self.lock:
                self.starting_capital_inr = safe_float(data.get("starting_capital_inr"), 100000.0)
                self.delta_cash_inr = safe_float(data.get("delta_cash_inr"), self.starting_capital_inr / 2.0)
                self.shark_cash_inr = safe_float(data.get("shark_cash_inr"), self.starting_capital_inr / 2.0)
                self.algo_enabled = bool(data.get("algo_enabled", False))
                cfg = dict(self._default_config)
                cfg.update(data.get("config") or {})
                self.config = cfg

                open_pos = []
                for p in data.get("open_positions") or []:
                    p["opened_at"] = to_ist_str(str(p.get("opened_at") or ""))
                    p["pnl_history"] = _normalize_history_list(p.get("pnl_history"), p["opened_at"])
                    buy_c = safe_float(p.get("buy_cost_inr"), 0.0)
                    marg = safe_float(p.get("margin_locked_inr"), 0.0)
                    t_inr = safe_float(p.get("traded_amount_inr"), buy_c + marg)
                    d_r = safe_float(p.get("delta_rate"), cfg["delta_rate"])
                    s_r = safe_float(p.get("shark_rate"), cfg["shark_rate"])
                    avg_r = (d_r + s_r) / 2.0 if (d_r + s_r) > 0 else 93.5
                    p["traded_amount_inr"] = round(t_inr, 2)
                    p["traded_amount_usd"] = round(safe_float(p.get("traded_amount_usd"), t_inr / avg_r), 2)
                    u_inr = safe_float(p.get("unrealized_inr"), 0.0)
                    p["roi_pct"] = round((u_inr / t_inr) * 100.0, 2) if t_inr > 0 else 0.0
                    p.setdefault("mfe_inr", u_inr)
                    p.setdefault("mfe_usd", safe_float(p.get("unrealized_usd"), 0.0))
                    p.setdefault("mae_inr", u_inr)
                    p.setdefault("mae_usd", safe_float(p.get("unrealized_usd"), 0.0))
                    p.setdefault("note", "")
                    open_pos.append(p)
                self.open_positions = open_pos

                closed_list = []
                for c in data.get("closed_trades") or []:
                    c["opened_at"] = to_ist_str(str(c.get("opened_at") or ""))
                    c["closed_at"] = to_ist_str(str(c.get("closed_at") or ""))
                    c["pnl_history"] = _normalize_history_list(c.get("pnl_history"), c["opened_at"])
                    t_inr = safe_float(c.get("traded_amount_inr"), 0.0)
                    if t_inr <= 0:
                        t_inr = safe_float(c.get("buy_cost_inr"), 0.0) + safe_float(c.get("margin_locked_inr"), 0.0)
                    c["traded_amount_inr"] = round(t_inr, 2)
                    c["traded_amount_usd"] = round(safe_float(c.get("traded_amount_usd"), t_inr / 93.5), 2)
                    r_inr = safe_float(c.get("realized_inr"), 0.0)
                    c["roi_pct"] = round((r_inr / t_inr) * 100.0, 2) if t_inr > 0 else 0.0
                    c.setdefault("mfe_inr", r_inr)
                    c.setdefault("mfe_usd", safe_float(c.get("realized_usd"), 0.0))
                    c.setdefault("mae_inr", r_inr)
                    c.setdefault("mae_usd", safe_float(c.get("realized_usd"), 0.0))
                    c.setdefault("note", "")
                    closed_list.append(c)
                self.closed_trades = closed_list
            return True
        except Exception:
            return False

    def _save_to_disk_locked(self, force: bool = False) -> None:
        now = time.time()
        if not force and (not self._dirty or (now - self._last_disk_save) < 30.0):
            return
        payload = {
            "starting_capital_inr": self.starting_capital_inr,
            "delta_cash_inr": self.delta_cash_inr,
            "shark_cash_inr": self.shark_cash_inr,
            "algo_enabled": self.algo_enabled,
            "config": self.config,
            "open_positions": self.open_positions,
            "closed_trades": self.closed_trades[:2000],
            "saved_at": now_ist_str(),
        }
        try:
            _atomic_write_json(PAPER_LEDGER_PATH, payload)
            self._last_disk_save = now
            self._dirty = False
        except Exception:
            pass

    def flush_to_disk(self, force: bool = False) -> None:
        with self.lock:
            self._save_to_disk_locked(force=force)

    def reset(self, starting_capital_inr: float = 100000.0) -> None:
        with self.lock:
            self.starting_capital_inr = float(starting_capital_inr)
            self.delta_cash_inr = round(self.starting_capital_inr / 2.0, 2)
            self.shark_cash_inr = round(self.starting_capital_inr / 2.0, 2)
            self.algo_enabled = False
            self.config = dict(self._default_config)
            self.open_positions: List[Dict[str, Any]] = []
            self.closed_trades: List[Dict[str, Any]] = []
            self._save_to_disk_locked(force=True)

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "min_return_pct", "assets", "max_open_trades", "max_alloc_pct",
                "liquidity_usage_pct", "min_qty", "delta_rate", "shark_rate",
                "mtm_mode", "delta_notional_pct", "delta_cap_pct",
                "shark_notional_pct", "shark_cap_pct", "apply_gst",
                "hedge_enabled", "hedge_otm_pct", "hedge_max_cost_pct",
            ):
                if k in updates:
                    self.config[k] = updates[k]
            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])

            # Immediately recalculate MTM for all open positions if mtm_mode or rates changed
            for pos in self.open_positions:
                d_mtm_pr, b_mtm_pr = self._select_mtm_prices(pos)
                u_inr, u_usd = self._compute_mtm(pos, d_mtm_pr, b_mtm_pr)
                pos["unrealized_inr"] = u_inr
                pos["unrealized_usd"] = u_usd
                t_inr = pos.get("traded_amount_inr", 0.0)
                pos["roi_pct"] = round((u_inr / t_inr) * 100.0, 2) if t_inr > 0 else 0.0
                if u_inr > pos.get("mfe_inr", u_inr):
                    pos["mfe_inr"] = u_inr
                    pos["mfe_usd"] = u_usd
                if u_inr < pos.get("mae_inr", u_inr):
                    pos["mae_inr"] = u_inr
                    pos["mae_usd"] = u_usd
            self._save_to_disk_locked(force=True)
            return dict(self.config)

    def _select_mtm_prices(self, pos: Dict[str, Any]) -> Tuple[float, float]:
        mode = str(self.config.get("mtm_mode", "MARK")).upper()
        if mode == "WORST_CASE":
            d_pr = safe_float(pos.get("current_delta_bid"), pos["entry_buy_usd"])
            b_pr = safe_float(pos.get("current_bybit_ask"), pos["entry_sell_usd"])
            return d_pr, b_pr

        # MARK mode: use exchange mark price, fallback to mid-price, fallback to bid/ask
        d_mark = safe_float(pos.get("current_delta_mark"), 0.0)
        if d_mark <= 0:
            db = safe_float(pos.get("current_delta_bid"), 0.0)
            da = safe_float(pos.get("current_delta_ask"), 0.0)
            d_mark = (db + da) / 2.0 if (db > 0 and da > 0) else (db or pos["entry_buy_usd"])

        b_mark = safe_float(pos.get("current_bybit_mark"), 0.0)
        if b_mark <= 0:
            bb = safe_float(pos.get("current_bybit_bid"), 0.0)
            ba = safe_float(pos.get("current_bybit_ask"), 0.0)
            b_mark = (bb + ba) / 2.0 if (bb > 0 and ba > 0) else (ba or pos["entry_sell_usd"])

        return d_mark, b_mark

    def _compute_mtm(self, pos: Dict[str, Any], cur_d_price: float, cur_b_price: float) -> Tuple[float, float]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]

        delta_mtm_inr = (cur_d_price * qty * d_rate) - pos["buy_cost_inr"]
        shark_mtm_inr = pos["sell_credit_inr"] - (cur_b_price * qty * s_rate)
        hedge_cost_inr = safe_float(pos.get("hedge_cost_inr"), 0.0)
        mtm_inr = delta_mtm_inr + shark_mtm_inr - hedge_cost_inr

        mtm_usd = (
            (cur_d_price - pos["entry_buy_usd"]) * qty
            + (pos["entry_sell_usd"] - cur_b_price) * qty
            - pos["entry_fees_usd"]
            - safe_float(pos.get("hedge_cost_usd"), 0.0)
        )
        return round(mtm_inr, 2), round(mtm_usd, 2)

    def _find_best_hedge_wing(
        self,
        row: Dict[str, Any],
        bybit_map: Optional[Dict[Tuple[str, str, str, float], Dict[str, Any]]],
    ) -> Optional[Dict[str, Any]]:
        if not bybit_map or not bool(self.config.get("hedge_enabled", False)):
            return None
        asset = row["asset"]
        opt_code = "C" if row["type"] == "CALL" else "P"
        expiry = row["expiry"]
        k_short = float(row["strike"])
        spread = max(0.0, float(row["sell_price"]) - float(row["buy_price"]))
        if spread <= 0:
            return None

        otm_pct = max(1.0, safe_float(self.config.get("hedge_otm_pct"), 10.0)) / 100.0
        max_cost_pct = max(1.0, safe_float(self.config.get("hedge_max_cost_pct"), 20.0)) / 100.0
        target_strike = k_short * (1.0 + otm_pct) if opt_code == "C" else k_short * (1.0 - otm_pct)
        max_cost_usd = spread * max_cost_pct

        candidates: List[Tuple[float, float, Dict[str, Any]]] = []
        for (a, oc, exp, k), q in bybit_map.items():
            if a != asset or oc != opt_code or exp != expiry:
                continue
            if opt_code == "C" and k <= k_short:
                continue
            if opt_code == "P" and k >= k_short:
                continue
            ask = safe_float(q.get("ask"), 0.0)
            if ask <= 0:
                continue
            candidates.append((abs(k - target_strike), k, {"strike": k, "ask": ask, "symbol": q.get("symbol", "")}))

        if not candidates:
            return None
        within_budget = [c for c in candidates if c[2]["ask"] <= max_cost_usd]
        pool = within_budget if within_budget else sorted(candidates, key=lambda x: x[2]["ask"])
        pool.sort(key=lambda x: x[0])
        return pool[0][2]

    def _open_trade_locked(
        self,
        row: Dict[str, Any],
        qty: float,
        source_mode: str = "AUTO",
        bybit_map: Optional[Dict[Tuple[str, str, str, float], Dict[str, Any]]] = None,
    ) -> Optional[Dict[str, Any]]:
        if qty <= 0:
            return None
        d_rate = float(self.config["delta_rate"])
        s_rate = float(self.config["shark_rate"])
        d_notional = float(self.config["delta_notional_pct"])
        d_cap = float(self.config["delta_cap_pct"])
        s_notional = float(self.config["shark_notional_pct"])
        s_cap = float(self.config["shark_cap_pct"])
        apply_gst = bool(self.config["apply_gst"])

        buy_price = float(row["buy_price"])
        sell_price = float(row["sell_price"])
        spot_val = safe_float(row.get("spot"), 0.0)

        breakdown = compute_trade_breakdown(
            qty=qty,
            buy_price_usd=buy_price,
            sell_price_usd=sell_price,
            delta_rate=d_rate,
            shark_rate=s_rate,
            spot_price_usd=spot_val,
            delta_notional_pct=d_notional,
            delta_cap_pct=d_cap,
            shark_notional_pct=s_notional,
            shark_cap_pct=s_cap,
            apply_gst=apply_gst,
        )

        # Require net positive profit after real fees for Auto-Algo
        if source_mode == "AUTO" and breakdown["net_profit_usd"] <= 0:
            return None

        buy_cost_inr = breakdown["buy_total_inr"]
        sell_credit_inr = breakdown["sell_net_inr"]

        hedge = self._find_best_hedge_wing(row, bybit_map)
        hedge_strike = None
        hedge_cost_usd = 0.0
        hedge_cost_inr = 0.0
        if hedge:
            hedge_strike = hedge["strike"]
            hedge_cost_usd = round(hedge["ask"] * qty, 4)
            hedge_cost_inr = round(hedge_cost_usd * s_rate, 2)
            wing_width = abs(float(hedge_strike) - float(row["strike"]))
            margin_locked_inr = round(max(wing_width * qty * s_rate, 500.0), 2)
        else:
            margin_locked_inr = round(max(sell_price * qty * s_rate * 1.5, 500.0), 2)

        total_shark_needed = margin_locked_inr + hedge_cost_inr
        if buy_cost_inr > self.delta_cash_inr or total_shark_needed > self.shark_cash_inr:
            return None

        self.delta_cash_inr = round(self.delta_cash_inr - buy_cost_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr - total_shark_needed, 2)

        traded_amount_inr = round(buy_cost_inr + margin_locked_inr + hedge_cost_inr, 2)
        avg_rate = (d_rate + s_rate) / 2.0 if (d_rate + s_rate) > 0 else 93.5
        traded_amount_usd = round(traded_amount_inr / avg_rate, 2)

        cur_d_bid = safe_float(row.get("delta_bid"), buy_price)
        cur_d_ask = safe_float(row.get("delta_ask"), buy_price)
        cur_d_mark = safe_float(row.get("delta_mark"), (cur_d_bid + cur_d_ask) / 2.0 if cur_d_bid > 0 else buy_price)
        cur_b_bid = safe_float(row.get("bybit_bid"), sell_price)
        cur_b_ask = safe_float(row.get("bybit_ask"), sell_price)
        cur_b_mark = safe_float(row.get("bybit_mark"), (cur_b_bid + cur_b_ask) / 2.0 if cur_b_ask > 0 else sell_price)

        opened_ts = now_ist_str()
        pos: Dict[str, Any] = {
            "id": str(uuid.uuid4())[:8],
            "opened_at": opened_ts,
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
            "expected_profit_usd": round(breakdown["net_profit_usd"] - hedge_cost_usd, 2),
            "expected_profit_inr": round(breakdown["net_profit_inr"] - hedge_cost_inr, 2),
            "fx_bonus_inr": breakdown["fx_bonus_inr"],
            "return_pct_entry": row["return_pct"],
            "liquidity_tier": row.get("liquidity_tier", "MODERATE"),
            "bottleneck_units": row.get("bottleneck_units", qty),
            "delta_rate": d_rate,
            "shark_rate": s_rate,
            "delta_notional_pct": d_notional,
            "delta_cap_pct": d_cap,
            "shark_notional_pct": s_notional,
            "shark_cap_pct": s_cap,
            "apply_gst": apply_gst,
            "entry_fees_usd": breakdown["total_fees_usd"],
            "entry_fees_inr": breakdown["total_fees_inr"],
            "buy_cost_inr": buy_cost_inr,
            "sell_credit_inr": sell_credit_inr,
            "margin_locked_inr": margin_locked_inr,
            "hedge_strike": hedge_strike,
            "hedge_cost_usd": hedge_cost_usd,
            "hedge_cost_inr": hedge_cost_inr,
            "traded_amount_inr": traded_amount_inr,
            "traded_amount_usd": traded_amount_usd,
            "current_delta_bid": cur_d_bid,
            "current_delta_ask": cur_d_ask,
            "current_delta_mark": cur_d_mark,
            "current_bybit_bid": cur_b_bid,
            "current_bybit_ask": cur_b_ask,
            "current_bybit_mark": cur_b_mark,
            "spot": spot_val,
            "unrealized_inr": 0.0,
            "unrealized_usd": 0.0,
            "roi_pct": 0.0,
            "mfe_inr": 0.0,
            "mfe_usd": 0.0,
            "mae_inr": 0.0,
            "mae_usd": 0.0,
            "note": "",
            "pnl_history": [],
        }
        d_mtm_pr, b_mtm_pr = self._select_mtm_prices(pos)
        u_inr, u_usd = self._compute_mtm(pos, d_mtm_pr, b_mtm_pr)
        pos["unrealized_inr"] = u_inr
        pos["unrealized_usd"] = u_usd
        pos["roi_pct"] = round((u_inr / traded_amount_inr) * 100.0, 2) if traded_amount_inr > 0 else 0.0
        pos["mfe_inr"] = u_inr
        pos["mfe_usd"] = u_usd
        pos["mae_inr"] = u_inr
        pos["mae_usd"] = u_usd

        _append_history_point(pos["pnl_history"], {
            "ts_ist": opened_ts,
            "epoch": int(time.time()),
            "pnl_inr": u_inr,
            "pnl_usd": u_usd,
            "d_price": round(d_mtm_pr, 2),
            "b_price": round(b_mtm_pr, 2),
            "d_bid": round(cur_d_bid, 2),
            "d_ask": round(cur_d_ask, 2),
            "d_mark": round(cur_d_mark, 2),
            "b_bid": round(cur_b_bid, 2),
            "b_ask": round(cur_b_ask, 2),
            "b_mark": round(cur_b_mark, 2),
            "spot": round(spot_val, 2),
        })

        self.open_positions.append(pos)
        self._save_to_disk_locked(force=True)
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
        spot_val: float = 0.0,
        is_expiry_settlement: bool = False,
    ) -> Dict[str, Any]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        d_notional = safe_float(pos.get("delta_notional_pct"), 0.010)
        d_cap = safe_float(pos.get("delta_cap_pct"), 3.5)
        s_notional = safe_float(pos.get("shark_notional_pct"), 0.012)
        s_cap = safe_float(pos.get("shark_cap_pct"), 12.5)
        apply_gst = bool(pos.get("apply_gst", True))

        delta_exit_fee_usd = calculate_exchange_fee_usd(
            qty, delta_exit_usd, spot_val, d_notional, d_cap, apply_gst
        ) if delta_exit_usd > 0 else 0.0

        # At expiry, OTM options (intrinsic == 0) have $0 settlement fee
        if is_expiry_settlement and shark_exit_usd <= 0:
            shark_exit_fee_usd = 0.0
        else:
            shark_exit_fee_usd = calculate_exchange_fee_usd(
                qty, shark_exit_usd, spot_val, s_notional, s_cap, apply_gst
            ) if shark_exit_usd > 0 else 0.0

        # If hedge wing was bought, credit its expiry intrinsic value (if ITM)
        hedge_payoff_usd = 0.0
        if pos.get("hedge_strike") is not None and spot_val > 0:
            hk = float(pos["hedge_strike"])
            if pos["type"] == "CALL":
                hedge_payoff_usd = max(0.0, spot_val - hk) * qty
            else:
                hedge_payoff_usd = max(0.0, hk - spot_val) * qty

        delta_exit_fee_inr = delta_exit_fee_usd * d_rate
        shark_exit_fee_inr = shark_exit_fee_usd * s_rate

        delta_proceeds_inr = (delta_exit_usd * qty * d_rate) - delta_exit_fee_inr
        shark_buyback_inr = (shark_exit_usd * qty * s_rate) + shark_exit_fee_inr
        hedge_payoff_inr = hedge_payoff_usd * s_rate
        hedge_cost_inr = safe_float(pos.get("hedge_cost_inr"), 0.0)
        hedge_cost_usd = safe_float(pos.get("hedge_cost_usd"), 0.0)

        self.delta_cash_inr = round(self.delta_cash_inr + delta_proceeds_inr, 2)
        self.shark_cash_inr = round(
            self.shark_cash_inr + pos["margin_locked_inr"] + pos["sell_credit_inr"] - shark_buyback_inr + hedge_payoff_inr,
            2,
        )

        realized_inr = round(
            (delta_proceeds_inr - pos["buy_cost_inr"])
            + (pos["sell_credit_inr"] - shark_buyback_inr)
            + hedge_payoff_inr - hedge_cost_inr,
            2,
        )
        total_fees_usd = round(pos["entry_fees_usd"] + delta_exit_fee_usd + shark_exit_fee_usd, 4)
        realized_usd = round(
            (delta_exit_usd - pos["entry_buy_usd"]) * qty
            + (pos["entry_sell_usd"] - shark_exit_usd) * qty
            - total_fees_usd
            + hedge_payoff_usd - hedge_cost_usd,
            2,
        )

        closed_ts = now_ist_str()
        hist = list(pos.get("pnl_history") or [])
        _append_history_point(hist, {
            "ts_ist": closed_ts,
            "epoch": int(time.time()),
            "pnl_inr": realized_inr,
            "pnl_usd": realized_usd,
            "d_price": round(delta_exit_usd, 2),
            "b_price": round(shark_exit_usd, 2),
            "d_bid": round(delta_exit_usd, 2),
            "d_ask": round(safe_float(pos.get("current_delta_ask"), delta_exit_usd), 2),
            "d_mark": round(delta_exit_usd, 2),
            "b_bid": round(safe_float(pos.get("current_bybit_bid"), shark_exit_usd), 2),
            "b_ask": round(shark_exit_usd, 2),
            "b_mark": round(shark_exit_usd, 2),
            "spot": round(spot_val, 2),
        })

        t_inr = safe_float(pos.get("traded_amount_inr"), pos["buy_cost_inr"] + pos["margin_locked_inr"] + hedge_cost_inr)
        t_usd = safe_float(pos.get("traded_amount_usd"), t_inr / ((d_rate + s_rate) / 2.0))
        roi_pct = round((realized_inr / t_inr) * 100.0, 2) if t_inr > 0 else 0.0

        mfe_inr = max(safe_float(pos.get("mfe_inr"), realized_inr), realized_inr)
        mfe_usd = max(safe_float(pos.get("mfe_usd"), realized_usd), realized_usd)
        mae_inr = min(safe_float(pos.get("mae_inr"), realized_inr), realized_inr)
        mae_usd = min(safe_float(pos.get("mae_usd"), realized_usd), realized_usd)

        closed = {
            "id": pos["id"],
            "opened_at": pos["opened_at"],
            "closed_at": closed_ts,
            "reason": reason,
            "mode": pos["mode"],
            "asset": pos["asset"],
            "type": pos["type"],
            "strike": pos["strike"],
            "expiry": pos["expiry"],
            "qty": qty,
            "entry_buy_usd": pos["entry_buy_usd"],
            "entry_sell_usd": pos["entry_sell_usd"],
            "exit_delta_usd": round(delta_exit_usd, 2),
            "exit_shark_usd": round(shark_exit_usd, 2),
            "total_fees_usd": total_fees_usd,
            "buy_cost_inr": pos["buy_cost_inr"],
            "margin_locked_inr": pos["margin_locked_inr"],
            "hedge_strike": pos.get("hedge_strike"),
            "hedge_cost_inr": hedge_cost_inr,
            "traded_amount_inr": round(t_inr, 2),
            "traded_amount_usd": round(t_usd, 2),
            "realized_usd": realized_usd,
            "realized_inr": realized_inr,
            "roi_pct": roi_pct,
            "mfe_inr": round(mfe_inr, 2),
            "mfe_usd": round(mfe_usd, 2),
            "mae_inr": round(mae_inr, 2),
            "mae_usd": round(mae_usd, 2),
            "note": pos.get("note", ""),
            "pnl_history": hist,
        }
        self.closed_trades.insert(0, closed)
        self._save_to_disk_locked(force=True)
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
                        spot_val=safe_float(pos.get("spot"), 0.0),
                        is_expiry_settlement=False,
                    )
            return None

    def set_trade_note(self, trade_id: str, note: str) -> bool:
        with self.lock:
            for p in self.open_positions:
                if p["id"] == trade_id:
                    p["note"] = note
                    self._save_to_disk_locked(force=True)
                    return True
            for c in self.closed_trades:
                if c["id"] == trade_id:
                    c["note"] = note
                    self._save_to_disk_locked(force=True)
                    return True
            return False

    def get_trade_history(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for p in self.open_positions:
                if p["id"] == trade_id:
                    return {
                        "trade": {k: v for k, v in p.items() if k != "pnl_history"},
                        "status": "OPEN",
                        "pnl_history": _normalize_history_list(p.get("pnl_history"), p.get("opened_at", "")),
                    }
            for c in self.closed_trades:
                if c["id"] == trade_id:
                    return {
                        "trade": {k: v for k, v in c.items() if k != "pnl_history"},
                        "status": "CLOSED",
                        "pnl_history": _normalize_history_list(c.get("pnl_history"), c.get("opened_at", "")),
                    }
            return None

    def process_tick(
        self,
        delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
        bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
    ) -> None:
        now_utc = datetime.now(timezone.utc)
        now_epoch = int(time.time())
        now_ist = now_ist_str()

        with self.lock:
            remaining: List[Dict[str, Any]] = []
            for pos in self.open_positions:
                opt_code = "C" if pos["type"] == "CALL" else "P"
                key = (pos["asset"], opt_code, pos["expiry"], float(pos["strike"]))
                d_quote = delta_map.get(key)
                b_quote = bybit_map.get(key)

                cur_d_bid = d_quote["bid"] if d_quote and d_quote["bid"] > 0 else pos.get("current_delta_bid", pos["entry_buy_usd"])
                cur_d_ask = d_quote["ask"] if d_quote and d_quote["ask"] > 0 else pos.get("current_delta_ask", pos["entry_buy_usd"])
                cur_d_mark = d_quote["mark"] if d_quote and d_quote["mark"] > 0 else pos.get("current_delta_mark", cur_d_bid)

                cur_b_bid = b_quote["bid"] if b_quote and b_quote["bid"] > 0 else pos.get("current_bybit_bid", pos["entry_sell_usd"])
                cur_b_ask = b_quote["ask"] if b_quote and b_quote["ask"] > 0 else pos.get("current_bybit_ask", pos["entry_sell_usd"])
                cur_b_mark = b_quote["mark"] if b_quote and b_quote["mark"] > 0 else pos.get("current_bybit_mark", cur_b_ask)

                spot_val = safe_float((b_quote or d_quote or {}).get("spot"), pos.get("spot", 0.0))

                pos["current_delta_bid"] = cur_d_bid
                pos["current_delta_ask"] = cur_d_ask
                pos["current_delta_mark"] = cur_d_mark
                pos["current_bybit_bid"] = cur_b_bid
                pos["current_bybit_ask"] = cur_b_ask
                pos["current_bybit_mark"] = cur_b_mark
                pos["spot"] = spot_val

                expiry_dt = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                if now_utc >= expiry_dt:
                    intrinsic = 0.0
                    if spot_val > 0:
                        if pos["type"] == "CALL":
                            intrinsic = max(0.0, spot_val - pos["strike"])
                        else:
                            intrinsic = max(0.0, pos["strike"] - spot_val)
                    self._close_position_locked(
                        pos,
                        delta_exit_usd=cur_d_bid,
                        shark_exit_usd=intrinsic,
                        reason="1:30PM_IST_EXPIRY (Both Legs Closed)",
                        spot_val=spot_val,
                        is_expiry_settlement=True,
                    )
                else:
                    d_mtm_pr, b_mtm_pr = self._select_mtm_prices(pos)
                    u_inr, u_usd = self._compute_mtm(pos, d_mtm_pr, b_mtm_pr)
                    pos["unrealized_inr"] = u_inr
                    pos["unrealized_usd"] = u_usd
                    t_inr = pos.get("traded_amount_inr", 0.0)
                    pos["roi_pct"] = round((u_inr / t_inr) * 100.0, 2) if t_inr > 0 else 0.0

                    if u_inr > pos.get("mfe_inr", u_inr):
                        pos["mfe_inr"] = u_inr
                        pos["mfe_usd"] = u_usd
                    if u_inr < pos.get("mae_inr", u_inr):
                        pos["mae_inr"] = u_inr
                        pos["mae_usd"] = u_usd

                    hist = pos.setdefault("pnl_history", [])
                    if not hist or (now_epoch - int(hist[-1].get("epoch", 0))) >= 15:
                        _append_history_point(hist, {
                            "ts_ist": now_ist,
                            "epoch": now_epoch,
                            "pnl_inr": u_inr,
                            "pnl_usd": u_usd,
                            "d_price": round(d_mtm_pr, 2),
                            "b_price": round(b_mtm_pr, 2),
                            "d_bid": round(cur_d_bid, 2),
                            "d_ask": round(cur_d_ask, 2),
                            "d_mark": round(cur_d_mark, 2),
                            "b_bid": round(cur_b_bid, 2),
                            "b_ask": round(cur_b_ask, 2),
                            "b_mark": round(cur_b_mark, 2),
                            "spot": round(spot_val, 2),
                        })
                        self._dirty = True
                    remaining.append(pos)
            self.open_positions = remaining

            if not self.algo_enabled:
                self._save_to_disk_locked(force=False)
                return
            if len(self.open_positions) >= int(self.config["max_open_trades"]):
                self._save_to_disk_locked(force=False)
                return

            open_keys = {(p["asset"], p["type"], p["expiry"], float(p["strike"])) for p in self.open_positions}
            equity_inr = self.delta_cash_inr + self.shark_cash_inr + sum(
                p["buy_cost_inr"] + p["margin_locked_inr"] + safe_float(p.get("hedge_cost_inr"), 0.0) + p["unrealized_inr"]
                for p in self.open_positions
            )
            max_trade_inr = max(100.0, equity_inr * (float(self.config["max_alloc_pct"]) / 100.0))

            candidates = compute_arbitrage_rows(
                delta_map=delta_map,
                bybit_map=bybit_map,
                asset_filter=str(self.config["assets"]),
                min_return_pct=float(self.config["min_return_pct"]),
                option_type="ALL",
                direction="SELL_COINSWITCH_BUY_DELTA",
                only_liquid=True,
                roi_basis="VIDEO",
                liquidity_usage_pct=float(self.config["liquidity_usage_pct"]),
                min_qty=float(self.config["min_qty"]),
                max_trade_inr=max_trade_inr,
                delta_rate=float(self.config["delta_rate"]),
                shark_rate=float(self.config["shark_rate"]),
                delta_notional_pct=float(self.config["delta_notional_pct"]),
                delta_cap_pct=float(self.config["delta_cap_pct"]),
                shark_notional_pct=float(self.config["shark_notional_pct"]),
                shark_cap_pct=float(self.config["shark_cap_pct"]),
                apply_gst=bool(self.config["apply_gst"]),
            )

            for row in candidates:
                if len(self.open_positions) >= int(self.config["max_open_trades"]):
                    break
                # Skip expired contracts
                try:
                    exp_dt = datetime.strptime(row["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                    if now_utc >= exp_dt:
                        continue
                except ValueError:
                    continue
                r_key = (row["asset"], row["type"], row["expiry"], float(row["strike"]))
                if r_key in open_keys:
                    continue
                if row["suggested_qty"] >= float(self.config["min_qty"]):
                    opened = self._open_trade_locked(row, row["suggested_qty"], source_mode="AUTO", bybit_map=bybit_map)
                    if opened:
                        open_keys.add(r_key)

            self._save_to_disk_locked(force=False)

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            d_rate = float(self.config["delta_rate"])
            s_rate = float(self.config["shark_rate"])
            locked_inr = sum(
                p["buy_cost_inr"] + p["margin_locked_inr"] + safe_float(p.get("hedge_cost_inr"), 0.0)
                for p in self.open_positions
            )
            unrealized_inr = sum(p["unrealized_inr"] for p in self.open_positions)
            unrealized_usd = sum(p["unrealized_usd"] for p in self.open_positions)
            realized_inr = sum(t["realized_inr"] for t in self.closed_trades)
            realized_usd = sum(t["realized_usd"] for t in self.closed_trades)
            equity_inr = self.delta_cash_inr + self.shark_cash_inr + locked_inr + unrealized_inr
            avg_rate = (d_rate + s_rate) / 2.0

            wins = sum(1 for t in self.closed_trades if safe_float(t.get("realized_inr"), 0.0) > 0)
            total_closed = len(self.closed_trades)
            win_rate = round((wins / total_closed) * 100.0, 1) if total_closed > 0 else 0.0
            avg_mfe = round(sum(safe_float(t.get("mfe_inr"), 0.0) for t in self.closed_trades) / total_closed, 2) if total_closed > 0 else 0.0
            avg_mae = round(sum(safe_float(t.get("mae_inr"), 0.0) for t in self.closed_trades) / total_closed, 2) if total_closed > 0 else 0.0

            open_light = [{k: v for k, v in p.items() if k != "pnl_history"} | {"history_count": len(p.get("pnl_history") or [])} for p in self.open_positions]
            closed_light = [{k: v for k, v in c.items() if k != "pnl_history"} | {"history_count": len(c.get("pnl_history") or [])} for c in self.closed_trades[:100]]

            # Full equity/drawdown curve across up to 2,000 closed trades (chronological)
            equity_curve: List[Dict[str, Any]] = []
            cum_inr = 0.0
            peak_inr = 0.0
            for t in reversed(self.closed_trades[:2000]):
                cum_inr += safe_float(t.get("realized_inr"), 0.0)
                if cum_inr > peak_inr:
                    peak_inr = cum_inr
                dd_inr = cum_inr - peak_inr
                equity_curve.append({
                    "id": t.get("id", ""),
                    "ts": t.get("closed_at", ""),
                    "cum_inr": round(cum_inr, 2),
                    "dd_inr": round(dd_inr, 2),
                    "pnl_inr": round(safe_float(t.get("realized_inr"), 0.0), 2),
                })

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
                "win_rate_pct": win_rate,
                "closed_count": total_closed,
                "avg_mfe_inr": avg_mfe,
                "avg_mae_inr": avg_mae,
                "equity_curve": equity_curve,
                "config": dict(self.config),
                "open_positions": open_light,
                "closed_trades": closed_light,
            }


PAPER_ENGINE = PaperTradingEngine()

class LiveTradingEngine:
    """PIN-protected encrypted API vault + Live Trading status & controls."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.pin_configured = False
        self.unlocked = False
        self.dry_run = True
        self.live_algo_enabled = False
        self.kill_switch_triggered = False
        self.salt_hex = ""
        self.pin_hash_hex = ""
        self.encrypted_secrets = ""
        self.secrets_plain: Dict[str, Dict[str, str]] = {
            "delta": {"api_key": "", "api_secret": ""},
            "shark": {"api_key": "", "api_secret": ""},
            "coinswitch": {"api_key": "", "api_secret": ""},
        }
        self._active_key: Optional[bytes] = None
        self.live_orders: List[Dict[str, Any]] = []
        self._load_vault()

    def _derive_key(self, pin: str, salt_hex: str) -> bytes:
        return hashlib.pbkdf2_hmac("sha256", pin.encode("utf-8"), bytes.fromhex(salt_hex), 120000, dklen=32)

    def _xor_stream(self, key: bytes, nonce: bytes, data: bytes) -> bytes:
        out = bytearray()
        counter = 0
        while len(out) < len(data):
            block = hashlib.sha256(key + nonce + counter.to_bytes(4, "big")).digest()
            out.extend(block)
            counter += 1
        return bytes(b ^ k for b, k in zip(data, out[:len(data)]))

    def _encrypt_secrets(self, key: bytes, payload: Dict[str, Any]) -> str:
        raw = json.dumps(payload).encode("utf-8")
        nonce = secrets.token_bytes(16)
        ct = self._xor_stream(key, nonce, raw)
        mac = hmac.new(key, nonce + ct, hashlib.sha256).digest()
        return base64.b64encode(nonce + mac + ct).decode("ascii")

    def _decrypt_secrets(self, key: bytes, token: str) -> Dict[str, Any]:
        blob = base64.b64decode(token.encode("ascii"))
        if len(blob) < 48:
            raise ValueError("Corrupted vault")
        nonce, mac, ct = blob[:16], blob[16:48], blob[48:]
        expected = hmac.new(key, nonce + ct, hashlib.sha256).digest()
        if not hmac.compare_digest(mac, expected):
            raise ValueError("Invalid PIN or tampered vault")
        raw = self._xor_stream(key, nonce, ct)
        return json.loads(raw.decode("utf-8"))

    def _load_vault(self) -> None:
        if not os.path.exists(LIVE_VAULT_PATH):
            return
        try:
            with open(LIVE_VAULT_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.salt_hex = data.get("salt_hex", "")
            self.pin_hash_hex = data.get("pin_hash_hex", "")
            self.encrypted_secrets = data.get("encrypted_secrets", "")
            self.dry_run = bool(data.get("dry_run", True))
            self.live_orders = data.get("live_orders", [])[:100]
            self.pin_configured = bool(self.salt_hex and self.pin_hash_hex)
        except Exception:
            pass

    def _save_vault_locked(self) -> None:
        enc = self.encrypted_secrets
        if self._active_key is not None:
            enc = self._encrypt_secrets(self._active_key, self.secrets_plain)
            self.encrypted_secrets = enc
        _atomic_write_json(LIVE_VAULT_PATH, {
            "salt_hex": self.salt_hex,
            "pin_hash_hex": self.pin_hash_hex,
            "encrypted_secrets": enc,
            "dry_run": self.dry_run,
            "live_orders": self.live_orders[:100],
            "updated_at": now_ist_str(),
        })

    def set_pin(self, pin: str) -> Tuple[bool, str]:
        p = (pin or "").strip()
        if len(p) < 4 or len(p) > 16:
            return False, "PIN must be 4–16 characters."
        with self.lock:
            if self.pin_configured and not self.unlocked:
                return False, "Unlock the existing vault first before changing PIN."
            self.salt_hex = secrets.token_hex(16)
            key = self._derive_key(p, self.salt_hex)
            self.pin_hash_hex = hashlib.sha256(key + b":verify").hexdigest()
            self._active_key = key
            self.pin_configured = True
            self.unlocked = True
            self._save_vault_locked()
            return True, "PIN configured and vault unlocked."

    def unlock(self, pin: str) -> Tuple[bool, str]:
        p = (pin or "").strip()
        with self.lock:
            if not self.pin_configured:
                return False, "No PIN configured yet."
            key = self._derive_key(p, self.salt_hex)
            check = hashlib.sha256(key + b":verify").hexdigest()
            if not hmac.compare_digest(check, self.pin_hash_hex):
                return False, "Incorrect PIN."
            if self.encrypted_secrets:
                try:
                    loaded = self._decrypt_secrets(key, self.encrypted_secrets)
                    if isinstance(loaded, dict):
                        for ex in ("delta", "shark", "coinswitch"):
                            if ex in loaded and isinstance(loaded[ex], dict):
                                self.secrets_plain[ex] = {
                                    "api_key": str(loaded[ex].get("api_key", "")),
                                    "api_secret": str(loaded[ex].get("api_secret", "")),
                                }
                except Exception:
                    return False, "Vault decryption failed."
            self._active_key = key
            self.unlocked = True
            return True, "Vault unlocked."

    def lock_vault(self) -> None:
        with self.lock:
            self.unlocked = False
            self._active_key = None
            self.live_algo_enabled = False

    def save_keys(self, exchange: str, api_key: str, api_secret: str) -> Tuple[bool, str]:
        ex = exchange.strip().lower()
        if ex not in ("delta", "shark", "coinswitch"):
            return False, "Unsupported exchange."
        with self.lock:
            if not self.unlocked or self._active_key is None:
                return False, "Vault is locked. Unlock with your PIN first."
            self.secrets_plain[ex] = {
                "api_key": (api_key or "").strip(),
                "api_secret": (api_secret or "").strip(),
            }
            self._save_vault_locked()
            return True, f"Saved encrypted keys for {ex.upper()}."

    def update_controls(self, payload: Dict[str, Any]) -> Tuple[bool, str]:
        with self.lock:
            if "dry_run" in payload:
                self.dry_run = bool(payload["dry_run"])
            if "kill_switch" in payload and bool(payload["kill_switch"]):
                self.kill_switch_triggered = True
                self.live_algo_enabled = False
                self._save_vault_locked()
                return True, "Emergency Kill-Switch activated. Live algo halted."
            if "reset_kill_switch" in payload and bool(payload["reset_kill_switch"]):
                self.kill_switch_triggered = False
            if "live_algo_enabled" in payload:
                want = bool(payload["live_algo_enabled"])
                if want and not self.unlocked:
                    return False, "Unlock API Vault with your PIN before enabling Live Algo."
                if want and self.kill_switch_triggered:
                    return False, "Reset Emergency Kill-Switch before enabling Live Algo."
                self.live_algo_enabled = want
            self._save_vault_locked()
            return True, "Controls updated."

    def status(self) -> Dict[str, Any]:
        with self.lock:
            ex_status = {}
            for ex in ("delta", "shark", "coinswitch"):
                k = self.secrets_plain.get(ex, {}).get("api_key", "")
                s = self.secrets_plain.get(ex, {}).get("api_secret", "")
                masked = (k[:4] + "..." + k[-4:]) if len(k) > 8 else ("Configured" if k else "Not Set")
                ex_status[ex] = {
                    "configured": bool(k and s),
                    "masked_key": masked if self.unlocked else ("Encrypted" if self.pin_configured else "Not Set"),
                }
            return {
                "pin_configured": self.pin_configured,
                "unlocked": self.unlocked,
                "dry_run": self.dry_run,
                "live_algo_enabled": self.live_algo_enabled,
                "kill_switch_triggered": self.kill_switch_triggered,
                "exchanges": ex_status,
                "live_orders": list(self.live_orders[:50]),
            }


LIVE_ENGINE = LiveTradingEngine()


def _run_market_fetch(
    asset_upper: str,
    min_return: float,
    option_type: str,
    direction: str,
    only_liquid: bool,
    roi_basis: str = "VIDEO",
) -> Dict[str, Any]:
    started = time.time()
    fetch_assets = SUPPORTED_ASSETS if asset_upper == "ALL" else (asset_upper,)
    delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}
    bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}
    errors: List[str] = []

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
        roi_basis=roi_basis.upper(),
        liquidity_usage_pct=float(cfg["liquidity_usage_pct"]),
        min_qty=float(cfg["min_qty"]),
        max_trade_inr=max_trade_inr,
        delta_rate=float(cfg["delta_rate"]),
        shark_rate=float(cfg["shark_rate"]),
        delta_notional_pct=float(cfg["delta_notional_pct"]),
        delta_cap_pct=float(cfg["delta_cap_pct"]),
        shark_notional_pct=float(cfg["shark_notional_pct"]),
        shark_cap_pct=float(cfg["shark_cap_pct"]),
        apply_gst=bool(cfg["apply_gst"]),
    )

    _, active_proxy = get_bybit_tickers_endpoint()
    return {
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "timestamp_ist": now_ist_str(),
        "latency_ms": round((time.time() - started) * 1000),
        "delta_contracts": len(delta_map),
        "bybit_contracts": len(bybit_map),
        "bybit_proxy_url": active_proxy,
        "matched_opportunities": len(rows),
        "errors": errors,
        "rows": rows,
        "paper": snap,
    }


def _background_loop() -> None:
    while True:
        try:
            _run_market_fetch("ALL", 50.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True, "VIDEO")
        except Exception:
            pass
        time.sleep(5)


@app.on_event("startup")
def start_background_worker() -> None:
    t = threading.Thread(target=_background_loop, daemon=True, name="bg-market-loop")
    t.start()

@app.get("/api/proxy")
def get_proxy_config() -> JSONResponse:
    return JSONResponse({"ok": True, "bybit_proxy_url": load_bybit_proxy_url()})


@app.post("/api/proxy")
def set_proxy_config(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    url = save_bybit_proxy_url(str(payload.get("bybit_proxy_url") or ""))
    return JSONResponse({"ok": True, "bybit_proxy_url": url})


@app.get("/api/scan")
def scan_market(
    asset: str = Query(default="ALL"),
    min_return: float = Query(default=50.0),
    option_type: str = Query(default="ALL"),
    direction: str = Query(default="SELL_COINSWITCH_BUY_DELTA"),
    only_liquid: bool = Query(default=True),
    roi_basis: str = Query(default="VIDEO"),
) -> JSONResponse:
    return JSONResponse(_run_market_fetch(asset.upper(), min_return, option_type, direction, only_liquid, roi_basis.upper()))


@app.get("/api/paper/tick")
def paper_tick() -> JSONResponse:
    res = _run_market_fetch("ALL", 50.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True, "VIDEO")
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


@app.post("/api/paper/note/{trade_id}")
def update_paper_note(trade_id: str, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok = PAPER_ENGINE.set_trade_note(trade_id, str(payload.get("note") or ""))
    return JSONResponse({"ok": ok})


@app.get("/api/paper/history/{trade_id}")
def get_paper_history(trade_id: str) -> JSONResponse:
    hist = PAPER_ENGINE.get_trade_history(trade_id)
    if not hist:
        return JSONResponse({"ok": False, "message": "Trade not found"}, status_code=404)
    return JSONResponse({"ok": True, **hist})


@app.post("/api/paper/reset")
def reset_paper_account(payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    cap = safe_float(payload.get("starting_capital_inr"), 100000.0)
    PAPER_ENGINE.reset(starting_capital_inr=max(1000.0, cap))
    return JSONResponse({"ok": True, "paper": PAPER_ENGINE.snapshot()})


@app.get("/api/paper/export")
def export_paper_csv() -> PlainTextResponse:
    with PAPER_ENGINE.lock:
        closed_list = list(PAPER_ENGINE.closed_trades)
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "ID", "Opened At (IST)", "Closed At (IST)", "Reason", "Mode", "Asset", "Type",
        "Strike", "Expiry", "Qty", "Entry Buy ($)", "Entry Sell ($)", "Exit Delta ($)", "Exit Shark ($)",
        "Total Fees ($)", "Buy Cost (INR)", "Margin Locked (INR)", "Traded Amount (INR)", "Traded Amount ($)",
        "Realized ($)", "Realized (INR)", "ROI (%)", "MFE (INR)", "MAE (INR)", "Note",
    ])
    for t in closed_list:
        writer.writerow([
            t["id"], t["opened_at"], t["closed_at"], t["reason"], t["mode"], t["asset"], t["type"],
            t["strike"], t["expiry"], t["qty"], t["entry_buy_usd"], t["entry_sell_usd"],
            t["exit_delta_usd"], t["exit_shark_usd"], t.get("total_fees_usd", 0),
            t.get("buy_cost_inr", 0), t.get("margin_locked_inr", 0),
            t.get("traded_amount_inr", 0), t.get("traded_amount_usd", 0),
            t["realized_usd"], t["realized_inr"], t.get("roi_pct", 0),
            t.get("mfe_inr", 0), t.get("mae_inr", 0), t.get("note", ""),
        ])
    return PlainTextResponse(output.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=paper_trades.csv"})


@app.get("/api/live/status")
def live_status() -> JSONResponse:
    return JSONResponse(LIVE_ENGINE.status())


@app.post("/api/live/pin/set")
def live_set_pin(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok, msg = LIVE_ENGINE.set_pin(str(payload.get("pin") or ""))
    return JSONResponse({"ok": ok, "message": msg, "live": LIVE_ENGINE.status()})


@app.post("/api/live/pin/unlock")
def live_unlock(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok, msg = LIVE_ENGINE.unlock(str(payload.get("pin") or ""))
    return JSONResponse({"ok": ok, "message": msg, "live": LIVE_ENGINE.status()})


@app.post("/api/live/pin/lock")
def live_lock() -> JSONResponse:
    LIVE_ENGINE.lock_vault()
    return JSONResponse({"ok": True, "live": LIVE_ENGINE.status()})


@app.post("/api/live/keys")
def live_save_keys(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok, msg = LIVE_ENGINE.save_keys(
        str(payload.get("exchange") or ""),
        str(payload.get("api_key") or ""),
        str(payload.get("api_secret") or ""),
    )
    return JSONResponse({"ok": ok, "message": msg, "live": LIVE_ENGINE.status()})


@app.post("/api/live/controls")
def live_controls(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok, msg = LIVE_ENGINE.update_controls(payload)
    return JSONResponse({"ok": ok, "message": msg, "live": LIVE_ENGINE.status()})


SHARED_CSS = """
  :root {
    --bg: #0b0f17; --card: #131a26; --border: #232d40; --text: #e6edf7;
    --muted: #8b9bb4; --gold: #f5b731; --green: #22c55e; --red: #ef4444; --blue: #3b82f6;
  }
  * { box-sizing: border-box; }
  body { margin: 0; padding: 18px; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); }
  .container { max-width: 1480px; margin: 0 auto; }
  header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px; margin-bottom: 16px; padding-bottom: 12px; border-bottom: 1px solid var(--border); }
  h1 { margin: 0; font-size: 20px; display: flex; align-items: center; gap: 10px; }
  .nav { display: flex; gap: 8px; flex-wrap: wrap; }
  .nav a { text-decoration: none; color: var(--muted); border: 1px solid var(--border); background: #0e1420; padding: 7px 14px; border-radius: 7px; font-size: 13px; font-weight: 600; }
  .nav a.active { background: var(--gold); color: #111; border-color: var(--gold); }
  .status { font-size: 12.5px; color: var(--muted); display: flex; gap: 14px; align-items: center; flex-wrap: wrap; }
  .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--green); display: inline-block; }
  .dot.paused { background: var(--muted); }
  .card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 15px; margin-bottom: 16px; }
  .proxy-box { background: rgba(59, 130, 246, 0.12); border: 1px solid rgba(59, 130, 246, 0.55); border-radius: 10px; padding: 12px 15px; margin-bottom: 14px; display: flex; flex-wrap: wrap; gap: 10px; align-items: center; justify-content: space-between; }
  .controls { display: flex; flex-wrap: wrap; gap: 10px; align-items: end; margin-bottom: 12px; }
  .field { display: flex; flex-direction: column; gap: 4px; font-size: 12px; color: var(--muted); }
  input, select, button, textarea { background: #0e1420; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 6px 9px; font-size: 13px; }
  button { cursor: pointer; font-weight: 600; }
  button.primary { background: var(--gold); color: #111; border-color: var(--gold); }
  button.blue-btn { background: var(--blue); color: #fff; border-color: var(--blue); }
  button.toggle-on { background: rgba(34, 197, 94, 0.18); border-color: var(--green); color: var(--green); }
  button.danger { background: rgba(239, 68, 68, 0.18); border-color: var(--red); color: #fca5a5; }
  button.mini { padding: 4px 8px; font-size: 11px; }
  table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
  th, td { padding: 8px 6px; text-align: left; border-bottom: 1px solid var(--border); }
  th { color: var(--muted); font-weight: 600; font-size: 11px; text-transform: uppercase; }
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
          <a href="/live">3. Live Trading & API Vault</a>
        </div>
      </div>
      <div class="status">
        <span><span id="liveDot" class="dot"></span> <span id="statusText">Live (1s)</span></span>
        <span id="metaStats">Contracts: —</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div class="proxy-box">
      <div style="display:flex; flex-direction:column; gap:3px; flex:1; min-width:260px;">
        <strong style="font-size:13px; color:#93c5fd;">Bybit Cloudflare Worker Proxy URL (Pre-Configured)</strong>
        <span style="font-size:11.5px; color:var(--muted);">Permanently saved on server so Oracle Cloud fetches Bybit options cleanly 24/7.</span>
      </div>
      <div style="display:flex; gap:8px; align-items:center; flex-wrap:wrap; flex:2; min-width:300px;">
        <input id="bybitProxyUrl" type="text" placeholder="https://your-worker.workers.dev" style="flex:1; min-width:220px;" />
        <button id="saveProxyBtn" class="blue-btn">Save Proxy URL</button>
        <button id="clearProxyBtn" class="mini">Clear</button>
        <span id="proxyStatus" style="font-size:11.5px; color:#86efac;">—</span>
      </div>
    </div>

    <div id="errorBanner" class="error-banner"></div>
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
          <div class="field"><label>ROI / Return Basis</label>
            <select id="roiBasis">
              <option value="VIDEO">Video Strategy (Entry Spread %)</option>
              <option value="WORST_CASE">Worst-Case Early Exit ROI %</option>
            </select>
          </div>
          <div class="field"><label>Min Return / ROI (%)</label><input id="minReturn" type="number" value="50" step="10" style="width:95px;" /></div>
          <div class="field"><label>Option Type</label>
            <select id="optionType">
              <option value="ALL">All</option>
              <option value="CALL">Call</option>
              <option value="PUT">Put</option>
            </select>
          </div>
          <div class="field"><label>Direction</label>
            <select id="direction">
              <option value="SELL_COINSWITCH_BUY_DELTA">Sell CoinSwitch/Bybit (1:30 PM) → Buy Delta (5:30 PM)</option>
              <option value="SELL_DELTA_BUY_COINSWITCH">Sell Delta → Buy CoinSwitch/Bybit</option>
            </select>
          </div>
          <div class="field"><label>Liquidity</label>
            <select id="onlyLiquid">
              <option value="true">Active Bid & Ask</option>
              <option value="false">All Matches</option>
            </select>
          </div>
          <button id="toggleAuto" class="toggle-on">Auto-Refresh: ON</button>
          <button id="refreshNow" class="primary">Refresh Now</button>
        </div>

        <div style="overflow-x:auto;">
          <table>
            <thead>
              <tr>
                <th>Asset</th><th>Type</th><th>Strike</th><th>Expiry</th>
                <th>Buy ($)</th><th>Sell ($)</th><th>Spread ($)</th>
                <th>Video Ret %</th><th>Worst ROI %</th>
                <th>Liquidity (D / B)</th><th>Sug. Qty</th><th>Paper</th>
              </tr>
            </thead>
            <tbody id="tableBody">
              <tr><td colspan="12" style="text-align:center; color: var(--muted);">Loading live options from Delta & Bybit...</td></tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <h2 style="margin:0 0 8px 0; font-size:15px;">Step-by-Step USD & INR Trade Math</h2>
        <div id="calcContract" style="font-size:12px; color:var(--gold); margin-bottom:10px;">Click any row to load live prices</div>
        <div class="controls" style="margin-bottom:8px;">
          <div class="field"><label>Qty (BTC/ETH/XAUT)</label><input id="calcQty" type="number" value="0.01" step="0.01" min="0.001" style="width:95px;" /></div>
          <div class="field"><label>Buy ($)</label><input id="calcBuy" type="number" value="100" step="0.5" style="width:85px;" /></div>
          <div class="field"><label>Sell ($)</label><input id="calcSell" type="number" value="150" step="0.5" style="width:85px;" /></div>
        </div>
        <div class="controls" style="margin-bottom:8px;">
          <div class="field"><label>Delta ₹/$</label><input id="deltaRate" type="number" value="85" step="0.5" style="width:80px;" /></div>
          <div class="field"><label>CS/Shark ₹/USDT</label><input id="sharkRate" type="number" value="102" step="0.5" style="width:95px;" /></div>
          <div class="field"><label>Spot ($)</label><input id="calcSpot" type="number" value="90000" step="100" style="width:95px;" /></div>
        </div>
        <table class="math-table">
          <thead><tr><th>Step</th><th>USD ($)</th><th>INR (₹)</th></tr></thead>
          <tbody>
            <tr><td>1. Buy Gross (Delta)<span class="formula-hint" id="lotHint">10 Delta lots = 1 CS lot</span></td><td id="mBuyGrossUsd">$0.00</td><td id="mBuyGrossInr">₹0.00</td></tr>
            <tr><td>2. Sell Gross (CS/Bybit)</td><td id="mSellGrossUsd">$0.00</td><td id="mSellGrossInr">₹0.00</td></tr>
            <tr><td>3. Real Exchange Fees (+18% GST)<span class="formula-hint">Delta 3.5% cap | Shark 12.5% cap</span></td><td id="mFeesUsd">-$0.00</td><td id="mFeesInr">-₹0.00</td></tr>
            <tr><td>4. Pure Option Spread (Before FX)</td><td id="mGrossSpreadUsd">$0.00</td><td id="mGrossSpreadInr">₹0.00</td></tr>
            <tr><td>5. FX Bonus (₹102 vs ₹85)</td><td>—</td><td id="mFxBonusInr" style="color:var(--gold);">₹0.00</td></tr>
            <tr><td><strong>6. Net Expected Profit</strong></td><td id="mNetUsd"><strong>$0.00</strong></td><td id="mNetInr"><strong>₹0.00</strong></td></tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>

  <script>
    let autoRefresh = true;
    let timer = null;
    let latestRows = [];
    let selectedAsset = "BTC";

    function tierClass(t) {{ return t === "GOOD" ? "tier-good" : (t === "MODERATE" ? "tier-mod" : "tier-thin"); }}
    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}

    async function loadProxyUrl() {{
      try {{
        const r = await fetch("/api/proxy");
        const d = await r.json();
        const val = d.bybit_proxy_url || "";
        document.getElementById("bybitProxyUrl").value = val;
        document.getElementById("proxyStatus").textContent = val ? "Active Proxy" : "Direct Bybit";
      }} catch (e) {{}}
    }}

    document.getElementById("saveProxyBtn").addEventListener("click", async () => {{
      const val = document.getElementById("bybitProxyUrl").value.trim();
      const r = await fetch("/api/proxy", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{bybit_proxy_url: val}})
      }});
      const d = await r.json();
      document.getElementById("bybitProxyUrl").value = d.bybit_proxy_url || "";
      document.getElementById("proxyStatus").textContent = d.bybit_proxy_url ? "Saved & Active" : "Direct Bybit";
      fetchScan();
    }});

    document.getElementById("clearProxyBtn").addEventListener("click", async () => {{
      const r = await fetch("/api/proxy", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{bybit_proxy_url: ""}})
      }});
      const d = await r.json();
      document.getElementById("bybitProxyUrl").value = "";
      document.getElementById("proxyStatus").textContent = "Direct Bybit";
      fetchScan();
    }});

    function exFee(qty, optPrice, spot, notionalPct, capPct) {{
      if (qty <= 0 || optPrice <= 0) return 0;
      const nFee = (notionalPct / 100.0) * spot;
      const cFee = (capPct / 100.0) * optPrice;
      const unit = spot > 0 ? Math.min(nFee, cFee) : cFee;
      return unit * qty * 1.18;
    }}

    function updateCalc() {{
      const qty = parseFloat(document.getElementById("calcQty").value) || 0;
      const buy = parseFloat(document.getElementById("calcBuy").value) || 0;
      const sell = parseFloat(document.getElementById("calcSell").value) || 0;
      const dRate = parseFloat(document.getElementById("deltaRate").value) || 85;
      const sRate = parseFloat(document.getElementById("sharkRate").value) || 102;
      const spot = parseFloat(document.getElementById("calcSpot").value) || 90000;

      const mult = selectedAsset === "BTC" ? 1000 : 100;
      const dLots = Math.round(qty * mult);
      const csLots = Math.round(dLots / 10);
      document.getElementById("lotHint").textContent = `${{dLots}} Delta lots = ${{csLots}} CS/Shark lots`;

      const buyGrossUsd = buy * qty;
      const sellGrossUsd = sell * qty;
      const feeDeltaUsd = exFee(qty, buy, spot, 0.010, 3.5);
      const feeSharkUsd = exFee(qty, sell, spot, 0.012, 12.5);
      const totalFeesUsd = feeDeltaUsd + feeSharkUsd;
      const netUsd = (sellGrossUsd - buyGrossUsd) - totalFeesUsd;

      const buyGrossInr = buyGrossUsd * dRate;
      const sellGrossInr = sellGrossUsd * sRate;
      const totalFeesInr = (feeDeltaUsd * dRate) + (feeSharkUsd * sRate);
      const fxBonusInr = (sellGrossUsd - feeSharkUsd) * (sRate - dRate);
      const netInr = (sellGrossInr - feeSharkUsd * sRate) - (buyGrossInr + feeDeltaUsd * dRate);

      document.getElementById("mBuyGrossUsd").textContent = `$${{buyGrossUsd.toFixed(2)}}`;
      document.getElementById("mBuyGrossInr").textContent = `₹${{buyGrossInr.toFixed(2)}}`;
      document.getElementById("mSellGrossUsd").textContent = `$${{sellGrossUsd.toFixed(2)}}`;
      document.getElementById("mSellGrossInr").textContent = `₹${{sellGrossInr.toFixed(2)}}`;
      document.getElementById("mFeesUsd").textContent = `-$${{totalFeesUsd.toFixed(3)}}`;
      document.getElementById("mFeesInr").textContent = `-₹${{totalFeesInr.toFixed(2)}}`;
      document.getElementById("mGrossSpreadUsd").textContent = `$${{(sellGrossUsd - buyGrossUsd).toFixed(2)}}`;
      document.getElementById("mGrossSpreadInr").textContent = `₹${{((sellGrossUsd - buyGrossUsd) * dRate).toFixed(2)}}`;
      document.getElementById("mFxBonusInr").textContent = `₹${{fxBonusInr.toFixed(2)}}`;
      document.getElementById("mNetUsd").innerHTML = `<strong style="color:${{netUsd >= 0 ? 'var(--green)' : 'var(--red)'}};">$${{netUsd.toFixed(2)}}</strong>`;
      document.getElementById("mNetInr").innerHTML = `<strong style="color:${{netInr >= 0 ? 'var(--green)' : 'var(--red)'}};">₹${{netInr.toFixed(2)}}</strong>`;
    }}

    async function fetchScan() {{
      const asset = document.getElementById("assetFilter").value;
      const roiBasis = document.getElementById("roiBasis").value;
      const minReturn = document.getElementById("minReturn").value || 0;
      const optType = document.getElementById("optionType").value;
      const dir = document.getElementById("direction").value;
      const onlyLiquid = document.getElementById("onlyLiquid").value;

      try {{
        const res = await fetch(`/api/scan?asset=${{asset}}&roi_basis=${{roiBasis}}&min_return=${{minReturn}}&option_type=${{optType}}&direction=${{dir}}&only_liquid=${{onlyLiquid}}`);
        const data = await res.json();
        const err = document.getElementById("errorBanner");
        if (data.errors && data.errors.length > 0) {{
          err.style.display = "block";
          err.textContent = "API Warnings: " + data.errors.join(" | ");
        }} else {{
          err.style.display = "none";
        }}

        document.getElementById("metaStats").textContent =
          `Delta: ${{data.delta_contracts}} | Bybit: ${{data.bybit_contracts}} | Matches: ${{data.matched_opportunities}} (${{data.latency_ms}}ms)`;
        document.getElementById("lastUpdate").textContent = data.timestamp_ist || data.timestamp_utc;

        latestRows = data.rows || [];
        const tbody = document.getElementById("tableBody");
        if (latestRows.length === 0) {{
          tbody.innerHTML = `<tr><td colspan="12" style="text-align:center; color: var(--muted);">No opportunities matching Min Return/ROI ≥ ${{minReturn}}%. Lower Min Return to inspect live spreads.</td></tr>`;
          return;
        }}

        tbody.innerHTML = latestRows.slice(0, 100).map((r, idx) => `
          <tr onclick="selectRow(${{idx}})" style="cursor:pointer;">
            <td class="${{assetClass(r.asset)}}">${{r.asset}}</td>
            <td class="${{r.type === 'CALL' ? 'pill-call' : 'pill-put'}}">${{r.type}}</td>
            <td>$${{Number(r.strike).toLocaleString()}}</td>
            <td>${{r.expiry}}</td>
            <td>$${{r.buy_price.toFixed(2)}}</td>
            <td>$${{r.sell_price.toFixed(2)}}</td>
            <td>$${{r.spread_usd.toFixed(2)}}</td>
            <td class="${{r.return_pct >= 100 ? 'ret-high' : (r.return_pct < 0 ? 'ret-neg' : '')}}">${{r.return_pct.toFixed(1)}}%</td>
            <td class="${{r.worst_case_roi_pct >= 0 ? 'ret-high' : 'ret-neg'}}">${{r.worst_case_roi_pct.toFixed(1)}}%</td>
            <td>${{r.delta_units}} / ${{r.bybit_units}} <span class="${{tierClass(r.liquidity_tier)}}">(${{r.liquidity_tier}})</span></td>
            <td><strong>${{r.suggested_qty}}</strong></td>
            <td><button class="mini primary" onclick="event.stopPropagation(); manualPaper(${{idx}})">Send to Paper</button></td>
          </tr>
        `).join("");
      }} catch (e) {{
        document.getElementById("errorBanner").style.display = "block";
        document.getElementById("errorBanner").textContent = "Scanner connection error: " + e.message;
      }}
    }}

    function selectRow(idx) {{
      const r = latestRows[idx];
      if (!r) return;
      selectedAsset = r.asset || "BTC";
      document.getElementById("calcContract").textContent = `${{r.asset}} ${{r.expiry}} $${{r.strike}} ${{r.type}} (Video: ${{r.return_pct.toFixed(1)}}% | Worst ROI: ${{r.worst_case_roi_pct.toFixed(1)}}%)`;
      document.getElementById("calcBuy").value = r.buy_price;
      document.getElementById("calcSell").value = r.sell_price;
      if (r.spot > 0) document.getElementById("calcSpot").value = r.spot;
      if (r.suggested_qty > 0) document.getElementById("calcQty").value = r.suggested_qty;
      updateCalc();
    }}

    async function manualPaper(idx) {{
      const r = latestRows[idx];
      if (!r) return;
      const res = await fetch("/api/paper/manual", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{row: r}})
      }});
      const data = await res.json();
      const toast = document.getElementById("toastBanner");
      if (!data.ok) {{
        alert(data.message);
      }} else {{
        toast.style.display = "block";
        toast.innerHTML = `Opened paper trade for <strong>${{r.asset}} ${{r.expiry}} $${{r.strike}} ${{r.type}}</strong> (Qty: ${{data.position.qty}}). <a href="/paper" style="color:#fff; text-decoration:underline; margin-left:8px;">Open Paper Trading Page →</a>`;
      }}
    }}

    document.getElementById("toggleAuto").addEventListener("click", () => {{
      autoRefresh = !autoRefresh;
      const btn = document.getElementById("toggleAuto");
      const dot = document.getElementById("liveDot");
      const txt = document.getElementById("statusText");
      if (autoRefresh) {{
        btn.textContent = "Auto-Refresh: ON"; btn.className = "toggle-on"; dot.className = "dot"; txt.textContent = "Live (1s)";
        timer = setInterval(fetchScan, 1000);
      }} else {{
        btn.textContent = "Auto-Refresh: OFF"; btn.className = ""; dot.className = "dot paused"; txt.textContent = "Paused";
        clearInterval(timer);
      }}
    }});

    document.getElementById("refreshNow").addEventListener("click", fetchScan);
    ["assetFilter", "roiBasis", "minReturn", "optionType", "direction", "onlyLiquid"].forEach(id => {{
      document.getElementById(id).addEventListener("change", fetchScan);
    }});
    ["calcQty", "calcSpot", "deltaRate", "sharkRate", "calcBuy", "calcSell"].forEach(id => {{
      document.getElementById(id).addEventListener("input", updateCalc);
    }});

    loadProxyUrl();
    updateCalc();
    fetchScan();
    timer = setInterval(fetchScan, 1000);
  </script>
</body>
</html>
"""

PAPER_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Paper Trading Algo</title>
  <style>{SHARED_CSS}
    .kpis {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(175px, 1fr)); gap: 10px; margin-bottom: 14px; }}
    .kpi {{ background: #0e1420; border: 1px solid var(--border); border-radius: 8px; padding: 10px 12px; }}
    .kpi .lbl {{ font-size: 11px; color: var(--muted); text-transform: uppercase; }}
    .kpi .val {{ font-size: 16.5px; font-weight: 700; margin-top: 4px; }}
    .kpi .sub {{ font-size: 11px; color: var(--muted); margin-top: 2px; }}
    .modal-bg {{ position: fixed; inset: 0; background: rgba(0,0,0,0.78); display: none; align-items: center; justify-content: center; z-index: 999; padding: 16px; }}
    .modal-card {{ background: var(--card); border: 1px solid var(--border); border-radius: 12px; max-width: 960px; width: 100%; max-height: 92vh; overflow-y: auto; padding: 18px; }}
    canvas {{ width: 100%; background: #0a0e16; border: 1px solid var(--border); border-radius: 8px; display: block; }}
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
          <a href="/live">3. Live Trading & API Vault</a>
        </div>
      </div>
      <div class="status">
        <span><span class="dot"></span> 24/7 Background Loop Active</span>
        <span id="pLastUpdate">—</span>
      </div>
    </header>

    <div class="kpis">
      <div class="kpi"><div class="lbl">Total Equity</div><div class="val" id="kEquity">₹1,00,000</div><div class="sub" id="kEquityUsd">$1,069</div></div>
      <div class="kpi"><div class="lbl">Delta Cash</div><div class="val" id="kDelta">₹50,000</div><div class="sub" id="kDeltaUsd">$588</div></div>
      <div class="kpi"><div class="lbl">CS/Shark Cash</div><div class="val" id="kShark">₹50,000</div><div class="sub" id="kSharkUsd">$490</div></div>
      <div class="kpi"><div class="lbl">Realized P&L</div><div class="val" id="kRealized">₹0.00</div><div class="sub" id="kRealizedUsd">$0.00</div></div>
      <div class="kpi"><div class="lbl">Unrealized P&L</div><div class="val" id="kUnrealized">₹0.00</div><div class="sub" id="kUnrealizedUsd">$0.00</div></div>
      <div class="kpi"><div class="lbl">Win Rate / Ended</div><div class="val" id="kWinRate">0%</div><div class="sub" id="kClosedCount">0 closed trades</div></div>
      <div class="kpi"><div class="lbl">Avg Max Profit (MFE)</div><div class="val" id="kMfe" style="color:var(--green);">₹0.00</div><div class="sub">Peak unrealized</div></div>
      <div class="kpi"><div class="lbl">Avg Max DD (MAE)</div><div class="val" id="kMae" style="color:var(--red);">₹0.00</div><div class="sub">Deepest dip</div></div>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:10px;">
        <h2 style="margin:0; font-size:15px;">Algo Rules, MTM Mode & Real Exchange Fees</h2>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button id="toggleAlgoBtn" class="primary">Enable Auto-Algo</button>
          <button id="applyCfgBtn" class="blue-btn">Apply Settings</button>
          <button id="exportCsvBtn">Export CSV</button>
          <button id="resetPaperBtn" class="danger">Reset Account</button>
        </div>
      </div>

      <div class="controls">
        <div class="field"><label>Live Unrealized P&L (MTM Mode)</label>
          <select id="cfgMtmMode">
            <option value="MARK">Exchange Mark Price (No Fake Spread Loss)</option>
            <option value="WORST_CASE">Worst-Case Liquidation (Bid / Ask)</option>
          </select>
        </div>
        <div class="field"><label>Asset Filter</label>
          <select id="cfgAssets">
            <option value="ALL">All (BTC + ETH + Gold)</option>
            <option value="BTC">BTC Only</option>
            <option value="ETH">ETH Only</option>
            <option value="XAUT">Gold (XAUT) Only</option>
          </select>
        </div>
        <div class="field"><label>Min Return (%)</label><input id="cfgMinRet" type="number" step="5" style="width:85px;" /></div>
        <div class="field"><label>Max Open</label><input id="cfgMaxOpen" type="number" min="1" max="50" style="width:75px;" /></div>
        <div class="field"><label>Max Cap/Trade (%)</label><input id="cfgMaxAlloc" type="number" step="1" style="width:90px;" /></div>
        <div class="field"><label>Liquidity Use (%)</label><input id="cfgLiqPct" type="number" step="5" style="width:90px;" /></div>
        <div class="field"><label>Delta ₹/$</label><input id="cfgDeltaRate" type="number" step="0.5" style="width:75px;" /></div>
        <div class="field"><label>Shark ₹/USDT</label><input id="cfgSharkRate" type="number" step="0.5" style="width:80px;" /></div>
      </div>

      <div class="controls" style="margin-bottom:4px;">
        <div class="field"><label>Delta Notional %</label><input id="cfgDeltaNotional" type="number" step="0.001" style="width:85px;" /></div>
        <div class="field"><label>Delta Cap %</label><input id="cfgDeltaCap" type="number" step="0.5" style="width:80px;" /></div>
        <div class="field"><label>Shark Notional %</label><input id="cfgSharkNotional" type="number" step="0.001" style="width:85px;" /></div>
        <div class="field"><label>Shark Cap %</label><input id="cfgSharkCap" type="number" step="0.5" style="width:80px;" /></div>
        <div class="field"><label>18% GST</label>
          <select id="cfgGst"><option value="true">Yes (+18%)</option><option value="false">No</option></select>
        </div>
        <div class="field"><label>Disaster Hedge (Buy Far-OTM Wing)</label>
          <select id="cfgHedgeEnabled">
            <option value="false">OFF (Standard Video Strategy)</option>
            <option value="true">ON (Capped Max Loss)</option>
          </select>
        </div>
        <div class="field"><label>Target OTM Dist (%)</label><input id="cfgHedgeOtm" type="number" step="1" style="width:85px;" /></div>
        <div class="field"><label>Max Hedge Cost (% Spread)</label><input id="cfgHedgeCost" type="number" step="1" style="width:95px;" /></div>
      </div>
    </div>

    <div class="card">
      <h3 style="margin:0 0 8px 0; font-size:15px;">Portfolio Cumulative P&L & Drawdown (All Ended Trades)</h3>
      <canvas id="portfolioCanvas" height="190"></canvas>
    </div>

    <div class="card">
      <h3 style="margin:0 0 8px 0; font-size:15px;">Open Paper Positions (Live MTM & Traded Amount)</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Opened At (IST)</th><th>Contract</th><th>Qty</th>
              <th>Entry Buy / Sell</th><th>Live D / B ($)</th>
              <th>Traded Amt (₹ / $)</th><th>ROI %</th>
              <th>Unrealized P&L</th><th>MFE / MAE (₹)</th><th>Actions</th>
            </tr>
          </thead>
          <tbody id="openBody">
            <tr><td colspan="10" style="text-align:center; color:var(--muted);">No open paper positions.</td></tr>
          </tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h3 style="margin:0 0 8px 0; font-size:15px;">Ended Paper Trades History</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Opened At (IST)</th><th>Closed At (IST)</th><th>Contract</th><th>Reason</th>
              <th>Qty</th><th>Entry → Exit ($)</th>
              <th>Traded Amt (₹ / $)</th><th>ROI %</th>
              <th>Realized P&L</th><th>MFE / MAE (₹)</th><th>Graph</th>
            </tr>
          </thead>
          <tbody id="closedBody">
            <tr><td colspan="11" style="text-align:center; color:var(--muted);">No ended trades yet.</td></tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>

  <div id="graphModal" class="modal-bg" onclick="if(event.target===this) closeModal()">
    <div class="modal-card">
      <div style="display:flex; justify-content:space-between; align-items:center; gap:10px; margin-bottom:10px;">
        <div>
          <h3 id="modalTitle" style="margin:0; font-size:16px;">Trade Graph</h3>
          <div id="modalSub" style="font-size:12px; color:var(--muted); margin-top:2px;">—</div>
        </div>
        <div style="display:flex; gap:8px; align-items:center;">
          <select id="chartViewMode" onchange="drawTradeChart()">
            <option value="PNL">P&L Curve (₹ & $)</option>
            <option value="PRICES">Option Prices (Delta vs Bybit/Shark $)</option>
          </select>
          <button onclick="closeModal()" class="danger mini">Close ✕</button>
        </div>
      </div>

      <div id="modalStats" style="display:grid; grid-template-columns:repeat(auto-fit, minmax(150px, 1fr)); gap:8px; margin-bottom:10px;"></div>
      <div style="position:relative;">
        <canvas id="tradeCanvas" height="270"></canvas>
        <div id="hoverTooltip" style="position:absolute; top:10px; left:12px; background:rgba(14,20,32,0.92); border:1px solid var(--border); padding:6px 10px; border-radius:6px; font-size:11.5px; pointer-events:none; display:none;"></div>
      </div>

      <div style="margin-top:12px;">
        <label style="font-size:12px; color:var(--muted); display:block; margin-bottom:4px;">Trade Strategy Notes</label>
        <div style="display:flex; gap:8px;">
          <textarea id="tradeNoteInput" rows="2" style="flex:1;" placeholder="Write observations or exit notes for this trade..."></textarea>
          <button id="saveNoteBtn" class="primary">Save Note</button>
        </div>
      </div>
    </div>
  </div>

  <script>
    let cfgLoaded = false;
    let currentTradeId = null;
    let currentHistory = [];
    let currentTradeObj = null;

    function fmtInr(v) {{
      const n = Number(v) || 0;
      return (n < 0 ? "-₹" : "₹") + Math.abs(n).toLocaleString("en-IN", {{minimumFractionDigits:2, maximumFractionDigits:2}});
    }}
    function fmtUsd(v) {{
      const n = Number(v) || 0;
      return (n < 0 ? "-$" : "$") + Math.abs(n).toFixed(2);
    }}
    function clr(v) {{ return Number(v) >= 0 ? "var(--green)" : "var(--red)"; }}

    function fillConfigInputs(c, algoEnabled) {{
      if (!c) return;
      document.getElementById("cfgMtmMode").value = c.mtm_mode || "MARK";
      document.getElementById("cfgAssets").value = c.assets || "ALL";
      document.getElementById("cfgMinRet").value = c.min_return_pct ?? 50;
      document.getElementById("cfgMaxOpen").value = c.max_open_trades ?? 5;
      document.getElementById("cfgMaxAlloc").value = c.max_alloc_pct ?? 20;
      document.getElementById("cfgLiqPct").value = c.liquidity_usage_pct ?? 50;
      document.getElementById("cfgDeltaRate").value = c.delta_rate ?? 85;
      document.getElementById("cfgSharkRate").value = c.shark_rate ?? 102;
      document.getElementById("cfgDeltaNotional").value = c.delta_notional_pct ?? 0.010;
      document.getElementById("cfgDeltaCap").value = c.delta_cap_pct ?? 3.5;
      document.getElementById("cfgSharkNotional").value = c.shark_notional_pct ?? 0.012;
      document.getElementById("cfgSharkCap").value = c.shark_cap_pct ?? 12.5;
      document.getElementById("cfgGst").value = String(c.apply_gst !== false);
      document.getElementById("cfgHedgeEnabled").value = String(!!c.hedge_enabled);
      document.getElementById("cfgHedgeOtm").value = c.hedge_otm_pct ?? 10;
      document.getElementById("cfgHedgeCost").value = c.hedge_max_cost_pct ?? 20;
      const btn = document.getElementById("toggleAlgoBtn");
      btn.textContent = algoEnabled ? "Auto-Algo: ON (Pause)" : "Enable Auto-Algo";
      btn.className = algoEnabled ? "toggle-on" : "primary";
    }}

    function renderPaper(p) {{
      if (!p) return;
      document.getElementById("kEquity").textContent = fmtInr(p.equity_inr);
      document.getElementById("kEquityUsd").textContent = fmtUsd(p.equity_usd);
      document.getElementById("kDelta").textContent = fmtInr(p.delta_cash_inr);
      document.getElementById("kDeltaUsd").textContent = fmtUsd(p.delta_cash_usd);
      document.getElementById("kShark").textContent = fmtInr(p.shark_cash_inr);
      document.getElementById("kSharkUsd").textContent = fmtUsd(p.shark_cash_usd);
      document.getElementById("kRealized").innerHTML = `<span style="color:${{clr(p.realized_pnl_inr)}}">${{fmtInr(p.realized_pnl_inr)}}</span>`;
      document.getElementById("kRealizedUsd").textContent = fmtUsd(p.realized_pnl_usd);
      document.getElementById("kUnrealized").innerHTML = `<span style="color:${{clr(p.unrealized_pnl_inr)}}">${{fmtInr(p.unrealized_pnl_inr)}}</span>`;
      document.getElementById("kUnrealizedUsd").textContent = fmtUsd(p.unrealized_pnl_usd);
      document.getElementById("kWinRate").textContent = `${{p.win_rate_pct || 0}}%`;
      document.getElementById("kClosedCount").textContent = `${{p.closed_count || 0}} closed trades`;
      document.getElementById("kMfe").textContent = fmtInr(p.avg_mfe_inr || 0);
      document.getElementById("kMae").textContent = fmtInr(p.avg_mae_inr || 0);

      if (!cfgLoaded) {{
        fillConfigInputs(p.config, p.algo_enabled);
        cfgLoaded = true;
      }} else {{
        const btn = document.getElementById("toggleAlgoBtn");
        btn.textContent = p.algo_enabled ? "Auto-Algo: ON (Pause)" : "Enable Auto-Algo";
        btn.className = p.algo_enabled ? "toggle-on" : "primary";
      }}

      drawPortfolioChart(p.equity_curve || []);

      const openBody = document.getElementById("openBody");
      const openList = p.open_positions || [];
      if (openList.length === 0) {{
        openBody.innerHTML = `<tr><td colspan="10" style="text-align:center; color:var(--muted);">No open paper positions.</td></tr>`;
      }} else {{
        openBody.innerHTML = openList.map(pos => `
          <tr>
            <td style="font-size:11.5px;">${{pos.opened_at}}</td>
            <td><strong>${{pos.asset}}</strong> ${{pos.type}} $${{Number(pos.strike).toLocaleString()}}<br><span style="font-size:11px; color:var(--muted);">Exp: ${{pos.expiry}} | ${{pos.mode}}</span></td>
            <td>${{pos.qty}}</td>
            <td>$${{Number(pos.entry_buy_usd).toFixed(2)}} / $${{Number(pos.entry_sell_usd).toFixed(2)}}</td>
            <td>$${{Number(pos.current_delta_bid || 0).toFixed(2)}} / $${{Number(pos.current_bybit_ask || 0).toFixed(2)}}</td>
            <td><strong>${{fmtInr(pos.traded_amount_inr || 0)}}</strong><br><span style="font-size:11px; color:var(--muted);">${{fmtUsd(pos.traded_amount_usd || 0)}}</span></td>
            <td style="color:${{clr(pos.roi_pct || 0)}}; font-weight:700;">${{Number(pos.roi_pct || 0).toFixed(2)}}%</td>
            <td style="color:${{clr(pos.unrealized_inr)}}; font-weight:700;">${{fmtInr(pos.unrealized_inr)}}<br><span style="font-size:11px;">${{fmtUsd(pos.unrealized_usd)}}</span></td>
            <td style="font-size:11.5px;"><span style="color:var(--green);">${{fmtInr(pos.mfe_inr || 0)}}</span><br><span style="color:var(--red);">${{fmtInr(pos.mae_inr || 0)}}</span></td>
            <td style="display:flex; gap:5px; flex-wrap:wrap;">
              <button class="mini blue-btn" onclick="openGraphModal('${{pos.id}}')">📈 Graph (${{pos.history_count || 0}})</button>
              <button class="mini danger" onclick="closeTrade('${{pos.id}}')">Close</button>
            </td>
          </tr>
        `).join("");
      }}

      const closedBody = document.getElementById("closedBody");
      const closedList = p.closed_trades || [];
      if (closedList.length === 0) {{
        closedBody.innerHTML = `<tr><td colspan="11" style="text-align:center; color:var(--muted);">No ended trades yet.</td></tr>`;
      }} else {{
        closedBody.innerHTML = closedList.map(t => `
          <tr>
            <td style="font-size:11.5px;">${{t.opened_at}}</td>
            <td style="font-size:11.5px;">${{t.closed_at}}</td>
            <td><strong>${{t.asset}}</strong> ${{t.type}} $${{Number(t.strike).toLocaleString()}}<br><span style="font-size:11px; color:var(--muted);">Exp: ${{t.expiry}}</span></td>
            <td style="font-size:11.5px;">${{t.reason}}</td>
            <td>${{t.qty}}</td>
            <td style="font-size:11.5px;">$${{Number(t.entry_buy_usd).toFixed(2)}}/$${{Number(t.entry_sell_usd).toFixed(2)}} → $${{Number(t.exit_delta_usd).toFixed(2)}}/$${{Number(t.exit_shark_usd).toFixed(2)}}</td>
            <td><strong>${{fmtInr(t.traded_amount_inr || 0)}}</strong><br><span style="font-size:11px; color:var(--muted);">${{fmtUsd(t.traded_amount_usd || 0)}}</span></td>
            <td style="color:${{clr(t.roi_pct || 0)}}; font-weight:700;">${{Number(t.roi_pct || 0).toFixed(2)}}%</td>
            <td style="color:${{clr(t.realized_inr)}}; font-weight:700;">${{fmtInr(t.realized_inr)}}<br><span style="font-size:11px;">${{fmtUsd(t.realized_usd)}}</span></td>
            <td style="font-size:11.5px;"><span style="color:var(--green);">${{fmtInr(t.mfe_inr || 0)}}</span><br><span style="color:var(--red);">${{fmtInr(t.mae_inr || 0)}}</span></td>
            <td><button class="mini blue-btn" onclick="openGraphModal('${{t.id}}')">📈 Graph (${{t.history_count || 0}})</button></td>
          </tr>
        `).join("");
      }}
    }}

    function drawPortfolioChart(curve) {{
      const canvas = document.getElementById("portfolioCanvas");
      const ctx = canvas.getContext("2d");
      const w = canvas.clientWidth || 900;
      const h = canvas.height;
      canvas.width = w;
      ctx.clearRect(0, 0, w, h);

      if (!curve || curve.length === 0) {{
        ctx.fillStyle = "#8b9bb4";
        ctx.font = "13px sans-serif";
        ctx.fillText("No ended trades yet — cumulative P&L & drawdown curve will appear here.", 18, h / 2);
        return;
      }}
      const vals = curve.flatMap(pt => [Number(pt.cum_inr) || 0, Number(pt.dd_inr) || 0, 0]);
      let minV = Math.min(...vals), maxV = Math.max(...vals);
      if (maxV - minV < 10) {{ maxV += 50; minV -= 50; }}
      const padL = 64, padR = 16, padT = 18, padB = 26;
      const plotW = w - padL - padR, plotH = h - padT - padB;
      const yOf = v => padT + plotH * (1 - (v - minV) / (maxV - minV));
      const xOf = i => curve.length === 1 ? padL + plotW / 2 : padL + (i / (curve.length - 1)) * plotW;

      ctx.strokeStyle = "#232d40";
      ctx.lineWidth = 1;
      const yZero = yOf(0);
      ctx.beginPath(); ctx.moveTo(padL, yZero); ctx.lineTo(w - padR, yZero); ctx.stroke();

      ctx.fillStyle = "#8b9bb4"; ctx.font = "11px sans-serif";
      ctx.fillText(fmtInr(maxV), 6, padT + 8);
      ctx.fillText("₹0", 6, yZero + 4);
      ctx.fillText(fmtInr(minV), 6, h - padB);

      ctx.strokeStyle = "#ef4444"; ctx.lineWidth = 1.5;
      ctx.beginPath();
      curve.forEach((pt, i) => {{ const x = xOf(i), y = yOf(Number(pt.dd_inr) || 0); i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y); }});
      ctx.stroke();

      ctx.strokeStyle = "#22c55e"; ctx.lineWidth = 2.2;
      ctx.beginPath();
      curve.forEach((pt, i) => {{ const x = xOf(i), y = yOf(Number(pt.cum_inr) || 0); i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y); }});
      ctx.stroke();
    }}

    async function openGraphModal(tradeId) {{
      currentTradeId = tradeId;
      document.getElementById("graphModal").style.display = "flex";
      document.getElementById("modalTitle").textContent = "Loading trade history...";
      const res = await fetch(`/api/paper/history/${{tradeId}}`);
      const data = await res.json();
      if (!data.ok) {{
        document.getElementById("modalTitle").textContent = "History not found";
        return;
      }}
      const t = data.trade;
      currentTradeObj = t;
      currentHistory = (data.pnl_history || []).filter(pt => pt && Number.isFinite(Number(pt.pnl_inr)));
      document.getElementById("modalTitle").textContent = `${{t.asset}} ${{t.type}} $${{Number(t.strike).toLocaleString()}} (${{data.status}})`;
      document.getElementById("modalSub").textContent = `Opened: ${{t.opened_at}} | Expiry: ${{t.expiry}} | Points: ${{currentHistory.length}}`;
      document.getElementById("tradeNoteInput").value = t.note || "";

      const curPnl = data.status === "OPEN" ? t.unrealized_inr : t.realized_inr;
      document.getElementById("modalStats").innerHTML = `
        <div class="kpi"><div class="lbl">Traded Amount</div><div class="val">${{fmtInr(t.traded_amount_inr || 0)}}</div><div class="sub">Buy ${{fmtInr(t.buy_cost_inr || 0)}} + Margin ${{fmtInr(t.margin_locked_inr || 0)}}</div></div>
        <div class="kpi"><div class="lbl">${{data.status === "OPEN" ? "Unrealized" : "Realized"}} P&L</div><div class="val" style="color:${{clr(curPnl)}}">${{fmtInr(curPnl)}}</div><div class="sub">ROI: ${{Number(t.roi_pct || 0).toFixed(2)}}%</div></div>
        <div class="kpi"><div class="lbl">Max Profit (MFE)</div><div class="val" style="color:var(--green);">${{fmtInr(t.mfe_inr || 0)}}</div><div class="sub">${{fmtUsd(t.mfe_usd || 0)}}</div></div>
        <div class="kpi"><div class="lbl">Max DD (MAE)</div><div class="val" style="color:var(--red);">${{fmtInr(t.mae_inr || 0)}}</div><div class="sub">${{fmtUsd(t.mae_usd || 0)}}</div></div>
      `;
      drawTradeChart();
    }}

    function closeModal() {{
      document.getElementById("graphModal").style.display = "none";
      document.getElementById("hoverTooltip").style.display = "none";
    }}

    function drawTradeChart(hoverIdx = -1) {{
      const canvas = document.getElementById("tradeCanvas");
      const ctx = canvas.getContext("2d");
      const w = canvas.clientWidth || 860;
      const h = canvas.height;
      canvas.width = w;
      ctx.clearRect(0, 0, w, h);

      const pts = currentHistory;
      if (!pts || pts.length === 0) {{
        ctx.fillStyle = "#8b9bb4"; ctx.font = "13px sans-serif";
        ctx.fillText("No timeline points recorded yet — check back in 15 seconds.", 20, h / 2);
        return;
      }}

      const mode = document.getElementById("chartViewMode").value;
      const padL = 68, padR = 20, padT = 24, padB = 34;
      const plotW = w - padL - padR, plotH = h - padT - padB;

      let vals = [];
      if (mode === "PNL") {{
        vals = pts.map(p => Number(p.pnl_inr) || 0);
        vals.push(0);
      }} else {{
        vals = pts.flatMap(p => [Number(p.d_price) || 0, Number(p.b_price) || 0]);
      }}
      let minV = Math.min(...vals), maxV = Math.max(...vals);
      if (maxV - minV < 1) {{ maxV += 5; minV -= 5; }}

      const yOf = v => padT + plotH * (1 - (v - minV) / (maxV - minV));
      const xOf = i => pts.length === 1 ? padL + plotW / 2 : padL + (i / (pts.length - 1)) * plotW;

      ctx.strokeStyle = "#232d40"; ctx.lineWidth = 1;
      for (let g = 0; g <= 4; g++) {{
        const gy = padT + (g / 4) * plotH;
        ctx.beginPath(); ctx.moveTo(padL, gy); ctx.lineTo(w - padR, gy); ctx.stroke();
        const gv = maxV - (g / 4) * (maxV - minV);
        ctx.fillStyle = "#8b9bb4"; ctx.font = "11px sans-serif";
        ctx.fillText(mode === "PNL" ? fmtInr(gv) : `$${{gv.toFixed(2)}}`, 6, gy + 4);
      }}

      if (mode === "PNL") {{
        const y0 = yOf(0);
        ctx.strokeStyle = "#475569"; ctx.setLineDash([4, 4]);
        ctx.beginPath(); ctx.moveTo(padL, y0); ctx.lineTo(w - padR, y0); ctx.stroke();
        ctx.setLineDash([]);

        ctx.strokeStyle = "#38bdf8"; ctx.lineWidth = 2.2;
        ctx.beginPath();
        pts.forEach((p, i) => {{ const x = xOf(i), y = yOf(Number(p.pnl_inr) || 0); i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y); }});
        ctx.stroke();
      }} else {{
        ctx.strokeStyle = "#f5b731"; ctx.lineWidth = 2;
        ctx.beginPath();
        pts.forEach((p, i) => {{ const x = xOf(i), y = yOf(Number(p.d_price) || 0); i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y); }});
        ctx.stroke();

        ctx.strokeStyle = "#22c55e"; ctx.lineWidth = 2;
        ctx.beginPath();
        pts.forEach((p, i) => {{ const x = xOf(i), y = yOf(Number(p.b_price) || 0); i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y); }});
        ctx.stroke();

        ctx.fillStyle = "#f5b731"; ctx.fillText("● Delta ($)", padL + 8, 15);
        ctx.fillStyle = "#22c55e"; ctx.fillText("● Bybit/Shark ($)", padL + 90, 15);
      }}

      // Entry marker & X-axis timestamps
      const t0 = String(pts[0].ts_ist || "").split(" ")[1] || "ENTRY";
      const tEnd = String(pts[pts.length - 1].ts_ist || "").split(" ")[1] || "";
      ctx.fillStyle = "#f5b731"; ctx.font = "11px sans-serif";
      ctx.fillText(`ENTRY ${{t0}}`, padL, h - 10);
      if (tEnd && pts.length > 1) {{
        ctx.fillStyle = "#8b9bb4";
        ctx.fillText(tEnd, w - padR - 58, h - 10);
      }}

      if (hoverIdx >= 0 && hoverIdx < pts.length) {{
        const hx = xOf(hoverIdx);
        ctx.strokeStyle = "rgba(255,255,255,0.35)"; ctx.lineWidth = 1;
        ctx.beginPath(); ctx.moveTo(hx, padT); ctx.lineTo(hx, h - padB); ctx.stroke();
      }}
    }}

    const tradeCanvas = document.getElementById("tradeCanvas");
    function handleChartHover(clientX) {{
      if (!currentHistory || currentHistory.length === 0) return;
      const rect = tradeCanvas.getBoundingClientRect();
      const padL = 68, padR = 20;
      const plotW = rect.width - padL - padR;
      const rel = Math.max(0, Math.min(1, (clientX - rect.left - padL) / Math.max(1, plotW)));
      const idx = Math.round(rel * (currentHistory.length - 1));
      const p = currentHistory[idx];
      if (!p) return;
      drawTradeChart(idx);
      const tip = document.getElementById("hoverTooltip");
      tip.style.display = "block";
      tip.innerHTML = `
        <strong>${{p.ts_ist}}</strong><br>
        P&L: <strong style="color:${{clr(p.pnl_inr)}}">${{fmtInr(p.pnl_inr)}} (${{fmtUsd(p.pnl_usd)}})</strong><br>
        Delta: $${{Number(p.d_price).toFixed(2)}} | Bybit/Shark: $${{Number(p.b_price).toFixed(2)}} | Spot: $${{Number(p.spot || 0).toLocaleString()}}
      `;
    }}
    tradeCanvas.addEventListener("mousemove", e => handleChartHover(e.clientX));
    tradeCanvas.addEventListener("touchmove", e => {{ if (e.touches[0]) handleChartHover(e.touches[0].clientX); }});
    tradeCanvas.addEventListener("mouseleave", () => {{ drawTradeChart(-1); document.getElementById("hoverTooltip").style.display = "none"; }});

    document.getElementById("saveNoteBtn").addEventListener("click", async () => {{
      if (!currentTradeId) return;
      const note = document.getElementById("tradeNoteInput").value;
      await fetch(`/api/paper/note/${{currentTradeId}}`, {{
        method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{note}})
      }});
      alert("Note saved!");
    }});

    async function fetchPaperTick() {{
      try {{
        const res = await fetch("/api/paper/tick");
        const data = await res.json();
        document.getElementById("pLastUpdate").textContent = data.timestamp_ist || data.timestamp_utc;
        renderPaper(data.paper);
      }} catch (e) {{}}
    }}

    async function applySettings(extra = {{}}) {{
      const payload = {{
        mtm_mode: document.getElementById("cfgMtmMode").value,
        assets: document.getElementById("cfgAssets").value,
        min_return_pct: parseFloat(document.getElementById("cfgMinRet").value) || 50,
        max_open_trades: parseInt(document.getElementById("cfgMaxOpen").value) || 5,
        max_alloc_pct: parseFloat(document.getElementById("cfgMaxAlloc").value) || 20,
        liquidity_usage_pct: parseFloat(document.getElementById("cfgLiqPct").value) || 50,
        delta_rate: parseFloat(document.getElementById("cfgDeltaRate").value) || 85,
        shark_rate: parseFloat(document.getElementById("cfgSharkRate").value) || 102,
        delta_notional_pct: parseFloat(document.getElementById("cfgDeltaNotional").value) || 0.010,
        delta_cap_pct: parseFloat(document.getElementById("cfgDeltaCap").value) || 3.5,
        shark_notional_pct: parseFloat(document.getElementById("cfgSharkNotional").value) || 0.012,
        shark_cap_pct: parseFloat(document.getElementById("cfgSharkCap").value) || 12.5,
        apply_gst: document.getElementById("cfgGst").value === "true",
        hedge_enabled: document.getElementById("cfgHedgeEnabled").value === "true",
        hedge_otm_pct: parseFloat(document.getElementById("cfgHedgeOtm").value) || 10,
        hedge_max_cost_pct: parseFloat(document.getElementById("cfgHedgeCost").value) || 20,
        ...extra,
      }};
      const res = await fetch("/api/paper/config", {{
        method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify(payload)
      }});
      const data = await res.json();
      renderPaper(data.paper);
    }}

    document.getElementById("applyCfgBtn").addEventListener("click", () => applySettings());
    document.getElementById("toggleAlgoBtn").addEventListener("click", async () => {{
      const isOn = document.getElementById("toggleAlgoBtn").className === "toggle-on";
      await applySettings({{algo_enabled: !isOn}});
    }});
    document.getElementById("exportCsvBtn").addEventListener("click", () => {{ window.location.href = "/api/paper/export"; }});
    document.getElementById("resetPaperBtn").addEventListener("click", async () => {{
      if (!confirm("Reset paper account and clear open/closed trades?")) return;
      const res = await fetch("/api/paper/reset", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{starting_capital_inr: 100000}})}});
      const data = await res.json();
      cfgLoaded = false;
      renderPaper(data.paper);
    }});

    async function closeTrade(id) {{
      const res = await fetch(`/api/paper/close/${{id}}`, {{method: "POST"}});
      const data = await res.json();
      renderPaper(data.paper);
    }}

    fetchPaperTick();
    setInterval(fetchPaperTick, 3000);
  </script>
</body>
</html>
"""

LIVE_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Live Trading & API Vault</title>
  <style>{SHARED_CSS}
    .grid2 {{ display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }}
    @media (max-width: 960px) {{ .grid2 {{ grid-template-columns: 1fr; }} }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:18px; flex-wrap:wrap;">
        <h1>Gold Detector v6 — Live & API Vault</h1>
        <div class="nav">
          <a href="/">1. Live Scanner</a>
          <a href="/paper">2. Paper Trading Algo</a>
          <a href="/live" class="active">3. Live Trading & API Vault</a>
        </div>
      </div>
      <div class="status">
        <span id="vaultBadge">Vault: Checking...</span>
      </div>
    </header>

    <div id="liveMsg" class="toast"></div>

    <div class="grid2">
      <div class="card">
        <h2 style="margin:0 0 10px 0; font-size:15px;">1. PIN-Protected API Vault (AES/HMAC Encrypted on Disk)</h2>
        <div class="controls">
          <div class="field"><label>Vault PIN (4–16 chars)</label><input id="vaultPin" type="password" placeholder="Enter PIN" /></div>
          <button id="setPinBtn" class="primary">Set / Change PIN</button>
          <button id="unlockBtn" class="blue-btn">Unlock Vault</button>
          <button id="lockBtn" class="danger">Lock Vault</button>
        </div>
        <div class="divider"></div>
        <div class="controls">
          <div class="field"><label>Exchange</label>
            <select id="exSelect">
              <option value="delta">Delta Exchange India</option>
              <option value="shark">Shark Exchange</option>
              <option value="coinswitch">CoinSwitch PRO</option>
            </select>
          </div>
          <div class="field"><label>API Key</label><input id="exKey" type="text" placeholder="API Key" /></div>
          <div class="field"><label>API Secret</label><input id="exSecret" type="password" placeholder="API Secret" /></div>
          <button id="saveKeyBtn" class="primary">Save Encrypted Keys</button>
        </div>
        <div id="exStatusList" style="font-size:12.5px; color:var(--muted); margin-top:8px;"></div>
      </div>

      <div class="card">
        <h2 style="margin:0 0 10px 0; font-size:15px;">2. Live Execution Safety Controls</h2>
        <div class="controls">
          <div class="field"><label>Execution Mode</label>
            <select id="dryRunSelect">
              <option value="true">Dry-Run (Simulate Only)</option>
              <option value="false">Live Real Orders</option>
            </select>
          </div>
          <button id="saveControlsBtn" class="blue-btn">Save Mode</button>
          <button id="toggleLiveAlgoBtn" class="primary">Enable Live Algo</button>
          <button id="killBtn" class="danger">EMERGENCY KILL-SWITCH</button>
        </div>
        <div id="liveStateBox" style="font-size:12.5px; color:var(--muted); margin-top:8px;"></div>
      </div>
    </div>
  </div>

  <script>
    function showMsg(txt, ok = true) {{
      const el = document.getElementById("liveMsg");
      el.style.display = "block";
      el.style.borderColor = ok ? "var(--green)" : "var(--red)";
      el.style.color = ok ? "#86efac" : "#fca5a5";
      el.textContent = txt;
    }}

    function renderLive(s) {{
      if (!s) return;
      document.getElementById("vaultBadge").textContent = s.unlocked ? "Vault: UNLOCKED" : (s.pin_configured ? "Vault: LOCKED" : "Vault: No PIN Set");
      document.getElementById("dryRunSelect").value = String(!!s.dry_run);
      const exHtml = Object.entries(s.exchanges || {{}}).map(([k, v]) =>
        `<div><strong>${{k.toUpperCase()}}:</strong> ${{v.configured ? "✅ Configured" : "⚪ Not Set"}} (${{v.masked_key}})</div>`
      ).join("");
      document.getElementById("exStatusList").innerHTML = exHtml;
      document.getElementById("liveStateBox").innerHTML = `
        <div>Mode: <strong>${{s.dry_run ? "Dry-Run" : "LIVE REAL ORDERS"}}</strong></div>
        <div>Live Algo: <strong>${{s.live_algo_enabled ? "RUNNING" : "PAUSED"}}</strong></div>
        <div>Kill-Switch: <strong style="color:${{s.kill_switch_triggered ? 'var(--red)' : 'var(--green)'}};">${{s.kill_switch_triggered ? "TRIGGERED" : "CLEAR"}}</strong></div>
      `;
      const btn = document.getElementById("toggleLiveAlgoBtn");
      btn.textContent = s.live_algo_enabled ? "Pause Live Algo" : "Enable Live Algo";
      btn.className = s.live_algo_enabled ? "toggle-on" : "primary";
    }}

    async function refreshLive() {{
      const r = await fetch("/api/live/status");
      renderLive(await r.json());
    }}

    document.getElementById("setPinBtn").addEventListener("click", async () => {{
      const r = await fetch("/api/live/pin/set", {{method:"POST", headers:{{"Content-Type":"application/json"}}, body:JSON.stringify({{pin: document.getElementById("vaultPin").value}})}});
      const d = await r.json(); showMsg(d.message, d.ok); renderLive(d.live);
    }});
    document.getElementById("unlockBtn").addEventListener("click", async () => {{
      const r = await fetch("/api/live/pin/unlock", {{method:"POST", headers:{{"Content-Type":"application/json"}}, body:JSON.stringify({{pin: document.getElementById("vaultPin").value}})}});
      const d = await r.json(); showMsg(d.message, d.ok); renderLive(d.live);
    }});
    document.getElementById("lockBtn").addEventListener("click", async () => {{
      const r = await fetch("/api/live/pin/lock", {{method:"POST"}});
      const d = await r.json(); showMsg("Vault locked.", true); renderLive(d.live);
    }});
    document.getElementById("saveKeyBtn").addEventListener("click", async () => {{
      const r = await fetch("/api/live/keys", {{method:"POST", headers:{{"Content-Type":"application/json"}}, body:JSON.stringify({{
        exchange: document.getElementById("exSelect").value,
        api_key: document.getElementById("exKey").value,
        api_secret: document.getElementById("exSecret").value,
      }})}});
      const d = await r.json(); showMsg(d.message, d.ok); renderLive(d.live);
    }});
    document.getElementById("saveControlsBtn").addEventListener("click", async () => {{
      const r = await fetch("/api/live/controls", {{method:"POST", headers:{{"Content-Type":"application/json"}}, body:JSON.stringify({{
        dry_run: document.getElementById("dryRunSelect").value === "true"
      }})}});
      const d = await r.json(); showMsg(d.message, d.ok); renderLive(d.live);
    }});
    document.getElementById("toggleLiveAlgoBtn").addEventListener("click", async () => {{
      const isOn = document.getElementById("toggleLiveAlgoBtn").className === "toggle-on";
      const r = await fetch("/api/live/controls", {{method:"POST", headers:{{"Content-Type":"application/json"}}, body:JSON.stringify({{live_algo_enabled: !isOn}})}});
      const d = await r.json(); showMsg(d.message, d.ok); renderLive(d.live);
    }});
    document.getElementById("killBtn").addEventListener("click", async () => {{
      const r = await fetch("/api/live/controls", {{method:"POST", headers:{{"Content-Type":"application/json"}}, body:JSON.stringify({{kill_switch: true}})}});
      const d = await r.json(); showMsg(d.message, false); renderLive(d.live);
    }});

    refreshLive();
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def index() -> HTMLResponse:
    return HTMLResponse(SCANNER_HTML)


@app.get("/paper", response_class=HTMLResponse)
def paper_page() -> HTMLResponse:
    return HTMLResponse(PAPER_HTML)


@app.get("/live", response_class=HTMLResponse)
def live_page() -> HTMLResponse:
    return HTMLResponse(LIVE_HTML)


if __name__ == "__main__":
    print("Starting Gold Detector v6...")
    print("  1. Live Scanner: http://localhost:8000/")
    print("  2. Paper Algo:   http://localhost:8000/paper")
    print("  3. Live Vault:   http://localhost:8000/live")
    uvicorn.run(app, host="0.0.0.0", port=8000)
