"""
Gold Detector v6 — Live Arbitrage Scanner, 24/7 Paper Algo & Live API Vault
Compares Delta Exchange India (5:30 PM IST expiry) vs. CoinSwitch / Shark / Bybit (1:30 PM IST expiry)
for BTC, ETH, and Gold (XAUT) Call & Put options.

Pages:
    http://localhost:8000/       -> Live Arbitrage Scanner & Step-by-Step USD/INR Calculator
    http://localhost:8000/paper  -> Paper Trading Algo Engine & Portfolio Ledger
    http://localhost:8000/live   -> PIN-Protected Live API Vault

Requirements:
    pip install fastapi uvicorn requests
"""

from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import math
import os
import re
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
DEFAULT_BYBIT_PROXY_URL = "https://blue-frog-fe85.nikunjweb1.workers.dev"
DIRECT_BYBIT_TICKERS_URL = "https://api.bybit.com/v5/market/tickers"
PROXY_CONFIG_FILE = "proxy_config.json"
PAPER_LEDGER_FILE = "paper_ledger.json"
LIVE_VAULT_FILE = "live_vault.json"

IST_TZ = timezone(timedelta(hours=5, minutes=30))

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json"})

MONTH_MAP = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

SUPPORTED_ASSETS = ("BTC", "ETH", "XAUT")
ASSET_MIN_QTY: Dict[str, float] = {
    "BTC": 0.01,
    "ETH": 0.10,
    "XAUT": 0.01,
}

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
        return ""
    s = str(ts_str).strip()
    if s.endswith("IST"):
        return s
    if s.endswith("UTC"):
        try:
            dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)
            return dt.astimezone(IST_TZ).strftime("%Y-%m-%d %H:%M:%S IST")
        except ValueError:
            return s
    return s


def normalize_proxy_url(raw: str) -> str:
    s = (raw or "").strip()
    if not s:
        return ""
    if not s.startswith("http://") and not s.startswith("https://"):
        s = "https://" + s
    return s.rstrip("/")


def load_bybit_proxy_url() -> str:
    if os.path.exists(PROXY_CONFIG_FILE):
        try:
            with open(PROXY_CONFIG_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            url = normalize_proxy_url(data.get("bybit_proxy_url", ""))
            if url:
                return url
        except Exception:
            pass
    return DEFAULT_BYBIT_PROXY_URL


def save_bybit_proxy_url(url: str) -> str:
    norm = normalize_proxy_url(url)
    with open(PROXY_CONFIG_FILE, "w", encoding="utf-8") as f:
        json.dump({"bybit_proxy_url": norm}, f, indent=2)
    return norm


def get_bybit_tickers_url() -> str:
    proxy = load_bybit_proxy_url()
    if proxy:
        if proxy.endswith("/v5/market/tickers"):
            return proxy
        return proxy + "/v5/market/tickers"
    return DIRECT_BYBIT_TICKERS_URL


def delta_multiplier(asset: str) -> float:
    """Delta Exchange contract multiplier: 1000 contracts = 1 BTC; 100 contracts = 1 ETH or 1 XAUT."""
    return 1000.0 if asset.upper() == "BTC" else 100.0


def effective_min_qty_for_asset(asset: str, config_min_qty: float = 0.01) -> float:
    """Enforce exchange-realistic minimum lot sizes (e.g., 0.10 ETH, 0.01 BTC/XAUT)."""
    asset_min = ASSET_MIN_QTY.get(asset.upper(), 0.01)
    return max(float(config_min_qty or 0.01), asset_min)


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


def fetch_delta_options(assets: Tuple[str, ...] = SUPPORTED_ASSETS, timeout: float = 5.0) -> Dict[Tuple[str, str, str, float], Dict[str, Any]]:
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
    params = {
        "category": "option",
        "baseCoin": base_coin,
    }
    url = get_bybit_tickers_url()
    resp = SESSION.get(url, params=params, timeout=timeout)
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


def compute_leg_fee_usd(
    qty: float,
    option_price_usd: float,
    spot_price_usd: float,
    notional_pct: float,
    premium_cap_pct: float,
    gst_pct: float = 18.0,
) -> float:
    """
    Real exchange option fee formula:
      fee = min(notional_pct% * spot, premium_cap_pct% * option_price) * qty * (1 + gst_pct/100)
    """
    if qty <= 0 or option_price_usd <= 0:
        return 0.0
    cap_fee = (premium_cap_pct / 100.0) * option_price_usd
    if spot_price_usd > 0:
        notional_fee = (notional_pct / 100.0) * spot_price_usd
        per_unit = min(notional_fee, cap_fee)
    else:
        per_unit = cap_fee
    return per_unit * qty * (1.0 + max(0.0, gst_pct) / 100.0)


def compute_short_margin_inr(
    sell_price_usd: float,
    qty: float,
    shark_rate: float,
    spot_price_usd: float = 0.0,
    short_margin_pct: float = 10.0,
) -> float:
    """
    Realistic short option margin in INR:
      max(1.5x option premium, short_margin_pct% of spot notional, ₹500 floor)
    """
    if qty <= 0:
        return 0.0
    premium_margin = sell_price_usd * qty * shark_rate * 1.5
    spot_margin = (spot_price_usd * qty * shark_rate * (max(0.0, short_margin_pct) / 100.0)) if spot_price_usd > 0 else 0.0
    return round(max(premium_margin, spot_margin, 500.0), 2)


def calculate_dynamic_trade_size(
    asset: str,
    delta_contracts_avail: float,
    bybit_units_avail: float,
    buy_price_usd: float,
    sell_price_usd: float,
    spot_price_usd: float,
    liquidity_usage_pct: float,
    min_qty: float,
    max_trade_inr: float,
    delta_rate: float,
    shark_rate: float,
    delta_notional_pct: float = 0.010,
    delta_cap_pct: float = 3.5,
    shark_notional_pct: float = 0.012,
    shark_cap_pct: float = 12.5,
    gst_pct: float = 18.0,
    short_margin_pct: float = 10.0,
) -> Dict[str, Any]:
    """
    Zero-slippage dynamic position sizing synced with actual ₹500 minimum margin lock
    and asset-specific exchange minimum quantities (BTC 0.01, ETH 0.10, XAUT 0.01).
    """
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

    eff_min_qty = effective_min_qty_for_asset(asset, min_qty)
    raw_qty = bottleneck * (max(1.0, min(100.0, liquidity_usage_pct)) / 100.0)

    unit_fee_delta = compute_leg_fee_usd(1.0, buy_price_usd, spot_price_usd, delta_notional_pct, delta_cap_pct, gst_pct)
    unit_buy_inr = (buy_price_usd + unit_fee_delta) * delta_rate

    unit_premium_margin = sell_price_usd * shark_rate * 1.5
    unit_spot_margin = (spot_price_usd * shark_rate * (max(0.0, short_margin_pct) / 100.0)) if spot_price_usd > 0 else 0.0
    unit_margin_inr = max(unit_premium_margin, unit_spot_margin)

    unit_capital_inr = unit_buy_inr + max(unit_margin_inr, 1.0)

    # Account for ₹500 minimum margin floor when margin_per_unit * qty < 500
    if max_trade_inr <= 500.0:
        max_qty_by_cap = 0.0
    else:
        qty_normal = max_trade_inr / unit_capital_inr if unit_capital_inr > 0 else 0.0
        if unit_margin_inr * qty_normal < 500.0 and unit_buy_inr > 0:
            max_qty_by_cap = (max_trade_inr - 500.0) / unit_buy_inr
        else:
            max_qty_by_cap = qty_normal

    capped_qty = min(raw_qty, max(0.0, max_qty_by_cap))
    sized_qty = math.floor((capped_qty * 100.0) + 1e-9) / 100.0
    if sized_qty < eff_min_qty:
        sized_qty = 0.0

    return {
        "delta_units": round(delta_units, 4),
        "bybit_units": round(bybit_units, 4),
        "bottleneck_units": round(bottleneck, 4),
        "liquidity_tier": tier,
        "eff_min_qty": eff_min_qty,
        "suggested_qty": round(sized_qty, 2),
    }


def compute_trade_breakdown(
    qty: float,
    buy_price_usd: float,
    sell_price_usd: float,
    spot_price_usd: float = 0.0,
    delta_rate: float = 85.0,
    shark_rate: float = 102.0,
    delta_notional_pct: float = 0.010,
    delta_cap_pct: float = 3.5,
    shark_notional_pct: float = 0.012,
    shark_cap_pct: float = 12.5,
    gst_pct: float = 18.0,
    buy_is_delta: bool = True,
) -> Dict[str, float]:
    """
    Single source of truth for USD & INR arbitrage calculations using real exchange fees.
    """
    buy_gross_usd = buy_price_usd * qty
    sell_gross_usd = sell_price_usd * qty

    if buy_is_delta:
        fee_buy_usd = compute_leg_fee_usd(qty, buy_price_usd, spot_price_usd, delta_notional_pct, delta_cap_pct, gst_pct)
        fee_sell_usd = compute_leg_fee_usd(qty, sell_price_usd, spot_price_usd, shark_notional_pct, shark_cap_pct, gst_pct)
        buy_rate, sell_rate = delta_rate, shark_rate
    else:
        fee_buy_usd = compute_leg_fee_usd(qty, buy_price_usd, spot_price_usd, shark_notional_pct, shark_cap_pct, gst_pct)
        fee_sell_usd = compute_leg_fee_usd(qty, sell_price_usd, spot_price_usd, delta_notional_pct, delta_cap_pct, gst_pct)
        buy_rate, sell_rate = shark_rate, delta_rate

    total_fees_usd = fee_buy_usd + fee_sell_usd
    gross_spread_usd = sell_gross_usd - buy_gross_usd
    net_profit_usd = gross_spread_usd - total_fees_usd

    buy_gross_inr = buy_gross_usd * buy_rate
    sell_gross_inr = sell_gross_usd * sell_rate
    fee_buy_inr = fee_buy_usd * buy_rate
    fee_sell_inr = fee_sell_usd * sell_rate
    total_fees_inr = fee_buy_inr + fee_sell_inr

    buy_total_inr = buy_gross_inr + fee_buy_inr
    sell_net_inr = sell_gross_inr - fee_sell_inr
    fx_bonus_inr = (sell_gross_usd - fee_sell_usd) * (sell_rate - buy_rate)
    net_profit_inr = sell_net_inr - buy_total_inr

    return {
        "buy_gross_usd": round(buy_gross_usd, 4),
        "sell_gross_usd": round(sell_gross_usd, 4),
        "fee_delta_usd": round(fee_buy_usd if buy_is_delta else fee_sell_usd, 4),
        "fee_shark_usd": round(fee_sell_usd if buy_is_delta else fee_buy_usd, 4),
        "total_fees_usd": round(total_fees_usd, 4),
        "gross_spread_usd": round(gross_spread_usd, 4),
        "net_profit_usd": round(net_profit_usd, 4),
        "buy_gross_inr": round(buy_gross_inr, 2),
        "sell_gross_inr": round(sell_gross_inr, 2),
        "fee_delta_inr": round(fee_buy_inr if buy_is_delta else fee_sell_inr, 2),
        "fee_shark_inr": round(fee_sell_inr if buy_is_delta else fee_buy_inr, 2),
        "total_fees_inr": round(total_fees_inr, 2),
        "buy_total_inr": round(buy_total_inr, 2),
        "sell_net_inr": round(sell_net_inr, 2),
        "fx_bonus_inr": round(fx_bonus_inr, 2),
        "net_profit_inr": round(net_profit_inr, 2),
    }


def find_best_hedge_strike(
    asset: str,
    opt_label: str,
    expiry_iso: str,
    short_strike: float,
    gross_spread_usd: float,
    bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
    otm_dist_pct: float = 10.0,
    max_cost_pct_of_spread: float = 20.0,
) -> Optional[Dict[str, Any]]:
    """
    Find a far-OTM protective wing on the sell exchange (Bybit/Shark) to cap max loss.
    """
    opt_code = "C" if opt_label == "CALL" else "P"
    target_strike = short_strike * (1.0 + otm_dist_pct / 100.0) if opt_code == "C" else short_strike * (1.0 - otm_dist_pct / 100.0)
    max_ask_budget = max(0.0, gross_spread_usd * (max_cost_pct_of_spread / 100.0))

    candidates: List[Dict[str, Any]] = []
    for key, quote in bybit_map.items():
        k_asset, k_opt, k_exp, k_strike = key
        if k_asset != asset or k_opt != opt_code or k_exp != expiry_iso:
            continue
        if opt_code == "C" and k_strike <= short_strike:
            continue
        if opt_code == "P" and k_strike >= short_strike:
            continue
        ask = safe_float(quote.get("ask"))
        ask_size = safe_float(quote.get("ask_size"))
        if ask <= 0 or ask_size <= 0:
            continue
        candidates.append({
            "strike": k_strike,
            "ask": ask,
            "ask_size": ask_size,
            "symbol": quote.get("symbol", ""),
            "dist": abs(k_strike - target_strike),
        })

    if not candidates:
        return None

    within_budget = [c for c in candidates if c["ask"] <= max_ask_budget]
    if within_budget:
        within_budget.sort(key=lambda c: c["dist"])
        return within_budget[0]
    candidates.sort(key=lambda c: c["ask"])
    return candidates[0]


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
    gst_pct: float = 18.0,
    short_margin_pct: float = 10.0,
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    common_keys = set(delta_map.keys()) & set(bybit_map.keys())
    basis = (roi_basis or "VIDEO").upper()
    now_utc = datetime.now(timezone.utc)

    for key in common_keys:
        asset, opt_code, expiry_iso, strike = key
        if asset_filter != "ALL" and asset != asset_filter:
            continue
        opt_label = "CALL" if opt_code == "C" else "PUT"
        if option_type != "ALL" and opt_label != option_type:
            continue

        # Skip contracts whose 1:30 PM IST (08:00 UTC) expiry has already passed
        try:
            exp_130_utc = datetime.strptime(expiry_iso, "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
            if now_utc >= exp_130_utc:
                continue
        except ValueError:
            pass

        d = delta_map[key]
        b = bybit_map[key]

        if direction in ("SELL_COINSWITCH_BUY_DELTA", "SELL_SHARK_BUY_DELTA"):
            buy_ex = "Delta"
            sell_ex = "CoinSwitch / Bybit"
            buy_price = d["ask"]
            delta_avail = d["ask_size"]
            sell_price = b["bid"]
            bybit_avail = b["bid_size"]
            early_delta_exit = d["bid"]
            early_bybit_exit = b["ask"]
        else:
            buy_ex = "CoinSwitch / Bybit"
            sell_ex = "Delta"
            buy_price = b["ask"]
            bybit_avail = b["ask_size"]
            sell_price = d["bid"]
            delta_avail = d["bid_size"]
            early_delta_exit = d["ask"]
            early_bybit_exit = b["bid"]

        if only_liquid and (buy_price <= 0 or sell_price <= 0 or delta_avail <= 0 or bybit_avail <= 0):
            continue
        if buy_price <= 0:
            continue

        spot = d["spot"] or b["spot"] or 0.0
        spread_usd = sell_price - buy_price
        return_pct = (spread_usd / buy_price) * 100.0

        # Auto-Decay ROI %: entry Bid/Ask + entry fees only (0 exit fee at expiry)
        unit_bd = compute_trade_breakdown(
            qty=1.0,
            buy_price_usd=buy_price,
            sell_price_usd=sell_price,
            spot_price_usd=spot,
            delta_rate=delta_rate,
            shark_rate=shark_rate,
            delta_notional_pct=delta_notional_pct,
            delta_cap_pct=delta_cap_pct,
            shark_notional_pct=shark_notional_pct,
            shark_cap_pct=shark_cap_pct,
            gst_pct=gst_pct,
            buy_is_delta=(buy_ex == "Delta"),
        )
        decay_net_usd = unit_bd["net_profit_usd"]
        decay_roi_pct = (decay_net_usd / buy_price) * 100.0

        # Worst-Case Early Exit ROI %: immediate exit at opposing Bid/Ask + exit fees
        if early_delta_exit > 0 and early_bybit_exit > 0:
            if buy_ex == "Delta":
                exit_fee_d = compute_leg_fee_usd(1.0, early_delta_exit, spot, delta_notional_pct, delta_cap_pct, gst_pct)
                exit_fee_s = compute_leg_fee_usd(1.0, early_bybit_exit, spot, shark_notional_pct, shark_cap_pct, gst_pct)
                worst_net_usd = (early_delta_exit - buy_price) + (sell_price - early_bybit_exit) - unit_bd["total_fees_usd"] - exit_fee_d - exit_fee_s
            else:
                exit_fee_d = compute_leg_fee_usd(1.0, early_delta_exit, spot, delta_notional_pct, delta_cap_pct, gst_pct)
                exit_fee_s = compute_leg_fee_usd(1.0, early_bybit_exit, spot, shark_notional_pct, shark_cap_pct, gst_pct)
                worst_net_usd = (early_bybit_exit - buy_price) + (sell_price - early_delta_exit) - unit_bd["total_fees_usd"] - exit_fee_d - exit_fee_s
            worst_roi_pct = (worst_net_usd / buy_price) * 100.0
        else:
            worst_net_usd = -buy_price - unit_bd["total_fees_usd"]
            worst_roi_pct = -100.0

        active_metric = worst_roi_pct if basis == "WORST" else (decay_roi_pct if basis == "DECAY" else return_pct)
        if active_metric < min_return_pct:
            continue

        sizing = calculate_dynamic_trade_size(
            asset=asset,
            delta_contracts_avail=delta_avail,
            bybit_units_avail=bybit_avail,
            buy_price_usd=buy_price,
            sell_price_usd=sell_price,
            spot_price_usd=spot,
            liquidity_usage_pct=liquidity_usage_pct,
            min_qty=min_qty,
            max_trade_inr=max_trade_inr,
            delta_rate=delta_rate,
            shark_rate=shark_rate,
            delta_notional_pct=delta_notional_pct,
            delta_cap_pct=delta_cap_pct,
            shark_notional_pct=shark_notional_pct,
            shark_cap_pct=shark_cap_pct,
            gst_pct=gst_pct,
            short_margin_pct=short_margin_pct,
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
            "decay_net_usd": round(decay_net_usd, 4),
            "decay_roi_pct": round(decay_roi_pct, 2),
            "worst_net_usd": round(worst_net_usd, 4),
            "worst_roi_pct": round(worst_roi_pct, 2),
            "entry_fees_unit_usd": round(unit_bd["total_fees_usd"], 4),
            "spot": round(spot, 2),
            **sizing,
        })

    if basis == "WORST":
        rows.sort(key=lambda r: r["worst_roi_pct"], reverse=True)
    elif basis == "DECAY":
        rows.sort(key=lambda r: r["decay_roi_pct"], reverse=True)
    else:
        rows.sort(key=lambda r: r["return_pct"], reverse=True)
    return rows


class PaperTradingEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.reset(starting_capital_inr=100000.0, persist=False)
        self._load_state()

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
            "delta_notional_pct": 0.010,
            "delta_cap_pct": 3.5,
            "shark_notional_pct": 0.012,
            "shark_cap_pct": 12.5,
            "gst_pct": 18.0,
            "mtm_mode": "MARK",
            "short_margin_pct": 10.0,
            "slippage_pct": 0.0,
            "hedge_enabled": False,
            "hedge_otm_pct": 10.0,
            "hedge_max_cost_pct": 20.0,
        }

    def _normalize_history(self, hist: Any) -> List[Dict[str, Any]]:
        if not isinstance(hist, list):
            return []
        cleaned: List[Dict[str, Any]] = []
        for pt in hist:
            if not isinstance(pt, dict):
                continue
            t_str = to_ist_str(str(pt.get("t") or pt.get("time") or now_ist_str()))
            mtm_val = safe_float(pt.get("mtm_inr", pt.get("pnl_inr", 0.0)))
            worst_val = safe_float(pt.get("worst_inr", mtm_val))
            d_mark = safe_float(pt.get("d_mark", pt.get("d_bid", 0.0)))
            b_mark = safe_float(pt.get("b_mark", pt.get("b_ask", 0.0)))
            d_bid = safe_float(pt.get("d_bid", d_mark))
            b_ask = safe_float(pt.get("b_ask", b_mark))
            cleaned.append({
                "t": t_str,
                "mtm_inr": round(mtm_val, 2),
                "worst_inr": round(worst_val, 2),
                "d_mark": round(d_mark, 2),
                "b_mark": round(b_mark, 2),
                "d_bid": round(d_bid, 2),
                "b_ask": round(b_ask, 2),
            })
        return cleaned[-2000:]

    def _save_state_locked(self) -> None:
        try:
            payload = {
                "algo_enabled": self.algo_enabled,
                "starting_capital_inr": self.starting_capital_inr,
                "delta_cash_inr": self.delta_cash_inr,
                "shark_cash_inr": self.shark_cash_inr,
                "config": self.config,
                "open_positions": self.open_positions,
                "closed_trades": self.closed_trades[:200],
            }
            tmp_path = PAPER_LEDGER_FILE + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2)
            os.replace(tmp_path, PAPER_LEDGER_FILE)
        except Exception:
            pass

    def _load_state(self) -> None:
        if not os.path.exists(PAPER_LEDGER_FILE):
            return
        try:
            with open(PAPER_LEDGER_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            with self.lock:
                self.algo_enabled = bool(data.get("algo_enabled", False))
                self.starting_capital_inr = safe_float(data.get("starting_capital_inr"), 100000.0)
                self.delta_cash_inr = safe_float(data.get("delta_cash_inr"), self.starting_capital_inr / 2.0)
                self.shark_cash_inr = safe_float(data.get("shark_cash_inr"), self.starting_capital_inr / 2.0)
                cfg = self._default_config()
                if isinstance(data.get("config"), dict):
                    for k, v in data["config"].items():
                        if k in cfg and v is not None:
                            cfg[k] = v
                self.config = cfg

                open_pos = data.get("open_positions") or []
                for p in open_pos:
                    p["opened_at"] = to_ist_str(p.get("opened_at", ""))
                    p["pnl_history"] = self._normalize_history(p.get("pnl_history"))
                    p.setdefault("delta_notional_pct", cfg["delta_notional_pct"])
                    p.setdefault("delta_cap_pct", cfg["delta_cap_pct"])
                    p.setdefault("shark_notional_pct", cfg["shark_notional_pct"])
                    p.setdefault("shark_cap_pct", cfg["shark_cap_pct"])
                    p.setdefault("gst_pct", cfg["gst_pct"])
                    p.setdefault("shark_settled", False)
                    p.setdefault("shark_settled_pnl_inr", 0.0)
                    p.setdefault("shark_settled_pnl_usd", 0.0)
                    p.setdefault("traded_amount_inr", round(safe_float(p.get("buy_cost_inr")) + safe_float(p.get("margin_locked_inr")), 2))
                    p.setdefault("traded_amount_usd", round(safe_float(p.get("buy_cost_inr")) / safe_float(p.get("delta_rate"), 85.0) + safe_float(p.get("margin_locked_inr")) / safe_float(p.get("shark_rate"), 102.0), 2))
                    p.setdefault("status_label", "OPEN (BOTH LEGS)")
                self.open_positions = open_pos

                closed = data.get("closed_trades") or []
                for t in closed:
                    t["opened_at"] = to_ist_str(t.get("opened_at", ""))
                    t["closed_at"] = to_ist_str(t.get("closed_at", ""))
                    t["pnl_history"] = self._normalize_history(t.get("pnl_history"))
                    t.setdefault("traded_amount_inr", round(safe_float(t.get("buy_cost_inr")) + safe_float(t.get("margin_locked_inr")), 2))
                    t.setdefault("traded_amount_usd", round(safe_float(t.get("buy_cost_inr")) / safe_float(t.get("delta_rate"), 85.0) + safe_float(t.get("margin_locked_inr")) / safe_float(t.get("shark_rate"), 102.0), 2))
                    ta_inr = safe_float(t.get("traded_amount_inr"))
                    if "roi_pct" not in t:
                        t["roi_pct"] = round((safe_float(t.get("realized_inr")) / ta_inr) * 100.0, 2) if ta_inr > 0 else 0.0
                self.closed_trades = closed
        except Exception:
            pass

    def reset(self, starting_capital_inr: float = 100000.0, persist: bool = True) -> None:
        with self.lock:
            half = round(starting_capital_inr / 2.0, 2)
            self.algo_enabled = False
            self.starting_capital_inr = starting_capital_inr
            self.delta_cash_inr = half
            self.shark_cash_inr = half
            self.config = self._default_config()
            self.open_positions: List[Dict[str, Any]] = []
            self.closed_trades: List[Dict[str, Any]] = []
            if persist:
                self._save_state_locked()

    def _compute_both_mtms_locked(self, pos: Dict[str, Any]) -> Dict[str, float]:
        qty = safe_float(pos.get("qty"))
        d_rate = safe_float(pos.get("delta_rate"), 85.0)
        s_rate = safe_float(pos.get("shark_rate"), 102.0)
        spot = safe_float(pos.get("spot"))
        d_not = safe_float(pos.get("delta_notional_pct"), 0.010)
        d_cap = safe_float(pos.get("delta_cap_pct"), 3.5)
        s_not = safe_float(pos.get("shark_notional_pct"), 0.012)
        s_cap = safe_float(pos.get("shark_cap_pct"), 12.5)
        gst = safe_float(pos.get("gst_pct"), 18.0)

        cur_d_bid = safe_float(pos.get("current_delta_bid"))
        cur_d_mark = safe_float(pos.get("current_delta_mark"))
        cur_b_ask = safe_float(pos.get("current_bybit_ask"))
        cur_b_mark = safe_float(pos.get("current_bybit_mark"))

        # Delta leg MTM (Mark vs Worst Bid)
        d_mark_inr = (cur_d_mark * qty * d_rate) - safe_float(pos.get("buy_cost_inr"))
        d_mark_usd = (cur_d_mark - safe_float(pos.get("entry_buy_usd"))) * qty - safe_float(pos.get("entry_fee_delta_usd"))

        d_exit_fee_usd = compute_leg_fee_usd(qty, cur_d_bid, spot, d_not, d_cap, gst) if cur_d_bid > 0 else 0.0
        d_worst_inr = (cur_d_bid * qty * d_rate) - (d_exit_fee_usd * d_rate) - safe_float(pos.get("buy_cost_inr"))
        d_worst_usd = (cur_d_bid - safe_float(pos.get("entry_buy_usd"))) * qty - safe_float(pos.get("entry_fee_delta_usd")) - d_exit_fee_usd

        # Shark leg MTM (already settled at 1:30 PM IST OR live Mark vs Worst Ask)
        if pos.get("shark_settled"):
            s_mark_inr = safe_float(pos.get("shark_settled_pnl_inr"))
            s_mark_usd = safe_float(pos.get("shark_settled_pnl_usd"))
            s_worst_inr = s_mark_inr
            s_worst_usd = s_mark_usd
        else:
            s_mark_inr = safe_float(pos.get("sell_credit_inr")) - (cur_b_mark * qty * s_rate)
            s_mark_usd = (safe_float(pos.get("entry_sell_usd")) - cur_b_mark) * qty - safe_float(pos.get("entry_fee_shark_usd"))

            s_exit_fee_usd = compute_leg_fee_usd(qty, cur_b_ask, spot, s_not, s_cap, gst) if cur_b_ask > 0 else 0.0
            s_worst_inr = safe_float(pos.get("sell_credit_inr")) - (cur_b_ask * qty * s_rate) - (s_exit_fee_usd * s_rate)
            s_worst_usd = (safe_float(pos.get("entry_sell_usd")) - cur_b_ask) * qty - safe_float(pos.get("entry_fee_shark_usd")) - s_exit_fee_usd

        mark_inr = round(d_mark_inr + s_mark_inr, 2)
        mark_usd = round(d_mark_usd + s_mark_usd, 2)
        worst_inr = round(d_worst_inr + s_worst_inr, 2)
        worst_usd = round(d_worst_usd + s_worst_usd, 2)

        return {
            "mark_inr": mark_inr,
            "mark_usd": mark_usd,
            "worst_inr": worst_inr,
            "worst_usd": worst_usd,
            "d_mark_inr": round(d_mark_inr, 2),
            "s_mark_inr": round(s_mark_inr, 2),
            "d_worst_inr": round(d_worst_inr, 2),
            "s_worst_inr": round(s_worst_inr, 2),
        }

    def _refresh_position_mtm_locked(self, pos: Dict[str, Any]) -> None:
        mtms = self._compute_both_mtms_locked(pos)
        mode = str(self.config.get("mtm_mode", "MARK")).upper()
        traded_inr = safe_float(pos.get("traded_amount_inr"))

        pos["mark_unrealized_inr"] = mtms["mark_inr"]
        pos["mark_unrealized_usd"] = mtms["mark_usd"]
        pos["worst_unrealized_inr"] = mtms["worst_inr"]
        pos["worst_unrealized_usd"] = mtms["worst_usd"]
        pos["mark_roi_pct"] = round((mtms["mark_inr"] / traded_inr) * 100.0, 2) if traded_inr > 0 else 0.0
        pos["worst_roi_pct"] = round((mtms["worst_inr"] / traded_inr) * 100.0, 2) if traded_inr > 0 else 0.0

        if mode == "WORST_CASE":
            pos["unrealized_inr"] = mtms["worst_inr"]
            pos["unrealized_usd"] = mtms["worst_usd"]
            pos["delta_unrealized_inr"] = mtms["d_worst_inr"]
            pos["shark_unrealized_inr"] = mtms["s_worst_inr"]
            pos["roi_pct"] = pos["worst_roi_pct"]
        else:
            pos["unrealized_inr"] = mtms["mark_inr"]
            pos["unrealized_usd"] = mtms["mark_usd"]
            pos["delta_unrealized_inr"] = mtms["d_mark_inr"]
            pos["shark_unrealized_inr"] = mtms["s_mark_inr"]
            pos["roi_pct"] = pos["mark_roi_pct"]

        pos["mfe_inr"] = round(max(safe_float(pos.get("mfe_inr"), pos["unrealized_inr"]), pos["unrealized_inr"]), 2)
        pos["mae_inr"] = round(min(safe_float(pos.get("mae_inr"), pos["unrealized_inr"]), pos["unrealized_inr"]), 2)

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            str_keys = ("assets", "mtm_mode")
            int_keys = ("max_open_trades",)
            bool_keys = ("hedge_enabled",)
            float_keys = (
                "min_return_pct", "liquidity_usage_pct", "min_qty", "max_alloc_pct",
                "delta_rate", "shark_rate", "delta_notional_pct", "delta_cap_pct",
                "shark_notional_pct", "shark_cap_pct", "gst_pct", "short_margin_pct",
                "slippage_pct", "hedge_otm_pct", "hedge_max_cost_pct",
            )
            for k in str_keys:
                if k in updates and updates[k] is not None:
                    self.config[k] = str(updates[k]).upper()
            for k in int_keys:
                if k in updates and updates[k] is not None:
                    self.config[k] = max(1, int(updates[k]))
            for k in bool_keys:
                if k in updates and updates[k] is not None:
                    self.config[k] = bool(updates[k])
            for k in float_keys:
                if k in updates and updates[k] is not None:
                    self.config[k] = float(updates[k])
            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])

            for pos in self.open_positions:
                self._refresh_position_mtm_locked(pos)

            self._save_state_locked()
            return dict(self.config)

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
        d_not = float(self.config["delta_notional_pct"])
        d_cap = float(self.config["delta_cap_pct"])
        s_not = float(self.config["shark_notional_pct"])
        s_cap = float(self.config["shark_cap_pct"])
        gst = float(self.config["gst_pct"])
        short_margin_pct = float(self.config.get("short_margin_pct", 10.0))
        slippage_pct = max(0.0, float(self.config.get("slippage_pct", 0.0)))

        raw_buy_price = float(row["buy_price"])
        raw_sell_price = float(row["sell_price"])
        buy_price = round(raw_buy_price * (1.0 + slippage_pct / 100.0), 4)
        sell_price = round(max(0.01, raw_sell_price * (1.0 - slippage_pct / 100.0)), 4)
        spot = safe_float(row.get("spot"))

        breakdown = compute_trade_breakdown(
            qty=qty,
            buy_price_usd=buy_price,
            sell_price_usd=sell_price,
            spot_price_usd=spot,
            delta_rate=d_rate,
            shark_rate=s_rate,
            delta_notional_pct=d_not,
            delta_cap_pct=d_cap,
            shark_notional_pct=s_not,
            shark_cap_pct=s_cap,
            gst_pct=gst,
            buy_is_delta=True,
        )

        # Optional Disaster Hedge Wing on Shark/Bybit
        hedge_info = None
        hedge_cost_inr = 0.0
        hedge_cost_usd = 0.0
        if self.config.get("hedge_enabled") and bybit_map:
            hedge_info = find_best_hedge_strike(
                asset=row["asset"],
                opt_label=row["type"],
                expiry_iso=row["expiry"],
                short_strike=float(row["strike"]),
                gross_spread_usd=sell_price - buy_price,
                bybit_map=bybit_map,
                otm_dist_pct=float(self.config.get("hedge_otm_pct", 10.0)),
                max_cost_pct_of_spread=float(self.config.get("hedge_max_cost_pct", 20.0)),
            )
            if hedge_info:
                h_ask = hedge_info["ask"]
                h_fee = compute_leg_fee_usd(qty, h_ask, spot, s_not, s_cap, gst)
                hedge_cost_usd = round((h_ask * qty) + h_fee, 4)
                hedge_cost_inr = round(hedge_cost_usd * s_rate, 2)

        buy_cost_inr = breakdown["buy_total_inr"]
        sell_credit_inr = round(breakdown["sell_net_inr"] - hedge_cost_inr, 2)

        if hedge_info:
            wing_width_inr = abs(float(hedge_info["strike"]) - float(row["strike"])) * qty * s_rate
            margin_locked_inr = round(max(min(wing_width_inr, compute_short_margin_inr(sell_price, qty, s_rate, spot, short_margin_pct)), 500.0), 2)
        else:
            margin_locked_inr = compute_short_margin_inr(sell_price, qty, s_rate, spot, short_margin_pct)

        if buy_cost_inr > self.delta_cash_inr or margin_locked_inr > self.shark_cash_inr:
            return None

        self.delta_cash_inr = round(self.delta_cash_inr - buy_cost_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr - margin_locked_inr, 2)

        cur_d_bid = safe_float(row.get("delta_bid"), buy_price)
        cur_d_mark = safe_float(row.get("delta_mark")) or ((cur_d_bid + buy_price) / 2.0 if cur_d_bid > 0 else buy_price)
        cur_b_ask = safe_float(row.get("bybit_ask"), sell_price)
        cur_b_mark = safe_float(row.get("bybit_mark")) or ((sell_price + cur_b_ask) / 2.0 if cur_b_ask > 0 else sell_price)

        traded_amount_inr = round(buy_cost_inr + margin_locked_inr, 2)
        traded_amount_usd = round((buy_cost_inr / d_rate) + (margin_locked_inr / s_rate), 2)

        pos: Dict[str, Any] = {
            "id": str(uuid.uuid4())[:8],
            "opened_at": now_ist_str(),
            "mode": source_mode,
            "status_label": "OPEN (BOTH LEGS)",
            "asset": row["asset"],
            "type": row["type"],
            "strike": float(row["strike"]),
            "expiry": row["expiry"],
            "qty": qty,
            "delta_lots": int(round(qty * delta_multiplier(row["asset"]))),
            "cs_lots": int(round((qty * delta_multiplier(row["asset"])) / 10.0)),
            "spot": spot,
            "entry_buy_usd": buy_price,
            "entry_sell_usd": sell_price,
            "slippage_pct": slippage_pct,
            "expected_profit_usd": round(breakdown["net_profit_usd"] - hedge_cost_usd, 2),
            "expected_profit_inr": round(breakdown["net_profit_inr"] - hedge_cost_inr, 2),
            "fx_bonus_inr": breakdown["fx_bonus_inr"],
            "return_pct_entry": row["return_pct"],
            "liquidity_tier": row.get("liquidity_tier", "MODERATE"),
            "bottleneck_units": row.get("bottleneck_units", qty),
            "delta_rate": d_rate,
            "shark_rate": s_rate,
            "delta_notional_pct": d_not,
            "delta_cap_pct": d_cap,
            "shark_notional_pct": s_not,
            "shark_cap_pct": s_cap,
            "gst_pct": gst,
            "entry_fee_delta_usd": breakdown["fee_delta_usd"],
            "entry_fee_shark_usd": round(breakdown["fee_shark_usd"] + (hedge_cost_usd if hedge_info else 0.0), 4),
            "entry_fees_usd": round(breakdown["total_fees_usd"], 4),
            "entry_fees_inr": breakdown["total_fees_inr"],
            "buy_cost_inr": buy_cost_inr,
            "sell_credit_inr": sell_credit_inr,
            "margin_locked_inr": margin_locked_inr,
            "traded_amount_inr": traded_amount_inr,
            "traded_amount_usd": traded_amount_usd,
            "hedge_strike": hedge_info["strike"] if hedge_info else None,
            "hedge_cost_usd": hedge_cost_usd,
            "hedge_cost_inr": hedge_cost_inr,
            "current_delta_bid": cur_d_bid,
            "current_delta_mark": cur_d_mark,
            "current_bybit_ask": cur_b_ask,
            "current_bybit_mark": cur_b_mark,
            "shark_settled": False,
            "shark_settled_pnl_inr": 0.0,
            "shark_settled_pnl_usd": 0.0,
            "shark_exit_usd": 0.0,
            "shark_exit_fee_usd": 0.0,
            "unrealized_inr": 0.0,
            "unrealized_usd": 0.0,
            "roi_pct": 0.0,
            "pnl_history": [],
        }
        self._refresh_position_mtm_locked(pos)
        pos["pnl_history"].append({
            "t": pos["opened_at"],
            "mtm_inr": pos["mark_unrealized_inr"],
            "worst_inr": pos["worst_unrealized_inr"],
            "d_mark": round(cur_d_mark, 2),
            "b_mark": round(cur_b_mark, 2),
            "d_bid": round(cur_d_bid, 2),
            "b_ask": round(cur_b_ask, 2),
        })
        self.open_positions.append(pos)
        self._save_state_locked()
        return pos

    def open_manual_trade(self, row: Dict[str, Any], qty: Optional[float] = None) -> Tuple[Optional[Dict[str, Any]], str]:
        with self.lock:
            eff_min = effective_min_qty_for_asset(str(row.get("asset", "BTC")), float(self.config["min_qty"]))
            use_qty = float(qty) if (qty is not None and float(qty) > 0) else float(row.get("suggested_qty") or 0.0)
            if use_qty < eff_min:
                return None, f"Minimum order size for {row.get('asset', 'this asset')} is {eff_min} units."
            pos = self._open_trade_locked(row, use_qty, source_mode="MANUAL")
            if pos is None:
                return None, "Insufficient virtual cash/margin on Delta or CoinSwitch/Shark."
            return pos, "OK"

    def _settle_shark_leg_locked(self, pos: Dict[str, Any], spot: float) -> None:
        """Settle ONLY the 1:30 PM IST CoinSwitch/Shark/Bybit leg with ITM settlement fee (₹0 if OTM)."""
        qty = float(pos["qty"])
        s_rate = float(pos["shark_rate"])
        strike = float(pos["strike"])

        if pos["type"] == "CALL":
            intrinsic = max(0.0, spot - strike)
        else:
            intrinsic = max(0.0, strike - spot)

        # ITM settlement fee only when intrinsic > 0; ₹0 if OTM
        shark_exit_fee_usd = (
            compute_leg_fee_usd(qty, intrinsic, spot, pos["shark_notional_pct"], pos["shark_cap_pct"], pos["gst_pct"])
            if intrinsic > 0 else 0.0
        )

        # If a disaster hedge wing was bought on Shark, settle its intrinsic too
        hedge_payout_usd = 0.0
        hedge_exit_fee_usd = 0.0
        if pos.get("hedge_strike") is not None:
            h_strike = float(pos["hedge_strike"])
            h_intr = max(0.0, spot - h_strike) if pos["type"] == "CALL" else max(0.0, h_strike - spot)
            if h_intr > 0:
                hedge_exit_fee_usd = compute_leg_fee_usd(qty, h_intr, spot, pos["shark_notional_pct"], pos["shark_cap_pct"], pos["gst_pct"])
                hedge_payout_usd = (h_intr * qty) - hedge_exit_fee_usd

        shark_buyback_inr = ((intrinsic * qty) + shark_exit_fee_usd - hedge_payout_usd) * s_rate
        self.shark_cash_inr = round(self.shark_cash_inr + pos["margin_locked_inr"] + pos["sell_credit_inr"] - shark_buyback_inr, 2)

        pos["shark_settled"] = True
        pos["shark_exit_usd"] = round(intrinsic, 2)
        pos["shark_exit_fee_usd"] = round(shark_exit_fee_usd + hedge_exit_fee_usd, 4)
        pos["shark_settled_pnl_inr"] = round(pos["sell_credit_inr"] - shark_buyback_inr, 2)
        pos["shark_settled_pnl_usd"] = round(
            (pos["entry_sell_usd"] - intrinsic) * qty - pos["entry_fee_shark_usd"] - shark_exit_fee_usd + hedge_payout_usd,
            2,
        )
        pos["status_label"] = "1:30PM DECAYED → WAITING DELTA 5:30PM"

    def _close_position_locked(
        self,
        pos: Dict[str, Any],
        delta_exit_usd: float,
        shark_exit_usd: float,
        reason: str,
        charge_delta_exit_fee: bool = True,
        charge_shark_exit_fee: bool = True,
        spot_override: float = 0.0,
    ) -> Dict[str, Any]:
        qty = float(pos["qty"])
        d_rate = float(pos["delta_rate"])
        s_rate = float(pos["shark_rate"])
        spot = spot_override if spot_override > 0 else safe_float(pos.get("spot"))

        delta_exit_fee_usd = (
            compute_leg_fee_usd(qty, delta_exit_usd, spot, pos["delta_notional_pct"], pos["delta_cap_pct"], pos["gst_pct"])
            if (charge_delta_exit_fee and delta_exit_usd > 0) else 0.0
        )
        delta_exit_fee_inr = delta_exit_fee_usd * d_rate
        delta_proceeds_inr = (delta_exit_usd * qty * d_rate) - delta_exit_fee_inr
        self.delta_cash_inr = round(self.delta_cash_inr + delta_proceeds_inr, 2)
        delta_pnl_inr = delta_proceeds_inr - pos["buy_cost_inr"]

        if pos.get("shark_settled"):
            shark_pnl_inr = safe_float(pos.get("shark_settled_pnl_inr"))
            shark_exit_fee_usd = safe_float(pos.get("shark_exit_fee_usd"))
            final_shark_exit_usd = safe_float(pos.get("shark_exit_usd"))
            shark_pnl_usd = safe_float(pos.get("shark_settled_pnl_usd"))
        else:
            shark_exit_fee_usd = (
                compute_leg_fee_usd(qty, shark_exit_usd, spot, pos["shark_notional_pct"], pos["shark_cap_pct"], pos["gst_pct"])
                if (charge_shark_exit_fee and shark_exit_usd > 0) else 0.0
            )
            shark_buyback_inr = (shark_exit_usd * qty * s_rate) + (shark_exit_fee_usd * s_rate)
            self.shark_cash_inr = round(self.shark_cash_inr + pos["margin_locked_inr"] + pos["sell_credit_inr"] - shark_buyback_inr, 2)
            shark_pnl_inr = pos["sell_credit_inr"] - shark_buyback_inr
            final_shark_exit_usd = shark_exit_usd
            shark_pnl_usd = (pos["entry_sell_usd"] - final_shark_exit_usd) * qty - pos["entry_fee_shark_usd"] - shark_exit_fee_usd

        realized_inr = round(delta_pnl_inr + shark_pnl_inr, 2)
        total_fees_usd = round(pos["entry_fees_usd"] + delta_exit_fee_usd + shark_exit_fee_usd, 4)
        delta_pnl_usd = (delta_exit_usd - pos["entry_buy_usd"]) * qty - pos["entry_fee_delta_usd"] - delta_exit_fee_usd
        realized_usd = round(delta_pnl_usd + shark_pnl_usd, 2)

        traded_inr = safe_float(pos.get("traded_amount_inr"))
        roi_pct = round((realized_inr / traded_inr) * 100.0, 2) if traded_inr > 0 else 0.0

        closed = {
            "id": pos["id"],
            "opened_at": pos["opened_at"],
            "closed_at": now_ist_str(),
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
            "exit_shark_usd": round(final_shark_exit_usd, 2),
            "total_fees_usd": round(total_fees_usd, 4),
            "buy_cost_inr": pos["buy_cost_inr"],
            "margin_locked_inr": pos["margin_locked_inr"],
            "traded_amount_inr": traded_inr,
            "traded_amount_usd": safe_float(pos.get("traded_amount_usd")),
            "realized_usd": realized_usd,
            "realized_inr": realized_inr,
            "roi_pct": roi_pct,
            "mfe_inr": pos.get("mfe_inr", realized_inr),
            "mae_inr": pos.get("mae_inr", realized_inr),
            "pnl_history": pos.get("pnl_history", []),
        }
        self.closed_trades.insert(0, closed)
        self._save_state_locked()
        return closed

    def close_trade_by_id(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for idx, pos in enumerate(self.open_positions):
                if pos["id"] == trade_id:
                    self.open_positions.pop(idx)
                    d_exit = safe_float(pos.get("current_delta_bid"))
                    s_exit = safe_float(pos.get("current_bybit_ask")) or pos["entry_sell_usd"]
                    return self._close_position_locked(
                        pos,
                        delta_exit_usd=d_exit,
                        shark_exit_usd=s_exit,
                        reason="MANUAL_CLOSE",
                        charge_delta_exit_fee=(d_exit > 0),
                        charge_shark_exit_fee=(not pos.get("shark_settled") and s_exit > 0),
                    )
            return None

    def process_tick(
        self,
        delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
        bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
    ) -> None:
        now_utc = datetime.now(timezone.utc)
        now_str = now_ist_str()
        with self.lock:
            changed = False
            remaining: List[Dict[str, Any]] = []
            for pos in self.open_positions:
                opt_code = "C" if pos["type"] == "CALL" else "P"
                key = (pos["asset"], opt_code, pos["expiry"], float(pos["strike"]))
                d_quote = delta_map.get(key)
                b_quote = bybit_map.get(key)

                # Frozen-0-Bid Fix: if Delta quote exists, accept bid even when it drops to 0.0
                if d_quote is not None:
                    cur_d_bid = safe_float(d_quote.get("bid"), 0.0)
                    cur_d_mark = safe_float(d_quote.get("mark")) or (cur_d_bid if cur_d_bid > 0 else safe_float(pos.get("current_delta_mark")))
                else:
                    cur_d_bid = safe_float(pos.get("current_delta_bid"))
                    cur_d_mark = safe_float(pos.get("current_delta_mark"))

                if b_quote is not None:
                    cur_b_ask = safe_float(b_quote.get("ask")) or safe_float(pos.get("current_bybit_ask"))
                    cur_b_mark = safe_float(b_quote.get("mark")) or safe_float(pos.get("current_bybit_mark"))
                else:
                    cur_b_ask = safe_float(pos.get("current_bybit_ask"))
                    cur_b_mark = safe_float(pos.get("current_bybit_mark"))

                live_spot = safe_float((b_quote or d_quote or {}).get("spot")) or safe_float((d_quote or {}).get("spot"))
                if live_spot > 0:
                    pos["spot"] = live_spot

                pos["current_delta_bid"] = cur_d_bid
                pos["current_delta_mark"] = cur_d_mark
                pos["current_bybit_ask"] = cur_b_ask
                pos["current_bybit_mark"] = cur_b_mark

                exp_130_utc = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                exp_530_utc = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=12, minute=0, tzinfo=timezone.utc)

                # Stage 1: 1:30 PM IST — Settle CoinSwitch/Shark/Bybit leg (with spot > 0 guard)
                if now_utc >= exp_130_utc and not pos.get("shark_settled"):
                    if live_spot > 0:
                        self._settle_shark_leg_locked(pos, live_spot)
                        changed = True

                # Stage 2: 5:30 PM IST — Settle Delta leg (with spot > 0 guard)
                if now_utc >= exp_530_utc and pos.get("shark_settled"):
                    d_spot = safe_float((d_quote or b_quote or {}).get("spot")) or live_spot
                    if d_spot > 0:
                        d_intr = max(0.0, d_spot - float(pos["strike"])) if pos["type"] == "CALL" else max(0.0, float(pos["strike"]) - d_spot)
                        self._close_position_locked(
                            pos,
                            delta_exit_usd=d_intr,
                            shark_exit_usd=safe_float(pos.get("shark_exit_usd")),
                            reason="AUTO_DECAY_1:30PM_&_5:30PM_IST",
                            charge_delta_exit_fee=(d_intr > 0),  # ITM fee if > 0; ₹0 if OTM
                            charge_shark_exit_fee=False,
                            spot_override=d_spot,
                        )
                        changed = True
                        continue

                self._refresh_position_mtm_locked(pos)
                hist = pos.setdefault("pnl_history", [])
                hist.append({
                    "t": now_str,
                    "mtm_inr": pos["mark_unrealized_inr"],
                    "worst_inr": pos["worst_unrealized_inr"],
                    "d_mark": round(cur_d_mark, 2),
                    "b_mark": round(cur_b_mark, 2),
                    "d_bid": round(cur_d_bid, 2),
                    "b_ask": round(cur_b_ask, 2),
                })
                if len(hist) > 2000:
                    pos["pnl_history"] = hist[-2000:]
                remaining.append(pos)
                changed = True

            self.open_positions = remaining

            if not self.algo_enabled:
                if changed:
                    self._save_state_locked()
                return
            if len(self.open_positions) >= int(self.config["max_open_trades"]):
                if changed:
                    self._save_state_locked()
                return

            open_keys = {(p["asset"], p["type"], p["expiry"], float(p["strike"])) for p in self.open_positions}
            locked_cap = sum(
                p["buy_cost_inr"] + (0.0 if p.get("shark_settled") else p["margin_locked_inr"])
                for p in self.open_positions
            )
            total_cap = self.delta_cash_inr + self.shark_cash_inr + locked_cap
            max_trade_inr = total_cap * (float(self.config["max_alloc_pct"]) / 100.0)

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
                gst_pct=float(self.config["gst_pct"]),
                short_margin_pct=float(self.config.get("short_margin_pct", 10.0)),
            )

            for row in candidates:
                if len(self.open_positions) >= int(self.config["max_open_trades"]):
                    break
                if row["decay_net_usd"] <= 0:
                    continue
                r_key = (row["asset"], row["type"], row["expiry"], float(row["strike"]))
                if r_key in open_keys:
                    continue
                eff_min = effective_min_qty_for_asset(row["asset"], float(self.config["min_qty"]))
                if row["suggested_qty"] >= eff_min:
                    opened = self._open_trade_locked(row, row["suggested_qty"], source_mode="AUTO", bybit_map=bybit_map)
                    if opened:
                        open_keys.add(r_key)
                        changed = True

            if changed:
                self._save_state_locked()

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            d_rate = float(self.config["delta_rate"])
            s_rate = float(self.config["shark_rate"])
            locked_delta_inr = sum(p["buy_cost_inr"] for p in self.open_positions)
            locked_shark_inr = sum(0.0 if p.get("shark_settled") else p["margin_locked_inr"] for p in self.open_positions)
            locked_inr = locked_delta_inr + locked_shark_inr

            delta_unr_inr = sum(safe_float(p.get("delta_unrealized_inr")) for p in self.open_positions)
            shark_unr_inr = sum(0.0 if p.get("shark_settled") else safe_float(p.get("shark_unrealized_inr")) for p in self.open_positions)
            unrealized_inr = sum(safe_float(p.get("unrealized_inr")) for p in self.open_positions)
            unrealized_usd = sum(safe_float(p.get("unrealized_usd")) for p in self.open_positions)
            realized_inr = sum(safe_float(t.get("realized_inr")) for t in self.closed_trades)
            realized_usd = sum(safe_float(t.get("realized_usd")) for t in self.closed_trades)

            equity_inr = self.delta_cash_inr + self.shark_cash_inr + locked_inr + unrealized_inr
            # Exact currency-separated USD equity (Delta INR at delta_rate + Shark INR at shark_rate)
            delta_total_usd = (self.delta_cash_inr + locked_delta_inr + delta_unr_inr) / d_rate
            shark_total_usd = (self.shark_cash_inr + locked_shark_inr + shark_unr_inr) / s_rate
            equity_usd = delta_total_usd + shark_total_usd

            avg_rate = (d_rate + s_rate) / 2.0
            return {
                "algo_enabled": self.algo_enabled,
                "starting_capital_inr": round(self.starting_capital_inr, 2),
                "starting_capital_usd": round(self.starting_capital_inr / avg_rate, 2),
                "delta_cash_inr": round(self.delta_cash_inr, 2),
                "delta_cash_usd": round(self.delta_cash_inr / d_rate, 2),
                "shark_cash_inr": round(self.shark_cash_inr, 2),
                "shark_cash_usd": round(self.shark_cash_inr / s_rate, 2),
                "equity_inr": round(equity_inr, 2),
                "equity_usd": round(equity_usd, 2),
                "realized_pnl_inr": round(realized_inr, 2),
                "realized_pnl_usd": round(realized_usd, 2),
                "unrealized_pnl_inr": round(unrealized_inr, 2),
                "unrealized_pnl_usd": round(unrealized_usd, 2),
                "config": dict(self.config),
                "open_positions": list(self.open_positions),
                "closed_trades": list(self.closed_trades[:100]),
            }


PAPER_ENGINE = PaperTradingEngine()


class LiveVaultManager:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.unlocked_until = 0.0
        self.pin_hash: Optional[str] = None
        self.keys: Dict[str, Dict[str, str]] = {
            "delta": {"api_key": "", "api_secret": ""},
            "shark": {"api_key": "", "api_secret": ""},
            "coinswitch": {"api_key": "", "api_secret": ""},
        }
        self._load()

    def _hash_pin(self, pin: str) -> str:
        return hashlib.sha256(("gd_salt_v6_" + pin.strip()).encode("utf-8")).hexdigest()

    def _load(self) -> None:
        if not os.path.exists(LIVE_VAULT_FILE):
            return
        try:
            with open(LIVE_VAULT_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.pin_hash = data.get("pin_hash")
            if isinstance(data.get("keys"), dict):
                for ex in ("delta", "shark", "coinswitch"):
                    if isinstance(data["keys"].get(ex), dict):
                        self.keys[ex]["api_key"] = str(data["keys"][ex].get("api_key", ""))
                        self.keys[ex]["api_secret"] = str(data["keys"][ex].get("api_secret", ""))
        except Exception:
            pass

    def _save_locked(self) -> None:
        try:
            with open(LIVE_VAULT_FILE, "w", encoding="utf-8") as f:
                json.dump({"pin_hash": self.pin_hash, "keys": self.keys}, f, indent=2)
        except Exception:
            pass

    def is_unlocked(self) -> bool:
        return self.pin_hash is not None and time.time() < self.unlocked_until

    def status(self) -> Dict[str, Any]:
        with self.lock:
            unlocked = self.is_unlocked()
            masked = {}
            for ex, pair in self.keys.items():
                ak = pair.get("api_key", "")
                sec = pair.get("api_secret", "")
                masked[ex] = {
                    "configured": bool(ak and sec),
                    "api_key_masked": (ak[:4] + "••••" + ak[-4:]) if len(ak) >= 8 else ("••••" if ak else ""),
                }
            return {
                "has_pin": self.pin_hash is not None,
                "unlocked": unlocked,
                "exchanges": masked,
            }

    def set_pin(self, pin: str) -> Tuple[bool, str]:
        p = (pin or "").strip()
        if len(p) < 4 or len(p) > 12:
            return False, "PIN must be 4 to 12 characters."
        with self.lock:
            self.pin_hash = self._hash_pin(p)
            self.unlocked_until = time.time() + 1800
            self._save_locked()
            return True, "PIN configured and vault unlocked for 30 minutes."

    def unlock(self, pin: str) -> Tuple[bool, str]:
        with self.lock:
            if not self.pin_hash:
                return False, "No PIN set yet."
            if self._hash_pin(pin) != self.pin_hash:
                return False, "Incorrect PIN."
            self.unlocked_until = time.time() + 1800
            return True, "Vault unlocked."

    def lock_vault(self) -> None:
        with self.lock:
            self.unlocked_until = 0.0

    def save_keys(self, exchange: str, api_key: str, api_secret: str) -> Tuple[bool, str]:
        ex = (exchange or "").strip().lower()
        if ex not in self.keys:
            return False, "Unsupported exchange."
        with self.lock:
            if not self.is_unlocked():
                return False, "Vault is locked. Unlock with your PIN first."
            self.keys[ex] = {"api_key": api_key.strip(), "api_secret": api_secret.strip()}
            self._save_locked()
            return True, f"Saved {ex.upper()} API credentials."


LIVE_VAULT = LiveVaultManager()


def _run_market_fetch(
    asset_upper: str,
    min_return: float,
    option_type: str,
    direction: str,
    only_liquid: bool,
    roi_basis: str = "VIDEO",
) -> Dict[str, Any]:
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
        roi_basis=roi_basis,
        liquidity_usage_pct=float(cfg["liquidity_usage_pct"]),
        min_qty=float(cfg["min_qty"]),
        max_trade_inr=max_trade_inr,
        delta_rate=float(cfg["delta_rate"]),
        shark_rate=float(cfg["shark_rate"]),
        delta_notional_pct=float(cfg["delta_notional_pct"]),
        delta_cap_pct=float(cfg["delta_cap_pct"]),
        shark_notional_pct=float(cfg["shark_notional_pct"]),
        shark_cap_pct=float(cfg["shark_cap_pct"]),
        gst_pct=float(cfg["gst_pct"]),
        short_margin_pct=float(cfg.get("short_margin_pct", 10.0)),
    )

    return {
        "timestamp_ist": now_ist_str(),
        "latency_ms": round((time.time() - started) * 1000),
        "delta_contracts": len(delta_map),
        "bybit_contracts": len(bybit_map),
        "matched_opportunities": len(rows),
        "bybit_proxy_url": load_bybit_proxy_url(),
        "errors": errors,
        "rows": rows,
        "paper": snap,
    }


def _background_paper_loop() -> None:
    while True:
        try:
            if PAPER_ENGINE.algo_enabled or PAPER_ENGINE.open_positions:
                _run_market_fetch("ALL", float(PAPER_ENGINE.config.get("min_return_pct", 50.0)), "ALL", "SELL_COINSWITCH_BUY_DELTA", True)
        except Exception:
            pass
        time.sleep(3.0)


@app.on_event("startup")
def _start_background_worker() -> None:
    t = threading.Thread(target=_background_paper_loop, daemon=True)
    t.start()


@app.get("/api/scan")
def scan_market(
    asset: str = Query(default="ALL"),
    min_return: float = Query(default=50.0),
    option_type: str = Query(default="ALL"),
    direction: str = Query(default="SELL_COINSWITCH_BUY_DELTA"),
    only_liquid: bool = Query(default=True),
    roi_basis: str = Query(default="VIDEO"),
) -> JSONResponse:
    return JSONResponse(_run_market_fetch(asset.upper(), min_return, option_type, direction, only_liquid, roi_basis))


@app.get("/api/proxy")
def get_proxy_config() -> JSONResponse:
    return JSONResponse({"ok": True, "bybit_proxy_url": load_bybit_proxy_url()})


@app.post("/api/proxy")
def set_proxy_config(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    raw = str(payload.get("bybit_proxy_url") or "")
    saved = save_bybit_proxy_url(raw) if raw.strip() else save_bybit_proxy_url(DEFAULT_BYBIT_PROXY_URL)
    return JSONResponse({"ok": True, "bybit_proxy_url": saved})


@app.get("/api/paper/tick")
def paper_tick() -> JSONResponse:
    res = _run_market_fetch("ALL", float(PAPER_ENGINE.config.get("min_return_pct", 50.0)), "ALL", "SELL_COINSWITCH_BUY_DELTA", True)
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
        "ID", "Opened At (IST)", "Closed At (IST)", "Reason", "Mode", "Asset", "Type",
        "Strike", "Expiry", "Qty", "Entry Buy ($)", "Entry Sell ($)", "Exit Delta ($)",
        "Exit Shark ($)", "Total Fees ($)", "Buy Cost (INR)", "Margin Locked (INR)",
        "Traded Amount (INR)", "Traded Amount ($)", "Realized ($)", "Realized (INR)", "ROI %",
    ])
    for t in snap["closed_trades"]:
        writer.writerow([
            t["id"], to_ist_str(t["opened_at"]), to_ist_str(t["closed_at"]), t["reason"], t["mode"],
            t["asset"], t["type"], t["strike"], t["expiry"], t["qty"], t["entry_buy_usd"],
            t["entry_sell_usd"], t["exit_delta_usd"], t["exit_shark_usd"], t.get("total_fees_usd", 0),
            t.get("buy_cost_inr", 0), t.get("margin_locked_inr", 0),
            t.get("traded_amount_inr", 0), t.get("traded_amount_usd", 0),
            t["realized_usd"], t["realized_inr"], t.get("roi_pct", 0),
        ])
    return PlainTextResponse(output.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=paper_trades.csv"})


@app.get("/api/live/status")
def live_status() -> JSONResponse:
    return JSONResponse({"ok": True, "vault": LIVE_VAULT.status()})


@app.post("/api/live/pin")
def live_set_pin(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok, msg = LIVE_VAULT.set_pin(str(payload.get("pin") or ""))
    return JSONResponse({"ok": ok, "message": msg, "vault": LIVE_VAULT.status()})


@app.post("/api/live/unlock")
def live_unlock(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok, msg = LIVE_VAULT.unlock(str(payload.get("pin") or ""))
    return JSONResponse({"ok": ok, "message": msg, "vault": LIVE_VAULT.status()})


@app.post("/api/live/lock")
def live_lock() -> JSONResponse:
    LIVE_VAULT.lock_vault()
    return JSONResponse({"ok": True, "vault": LIVE_VAULT.status()})


@app.post("/api/live/keys")
def live_save_keys(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok, msg = LIVE_VAULT.save_keys(
        str(payload.get("exchange") or ""),
        str(payload.get("api_key") or ""),
        str(payload.get("api_secret") or ""),
    )
    return JSONResponse({"ok": ok, "message": msg, "vault": LIVE_VAULT.status()})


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
  .proxy-card { background: rgba(59, 130, 246, 0.12); border: 1px solid var(--blue); border-radius: 10px; padding: 12px 15px; margin-bottom: 14px; display: flex; flex-wrap: wrap; gap: 10px; align-items: center; justify-content: space-between; }
  .controls { display: flex; flex-wrap: wrap; gap: 10px; align-items: end; margin-bottom: 12px; }
  .field { display: flex; flex-direction: column; gap: 4px; font-size: 12px; color: var(--muted); }
  input, select, button { background: #0e1420; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 6px 9px; font-size: 13px; }
  button { cursor: pointer; font-weight: 600; }
  button.primary { background: var(--gold); color: #111; border-color: var(--gold); }
  button.blue-btn { background: var(--blue); color: #fff; border-color: var(--blue); }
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
  .ret-neg { color: var(--red); font-weight: 700; }
  .divider { border-top: 1px solid var(--border); margin: 10px 0; }
  .error-banner { background: rgba(239, 68, 68, 0.15); border: 1px solid var(--red); color: #fca5a5; padding: 10px; border-radius: 8px; margin-bottom: 12px; font-size: 13px; display: none; }
  .toast { background: rgba(34, 197, 94, 0.15); border: 1px solid var(--green); color: #86efac; padding: 10px; border-radius: 8px; margin-bottom: 12px; font-size: 13px; display: none; }
  .muted-sub { font-size: 11px; color: var(--muted); display: block; margin-top: 2px; }
"""

SCANNER_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Live Scanner</title>
  <style>{SHARED_CSS}
    .grid {{ display: grid; grid-template-columns: 1fr 420px; gap: 16px; align-items: start; }}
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
          <a href="/live">3. Live API Vault</a>
        </div>
      </div>
      <div class="status">
        <span><span id="liveDot" class="dot"></span> <span id="statusText">Live (1s)</span></span>
        <span id="metaStats">Contracts: —</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div class="proxy-card">
      <div style="flex:1; min-width:260px;">
        <div style="font-size:12.5px; font-weight:700; color:#93c5fd;">Bybit Cloudflare Worker Proxy URL (Permanent Default Active)</div>
        <div style="font-size:11.5px; color:var(--muted);">Pre-configured to route Bybit options cleanly. Update &amp; Save only if you switch Workers.</div>
      </div>
      <div style="display:flex; gap:8px; align-items:center; flex-wrap:wrap; flex:1.3; justify-content:flex-end;">
        <input type="text" id="proxyUrlInput" style="min-width:280px; flex:1;" placeholder="https://blue-frog-fe85.nikunjweb1.workers.dev" />
        <button class="blue-btn" onclick="saveProxy()">Save Proxy URL</button>
        <button onclick="resetProxyDefault()">Reset Default</button>
      </div>
    </div>

    <div id="errorBanner" class="error-banner"></div>
    <div id="toastBanner" class="toast"></div>

    <div class="card">
      <div class="controls">
        <div class="field">
          <label>Asset</label>
          <select id="assetFilter">
            <option value="ALL">All (BTC + ETH + XAUT)</option>
            <option value="BTC">BTC</option>
            <option value="ETH">ETH</option>
            <option value="XAUT">Gold (XAUT)</option>
          </select>
        </div>
        <div class="field">
          <label>ROI / Return Basis</label>
          <select id="roiBasis">
            <option value="VIDEO">Video Strategy (Entry Spread %)</option>
            <option value="DECAY">Auto-Decay ROI % (Net After Entry Fees)</option>
            <option value="WORST">Worst-Case Early Exit ROI %</option>
          </select>
        </div>
        <div class="field">
          <label>Min Return (%)</label>
          <input type="number" id="minReturn" value="50" step="10" style="width:90px;" />
        </div>
        <div class="field">
          <label>Type</label>
          <select id="optionType">
            <option value="ALL">Calls &amp; Puts</option>
            <option value="CALL">Calls Only</option>
            <option value="PUT">Puts Only</option>
          </select>
        </div>
        <div class="field">
          <label>Direction</label>
          <select id="direction">
            <option value="SELL_COINSWITCH_BUY_DELTA">Sell CoinSwitch/Bybit (1:30 PM) → Buy Delta (5:30 PM)</option>
            <option value="SELL_DELTA_BUY_COINSWITCH">Sell Delta → Buy CoinSwitch/Bybit</option>
          </select>
        </div>
        <div class="field">
          <label>Liquidity</label>
          <select id="onlyLiquid">
            <option value="true">Liquid Only</option>
            <option value="false">Show All</option>
          </select>
        </div>
        <button id="toggleAuto" class="toggle-on">Auto-Refresh: ON</button>
        <button id="refreshNow">Refresh Now</button>
      </div>
    </div>

    <div class="grid">
      <div class="card" style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Asset</th>
              <th>Type</th>
              <th>Strike</th>
              <th>Expiry</th>
              <th>Buy ($)</th>
              <th>Sell ($)</th>
              <th>Spread ($)</th>
              <th>Video Ret %</th>
              <th>Decay ROI %</th>
              <th>Worst ROI %</th>
              <th>Avail (D / B)</th>
              <th>Safe Qty</th>
              <th>Paper</th>
            </tr>
          </thead>
          <tbody id="tableBody">
            <tr><td colspan="13" style="text-align:center; color:var(--muted);">Loading live options...</td></tr>
          </tbody>
        </table>
      </div>

      <div class="card">
        <h3 style="margin:0 0 4px 0; font-size:15px;">Step-by-Step USD &amp; INR Calculator</h3>
        <div id="calcContract" style="font-size:12px; color:var(--gold); margin-bottom:10px;">Click any row to inspect exact math</div>
        <div class="controls" style="margin-bottom:8px;">
          <div class="field"><label>Qty (Units)</label><input type="number" id="calcQty" value="0.05" step="0.01" style="width:78px;" /></div>
          <div class="field"><label>Buy ($)</label><input type="number" id="calcBuy" value="10" step="0.5" style="width:74px;" /></div>
          <div class="field"><label>Sell ($)</label><input type="number" id="calcSell" value="25" step="0.5" style="width:74px;" /></div>
          <div class="field"><label>Spot ($)</label><input type="number" id="calcSpot" value="90000" step="100" style="width:86px;" /></div>
        </div>
        <div class="controls" style="margin-bottom:8px;">
          <div class="field"><label>Delta ₹/USD</label><input type="number" id="deltaRate" value="85" step="0.5" style="width:78px;" /></div>
          <div class="field"><label>Shark ₹/USDT</label><input type="number" id="sharkRate" value="102" step="0.5" style="width:78px;" /></div>
          <div class="field"><label>GST %</label><input type="number" id="calcGst" value="18" step="1" style="width:62px;" /></div>
        </div>
        <table class="math-table">
          <thead><tr><th>Step</th><th>USD</th><th>INR (₹)</th></tr></thead>
          <tbody id="calcBody"></tbody>
        </table>
      </div>
    </div>
  </div>

  <script>
    let autoRefresh = true;
    let timer = null;
    let latestRows = [];
    let selectedAsset = "BTC";

    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function tierClass(t) {{ return t === "GOOD" ? "tier-good" : (t === "MODERATE" ? "tier-mod" : "tier-thin"); }}

    async function loadProxy() {{
      try {{
        const res = await fetch("/api/proxy");
        const data = await res.json();
        document.getElementById("proxyUrlInput").value = data.bybit_proxy_url || "";
      }} catch (e) {{}}
    }}

    async function saveProxy() {{
      const url = document.getElementById("proxyUrlInput").value.trim();
      const res = await fetch("/api/proxy", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{bybit_proxy_url: url}})
      }});
      const data = await res.json();
      document.getElementById("proxyUrlInput").value = data.bybit_proxy_url || "";
      const toast = document.getElementById("toastBanner");
      toast.style.display = "block";
      toast.textContent = "Bybit Proxy URL saved: " + (data.bybit_proxy_url || "Direct");
      fetchScan();
    }}

    function resetProxyDefault() {{
      document.getElementById("proxyUrlInput").value = "https://blue-frog-fe85.nikunjweb1.workers.dev";
      saveProxy();
    }}

    function legFeeUsd(qty, price, spot, notPct, capPct, gstPct) {{
      if (qty <= 0 || price <= 0) return 0;
      const capFee = (capPct / 100) * price;
      const notFee = spot > 0 ? (notPct / 100) * spot : capFee;
      return Math.min(notFee, capFee) * qty * (1 + gstPct / 100);
    }}

    function updateCalc() {{
      const qty = parseFloat(document.getElementById("calcQty").value) || 0;
      const buy = parseFloat(document.getElementById("calcBuy").value) || 0;
      const sell = parseFloat(document.getElementById("calcSell").value) || 0;
      const spot = parseFloat(document.getElementById("calcSpot").value) || 0;
      const dRate = parseFloat(document.getElementById("deltaRate").value) || 85;
      const sRate = parseFloat(document.getElementById("sharkRate").value) || 102;
      const gst = parseFloat(document.getElementById("calcGst").value) || 18;

      const buyGrossUsd = buy * qty;
      const sellGrossUsd = sell * qty;
      const feeD = legFeeUsd(qty, buy, spot, 0.010, 3.5, gst);
      const feeS = legFeeUsd(qty, sell, spot, 0.012, 12.5, gst);
      const totalFeesUsd = feeD + feeS;
      const netUsd = (sellGrossUsd - buyGrossUsd) - totalFeesUsd;

      const buyTotalInr = (buyGrossUsd + feeD) * dRate;
      const sellNetInr = (sellGrossUsd - feeS) * sRate;
      const fxBonusInr = (sellGrossUsd - feeS) * (sRate - dRate);
      const netInr = sellNetInr - buyTotalInr;
      const marginInr = Math.max(sellGrossUsd * sRate * 1.5, spot * qty * sRate * 0.10, 500);
      const tradedInr = buyTotalInr + marginInr;
      const roiPct = tradedInr > 0 ? (netInr / tradedInr) * 100 : 0;

      document.getElementById("calcBody").innerHTML = `
        <tr><td>1. Buy on Delta (₹${{dRate}})</td><td>$${{buyGrossUsd.toFixed(2)}}</td><td>₹${{(buyGrossUsd * dRate).toFixed(2)}}</td></tr>
        <tr><td>2. Sell on Shark/CS (₹${{sRate}})</td><td>$${{sellGrossUsd.toFixed(2)}}</td><td>₹${{(sellGrossUsd * sRate).toFixed(2)}}</td></tr>
        <tr><td>3. Real Entry Fees + ${{gst}}% GST<span class="formula-hint">Delta 0.01% (3.5% cap) + Shark 0.012% (12.5% cap) · ₹0 OTM exit fee</span></td><td class="ret-neg">-$${{totalFeesUsd.toFixed(3)}}</td><td class="ret-neg">-₹${{(feeD*dRate + feeS*sRate).toFixed(2)}}</td></tr>
        <tr><td>4. FX Spread Bonus (₹${{(sRate - dRate).toFixed(1)}})</td><td>—</td><td class="ret-high">+₹${{fxBonusInr.toFixed(2)}}</td></tr>
        <tr><td>5. Est. Capital (Buy + 10% Spot Margin)</td><td>—</td><td>₹${{tradedInr.toFixed(2)}}</td></tr>
        <tr><td><strong>Net Auto-Decay Profit (ROI: ${{roiPct.toFixed(1)}}%)</strong></td><td class="${{netUsd >= 0 ? 'ret-high' : 'ret-neg'}}"><strong>$${{netUsd.toFixed(2)}}</strong></td><td class="${{netInr >= 0 ? 'ret-high' : 'ret-neg'}}"><strong>₹${{netInr.toFixed(2)}}</strong></td></tr>
      `;
    }}

    async function fetchScan() {{
      const asset = document.getElementById("assetFilter").value;
      const roiBasis = document.getElementById("roiBasis").value;
      const minReturn = document.getElementById("minReturn").value || 0;
      const optionType = document.getElementById("optionType").value;
      const direction = document.getElementById("direction").value;
      const onlyLiquid = document.getElementById("onlyLiquid").value;

      try {{
        const url = `/api/scan?asset=${{asset}}&roi_basis=${{roiBasis}}&min_return=${{minReturn}}&option_type=${{optionType}}&direction=${{direction}}&only_liquid=${{onlyLiquid}}`;
        const res = await fetch(url);
        const data = await res.json();

        const errBox = document.getElementById("errorBanner");
        if (data.errors && data.errors.length > 0) {{
          errBox.style.display = "block";
          errBox.textContent = data.errors.join(" | ");
        }} else {{
          errBox.style.display = "none";
        }}

        document.getElementById("metaStats").textContent =
          `Delta: ${{data.delta_contracts}} | Bybit: ${{data.bybit_contracts}} | Matches: ${{data.matched_opportunities}} (${{data.latency_ms}}ms)`;
        document.getElementById("lastUpdate").textContent = data.timestamp_ist;

        latestRows = data.rows || [];
        const tbody = document.getElementById("tableBody");
        if (latestRows.length === 0) {{
          tbody.innerHTML = `<tr><td colspan="13" style="text-align:center; color: var(--muted);">No opportunities matching Min Return ≥ ${{minReturn}}%. Lower Min Return to 0% to inspect live spreads.</td></tr>`;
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
            <td class="${{r.decay_roi_pct >= 50 ? 'ret-high' : (r.decay_roi_pct < 0 ? 'ret-neg' : '')}}">${{r.decay_roi_pct.toFixed(1)}}%</td>
            <td class="${{r.worst_roi_pct >= 0 ? 'ret-high' : 'ret-neg'}}">${{r.worst_roi_pct.toFixed(1)}}%</td>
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
      document.getElementById("calcContract").textContent = `${{r.asset}} ${{r.expiry}} $${{r.strike}} ${{r.type}} (Video: ${{r.return_pct.toFixed(1)}}% | Decay: ${{r.decay_roi_pct.toFixed(1)}}% | Worst: ${{r.worst_roi_pct.toFixed(1)}}%)`;
      document.getElementById("calcBuy").value = r.buy_price;
      document.getElementById("calcSell").value = r.sell_price;
      document.getElementById("calcSpot").value = r.spot || 90000;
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
        toast.innerHTML = `Opened paper trade for <strong>${{r.asset}} ${{r.expiry}} $${{r.strike}} ${{r.type}}</strong> (Qty: ${{data.position.qty}} | Traded: ₹${{data.position.traded_amount_inr}}). <a href="/paper" style="color:#fff; text-decoration:underline; margin-left:8px;">Open Paper Trading Page →</a>`;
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
    ["calcQty", "calcBuy", "calcSell", "calcSpot", "deltaRate", "sharkRate", "calcGst"].forEach(id => {{
      document.getElementById(id).addEventListener("input", updateCalc);
    }});

    loadProxy();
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
    .summary-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 12px; margin-bottom: 16px; }}
    .stat-box {{ background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 13px; }}
    .stat-label {{ font-size: 11.5px; color: var(--muted); text-transform: uppercase; }}
    .stat-val {{ font-size: 20px; font-weight: 700; margin-top: 4px; }}
    .stat-sub {{ font-size: 12px; color: var(--muted); margin-top: 2px; }}
    .modal-bg {{ position: fixed; inset: 0; background: rgba(0,0,0,0.75); display: none; align-items: center; justify-content: center; z-index: 999; padding: 16px; }}
    .modal-card {{ background: var(--card); border: 1px solid var(--border); border-radius: 12px; max-width: 920px; width: 100%; padding: 18px; max-height: 92vh; overflow-y: auto; }}
    .modal-stats {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 10px; margin: 10px 0 14px 0; }}
    .mini-stat {{ background: #0e1420; border: 1px solid var(--border); border-radius: 8px; padding: 9px; }}
    canvas {{ width: 100%; background: #0b0f17; border: 1px solid var(--border); border-radius: 8px; display: block; margin-top: 6px; }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:18px; flex-wrap:wrap;">
        <h1>Gold Detector v6 — Paper Trading</h1>
        <div class="nav">
          <a href="/">1. Live Scanner</a>
          <a href="/paper" class="active">2. Paper Trading Algo</a>
          <a href="/live">3. Live API Vault</a>
        </div>
      </div>
      <div class="status">
        <span><span class="dot"></span> <span>24/7 Background Algo Sync (3s)</span></span>
        <span id="paperTime">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>
    <div id="toastBanner" class="toast"></div>

    <div class="summary-grid">
      <div class="stat-box"><div class="stat-label">Total Equity</div><div class="stat-val" id="eqInr">₹0</div><div class="stat-sub" id="eqUsd">$0.00</div></div>
      <div class="stat-box"><div class="stat-label">Delta Free Cash</div><div class="stat-val" id="dCashInr">₹0</div><div class="stat-sub" id="dCashUsd">$0.00</div></div>
      <div class="stat-box"><div class="stat-label">Shark / CS Free Cash</div><div class="stat-val" id="sCashInr">₹0</div><div class="stat-sub" id="sCashUsd">$0.00</div></div>
      <div class="stat-box"><div class="stat-label">Unrealized P&amp;L</div><div class="stat-val" id="unrInr">₹0</div><div class="stat-sub" id="unrUsd">$0.00</div></div>
      <div class="stat-box"><div class="stat-label">Realized P&amp;L</div><div class="stat-val" id="realInr">₹0</div><div class="stat-sub" id="realUsd">$0.00</div></div>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:10px;">
        <h3 style="margin:0; font-size:15px;">Algo Rules, MTM Mode, Real Fees &amp; Risk Controls</h3>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button id="algoToggleBtn" onclick="toggleAlgo()">Auto-Algo: OFF</button>
          <button class="primary" onclick="applyConfig()">Apply Settings</button>
          <button onclick="window.location='/api/paper/export'">Export CSV</button>
          <button class="danger" onclick="resetAccount()">Reset Account</button>
        </div>
      </div>

      <div class="controls">
        <div class="field">
          <label>Live Unrealized P&amp;L (MTM Mode)</label>
          <select id="mtmMode" onchange="onMtmModeChange()">
            <option value="MARK">Exchange Mark Price (No Fake Spread Loss)</option>
            <option value="WORST_CASE">Worst-Case Liquidation (Bid / Ask)</option>
          </select>
        </div>
        <div class="field"><label>Assets</label><select id="algoAssets"><option value="ALL">ALL</option><option value="BTC">BTC</option><option value="ETH">ETH</option><option value="XAUT">XAUT</option></select></div>
        <div class="field"><label>Min Video Ret %</label><input type="number" id="algoMinRet" value="50" style="width:82px;" /></div>
        <div class="field"><label>Max Open Trades</label><input type="number" id="algoMaxTrades" value="3" style="width:78px;" /></div>
        <div class="field"><label>Max Alloc %</label><input type="number" id="algoMaxAlloc" value="20" style="width:76px;" /></div>
        <div class="field"><label>Book Usage %</label><input type="number" id="algoLiqPct" value="50" style="width:76px;" /></div>
        <div class="field"><label>Min Qty</label><input type="number" id="algoMinQty" value="0.01" step="0.01" style="width:72px;" /></div>
        <div class="field"><label>Short Margin (% Spot)</label><input type="number" id="shortMarginPct" value="10" step="1" style="width:86px;" /></div>
        <div class="field"><label>Slippage Buffer (%)</label><input type="number" id="slippagePct" value="0" step="0.5" style="width:86px;" /></div>
      </div>

      <div class="controls" style="margin-bottom:4px;">
        <div class="field"><label>Delta ₹/USD</label><input type="number" id="algoDRate" value="85" step="0.5" style="width:76px;" /></div>
        <div class="field"><label>Shark ₹/USDT</label><input type="number" id="algoSRate" value="102" step="0.5" style="width:78px;" /></div>
        <div class="field"><label>Delta Fee %</label><input type="number" id="dNotPct" value="0.010" step="0.001" style="width:78px;" /></div>
        <div class="field"><label>Delta Cap %</label><input type="number" id="dCapPct" value="3.5" step="0.5" style="width:74px;" /></div>
        <div class="field"><label>Shark Fee %</label><input type="number" id="sNotPct" value="0.012" step="0.001" style="width:78px;" /></div>
        <div class="field"><label>Shark Cap %</label><input type="number" id="sCapPct" value="12.5" step="0.5" style="width:74px;" /></div>
        <div class="field"><label>GST %</label><input type="number" id="gstPct" value="18" step="1" style="width:66px;" /></div>
        <div class="field">
          <label>Disaster Hedge (Buy Far-OTM Wing)</label>
          <select id="hedgeEnabled">
            <option value="false">OFF (Standard Video Strategy)</option>
            <option value="true">ON (Cap Short Loss)</option>
          </select>
        </div>
        <div class="field"><label>Target OTM %</label><input type="number" id="hedgeOtmPct" value="10" step="1" style="width:74px;" /></div>
        <div class="field"><label>Max Hedge % Spread</label><input type="number" id="hedgeMaxCostPct" value="20" step="5" style="width:88px;" /></div>
      </div>
    </div>

    <div class="card" style="overflow-x:auto;">
      <h3 style="margin-top:0; font-size:15px;">Open Paper Positions (USD &amp; INR Breakdown)</h3>
      <table>
        <thead>
          <tr>
            <th>Contract / Status</th>
            <th>Qty (D / CS)</th>
            <th>Entry (D / CS)</th>
            <th>Traded Amt (₹ / $)</th>
            <th>Live (D / CS)</th>
            <th>Unrealized (₹ / $)</th>
            <th>ROI %</th>
            <th>Graph</th>
            <th>Action</th>
          </tr>
        </thead>
        <tbody id="openBody"><tr><td colspan="9" style="text-align:center; color:var(--muted);">No open positions.</td></tr></tbody>
      </table>
    </div>

    <div class="card" style="overflow-x:auto;">
      <h3 style="margin-top:0; font-size:15px;">Ended Paper Trades History (IST)</h3>
      <table>
        <thead>
          <tr>
            <th>Closed (IST)</th>
            <th>Contract</th>
            <th>Qty</th>
            <th>Entry (D / CS)</th>
            <th>Exit (D / CS)</th>
            <th>Fees ($)</th>
            <th>Traded Amt (₹ / $)</th>
            <th>Realized P&amp;L</th>
            <th>ROI %</th>
            <th>Reason</th>
            <th>Graph</th>
          </tr>
        </thead>
        <tbody id="closedBody"><tr><td colspan="11" style="text-align:center; color:var(--muted);">No closed trades yet.</td></tr></tbody>
      </table>
    </div>
  </div>

  <div id="graphModal" class="modal-bg" onclick="if(event.target===this) closeGraph()">
    <div class="modal-card">
      <div style="display:flex; justify-content:space-between; align-items:center; gap:10px;">
        <h3 id="gTitle" style="margin:0; font-size:16px;">Trade Analytics</h3>
        <button onclick="closeGraph()">Close</button>
      </div>
      <div class="modal-stats" id="gStats"></div>
      <div style="font-size:12px; color:var(--muted); margin-top:4px;">Live P&amp;L Curve (₹) — Mark Price (Gold) vs Worst-Case Bid/Ask (Red)</div>
      <canvas id="pnlCanvas" width="860" height="210"></canvas>
      <div style="font-size:12px; color:var(--muted); margin-top:12px;">Option Mark Prices ($) — Delta Buy Leg (Blue) vs Bybit/Shark Sell Leg (Green)</div>
      <canvas id="priceCanvas" width="860" height="190"></canvas>
    </div>
  </div>

  <script>
    let lastSnap = null;
    let configDirty = false;

    function fmtInr(v) {{ const n = Number(v || 0); return (n < 0 ? "-₹" : "₹") + Math.abs(n).toLocaleString("en-IN", {{minimumFractionDigits:2, maximumFractionDigits:2}}); }}
    function fmtUsd(v) {{ const n = Number(v || 0); return (n < 0 ? "-$" : "$") + Math.abs(n).toFixed(2); }}

    function fillConfigInputs(cfg) {{
      if (configDirty) return;
      document.getElementById("mtmMode").value = cfg.mtm_mode || "MARK";
      document.getElementById("algoAssets").value = cfg.assets || "ALL";
      document.getElementById("algoMinRet").value = cfg.min_return_pct ?? 50;
      document.getElementById("algoMaxTrades").value = cfg.max_open_trades ?? 3;
      document.getElementById("algoMaxAlloc").value = cfg.max_alloc_pct ?? 20;
      document.getElementById("algoLiqPct").value = cfg.liquidity_usage_pct ?? 50;
      document.getElementById("algoMinQty").value = cfg.min_qty ?? 0.01;
      document.getElementById("shortMarginPct").value = cfg.short_margin_pct ?? 10;
      document.getElementById("slippagePct").value = cfg.slippage_pct ?? 0;
      document.getElementById("algoDRate").value = cfg.delta_rate ?? 85;
      document.getElementById("algoSRate").value = cfg.shark_rate ?? 102;
      document.getElementById("dNotPct").value = cfg.delta_notional_pct ?? 0.010;
      document.getElementById("dCapPct").value = cfg.delta_cap_pct ?? 3.5;
      document.getElementById("sNotPct").value = cfg.shark_notional_pct ?? 0.012;
      document.getElementById("sCapPct").value = cfg.shark_cap_pct ?? 12.5;
      document.getElementById("gstPct").value = cfg.gst_pct ?? 18;
      document.getElementById("hedgeEnabled").value = cfg.hedge_enabled ? "true" : "false";
      document.getElementById("hedgeOtmPct").value = cfg.hedge_otm_pct ?? 10;
      document.getElementById("hedgeMaxCostPct").value = cfg.hedge_max_cost_pct ?? 20;
    }}

    function renderPaper(p) {{
      lastSnap = p;
      fillConfigInputs(p.config || {{}});

      const btn = document.getElementById("algoToggleBtn");
      btn.textContent = p.algo_enabled ? "Auto-Algo: ON" : "Auto-Algo: OFF";
      btn.className = p.algo_enabled ? "toggle-on" : "";

      document.getElementById("eqInr").textContent = fmtInr(p.equity_inr);
      document.getElementById("eqUsd").textContent = fmtUsd(p.equity_usd);
      document.getElementById("dCashInr").textContent = fmtInr(p.delta_cash_inr);
      document.getElementById("dCashUsd").textContent = fmtUsd(p.delta_cash_usd);
      document.getElementById("sCashInr").textContent = fmtInr(p.shark_cash_inr);
      document.getElementById("sCashUsd").textContent = fmtUsd(p.shark_cash_usd);

      const uEl = document.getElementById("unrInr");
      uEl.textContent = fmtInr(p.unrealized_pnl_inr);
      uEl.className = "stat-val " + (p.unrealized_pnl_inr >= 0 ? "ret-high" : "ret-neg");
      document.getElementById("unrUsd").textContent = fmtUsd(p.unrealized_pnl_usd);

      const rEl = document.getElementById("realInr");
      rEl.textContent = fmtInr(p.realized_pnl_inr);
      rEl.className = "stat-val " + (p.realized_pnl_inr >= 0 ? "ret-high" : "ret-neg");
      document.getElementById("realUsd").textContent = fmtUsd(p.realized_pnl_usd);

      const mode = (p.config && p.config.mtm_mode) || "MARK";
      const openBody = document.getElementById("openBody");
      const openPos = p.open_positions || [];
      if (openPos.length === 0) {{
        openBody.innerHTML = `<tr><td colspan="9" style="text-align:center; color:var(--muted);">No open positions.</td></tr>`;
      }} else {{
        openBody.innerHTML = openPos.map(pos => {{
          const altInr = mode === "MARK" ? pos.worst_unrealized_inr : pos.mark_unrealized_inr;
          const altRoi = mode === "MARK" ? pos.worst_roi_pct : pos.mark_roi_pct;
          const altLabel = mode === "MARK" ? "Worst Bid/Ask" : "Mark Price";
          const liveD = mode === "MARK" ? pos.current_delta_mark : pos.current_delta_bid;
          const liveB = pos.shark_settled ? pos.shark_exit_usd : (mode === "MARK" ? pos.current_bybit_mark : pos.current_bybit_ask);
          return `
            <tr>
              <td><strong>${{pos.asset}} ${{pos.expiry}} $${{Number(pos.strike).toLocaleString()}} ${{pos.type}}</strong>
                <span class="muted-sub">${{pos.status_label || 'OPEN'}} · ${{pos.opened_at}}${{pos.hedge_strike ? ' · Hedge $' + pos.hedge_strike : ''}}</span>
              </td>
              <td>${{pos.qty}}<span class="muted-sub">D:${{pos.delta_lots}} / CS:${{pos.cs_lots}}</span></td>
              <td>$${{Number(pos.entry_buy_usd).toFixed(2)}} / $${{Number(pos.entry_sell_usd).toFixed(2)}}</td>
              <td><strong>${{fmtInr(pos.traded_amount_inr)}}</strong><span class="muted-sub">${{fmtUsd(pos.traded_amount_usd)}}</span></td>
              <td>$${{Number(liveD || 0).toFixed(2)}} / $${{Number(liveB || 0).toFixed(2)}}${{pos.shark_settled ? ' (Settled)' : ''}}</td>
              <td class="${{pos.unrealized_inr >= 0 ? 'ret-high' : 'ret-neg'}}"><strong>${{fmtInr(pos.unrealized_inr)}}</strong> (${{fmtUsd(pos.unrealized_usd)}})
                <span class="muted-sub">${{altLabel}}: ${{fmtInr(altInr)}}</span>
              </td>
              <td class="${{pos.roi_pct >= 0 ? 'ret-high' : 'ret-neg'}}"><strong>${{Number(pos.roi_pct || 0).toFixed(2)}}%</strong>
                <span class="muted-sub">${{altLabel}}: ${{Number(altRoi || 0).toFixed(2)}}%</span>
              </td>
              <td><button class="mini" onclick="openGraph('${{pos.id}}', true)">📈 Graph</button></td>
              <td><button class="mini danger" onclick="closeTrade('${{pos.id}}')">Close</button></td>
            </tr>
          `;
        }}).join("");
      }}

      const closedBody = document.getElementById("closedBody");
      const closed = p.closed_trades || [];
      if (closed.length === 0) {{
        closedBody.innerHTML = `<tr><td colspan="11" style="text-align:center; color:var(--muted);">No closed trades yet.</td></tr>`;
      }} else {{
        closedBody.innerHTML = closed.map(t => `
          <tr>
            <td>${{t.closed_at}}</td>
            <td><strong>${{t.asset}} ${{t.expiry}} $${{Number(t.strike).toLocaleString()}} ${{t.type}}</strong></td>
            <td>${{t.qty}}</td>
            <td>$${{Number(t.entry_buy_usd).toFixed(2)}} / $${{Number(t.entry_sell_usd).toFixed(2)}}</td>
            <td>$${{Number(t.exit_delta_usd).toFixed(2)}} / $${{Number(t.exit_shark_usd).toFixed(2)}}</td>
            <td>$${{Number(t.total_fees_usd || 0).toFixed(3)}}</td>
            <td>${{fmtInr(t.traded_amount_inr)}}<span class="muted-sub">${{fmtUsd(t.traded_amount_usd)}}</span></td>
            <td class="${{t.realized_inr >= 0 ? 'ret-high' : 'ret-neg'}}"><strong>${{fmtInr(t.realized_inr)}}</strong> (${{fmtUsd(t.realized_usd)}})</td>
            <td class="${{(t.roi_pct || 0) >= 0 ? 'ret-high' : 'ret-neg'}}"><strong>${{Number(t.roi_pct || 0).toFixed(2)}}%</strong></td>
            <td>${{t.reason}}</td>
            <td><button class="mini" onclick="openGraph('${{t.id}}', false)">📈 Graph</button></td>
          </tr>
        `).join("");
      }}
    }}

    async function tickPaper() {{
      try {{
        const res = await fetch("/api/paper/tick");
        const data = await res.json();
        document.getElementById("paperTime").textContent = data.timestamp_ist || "";
        const errBox = document.getElementById("errorBanner");
        if (data.errors && data.errors.length > 0) {{
          errBox.style.display = "block";
          errBox.textContent = data.errors.join(" | ");
        }} else {{
          errBox.style.display = "none";
        }}
        if (data.paper) renderPaper(data.paper);
      }} catch (e) {{}}
    }}

    function collectConfigPayload() {{
      return {{
        mtm_mode: document.getElementById("mtmMode").value,
        assets: document.getElementById("algoAssets").value,
        min_return_pct: parseFloat(document.getElementById("algoMinRet").value) || 50,
        max_open_trades: parseInt(document.getElementById("algoMaxTrades").value) || 3,
        max_alloc_pct: parseFloat(document.getElementById("algoMaxAlloc").value) || 20,
        liquidity_usage_pct: parseFloat(document.getElementById("algoLiqPct").value) || 50,
        min_qty: parseFloat(document.getElementById("algoMinQty").value) || 0.01,
        short_margin_pct: parseFloat(document.getElementById("shortMarginPct").value) ?? 10,
        slippage_pct: parseFloat(document.getElementById("slippagePct").value) || 0,
        delta_rate: parseFloat(document.getElementById("algoDRate").value) || 85,
        shark_rate: parseFloat(document.getElementById("algoSRate").value) || 102,
        delta_notional_pct: parseFloat(document.getElementById("dNotPct").value) || 0.010,
        delta_cap_pct: parseFloat(document.getElementById("dCapPct").value) || 3.5,
        shark_notional_pct: parseFloat(document.getElementById("sNotPct").value) || 0.012,
        shark_cap_pct: parseFloat(document.getElementById("sCapPct").value) || 12.5,
        gst_pct: parseFloat(document.getElementById("gstPct").value) || 18,
        hedge_enabled: document.getElementById("hedgeEnabled").value === "true",
        hedge_otm_pct: parseFloat(document.getElementById("hedgeOtmPct").value) || 10,
        hedge_max_cost_pct: parseFloat(document.getElementById("hedgeMaxCostPct").value) || 20,
      }};
    }}

    async function onMtmModeChange() {{
      const mode = document.getElementById("mtmMode").value;
      const res = await fetch("/api/paper/config", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{mtm_mode: mode}})
      }});
      const data = await res.json();
      configDirty = false;
      if (data.paper) renderPaper(data.paper);
    }}

    async function applyConfig() {{
      const res = await fetch("/api/paper/config", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify(collectConfigPayload())
      }});
      const data = await res.json();
      configDirty = false;
      if (data.paper) renderPaper(data.paper);
      const toast = document.getElementById("toastBanner");
      toast.style.display = "block";
      toast.textContent = "Settings applied & open positions recalculated.";
    }}

    async function toggleAlgo() {{
      const next = !(lastSnap && lastSnap.algo_enabled);
      const res = await fetch("/api/paper/config", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{algo_enabled: next}})
      }});
      const data = await res.json();
      if (data.paper) renderPaper(data.paper);
    }}

    async function closeTrade(id) {{
      if (!confirm("Close this trade early at current Bid/Ask (includes exit fees)?")) return;
      const res = await fetch("/api/paper/close/" + id, {{method: "POST"}});
      const data = await res.json();
      if (data.paper) renderPaper(data.paper);
    }}

    async function resetAccount() {{
      const cap = prompt("Starting virtual capital in INR:", "100000");
      if (!cap) return;
      const res = await fetch("/api/paper/reset", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{starting_capital_inr: parseFloat(cap) || 100000}})
      }});
      const data = await res.json();
      if (data.paper) renderPaper(data.paper);
    }}

    function drawSeries(canvasId, seriesList, prefix) {{
      const canvas = document.getElementById(canvasId);
      const ctx = canvas.getContext("2d");
      const W = canvas.width, H = canvas.height;
      ctx.clearRect(0, 0, W, H);

      const allVals = [];
      seriesList.forEach(s => s.data.forEach(v => {{ if (Number.isFinite(v)) allVals.push(v); }}));
      if (allVals.length === 0) {{
        ctx.fillStyle = "#8b9bb4"; ctx.font = "13px sans-serif";
        ctx.fillText("No valid data points yet.", 20, 40);
        return;
      }}
      let minV = Math.min(...allVals), maxV = Math.max(...allVals);
      if (minV === maxV) {{ minV -= 1; maxV += 1; }}
      const padL = 68, padR = 16, padT = 16, padB = 24;
      const plotW = W - padL - padR, plotH = H - padT - padB;

      ctx.strokeStyle = "#232d40"; ctx.lineWidth = 1;
      for (let i = 0; i <= 4; i++) {{
        const y = padT + (plotH * i / 4);
        ctx.beginPath(); ctx.moveTo(padL, y); ctx.lineTo(W - padR, y); ctx.stroke();
        const val = maxV - ((maxV - minV) * i / 4);
        ctx.fillStyle = "#8b9bb4"; ctx.font = "11px sans-serif";
        ctx.fillText(prefix + val.toFixed(0), 6, y + 4);
      }}

      seriesList.forEach(s => {{
        if (s.data.length === 0) return;
        ctx.strokeStyle = s.color; ctx.lineWidth = 2;
        ctx.beginPath();
        s.data.forEach((v, idx) => {{
          const x = s.data.length === 1 ? padL + plotW / 2 : padL + (plotW * idx / (s.data.length - 1));
          const y = padT + plotH - ((v - minV) / (maxV - minV)) * plotH;
          if (idx === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
        }});
        ctx.stroke();
        if (s.data.length === 1) {{
          const x = padL + plotW / 2;
          const y = padT + plotH - ((s.data[0] - minV) / (maxV - minV)) * plotH;
          ctx.fillStyle = s.color; ctx.beginPath(); ctx.arc(x, y, 4, 0, Math.PI * 2); ctx.fill();
        }}
      }});
    }}

    function openGraph(id, isOpen) {{
      if (!lastSnap) return;
      const list = isOpen ? (lastSnap.open_positions || []) : (lastSnap.closed_trades || []);
      const item = list.find(x => x.id === id);
      if (!item) return;

      document.getElementById("gTitle").textContent = `${{item.asset}} ${{item.expiry}} $${{item.strike}} ${{item.type}} (${{(item.pnl_history || []).length}} pts)`;
      const pnlVal = isOpen ? item.unrealized_inr : item.realized_inr;
      document.getElementById("gStats").innerHTML = `
        <div class="mini-stat"><div class="stat-label">Traded Amount</div><div style="font-weight:700;">${{fmtInr(item.traded_amount_inr)}}</div><div class="stat-sub">Buy ₹${{Number(item.buy_cost_inr||0).toFixed(0)}} + Margin ₹${{Number(item.margin_locked_inr||0).toFixed(0)}}</div></div>
        <div class="mini-stat"><div class="stat-label">Current / Final P&amp;L</div><div style="font-weight:700;" class="${{pnlVal >= 0 ? 'ret-high' : 'ret-neg'}}">${{fmtInr(pnlVal)}}</div><div class="stat-sub">ROI: ${{Number(item.roi_pct || 0).toFixed(2)}}%</div></div>
        <div class="mini-stat"><div class="stat-label">Peak Profit (MFE)</div><div class="ret-high" style="font-weight:700;">${{fmtInr(item.mfe_inr)}}</div></div>
        <div class="mini-stat"><div class="stat-label">Max Drawdown (MAE)</div><div class="ret-neg" style="font-weight:700;">${{fmtInr(item.mae_inr)}}</div></div>
      `;

      const hist = (item.pnl_history || []).filter(pt => pt && Number.isFinite(Number(pt.mtm_inr)));
      drawSeries("pnlCanvas", [
        {{color: "#f5b731", data: hist.map(h => Number(h.mtm_inr))}},
        {{color: "#ef4444", data: hist.map(h => Number(h.worst_inr ?? h.mtm_inr))}},
      ], "₹");
      drawSeries("priceCanvas", [
        {{color: "#3b82f6", data: hist.map(h => Number(h.d_mark ?? h.d_bid ?? 0))}},
        {{color: "#22c55e", data: hist.map(h => Number(h.b_mark ?? h.b_ask ?? 0))}},
      ], "$");

      document.getElementById("graphModal").style.display = "flex";
    }}

    function closeGraph() {{ document.getElementById("graphModal").style.display = "none"; }}

    document.querySelectorAll("input, select").forEach(el => {{
      if (el.id !== "mtmMode") el.addEventListener("input", () => {{ configDirty = true; }});
    }});

    tickPaper();
    setInterval(tickPaper, 3000);
  </script>
</body>
</html>
"""


LIVE_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Live API Vault</title>
  <style>{SHARED_CSS}</style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:18px; flex-wrap:wrap;">
        <h1>Gold Detector v6 — Live API Vault</h1>
        <div class="nav">
          <a href="/">1. Live Scanner</a>
          <a href="/paper">2. Paper Trading Algo</a>
          <a href="/live" class="active">3. Live API Vault</a>
        </div>
      </div>
      <div class="status" id="vaultBadge">Checking vault...</div>
    </header>

    <div id="toastBanner" class="toast"></div>
    <div id="errorBanner" class="error-banner"></div>

    <div class="card" id="pinCard">
      <h3 style="margin-top:0; font-size:15px;">PIN Protection</h3>
      <div class="controls">
        <div class="field"><label>Vault PIN (4–12 chars)</label><input type="password" id="pinInput" placeholder="Enter PIN" /></div>
        <button class="primary" id="pinActionBtn" onclick="submitPin()">Unlock / Set PIN</button>
        <button onclick="lockVault()">Lock Vault</button>
      </div>
    </div>

    <div class="card" id="keysCard" style="display:none;">
      <h3 style="margin-top:0; font-size:15px;">Exchange API Credentials (Stored Locally on Server)</h3>
      <div class="controls">
        <div class="field">
          <label>Exchange</label>
          <select id="exSelect">
            <option value="delta">Delta Exchange India</option>
            <option value="shark">Shark Exchange</option>
            <option value="coinswitch">CoinSwitch PRO</option>
          </select>
        </div>
        <div class="field"><label>API Key</label><input type="text" id="apiKeyInput" style="width:260px;" /></div>
        <div class="field"><label>API Secret</label><input type="password" id="apiSecretInput" style="width:260px;" /></div>
        <button class="primary" onclick="saveKeys()">Save Keys</button>
      </div>
      <div id="keysStatus" style="font-size:13px; color:var(--muted); margin-top:10px;"></div>
    </div>
  </div>

  <script>
    let hasPin = false;
    async function loadStatus() {{
      const res = await fetch("/api/live/status");
      const data = await res.json();
      const v = data.vault;
      hasPin = v.has_pin;
      document.getElementById("pinActionBtn").textContent = hasPin ? "Unlock Vault" : "Create PIN";
      document.getElementById("vaultBadge").textContent = v.unlocked ? "🔓 Vault Unlocked" : (hasPin ? "🔒 Vault Locked" : "🆕 Set PIN First");
      document.getElementById("keysCard").style.display = v.unlocked ? "block" : "none";
      const lines = Object.entries(v.exchanges || {{}}).map(([ex, info]) =>
        `${{ex.toUpperCase()}}: ${{info.configured ? '✅ Configured (' + info.api_key_masked + ')' : '⚪ Not set'}}`
      );
      document.getElementById("keysStatus").innerHTML = lines.join("<br/>");
    }}

    async function submitPin() {{
      const pin = document.getElementById("pinInput").value.trim();
      const endpoint = hasPin ? "/api/live/unlock" : "/api/live/pin";
      const res = await fetch(endpoint, {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{pin}})
      }});
      const data = await res.json();
      document.getElementById("errorBanner").style.display = data.ok ? "none" : "block";
      document.getElementById("errorBanner").textContent = data.ok ? "" : data.message;
      document.getElementById("toastBanner").style.display = data.ok ? "block" : "none";
      document.getElementById("toastBanner").textContent = data.ok ? data.message : "";
      loadStatus();
    }}

    async function lockVault() {{
      await fetch("/api/live/lock", {{method: "POST"}});
      loadStatus();
    }}

    async function saveKeys() {{
      const res = await fetch("/api/live/keys", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{
          exchange: document.getElementById("exSelect").value,
          api_key: document.getElementById("apiKeyInput").value,
          api_secret: document.getElementById("apiSecretInput").value,
        }})
      }});
      const data = await res.json();
      document.getElementById("toastBanner").style.display = data.ok ? "block" : "none";
      document.getElementById("toastBanner").textContent = data.message;
      loadStatus();
    }}

    loadStatus();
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
    print("Starting Gold Detector v6 on port 8000")
    uvicorn.run(app, host="0.0.0.0", port=8000)
