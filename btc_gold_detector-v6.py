"""
Gold Detector v6 — Scanner, 24/7 Paper Algo (₹1 Cr Default + Virtual Top-Up), & Live Vault
Compares Delta Exchange India (5:30 PM IST expiry, ₹85/USD) vs. CoinSwitch / Shark / Bybit (1:30 PM IST expiry, ₹102/USDT)
for BTC, ETH, and Gold (XAUT) Call & Put options.

Pages:
    http://localhost:8000/       -> Live Arbitrage Scanner & Step-by-Step USD/INR Calculator
    http://localhost:8000/paper  -> Paper Trading Algo Engine & Portfolio Ledger (₹1 Cr default + Virtual Top-Up)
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

app = FastAPI(title="Gold Detector v6 — Scanner & Paper Algo")

IST = timezone(timedelta(hours=5, minutes=30))
DELTA_TICKERS_URL = "https://api.india.delta.exchange/v2/tickers"
DIRECT_BYBIT_TICKERS_URL = "https://api.bybit.com/v5/market/tickers"
DEFAULT_BYBIT_PROXY_URL = "https://blue-frog-fe85.nikunjweb1.workers.dev"

PROXY_CONFIG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "proxy_config.json")
LEDGER_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_ledger.json")
VAULT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "live_vault.json")

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json"})

MONTH_MAP = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

SUPPORTED_ASSETS = ("BTC", "ETH", "XAUT")
MIN_ASSET_QTY = {"BTC": 0.01, "ETH": 0.10, "XAUT": 0.01}
DELTA_RE = re.compile(r"^([CP])-(BTC|ETH|XAUT)-(\d+(?:\.\d+)?)-(\d{6})$")
BYBIT_RE = re.compile(r"^(BTC|ETH|XAUT)-(\d{1,2})([A-Z]{3})(\d{2})-(\d+(?:\.\d+)?)-([CP])(?:-(?:USDT|USDC))?$")


def safe_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        return float(val)
    except (TypeError, ValueError):
        return default


def now_ist_str() -> str:
    return datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")


def ist_hhmm_str() -> str:
    return datetime.now(IST).strftime("%H:%M:%S")


def delta_multiplier(asset: str) -> float:
    """Delta Exchange contract multiplier: 1000 contracts = 1 BTC; 100 contracts = 1 ETH or 1 XAUT."""
    return 1000.0 if asset.upper() == "BTC" else 100.0


def asset_min_qty(asset: str, configured_min: float = 0.01) -> float:
    return max(float(configured_min), MIN_ASSET_QTY.get(asset.upper(), 0.01))


def load_bybit_proxy_url() -> str:
    if os.path.exists(PROXY_CONFIG_FILE):
        try:
            with open(PROXY_CONFIG_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            u = str(data.get("bybit_proxy_url") or "").strip()
            if u:
                return u.rstrip("/")
        except Exception:
            pass
    return DEFAULT_BYBIT_PROXY_URL


def save_bybit_proxy_url(url: str) -> str:
    clean = str(url or "").strip().rstrip("/")
    with open(PROXY_CONFIG_FILE, "w", encoding="utf-8") as f:
        json.dump({"bybit_proxy_url": clean}, f, indent=2)
    return clean


def get_bybit_tickers_url() -> str:
    proxy = load_bybit_proxy_url()
    if proxy:
        if proxy.endswith("/v5/market/tickers"):
            return proxy
        return proxy + "/v5/market/tickers"
    return DIRECT_BYBIT_TICKERS_URL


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


def fetch_bybit_options_for_coin(base_coin: str, timeout: float = 5.0) -> Dict[Tuple[str, str, str, float], Dict[str, Any]]:
    params = {"category": "option", "baseCoin": base_coin}
    resp = SESSION.get(get_bybit_tickers_url(), params=params, timeout=timeout)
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


def fetch_bybit_options(assets: Tuple[str, ...] = SUPPORTED_ASSETS, timeout: float = 5.0) -> Tuple[Dict[Tuple[str, str, str, float], Dict[str, Any]], List[str]]:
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


def compute_exchange_fee_usd(
    exchange: str,
    qty: float,
    option_price_usd: float,
    spot_usd: float,
    fee_override_per_leg: float = 0.0,
) -> float:
    """
    Real exchange option fee + 18% GST:
    - Delta: min(0.015% * Spot, 12.5% * OptionPrice) * Qty * 1.18
    - Shark/Bybit/CS: min(0.010% * Spot, 3.5% * OptionPrice) * Qty * 1.18
    If fee_override_per_leg > 0 is explicitly set, uses fee_override_per_leg * Qty * 1.18.
    """
    if qty <= 0 or option_price_usd <= 0:
        return 0.0
    if fee_override_per_leg > 0:
        return round(fee_override_per_leg * qty * 1.18, 4)
    ex = exchange.upper()
    if ex == "DELTA":
        notional_fee = spot_usd * 0.00015 if spot_usd > 0 else option_price_usd * 0.125
        cap_fee = option_price_usd * 0.125
    else:
        notional_fee = spot_usd * 0.00010 if spot_usd > 0 else option_price_usd * 0.035
        cap_fee = option_price_usd * 0.035
    base_fee = min(notional_fee, cap_fee) * qty
    return round(base_fee * 1.18, 4)


def compute_short_margin_inr(
    sell_price_usd: float,
    qty: float,
    spot_usd: float,
    shark_rate: float,
    short_margin_pct: float = 10.0,
) -> float:
    """
    Realistic Spot-Based Short Margin with ₹500 floor:
    max(1.5 * SellPremium * Qty * Rate, (short_margin_pct/100) * Spot * Qty * Rate, ₹500)
    """
    prem_margin = sell_price_usd * qty * shark_rate * 1.5
    spot_margin = (spot_usd * (max(0.0, short_margin_pct) / 100.0) * qty * shark_rate) if spot_usd > 0 else 0.0
    return round(max(prem_margin, spot_margin, 500.0), 2)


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
    short_margin_pct: float = 10.0,
    fee_override_usd: float = 0.0,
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

    eff_min_qty = asset_min_qty(asset, min_qty)
    raw_qty = bottleneck * (max(1.0, min(100.0, liquidity_usage_pct)) / 100.0)

    unit_fee_d = compute_exchange_fee_usd("DELTA", 1.0, buy_price_usd, spot_usd, fee_override_usd)
    unit_buy_inr = (buy_price_usd + unit_fee_d) * delta_rate
    unit_spot_margin = (spot_usd * (max(0.0, short_margin_pct) / 100.0) * shark_rate) if spot_usd > 0 else 0.0
    unit_prem_margin = sell_price_usd * shark_rate * 1.5
    unit_margin_inr = max(unit_prem_margin, unit_spot_margin)
    unit_capital_inr = unit_buy_inr + max(unit_margin_inr, 1.0)

    # Account for the ₹500 minimum margin floor
    avail_after_floor = max(0.0, max_trade_inr - 500.0) if unit_margin_inr < 500.0 else max_trade_inr
    max_qty_by_cap = (avail_after_floor / unit_buy_inr) if (unit_margin_inr < 500.0 and unit_buy_inr > 0 and max_trade_inr >= 500.0) else (max_trade_inr / unit_capital_inr if unit_capital_inr > 0 else 0.0)

    capped_qty = min(raw_qty, max_qty_by_cap)
    sized_qty = math.floor((capped_qty * 100.0) + 1e-9) / 100.0
    if sized_qty < eff_min_qty:
        sized_qty = 0.0

    return {
        "delta_units": round(delta_units, 4),
        "bybit_units": round(bybit_units, 4),
        "bottleneck_units": round(bottleneck, 4),
        "liquidity_tier": tier,
        "suggested_qty": round(sized_qty, 2),
        "eff_min_qty": eff_min_qty,
    }


def compute_trade_breakdown(
    qty: float,
    buy_price_usd: float,
    sell_price_usd: float,
    spot_usd: float = 0.0,
    delta_rate: float = 85.0,
    shark_rate: float = 102.0,
    fee_override_usd: float = 0.0,
    buy_exchange: str = "DELTA",
    sell_exchange: str = "SHARK",
) -> Dict[str, float]:
    buy_gross_usd = buy_price_usd * qty
    sell_gross_usd = sell_price_usd * qty
    fee_buy_usd = compute_exchange_fee_usd(buy_exchange, qty, buy_price_usd, spot_usd, fee_override_usd)
    fee_sell_usd = compute_exchange_fee_usd(sell_exchange, qty, sell_price_usd, spot_usd, fee_override_usd)
    total_fees_usd = fee_buy_usd + fee_sell_usd

    gross_spread_usd = sell_gross_usd - buy_gross_usd
    net_profit_usd = gross_spread_usd - total_fees_usd

    buy_rate = delta_rate if buy_exchange.upper() == "DELTA" else shark_rate
    sell_rate = shark_rate if sell_exchange.upper() != "DELTA" else delta_rate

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
        "buy_gross_usd": round(buy_gross_usd, 2),
        "sell_gross_usd": round(sell_gross_usd, 2),
        "fee_delta_usd": round(fee_buy_usd if buy_exchange.upper() == "DELTA" else fee_sell_usd, 4),
        "fee_shark_usd": round(fee_sell_usd if sell_exchange.upper() != "DELTA" else fee_buy_usd, 4),
        "total_fees_usd": round(total_fees_usd, 4),
        "gross_spread_usd": round(gross_spread_usd, 2),
        "net_profit_usd": round(net_profit_usd, 2),
        "buy_gross_inr": round(buy_gross_inr, 2),
        "sell_gross_inr": round(sell_gross_inr, 2),
        "fee_delta_inr": round(fee_buy_inr if buy_exchange.upper() == "DELTA" else fee_sell_inr, 2),
        "fee_shark_inr": round(fee_sell_inr if sell_exchange.upper() != "DELTA" else fee_buy_inr, 2),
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
    max_trade_inr: float = 200000.0,
    delta_rate: float = 85.0,
    shark_rate: float = 102.0,
    short_margin_pct: float = 10.0,
    fee_override_usd: float = 0.0,
    roi_basis: str = "VIDEO",
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    common_keys = set(delta_map.keys()) & set(bybit_map.keys())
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
            exp_dt = datetime.strptime(expiry_iso, "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
            if now_utc >= exp_dt:
                continue
        except ValueError:
            continue

        d = delta_map[key]
        b = bybit_map[key]

        if direction in ("SELL_COINSWITCH_BUY_DELTA", "SELL_SHARK_BUY_DELTA"):
            buy_ex, sell_ex = "Delta", "CoinSwitch / Bybit"
            buy_price, delta_avail = d["ask"], d["ask_size"]
            sell_price, bybit_avail = b["bid"], b["bid_size"]
            early_delta_bid = d["bid"]
            early_bybit_ask = b["ask"]
        else:
            buy_ex, sell_ex = "CoinSwitch / Bybit", "Delta"
            buy_price, bybit_avail = b["ask"], b["ask_size"]
            sell_price, delta_avail = d["bid"], d["bid_size"]
            early_delta_bid = d["ask"]
            early_bybit_ask = b["bid"]

        if only_liquid and (buy_price <= 0 or sell_price <= 0 or delta_avail <= 0 or bybit_avail <= 0):
            continue
        if buy_price <= 0:
            continue

        spot_val = round(d["spot"] or b["spot"], 2)
        spread_usd = sell_price - buy_price
        video_return_pct = (spread_usd / buy_price) * 100.0

        # Unit economics for Decay ROI % (entry fees + entry Bid/Ask only) vs Worst-Case Early Exit ROI %
        brk = compute_trade_breakdown(
            qty=1.0,
            buy_price_usd=buy_price,
            sell_price_usd=sell_price,
            spot_usd=spot_val,
            delta_rate=delta_rate,
            shark_rate=shark_rate,
            fee_override_usd=fee_override_usd,
            buy_exchange="DELTA" if buy_ex == "Delta" else "SHARK",
            sell_exchange="SHARK" if sell_ex != "Delta" else "DELTA",
        )
        unit_margin = compute_short_margin_inr(sell_price, 1.0, spot_val, shark_rate, short_margin_pct)
        unit_traded = brk["buy_total_inr"] + unit_margin
        decay_roi_pct = (brk["net_profit_inr"] / unit_traded * 100.0) if unit_traded > 0 else 0.0

        # Worst-Case Early Exit ROI %
        if direction in ("SELL_COINSWITCH_BUY_DELTA", "SELL_SHARK_BUY_DELTA"):
            exit_fee_d = compute_exchange_fee_usd("DELTA", 1.0, early_delta_bid, spot_val, fee_override_usd)
            exit_fee_s = compute_exchange_fee_usd("SHARK", 1.0, early_bybit_ask, spot_val, fee_override_usd)
            worst_exit_inr = ((early_delta_bid - exit_fee_d) * delta_rate) - ((early_bybit_ask + exit_fee_s) * shark_rate)
            worst_net_inr = (brk["sell_net_inr"] - brk["buy_total_inr"]) + worst_exit_inr - (sell_price * shark_rate - buy_price * delta_rate)
            # Direct exact worst-case early exit INR:
            worst_net_inr = ((early_delta_bid - exit_fee_d) * delta_rate - brk["buy_total_inr"]) + (brk["sell_net_inr"] - (early_bybit_ask + exit_fee_s) * shark_rate)
        else:
            exit_fee_d = compute_exchange_fee_usd("DELTA", 1.0, early_delta_bid, spot_val, fee_override_usd)
            exit_fee_s = compute_exchange_fee_usd("SHARK", 1.0, early_bybit_ask, spot_val, fee_override_usd)
            worst_net_inr = ((early_bybit_ask - exit_fee_s) * shark_rate - brk["buy_total_inr"]) + (brk["sell_net_inr"] - (early_delta_bid + exit_fee_d) * delta_rate)
        worst_roi_pct = (worst_net_inr / unit_traded * 100.0) if unit_traded > 0 else 0.0

        sort_metric = worst_roi_pct if roi_basis == "WORST_CASE" else video_return_pct
        if sort_metric < min_return_pct:
            continue

        sizing = calculate_dynamic_trade_size(
            asset=asset,
            delta_contracts_avail=delta_avail,
            bybit_units_avail=bybit_avail,
            buy_price_usd=buy_price,
            sell_price_usd=sell_price,
            spot_usd=spot_val,
            liquidity_usage_pct=liquidity_usage_pct,
            min_qty=min_qty,
            max_trade_inr=max_trade_inr,
            delta_rate=delta_rate,
            shark_rate=shark_rate,
            short_margin_pct=short_margin_pct,
            fee_override_usd=fee_override_usd,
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
            "return_pct": round(video_return_pct, 2),
            "decay_roi_pct": round(decay_roi_pct, 2),
            "worst_roi_pct": round(worst_roi_pct, 2),
            "spot": spot_val,
            **sizing,
        })

    key_name = "worst_roi_pct" if roi_basis == "WORST_CASE" else "return_pct"
    rows.sort(key=lambda r: r[key_name], reverse=True)
    return rows

class PaperTradingEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self._last_save_ts = 0.0
        self._dirty = False
        if not self._load_ledger():
            self.reset(starting_capital_inr=10000000.0, shark_split_pct=75.0)

    def _default_config(self) -> Dict[str, Any]:
        return {
            "assets": "ALL",
            "min_return_pct": 50.0,
            "max_open_trades": 5,
            "liquidity_usage_pct": 50.0,
            "min_qty": 0.01,
            "max_alloc_pct": 20.0,
            "delta_rate": 85.0,
            "shark_rate": 102.0,
            "short_margin_pct": 10.0,
            "slippage_pct": 0.0,
            "fee_per_leg_usd": 0.0,
            "mtm_mode": "MARK",
            "hedge_enabled": False,
            "hedge_otm_pct": 10.0,
            "hedge_max_cost_pct": 20.0,
        }

    def _save_ledger_locked(self, force: bool = False) -> None:
        now = time.time()
        if not force and (now - self._last_save_ts) < 15.0:
            self._dirty = True
            return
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
            tmp_path = LEDGER_FILE + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(payload, f)
            os.replace(tmp_path, LEDGER_FILE)
            self._last_save_ts = now
            self._dirty = False
        except Exception:
            pass

    def _load_ledger(self) -> bool:
        if not os.path.exists(LEDGER_FILE):
            return False
        try:
            with open(LEDGER_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            with self.lock:
                self.algo_enabled = bool(data.get("algo_enabled", False))
                self.starting_capital_inr = safe_float(data.get("starting_capital_inr"), 10000000.0)
                self.delta_cash_inr = safe_float(data.get("delta_cash_inr"), 2500000.0)
                self.shark_cash_inr = safe_float(data.get("shark_cash_inr"), 7500000.0)
                cfg = self._default_config()
                cfg.update(data.get("config") or {})
                self.config = cfg
                self.open_positions = list(data.get("open_positions") or [])
                self.closed_trades = list(data.get("closed_trades") or [])
                return True
        except Exception:
            return False

    def reset(self, starting_capital_inr: float = 10000000.0, shark_split_pct: float = 75.0) -> None:
        with self.lock:
            cap = max(1000.0, float(starting_capital_inr))
            s_pct = max(10.0, min(90.0, float(shark_split_pct)))
            shark_part = round(cap * (s_pct / 100.0), 2)
            delta_part = round(cap - shark_part, 2)
            self.algo_enabled = False
            self.starting_capital_inr = cap
            self.delta_cash_inr = delta_part
            self.shark_cash_inr = shark_part
            self.config = self._default_config()
            self.open_positions = []
            self.closed_trades = []
            self._save_ledger_locked(force=True)

    def deposit_funds(self, amount_inr: float, target: str = "SHARK") -> Tuple[bool, str]:
        amt = round(float(amount_inr), 2)
        if amt <= 0:
            return False, "Deposit amount must be greater than ₹0."
        t = str(target or "SHARK").upper()
        with self.lock:
            if t == "DELTA":
                self.delta_cash_inr = round(self.delta_cash_inr + amt, 2)
                msg = f"Added ₹{amt:,.0f} virtual cash to Delta Exchange."
            elif t == "SPLIT":
                s_part = round(amt * 0.75, 2)
                d_part = round(amt - s_part, 2)
                self.delta_cash_inr = round(self.delta_cash_inr + d_part, 2)
                self.shark_cash_inr = round(self.shark_cash_inr + s_part, 2)
                msg = f"Added ₹{amt:,.0f} (₹{d_part:,.0f} Delta / ₹{s_part:,.0f} Shark)."
            else:
                self.shark_cash_inr = round(self.shark_cash_inr + amt, 2)
                msg = f"Added ₹{amt:,.0f} virtual cash to CoinSwitch / Shark."
            self.starting_capital_inr = round(self.starting_capital_inr + amt, 2)
            self._save_ledger_locked(force=True)
            return True, msg

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "assets", "min_return_pct", "max_open_trades", "liquidity_usage_pct",
                "min_qty", "max_alloc_pct", "delta_rate", "shark_rate",
                "short_margin_pct", "slippage_pct", "fee_per_leg_usd", "mtm_mode",
                "hedge_enabled", "hedge_otm_pct", "hedge_max_cost_pct",
            ):
                if k in updates and updates[k] is not None:
                    if k == "assets":
                        self.config[k] = str(updates[k]).upper()
                    elif k == "mtm_mode":
                        m = str(updates[k]).upper()
                        self.config[k] = "WORST_CASE" if m == "WORST_CASE" else "MARK"
                    elif k == "max_open_trades":
                        self.config[k] = max(1, int(updates[k]))
                    elif k == "hedge_enabled":
                        self.config[k] = bool(updates[k])
                    else:
                        self.config[k] = float(updates[k])
            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])

            # Immediately recompute MTM & ROI for all open positions so UI updates instantaneously
            for pos in self.open_positions:
                self._refresh_position_mtm_locked(pos)

            self._save_ledger_locked(force=True)
            return dict(self.config)

    def _compute_mtm_for_mode(
        self,
        pos: Dict[str, Any],
        mode: str,
        cur_d_bid: float,
        cur_b_ask: float,
        cur_d_mark: float,
        cur_b_mark: float,
    ) -> Tuple[float, float, float]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        use_mark = (mode == "MARK")

        d_val = (cur_d_mark if cur_d_mark > 0 else cur_d_bid) if use_mark else cur_d_bid
        delta_mtm_inr = (d_val * qty * d_rate) - pos["buy_cost_inr"]
        delta_mtm_usd = (d_val - pos["entry_buy_usd"]) * qty - pos.get("fee_delta_entry_usd", 0.0)

        if pos.get("shark_settled"):
            shark_mtm_inr = pos.get("shark_realized_inr", 0.0)
            shark_mtm_usd = pos.get("shark_realized_usd", 0.0)
        else:
            b_val = (cur_b_mark if cur_b_mark >= 0 else cur_b_ask) if use_mark else cur_b_ask
            if use_mark:
                shark_mtm_inr = pos["sell_credit_inr"] - (b_val * qty * s_rate)
                shark_mtm_usd = (pos["entry_sell_usd"] - b_val) * qty - pos.get("fee_shark_entry_usd", 0.0)
            else:
                exit_fee_d = compute_exchange_fee_usd("DELTA", qty, d_val, pos.get("spot_entry", 0.0), pos["fee_per_leg_usd"])
                exit_fee_s = compute_exchange_fee_usd("SHARK", qty, b_val, pos.get("spot_entry", 0.0), pos["fee_per_leg_usd"])
                delta_mtm_inr -= exit_fee_d * d_rate
                delta_mtm_usd -= exit_fee_d
                shark_mtm_inr = pos["sell_credit_inr"] - ((b_val * qty + exit_fee_s) * s_rate)
                shark_mtm_usd = (pos["entry_sell_usd"] - b_val) * qty - pos.get("fee_shark_entry_usd", 0.0) - exit_fee_s

        # Optional Disaster Hedge MTM
        hedge_mtm_inr = 0.0
        hedge_mtm_usd = 0.0
        if pos.get("hedge_strike") and not pos.get("shark_settled"):
            h_bid = pos.get("hedge_cur_bid", 0.0)
            hedge_mtm_inr = (h_bid * qty * s_rate) - pos.get("hedge_cost_inr", 0.0)
            hedge_mtm_usd = (h_bid - pos.get("hedge_entry_usd", 0.0)) * qty

        mtm_inr = round(delta_mtm_inr + shark_mtm_inr + hedge_mtm_inr, 2)
        mtm_usd = round(delta_mtm_usd + shark_mtm_usd + hedge_mtm_usd, 2)
        traded_inr = pos.get("traded_amount_inr") or (pos["buy_cost_inr"] + pos["margin_locked_inr"])
        roi_pct = round((mtm_inr / traded_inr * 100.0), 2) if traded_inr > 0 else 0.0
        return mtm_inr, mtm_usd, roi_pct

    def _refresh_position_mtm_locked(self, pos: Dict[str, Any]) -> None:
        cur_d_bid = float(pos.get("current_delta_bid", 0.0))
        cur_b_ask = float(pos.get("current_bybit_ask", 0.0))
        cur_d_mark = float(pos.get("current_delta_mark", cur_d_bid))
        cur_b_mark = float(pos.get("current_bybit_mark", cur_b_ask))

        m_inr, m_usd, m_roi = self._compute_mtm_for_mode(pos, "MARK", cur_d_bid, cur_b_ask, cur_d_mark, cur_b_mark)
        w_inr, w_usd, w_roi = self._compute_mtm_for_mode(pos, "WORST_CASE", cur_d_bid, cur_b_ask, cur_d_mark, cur_b_mark)

        pos["mark_unrealized_inr"] = m_inr
        pos["mark_unrealized_usd"] = m_usd
        pos["mark_roi_pct"] = m_roi
        pos["worst_unrealized_inr"] = w_inr
        pos["worst_unrealized_usd"] = w_usd
        pos["worst_roi_pct"] = w_roi

        active_mode = str(self.config.get("mtm_mode", "MARK")).upper()
        if active_mode == "WORST_CASE":
            pos["unrealized_inr"], pos["unrealized_usd"], pos["roi_pct"] = w_inr, w_usd, w_roi
            pos["alt_unrealized_inr"], pos["alt_unrealized_usd"], pos["alt_roi_pct"] = m_inr, m_usd, m_roi
        else:
            pos["unrealized_inr"], pos["unrealized_usd"], pos["roi_pct"] = m_inr, m_usd, m_roi
            pos["alt_unrealized_inr"], pos["alt_unrealized_usd"], pos["alt_roi_pct"] = w_inr, w_usd, w_roi

        pos["max_profit_inr"] = round(max(pos.get("max_profit_inr", m_inr), pos["unrealized_inr"]), 2)
        pos["max_drawdown_inr"] = round(min(pos.get("max_drawdown_inr", m_inr), pos["unrealized_inr"]), 2)

    def _select_hedge_leg_locked(
        self,
        row: Dict[str, Any],
        bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        if not self.config.get("hedge_enabled"):
            return None
        asset = row["asset"]
        opt_code = "C" if row["type"] == "CALL" else "P"
        expiry = row["expiry"]
        short_strike = float(row["strike"])
        otm_pct = float(self.config.get("hedge_otm_pct", 10.0)) / 100.0
        target_strike = short_strike * (1.0 + otm_pct) if opt_code == "C" else short_strike * (1.0 - otm_pct)
        max_cost = max(0.01, float(row["spread_usd"]) * (float(self.config.get("hedge_max_cost_pct", 20.0)) / 100.0))

        candidates = []
        for (k_asset, k_opt, k_exp, k_strike), q in bybit_map.items():
            if k_asset != asset or k_opt != opt_code or k_exp != expiry:
                continue
            if opt_code == "C" and k_strike <= short_strike:
                continue
            if opt_code == "P" and k_strike >= short_strike:
                continue
            ask = safe_float(q.get("ask"))
            if ask <= 0:
                continue
            candidates.append((k_strike, ask, safe_float(q.get("bid")), abs(k_strike - target_strike)))

        if not candidates:
            return None
        in_budget = [c for c in candidates if c[1] <= max_cost]
        pool = in_budget if in_budget else sorted(candidates, key=lambda x: x[1])
        best = min(pool, key=lambda x: x[3])
        return {"strike": best[0], "ask": best[1], "bid": best[2]}

    def _open_trade_locked(
        self,
        row: Dict[str, Any],
        qty: float,
        source_mode: str = "AUTO",
        bybit_map: Optional[Dict[Tuple[str, str, str, float], Dict[str, Any]]] = None,
    ) -> Optional[Dict[str, Any]]:
        eff_min = asset_min_qty(row["asset"], float(self.config.get("min_qty", 0.01)))
        if qty < eff_min:
            return None

        d_rate = float(self.config["delta_rate"])
        s_rate = float(self.config["shark_rate"])
        fee_ovr = float(self.config["fee_per_leg_usd"])
        slip = max(0.0, float(self.config.get("slippage_pct", 0.0))) / 100.0
        spot_val = float(row.get("spot") or 0.0)

        buy_price = round(float(row["buy_price"]) * (1.0 + slip), 4)
        sell_price = round(max(0.01, float(row["sell_price"]) * (1.0 - slip)), 4)

        breakdown = compute_trade_breakdown(qty, buy_price, sell_price, spot_val, d_rate, s_rate, fee_ovr)
        if breakdown["net_profit_inr"] <= 0:
            return None

        buy_cost_inr = breakdown["buy_total_inr"]
        sell_credit_inr = breakdown["sell_net_inr"]
        margin_locked_inr = compute_short_margin_inr(
            sell_price, qty, spot_val, s_rate, float(self.config.get("short_margin_pct", 10.0))
        )

        # Optional Disaster Hedge
        hedge_info = self._select_hedge_leg_locked(row, bybit_map) if bybit_map else None
        hedge_cost_inr = 0.0
        if hedge_info:
            h_fee = compute_exchange_fee_usd("SHARK", qty, hedge_info["ask"], spot_val, fee_ovr)
            hedge_cost_inr = round((hedge_info["ask"] * qty + h_fee) * s_rate, 2)
            wing_width_inr = abs(hedge_info["strike"] - float(row["strike"])) * qty * s_rate
            margin_locked_inr = round(min(margin_locked_inr, max(wing_width_inr, 500.0)), 2)

        if buy_cost_inr > self.delta_cash_inr or (margin_locked_inr + hedge_cost_inr) > self.shark_cash_inr:
            return None

        self.delta_cash_inr = round(self.delta_cash_inr - buy_cost_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr - margin_locked_inr - hedge_cost_inr, 2)

        cur_d_bid = float(row.get("delta_bid") if row.get("delta_bid") is not None else buy_price)
        cur_b_ask = float(row.get("bybit_ask") if row.get("bybit_ask") is not None else sell_price)
        cur_d_mark = float(row.get("delta_mark") or cur_d_bid or buy_price)
        cur_b_mark = float(row.get("bybit_mark") or cur_b_ask or sell_price)

        traded_inr = round(buy_cost_inr + margin_locked_inr + hedge_cost_inr, 2)
        traded_usd = round((buy_cost_inr / d_rate) + ((margin_locked_inr + hedge_cost_inr) / s_rate), 2)

        pos: Dict[str, Any] = {
            "id": str(uuid.uuid4())[:8],
            "opened_at": now_ist_str(),
            "mode": source_mode,
            "asset": row["asset"],
            "type": row["type"],
            "strike": float(row["strike"]),
            "expiry": row["expiry"],
            "qty": round(qty, 2),
            "delta_lots": int(round(qty * delta_multiplier(row["asset"]))),
            "cs_lots": int(round((qty * delta_multiplier(row["asset"])) / 10.0)),
            "spot_entry": spot_val,
            "entry_buy_usd": round(buy_price, 2),
            "entry_sell_usd": round(sell_price, 2),
            "expected_profit_usd": breakdown["net_profit_usd"],
            "expected_profit_inr": breakdown["net_profit_inr"],
            "fx_bonus_inr": breakdown["fx_bonus_inr"],
            "return_pct_entry": row.get("return_pct", 0.0),
            "liquidity_tier": row.get("liquidity_tier", "MODERATE"),
            "bottleneck_units": row.get("bottleneck_units", qty),
            "delta_rate": d_rate,
            "shark_rate": s_rate,
            "fee_per_leg_usd": fee_ovr,
            "fee_delta_entry_usd": breakdown["fee_delta_usd"],
            "fee_shark_entry_usd": breakdown["fee_shark_usd"],
            "entry_fees_usd": breakdown["total_fees_usd"],
            "entry_fees_inr": breakdown["total_fees_inr"],
            "buy_cost_inr": buy_cost_inr,
            "sell_credit_inr": sell_credit_inr,
            "margin_locked_inr": margin_locked_inr,
            "traded_amount_inr": traded_inr,
            "traded_amount_usd": traded_usd,
            "hedge_strike": hedge_info["strike"] if hedge_info else None,
            "hedge_entry_usd": hedge_info["ask"] if hedge_info else 0.0,
            "hedge_cur_bid": hedge_info["bid"] if hedge_info else 0.0,
            "hedge_cost_inr": hedge_cost_inr,
            "shark_settled": False,
            "shark_exit_usd": 0.0,
            "shark_exit_fee_usd": 0.0,
            "shark_realized_inr": 0.0,
            "shark_realized_usd": 0.0,
            "current_delta_bid": cur_d_bid,
            "current_bybit_ask": cur_b_ask,
            "current_delta_mark": cur_d_mark,
            "current_bybit_mark": cur_b_mark,
            "unrealized_inr": 0.0,
            "unrealized_usd": 0.0,
            "roi_pct": 0.0,
            "pnl_history": [],
        }
        self._refresh_position_mtm_locked(pos)
        pos["pnl_history"].append({
            "t": ist_hhmm_str(),
            "inr": pos["unrealized_inr"],
            "usd": pos["unrealized_usd"],
            "mark_inr": pos["mark_unrealized_inr"],
            "worst_inr": pos["worst_unrealized_inr"],
            "d_bid": round(cur_d_bid, 2),
            "b_ask": round(cur_b_ask, 2),
            "d_mark": round(cur_d_mark, 2),
            "b_mark": round(cur_b_mark, 2),
        })
        self.open_positions.append(pos)
        self._save_ledger_locked(force=True)
        return pos

    def open_manual_trade(self, row: Dict[str, Any], qty: Optional[float] = None) -> Tuple[Optional[Dict[str, Any]], str]:
        with self.lock:
            use_qty = float(qty) if (qty is not None and float(qty) > 0) else float(row.get("suggested_qty") or 0.0)
            eff_min = asset_min_qty(row.get("asset", "BTC"), float(self.config.get("min_qty", 0.01)))
            if use_qty < eff_min:
                return None, f"Minimum lot size for {row.get('asset', 'asset')} is {eff_min} (or insufficient liquidity/cap)."
            pos = self._open_trade_locked(row, use_qty, source_mode="MANUAL")
            if pos is None:
                return None, "Insufficient virtual cash/margin on Delta or CoinSwitch/Shark (or negative net profit after fees)."
            return pos, "OK"

    def _settle_shark_leg_locked(self, pos: Dict[str, Any], intrinsic_usd: float, spot_usd: float) -> None:
        if pos.get("shark_settled"):
            return
        qty = pos["qty"]
        s_rate = pos["shark_rate"]
        fee_ovr = pos["fee_per_leg_usd"]

        # ₹0 exit fee if OTM (intrinsic == 0), real ITM settlement fee if intrinsic > 0
        shark_exit_fee_usd = compute_exchange_fee_usd("SHARK", qty, intrinsic_usd, spot_usd, fee_ovr) if intrinsic_usd > 0 else 0.0
        shark_buyback_inr = (intrinsic_usd * qty + shark_exit_fee_usd) * s_rate

        # Hedge wing settlement if active
        hedge_payout_inr = 0.0
        hedge_payout_usd = 0.0
        if pos.get("hedge_strike"):
            if pos["type"] == "CALL":
                h_int = max(0.0, spot_usd - float(pos["hedge_strike"]))
            else:
                h_int = max(0.0, float(pos["hedge_strike"]) - spot_usd)
            h_fee = compute_exchange_fee_usd("SHARK", qty, h_int, spot_usd, fee_ovr) if h_int > 0 else 0.0
            hedge_payout_usd = (h_int * qty) - h_fee
            hedge_payout_inr = hedge_payout_usd * s_rate

        # Unlock short margin + settle Shark leg cash
        self.shark_cash_inr = round(
            self.shark_cash_inr + pos["margin_locked_inr"] + pos["sell_credit_inr"] - shark_buyback_inr + hedge_payout_inr,
            2,
        )
        pos["shark_settled"] = True
        pos["shark_exit_usd"] = round(intrinsic_usd, 2)
        pos["shark_exit_fee_usd"] = round(shark_exit_fee_usd, 4)
        pos["shark_realized_inr"] = round(pos["sell_credit_inr"] - shark_buyback_inr + hedge_payout_inr - pos.get("hedge_cost_inr", 0.0), 2)
        pos["shark_realized_usd"] = round(
            (pos["entry_sell_usd"] - intrinsic_usd) * qty - pos.get("fee_shark_entry_usd", 0.0) - shark_exit_fee_usd + hedge_payout_usd - (pos.get("hedge_entry_usd", 0.0) * qty),
            2,
        )
        self._refresh_position_mtm_locked(pos)
        self._save_ledger_locked(force=True)

    def _close_position_locked(
        self,
        pos: Dict[str, Any],
        delta_exit_usd: float,
        shark_exit_usd: float,
        reason: str,
        spot_usd: float = 0.0,
        is_auto_decay: bool = False,
    ) -> Dict[str, Any]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        fee_ovr = pos["fee_per_leg_usd"]

        if is_auto_decay:
            # Delta auto-decay at 5:30 PM IST: ₹0 fee if OTM, real ITM settlement fee if intrinsic > 0
            delta_exit_fee_usd = compute_exchange_fee_usd("DELTA", qty, delta_exit_usd, spot_usd, fee_ovr) if delta_exit_usd > 0 else 0.0
        else:
            delta_exit_fee_usd = compute_exchange_fee_usd("DELTA", qty, delta_exit_usd, spot_usd, fee_ovr) if delta_exit_usd > 0 else 0.0

        delta_proceeds_inr = (delta_exit_usd * qty - delta_exit_fee_usd) * d_rate
        self.delta_cash_inr = round(self.delta_cash_inr + delta_proceeds_inr, 2)
        delta_pnl_inr = delta_proceeds_inr - pos["buy_cost_inr"]
        delta_pnl_usd = (delta_exit_usd - pos["entry_buy_usd"]) * qty - pos.get("fee_delta_entry_usd", 0.0) - delta_exit_fee_usd

        if pos.get("shark_settled"):
            shark_exit_usd = pos["shark_exit_usd"]
            shark_exit_fee_usd = pos.get("shark_exit_fee_usd", 0.0)
            shark_pnl_inr = pos["shark_realized_inr"]
            shark_pnl_usd = pos["shark_realized_usd"]
        else:
            if is_auto_decay:
                shark_exit_fee_usd = compute_exchange_fee_usd("SHARK", qty, shark_exit_usd, spot_usd, fee_ovr) if shark_exit_usd > 0 else 0.0
            else:
                shark_exit_fee_usd = compute_exchange_fee_usd("SHARK", qty, shark_exit_usd, spot_usd, fee_ovr) if shark_exit_usd > 0 else 0.0
            shark_buyback_inr = (shark_exit_usd * qty + shark_exit_fee_usd) * s_rate
            self.shark_cash_inr = round(
                self.shark_cash_inr + pos["margin_locked_inr"] + pos["sell_credit_inr"] - shark_buyback_inr, 2
            )
            shark_pnl_inr = pos["sell_credit_inr"] - shark_buyback_inr - pos.get("hedge_cost_inr", 0.0)
            shark_pnl_usd = (pos["entry_sell_usd"] - shark_exit_usd) * qty - pos.get("fee_shark_entry_usd", 0.0) - shark_exit_fee_usd

        realized_inr = round(delta_pnl_inr + shark_pnl_inr, 2)
        realized_usd = round(delta_pnl_usd + shark_pnl_usd, 2)
        total_fees_usd = round(pos["entry_fees_usd"] + delta_exit_fee_usd + shark_exit_fee_usd, 4)
        traded_inr = pos.get("traded_amount_inr") or (pos["buy_cost_inr"] + pos["margin_locked_inr"])
        roi_pct = round((realized_inr / traded_inr * 100.0), 2) if traded_inr > 0 else 0.0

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
            "exit_shark_usd": round(shark_exit_usd, 2),
            "total_fees_usd": total_fees_usd,
            "traded_amount_inr": traded_inr,
            "traded_amount_usd": pos.get("traded_amount_usd", 0.0),
            "buy_cost_inr": pos["buy_cost_inr"],
            "margin_locked_inr": pos["margin_locked_inr"],
            "realized_usd": realized_usd,
            "realized_inr": realized_inr,
            "roi_pct": roi_pct,
            "max_profit_inr": pos.get("max_profit_inr", realized_inr),
            "max_drawdown_inr": pos.get("max_drawdown_inr", realized_inr),
            "pnl_history": pos.get("pnl_history", [])[-2000:],
        }
        self.closed_trades.insert(0, closed)
        self._save_ledger_locked(force=True)
        return closed

    def close_trade_by_id(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for idx, pos in enumerate(self.open_positions):
                if pos["id"] == trade_id:
                    self.open_positions.pop(idx)
                    return self._close_position_locked(
                        pos,
                        delta_exit_usd=float(pos.get("current_delta_bid", 0.0)),
                        shark_exit_usd=float(pos.get("current_bybit_ask", 0.0)),
                        reason="MANUAL_CLOSE",
                        spot_usd=float(pos.get("spot_entry", 0.0)),
                        is_auto_decay=False,
                    )
            return None

    def get_trade_history(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for p in self.open_positions:
                if p["id"] == trade_id:
                    return {
                        "id": p["id"],
                        "asset": p["asset"],
                        "type": p["type"],
                        "strike": p["strike"],
                        "expiry": p["expiry"],
                        "qty": p["qty"],
                        "traded_amount_inr": p.get("traded_amount_inr", 0.0),
                        "traded_amount_usd": p.get("traded_amount_usd", 0.0),
                        "buy_cost_inr": p.get("buy_cost_inr", 0.0),
                        "margin_locked_inr": p.get("margin_locked_inr", 0.0),
                        "max_profit_inr": p.get("max_profit_inr", 0.0),
                        "max_drawdown_inr": p.get("max_drawdown_inr", 0.0),
                        "pnl_history": list(p.get("pnl_history", [])),
                    }
            for t in self.closed_trades:
                if t["id"] == trade_id:
                    return {
                        "id": t["id"],
                        "asset": t["asset"],
                        "type": t["type"],
                        "strike": t["strike"],
                        "expiry": t["expiry"],
                        "qty": t["qty"],
                        "traded_amount_inr": t.get("traded_amount_inr", 0.0),
                        "traded_amount_usd": t.get("traded_amount_usd", 0.0),
                        "buy_cost_inr": t.get("buy_cost_inr", 0.0),
                        "margin_locked_inr": t.get("margin_locked_inr", 0.0),
                        "max_profit_inr": t.get("max_profit_inr", 0.0),
                        "max_drawdown_inr": t.get("max_drawdown_inr", 0.0),
                        "pnl_history": list(t.get("pnl_history", [])),
                    }
            return None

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

                # Frozen $0 bid fix: update even when bid == 0.0 if quote exists
                cur_d_bid = d_quote["bid"] if (d_quote is not None and d_quote["bid"] >= 0) else pos["current_delta_bid"]
                cur_d_mark = d_quote["mark"] if (d_quote is not None and d_quote["mark"] > 0) else pos.get("current_delta_mark", cur_d_bid)
                cur_b_ask = b_quote["ask"] if (b_quote is not None and b_quote["ask"] > 0) else pos["current_bybit_ask"]
                cur_b_mark = b_quote["mark"] if (b_quote is not None and b_quote["mark"] >= 0) else pos.get("current_bybit_mark", cur_b_ask)

                pos["current_delta_bid"] = cur_d_bid
                pos["current_delta_mark"] = cur_d_mark
                pos["current_bybit_ask"] = cur_b_ask
                pos["current_bybit_mark"] = cur_b_mark

                if pos.get("hedge_strike"):
                    h_key = (pos["asset"], opt_code, pos["expiry"], float(pos["hedge_strike"]))
                    h_q = bybit_map.get(h_key)
                    if h_q is not None and h_q["bid"] >= 0:
                        pos["hedge_cur_bid"] = h_q["bid"]

                live_spot = (b_quote or {}).get("spot") or (d_quote or {}).get("spot") or 0.0

                # Two-stage Auto-Decay: 1:30 PM IST (08:00 UTC) Shark, 5:30 PM IST (12:00 UTC) Delta
                shark_exp_dt = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                delta_exp_dt = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=12, minute=0, tzinfo=timezone.utc)

                if now_utc >= shark_exp_dt and not pos.get("shark_settled") and live_spot > 0:
                    s_int = max(0.0, live_spot - pos["strike"]) if pos["type"] == "CALL" else max(0.0, pos["strike"] - live_spot)
                    self._settle_shark_leg_locked(pos, s_int, live_spot)

                if now_utc >= delta_exp_dt and live_spot > 0:
                    d_int = max(0.0, live_spot - pos["strike"]) if pos["type"] == "CALL" else max(0.0, pos["strike"] - live_spot)
                    self._close_position_locked(
                        pos,
                        delta_exit_usd=d_int,
                        shark_exit_usd=pos.get("shark_exit_usd", 0.0),
                        reason="AUTO_DECAY_1:30PM_&_5:30PM_IST",
                        spot_usd=live_spot,
                        is_auto_decay=True,
                    )
                    continue

                self._refresh_position_mtm_locked(pos)
                hist = pos.setdefault("pnl_history", [])
                hist.append({
                    "t": ist_hhmm_str(),
                    "inr": pos["unrealized_inr"],
                    "usd": pos["unrealized_usd"],
                    "mark_inr": pos["mark_unrealized_inr"],
                    "worst_inr": pos["worst_unrealized_inr"],
                    "d_bid": round(cur_d_bid, 2),
                    "b_ask": round(cur_b_ask, 2),
                    "d_mark": round(cur_d_mark, 2),
                    "b_mark": round(cur_b_mark, 2),
                })
                if len(hist) > 2000:
                    del hist[0]
                remaining.append(pos)

            self.open_positions = remaining

            if self.algo_enabled and len(self.open_positions) < int(self.config["max_open_trades"]):
                open_keys = {(p["asset"], p["type"], p["expiry"], float(p["strike"])) for p in self.open_positions}
                locked_cap = sum(
                    p["buy_cost_inr"] + (0.0 if p.get("shark_settled") else p["margin_locked_inr"]) + p.get("hedge_cost_inr", 0.0)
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
                    liquidity_usage_pct=float(self.config["liquidity_usage_pct"]),
                    min_qty=float(self.config["min_qty"]),
                    max_trade_inr=max_trade_inr,
                    delta_rate=float(self.config["delta_rate"]),
                    shark_rate=float(self.config["shark_rate"]),
                    short_margin_pct=float(self.config.get("short_margin_pct", 10.0)),
                    fee_override_usd=float(self.config["fee_per_leg_usd"]),
                    roi_basis="VIDEO",
                )

                for row in candidates:
                    if len(self.open_positions) >= int(self.config["max_open_trades"]):
                        break
                    r_key = (row["asset"], row["type"], row["expiry"], float(row["strike"]))
                    if r_key in open_keys:
                        continue
                    if row["suggested_qty"] >= row.get("eff_min_qty", 0.01):
                        opened = self._open_trade_locked(row, row["suggested_qty"], source_mode="AUTO", bybit_map=bybit_map)
                        if opened:
                            open_keys.add(r_key)

            self._save_ledger_locked(force=False)

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            d_rate = float(self.config["delta_rate"])
            s_rate = float(self.config["shark_rate"])
            delta_locked = sum(p["buy_cost_inr"] for p in self.open_positions)
            shark_locked = sum((0.0 if p.get("shark_settled") else p["margin_locked_inr"]) + p.get("hedge_cost_inr", 0.0) for p in self.open_positions)
            locked_inr = delta_locked + shark_locked
            unrealized_inr = sum(p["unrealized_inr"] for p in self.open_positions)
            unrealized_usd = sum(p["unrealized_usd"] for p in self.open_positions)
            realized_inr = sum(t["realized_inr"] for t in self.closed_trades)
            realized_usd = sum(t["realized_usd"] for t in self.closed_trades)
            equity_inr = self.delta_cash_inr + self.shark_cash_inr + locked_inr + unrealized_inr

            # Exact currency-separated equity_usd
            equity_usd = (self.delta_cash_inr + delta_locked) / d_rate + (self.shark_cash_inr + shark_locked) / s_rate + unrealized_usd

            # Lightweight open/closed lists (strip pnl_history for fast polling)
            light_open = []
            for p in self.open_positions:
                cp = {k: v for k, v in p.items() if k != "pnl_history"}
                cp["history_count"] = len(p.get("pnl_history", []))
                light_open.append(cp)

            light_closed = []
            for t in self.closed_trades[:50]:
                ct = {k: v for k, v in t.items() if k != "pnl_history"}
                ct["history_count"] = len(t.get("pnl_history", []))
                light_closed.append(ct)

            return {
                "algo_enabled": self.algo_enabled,
                "starting_capital_inr": round(self.starting_capital_inr, 2),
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
                "open_positions": light_open,
                "closed_trades": light_closed,
            }


PAPER_ENGINE = PaperTradingEngine()

_MARKET_CACHE_LOCK = threading.Lock()
_MARKET_CACHE: Dict[str, Any] = {
    "ts": 0.0,
    "delta_map": {},
    "bybit_map": {},
    "errors": [],
    "fetch_ms": 0,
}


def _get_market_snapshot(force_refresh: bool = False) -> Tuple[Dict[Any, Any], Dict[Any, Any], List[str], int, bool]:
    now = time.time()
    with _MARKET_CACHE_LOCK:
        if not force_refresh and _MARKET_CACHE["ts"] > 0 and (now - _MARKET_CACHE["ts"]) < 2.0:
            return (
                _MARKET_CACHE["delta_map"],
                _MARKET_CACHE["bybit_map"],
                list(_MARKET_CACHE["errors"]),
                int(_MARKET_CACHE["fetch_ms"]),
                True,
            )

    started = time.time()
    errors: List[str] = []
    delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}
    bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}

    with ThreadPoolExecutor(max_workers=2) as pool:
        fut_delta = pool.submit(fetch_delta_options, SUPPORTED_ASSETS)
        fut_bybit = pool.submit(fetch_bybit_options, SUPPORTED_ASSETS)
        try:
            delta_map = fut_delta.result()
        except Exception as exc:
            errors.append(f"Delta API error: {exc}")
        try:
            bybit_map, bybit_warnings = fut_bybit.result()
            errors.extend(bybit_warnings)
        except Exception as exc:
            errors.append(f"Bybit API error: {exc}")

    fetch_ms = round((time.time() - started) * 1000)
    if delta_map or bybit_map:
        PAPER_ENGINE.process_tick(delta_map, bybit_map)
        with _MARKET_CACHE_LOCK:
            _MARKET_CACHE["ts"] = time.time()
            _MARKET_CACHE["delta_map"] = delta_map
            _MARKET_CACHE["bybit_map"] = bybit_map
            _MARKET_CACHE["errors"] = list(errors)
            _MARKET_CACHE["fetch_ms"] = fetch_ms

    return delta_map, bybit_map, errors, fetch_ms, False


def _bg_worker() -> None:
    while True:
        try:
            if PAPER_ENGINE.algo_enabled or PAPER_ENGINE.open_positions:
                _get_market_snapshot(force_refresh=True)
        except Exception:
            pass
        time.sleep(5.0)


@app.on_event("startup")
def _start_bg_thread() -> None:
    t = threading.Thread(target=_bg_worker, daemon=True)
    t.start()


def _run_market_fetch(
    asset_upper: str,
    min_return: float,
    option_type: str,
    direction: str,
    only_liquid: bool,
    roi_basis: str = "VIDEO",
    force_refresh: bool = False,
) -> Dict[str, Any]:
    t0 = time.time()
    delta_map, bybit_map, errors, fetch_ms, cached = _get_market_snapshot(force_refresh=force_refresh)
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
        short_margin_pct=float(cfg.get("short_margin_pct", 10.0)),
        fee_override_usd=float(cfg["fee_per_leg_usd"]),
        roi_basis=roi_basis.upper(),
    )

    return {
        "timestamp_utc": now_ist_str(),
        "latency_ms": round((time.time() - t0) * 1000) if cached else fetch_ms,
        "cached": cached,
        "delta_contracts": len(delta_map),
        "bybit_contracts": len(bybit_map),
        "matched_opportunities": len(rows),
        "errors": errors,
        "rows": rows,
        "paper": snap,
    }


@app.get("/api/proxy")
def get_proxy_cfg() -> JSONResponse:
    return JSONResponse({"bybit_proxy_url": load_bybit_proxy_url()})


@app.post("/api/proxy")
def set_proxy_cfg(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    saved = save_bybit_proxy_url(str(payload.get("bybit_proxy_url") or ""))
    return JSONResponse({"ok": True, "bybit_proxy_url": saved or DEFAULT_BYBIT_PROXY_URL})


@app.get("/api/scan")
def scan_market(
    asset: str = Query(default="ALL"),
    min_return: float = Query(default=50.0),
    option_type: str = Query(default="ALL"),
    direction: str = Query(default="SELL_COINSWITCH_BUY_DELTA"),
    only_liquid: bool = Query(default=True),
    roi_basis: str = Query(default="VIDEO"),
    force: bool = Query(default=False),
) -> JSONResponse:
    return JSONResponse(_run_market_fetch(asset.upper(), min_return, option_type, direction, only_liquid, roi_basis, force_refresh=force))


@app.get("/api/paper/tick")
def paper_tick(force: bool = Query(default=False)) -> JSONResponse:
    t0 = time.time()
    delta_map, bybit_map, errors, fetch_ms, cached = _get_market_snapshot(force_refresh=force)
    return JSONResponse({
        "timestamp_utc": now_ist_str(),
        "latency_ms": round((time.time() - t0) * 1000) if cached else fetch_ms,
        "cached": cached,
        "errors": errors,
        "paper": PAPER_ENGINE.snapshot(),
    })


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


@app.get("/api/paper/history/{trade_id}")
def get_paper_history(trade_id: str) -> JSONResponse:
    hist = PAPER_ENGINE.get_trade_history(trade_id)
    if hist is None:
        return JSONResponse({"ok": False, "message": "Trade not found"}, status_code=404)
    return JSONResponse({"ok": True, "trade": hist})


@app.post("/api/paper/deposit")
def deposit_paper_funds(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    amt = safe_float(payload.get("amount_inr"), 0.0)
    target = str(payload.get("target") or "SHARK").upper()
    ok, msg = PAPER_ENGINE.deposit_funds(amt, target)
    return JSONResponse({"ok": ok, "message": msg, "paper": PAPER_ENGINE.snapshot()})


@app.post("/api/paper/reset")
def reset_paper_account(payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    cap = safe_float(payload.get("starting_capital_inr"), 10000000.0)
    split_pct = safe_float(payload.get("shark_split_pct"), 75.0)
    PAPER_ENGINE.reset(starting_capital_inr=max(1000.0, cap), shark_split_pct=split_pct)
    return JSONResponse({"ok": True, "paper": PAPER_ENGINE.snapshot()})


@app.get("/api/paper/export")
def export_paper_csv() -> PlainTextResponse:
    snap = PAPER_ENGINE.snapshot()
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "ID", "Opened At", "Closed At", "Reason", "Mode", "Asset", "Type", "Strike", "Expiry", "Qty",
        "Entry Buy ($)", "Entry Sell ($)", "Exit Delta ($)", "Exit Shark ($)", "Total Fees ($)",
        "Traded Amount (INR)", "Traded Amount ($)", "Buy Cost (INR)", "Margin Locked (INR)",
        "Realized ($)", "Realized (INR)", "ROI (%)",
    ])
    for t in snap["closed_trades"]:
        writer.writerow([
            t["id"], t["opened_at"], t["closed_at"], t["reason"], t["mode"], t["asset"], t["type"],
            t["strike"], t["expiry"], t["qty"], t["entry_buy_usd"], t["entry_sell_usd"],
            t["exit_delta_usd"], t["exit_shark_usd"], t.get("total_fees_usd", 0),
            t.get("traded_amount_inr", 0), t.get("traded_amount_usd", 0),
            t.get("buy_cost_inr", 0), t.get("margin_locked_inr", 0),
            t["realized_usd"], t["realized_inr"], t.get("roi_pct", 0),
        ])
    return PlainTextResponse(output.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=paper_trades.csv"})


def _load_vault() -> Dict[str, Any]:
    if os.path.exists(VAULT_FILE):
        try:
            with open(VAULT_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {"pin_hash": "", "delta_key": "", "delta_secret": "", "bybit_key": "", "bybit_secret": "", "live_armed": False}


def _save_vault(data: Dict[str, Any]) -> None:
    with open(VAULT_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def _mask(s: str) -> str:
    if not s:
        return ""
    if len(s) <= 6:
        return "*" * len(s)
    return s[:3] + ("*" * (len(s) - 6)) + s[-3:]


@app.get("/api/live/status")
def live_status() -> JSONResponse:
    v = _load_vault()
    return JSONResponse({
        "pin_set": bool(v.get("pin_hash")),
        "delta_configured": bool(v.get("delta_key") and v.get("delta_secret")),
        "bybit_configured": bool(v.get("bybit_key") and v.get("bybit_secret")),
        "delta_key_masked": _mask(v.get("delta_key", "")),
        "bybit_key_masked": _mask(v.get("bybit_key", "")),
        "live_armed": bool(v.get("live_armed", False)),
    })


@app.post("/api/live/save")
def live_save(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    pin = str(payload.get("pin") or "").strip()
    if len(pin) < 4:
        return JSONResponse({"ok": False, "message": "PIN must be at least 4 characters."})
    pin_hash = hashlib.sha256(pin.encode("utf-8")).hexdigest()
    v = _load_vault()
    if v.get("pin_hash") and v["pin_hash"] != pin_hash:
        return JSONResponse({"ok": False, "message": "Incorrect PIN."})
    v["pin_hash"] = pin_hash
    for k in ("delta_key", "delta_secret", "bybit_key", "bybit_secret"):
        if k in payload and payload[k]:
            v[k] = str(payload[k]).strip()
    if "live_armed" in payload:
        v["live_armed"] = bool(payload["live_armed"])
    _save_vault(v)
    return JSONResponse({"ok": True, "message": "Vault updated."})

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
  .proxy-card { background: rgba(59, 130, 246, 0.10); border: 1px solid rgba(59, 130, 246, 0.45); border-radius: 10px; padding: 12px 15px; margin-bottom: 16px; }
  .controls { display: flex; flex-wrap: wrap; gap: 10px; align-items: end; margin-bottom: 12px; }
  .field { display: flex; flex-direction: column; gap: 4px; font-size: 12px; color: var(--muted); }
  input, select, button { background: #0e1420; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 6px 9px; font-size: 13px; }
  button { cursor: pointer; font-weight: 600; }
  button.primary { background: var(--gold); color: #111; border-color: var(--gold); }
  button.blue { background: var(--blue); color: #fff; border-color: var(--blue); }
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
        <span><span id="liveDot" class="dot"></span> <span id="statusText">Live (2.5s)</span></span>
        <span id="metaStats">Contracts: —</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div class="proxy-card">
      <div style="display:flex; flex-wrap:wrap; gap:10px; align-items:center; justify-content:space-between;">
        <div style="font-size:12.5px;">
          <strong style="color:#93c5fd;">Bybit Cloudflare Worker Proxy URL</strong>
          <span style="color:var(--muted); margin-left:6px;">(Built-in default active; override anytime)</span>
        </div>
        <div style="display:flex; gap:8px; flex:1; max-width:620px;">
          <input id="proxyUrlInput" type="text" placeholder="https://your-worker.workers.dev" style="flex:1;" />
          <button id="saveProxyBtn" class="blue">Save Proxy URL</button>
          <button id="resetProxyBtn">Default</button>
        </div>
      </div>
    </div>

    <div id="errorBanner" class="error-banner"></div>
    <div id="toastBanner" class="toast"></div>

    <div class="card">
      <div class="controls" style="margin-bottom:0;">
        <div class="field"><label>Asset</label>
          <select id="assetFilter">
            <option value="ALL">All (BTC + ETH + Gold)</option>
            <option value="BTC">BTC</option>
            <option value="ETH">ETH</option>
            <option value="XAUT">Gold (XAUT)</option>
          </select>
        </div>
        <div class="field"><label>ROI / Return Basis</label>
          <select id="roiBasis">
            <option value="VIDEO">Video Strategy (Entry Spread %)</option>
            <option value="WORST_CASE">Worst-Case Early Exit ROI %</option>
          </select>
        </div>
        <div class="field"><label>Min Return (%)</label><input id="minReturn" type="number" value="50" step="5" style="width:90px;" /></div>
        <div class="field"><label>Type</label>
          <select id="optionType"><option value="ALL">All</option><option value="CALL">CALL</option><option value="PUT">PUT</option></select>
        </div>
        <div class="field"><label>Direction</label>
          <select id="direction">
            <option value="SELL_COINSWITCH_BUY_DELTA">Sell CoinSwitch/Bybit (1:30 PM) → Buy Delta (5:30 PM)</option>
            <option value="SELL_DELTA_BUY_COINSWITCH">Sell Delta → Buy CoinSwitch/Bybit</option>
          </select>
        </div>
        <div class="field"><label>Liquidity</label>
          <select id="onlyLiquid"><option value="true">Liquid Only</option><option value="false">Show All</option></select>
        </div>
        <button id="toggleAuto" class="toggle-on">Auto-Refresh: ON</button>
        <button id="refreshNow" class="primary">Refresh Now</button>
      </div>
    </div>

    <div class="grid">
      <div class="card">
        <div style="overflow-x:auto;">
          <table>
            <thead>
              <tr>
                <th>Asset</th><th>Type</th><th>Strike</th><th>Expiry</th>
                <th>Buy Ask ($)</th><th>Sell Bid ($)</th><th>Spread</th>
                <th>Video Ret %</th><th>Decay ROI %</th><th>Worst ROI %</th>
                <th>Avail (D / B)</th><th>Sug Qty</th><th>Paper</th>
              </tr>
            </thead>
            <tbody id="tableBody">
              <tr><td colspan="13" style="text-align:center; color:var(--muted);">Loading live option chains...</td></tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <h3 style="margin-top:0; font-size:15px;">Step-by-Step USD & INR Calculator</h3>
        <div id="calcContract" style="font-size:12.5px; color:var(--gold); margin-bottom:10px;">Click any row to load live prices</div>
        <div class="controls">
          <div class="field"><label>Qty</label><input id="calcQty" type="number" value="0.10" step="0.01" style="width:75px;" /></div>
          <div class="field"><label>Buy ($)</label><input id="calcBuy" type="number" value="5" step="0.1" style="width:75px;" /></div>
          <div class="field"><label>Sell ($)</label><input id="calcSell" type="number" value="15" step="0.1" style="width:75px;" /></div>
          <div class="field"><label>Delta ₹</label><input id="deltaRate" type="number" value="85" step="0.5" style="width:68px;" /></div>
          <div class="field"><label>Shark ₹</label><input id="sharkRate" type="number" value="102" step="0.5" style="width:68px;" /></div>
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

    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function tierClass(t) {{ return t === "GOOD" ? "tier-good" : (t === "MODERATE" ? "tier-mod" : "tier-thin"); }}

    async function loadProxy() {{
      try {{
        const res = await fetch("/api/proxy");
        const d = await res.json();
        document.getElementById("proxyUrlInput").value = d.bybit_proxy_url || "";
      }} catch (e) {{}}
    }}

    async function saveProxy(val) {{
      const res = await fetch("/api/proxy", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{bybit_proxy_url: val}})
      }});
      const d = await res.json();
      document.getElementById("proxyUrlInput").value = d.bybit_proxy_url || "";
      fetchScan(true);
    }}

    function updateCalc() {{
      const qty = parseFloat(document.getElementById("calcQty").value) || 0;
      const buy = parseFloat(document.getElementById("calcBuy").value) || 0;
      const sell = parseFloat(document.getElementById("calcSell").value) || 0;
      const dRate = parseFloat(document.getElementById("deltaRate").value) || 85;
      const sRate = parseFloat(document.getElementById("sharkRate").value) || 102;
      const buyUsd = buy * qty;
      const sellUsd = sell * qty;
      const spreadUsd = sellUsd - buyUsd;
      const buyInr = buyUsd * dRate;
      const sellInr = sellUsd * sRate;
      const netInr = sellInr - buyInr;
      document.getElementById("calcBody").innerHTML = `
        <tr><td>Buy Leg (Delta)</td><td>-$${{buyUsd.toFixed(2)}}</td><td>-₹${{Math.round(buyInr).toLocaleString()}}</td></tr>
        <tr><td>Sell Leg (Shark/CS)</td><td>+$${{sellUsd.toFixed(2)}}</td><td>+₹${{Math.round(sellInr).toLocaleString()}}</td></tr>
        <tr><td><strong>Gross Spread</strong></td><td><strong>$${{spreadUsd.toFixed(2)}}</strong></td><td style="color:var(--green);"><strong>+₹${{Math.round(netInr).toLocaleString()}}</strong></td></tr>
      `;
    }}

    async function fetchScan(force = false) {{
      clearTimeout(timer);
      try {{
        const qs = new URLSearchParams({{
          asset: document.getElementById("assetFilter").value,
          roi_basis: document.getElementById("roiBasis").value,
          min_return: document.getElementById("minReturn").value || 0,
          option_type: document.getElementById("optionType").value,
          direction: document.getElementById("direction").value,
          only_liquid: document.getElementById("onlyLiquid").value,
          force: force ? "true" : "false"
        }});
        const res = await fetch("/api/scan?" + qs.toString());
        const data = await res.json();
        const errBanner = document.getElementById("errorBanner");
        if (data.errors && data.errors.length > 0) {{
          errBanner.style.display = "block";
          errBanner.textContent = data.errors.join(" | ");
        }} else {{
          errBanner.style.display = "none";
        }}
        document.getElementById("metaStats").textContent =
          `Delta: ${{data.delta_contracts}} | Bybit: ${{data.bybit_contracts}} | Matches: ${{data.matched_opportunities}} (${{data.latency_ms}}ms${{data.cached ? ' Cached' : ''}})`;
        document.getElementById("lastUpdate").textContent = data.timestamp_utc;
        latestRows = data.rows || [];
        const tbody = document.getElementById("tableBody");
        if (latestRows.length === 0) {{
          tbody.innerHTML = `<tr><td colspan="13" style="text-align:center; color:var(--muted);">No opportunities matching current filter.</td></tr>`;
        }} else {{
          tbody.innerHTML = latestRows.slice(0, 100).map((r, idx) => `
            <tr onclick="selectRow(${{idx}})" style="cursor:pointer;">
              <td class="${{assetClass(r.asset)}}">${{r.asset}}</td>
              <td class="${{r.type === 'CALL' ? 'pill-call' : 'pill-put'}}">${{r.type}}</td>
              <td>$${{Number(r.strike).toLocaleString()}}</td>
              <td>${{r.expiry}}</td>
              <td>$${{r.buy_price.toFixed(2)}}</td>
              <td>$${{r.sell_price.toFixed(2)}}</td>
              <td>$${{r.spread_usd.toFixed(2)}}</td>
              <td class="${{r.return_pct >= 100 ? 'ret-high' : ''}}">${{r.return_pct.toFixed(1)}}%</td>
              <td class="${{r.decay_roi_pct > 0 ? 'ret-high' : 'ret-neg'}}">${{r.decay_roi_pct.toFixed(2)}}%</td>
              <td class="${{r.worst_roi_pct >= 0 ? 'ret-high' : 'ret-neg'}}">${{r.worst_roi_pct.toFixed(2)}}%</td>
              <td>${{r.delta_units}} / ${{r.bybit_units}} <span class="${{tierClass(r.liquidity_tier)}}">(${{r.liquidity_tier}})</span></td>
              <td><strong>${{r.suggested_qty}}</strong></td>
              <td><button class="mini primary" onclick="event.stopPropagation(); manualPaper(${{idx}})">Paper</button></td>
            </tr>
          `).join("");
        }}
      }} catch (e) {{
        document.getElementById("errorBanner").style.display = "block";
        document.getElementById("errorBanner").textContent = "Scanner error: " + e.message;
      }} finally {{
        if (autoRefresh) timer = setTimeout(() => fetchScan(false), 2500);
      }}
    }}

    function selectRow(idx) {{
      const r = latestRows[idx];
      if (!r) return;
      document.getElementById("calcContract").textContent = `${{r.asset}} ${{r.expiry}} $${{r.strike}} ${{r.type}} (Video: ${{r.return_pct.toFixed(1)}}% | Decay ROI: ${{r.decay_roi_pct.toFixed(2)}}%)`;
      document.getElementById("calcBuy").value = r.buy_price;
      document.getElementById("calcSell").value = r.sell_price;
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
        toast.innerHTML = `Opened paper trade for <strong>${{r.asset}} ${{r.expiry}} $${{r.strike}} ${{r.type}}</strong> (Qty: ${{data.position.qty}}). <a href="/paper" style="color:#fff; text-decoration:underline; margin-left:8px;">Open Paper Trading →</a>`;
      }}
    }}

    document.getElementById("saveProxyBtn").addEventListener("click", () => saveProxy(document.getElementById("proxyUrlInput").value));
    document.getElementById("resetProxyBtn").addEventListener("click", () => saveProxy(""));
    document.getElementById("toggleAuto").addEventListener("click", () => {{
      autoRefresh = !autoRefresh;
      const btn = document.getElementById("toggleAuto");
      const dot = document.getElementById("liveDot");
      const txt = document.getElementById("statusText");
      if (autoRefresh) {{
        btn.textContent = "Auto-Refresh: ON"; btn.className = "toggle-on"; dot.className = "dot"; txt.textContent = "Live (2.5s)";
        fetchScan(false);
      }} else {{
        btn.textContent = "Auto-Refresh: OFF"; btn.className = ""; dot.className = "dot paused"; txt.textContent = "Paused";
        clearTimeout(timer);
      }}
    }});
    document.getElementById("refreshNow").addEventListener("click", () => fetchScan(true));
    ["assetFilter", "roiBasis", "minReturn", "optionType", "direction", "onlyLiquid"].forEach(id => {{
      document.getElementById(id).addEventListener("change", () => fetchScan(false));
    }});
    ["calcQty", "deltaRate", "sharkRate", "calcBuy", "calcSell"].forEach(id => {{
      document.getElementById(id).addEventListener("input", updateCalc);
    }});

    loadProxy();
    updateCalc();
    fetchScan(false);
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
    .kpi-grid {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; margin-bottom: 14px; }}
    @media (max-width: 800px) {{ .kpi-grid {{ grid-template-columns: repeat(2, 1fr); }} }}
    .kpi {{ background: #0e1420; border: 1px solid var(--border); border-radius: 8px; padding: 11px; }}
    .kpi-label {{ font-size: 11px; color: var(--muted); text-transform: uppercase; }}
    .kpi-val {{ font-size: 17px; font-weight: 700; margin-top: 4px; }}
    .kpi-sub {{ font-size: 12px; color: var(--muted); margin-top: 2px; }}
    .deposit-bar {{ background: rgba(34, 197, 94, 0.08); border: 1px solid rgba(34, 197, 94, 0.35); border-radius: 8px; padding: 10px 12px; margin-bottom: 14px; display: flex; flex-wrap: wrap; gap: 10px; align-items: center; justify-content: space-between; }}
    .badge-decay {{ background: rgba(245, 183, 49, 0.16); color: var(--gold); border: 1px solid rgba(245, 183, 49, 0.45); padding: 2px 6px; border-radius: 4px; font-size: 10.5px; font-weight: 700; }}
    .modal-bg {{ display:none; position:fixed; inset:0; background:rgba(0,0,0,0.72); z-index:999; align-items:center; justify-content:center; padding:16px; }}
    .modal-box {{ background:var(--card); border:1px solid var(--border); border-radius:12px; max-width:860px; width:100%; padding:18px; }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:18px; flex-wrap:wrap;">
        <h1>Gold Detector v6</h1>
        <div class="nav">
          <a href="/">1. Live Scanner</a>
          <a href="/paper" class="active">2. Paper Trading Algo</a>
          <a href="/live">3. Live API Vault</a>
        </div>
      </div>
      <div class="status">
        <span><span class="dot"></span> Live Algo (2.5s)</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>
    <div id="toastBanner" class="toast"></div>

    <div class="card">
      <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:12px;">
        <h3 style="margin:0; font-size:16px;">Paper Trading Algo Controls <span style="font-size:12px; color:var(--muted); font-weight:400;">(Default ₹1 Cr: 25% Delta / 75% Shark)</span></h3>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button id="toggleAlgoBtn">Start Paper Algo: OFF</button>
          <button id="saveAlgoBtn" class="primary">Apply Settings</button>
          <button id="exportCsvBtn">Export CSV</button>
          <button id="resetPaperBtn" class="danger">Reset ₹1 Cr (25/75)</button>
        </div>
      </div>

      <div class="kpi-grid">
        <div class="kpi">
          <div class="kpi-label">Total Equity</div>
          <div class="kpi-val" id="kpiEquityInr">₹1,00,00,000</div>
          <div class="kpi-sub" id="kpiEquityUsd">~$1,02,941.18</div>
        </div>
        <div class="kpi">
          <div class="kpi-label">Delta / CoinSwitch Cash</div>
          <div class="kpi-val" id="kpiCashInr" style="font-size:14px;">₹25,00,000 / ₹75,00,000</div>
          <div class="kpi-sub" id="kpiCashUsd">$29,411.76 / $73,529.41</div>
        </div>
        <div class="kpi">
          <div class="kpi-label">Unrealized P&L</div>
          <div class="kpi-val" id="kpiUnInr">₹0</div>
          <div class="kpi-sub" id="kpiUnUsd">$0.00</div>
        </div>
        <div class="kpi">
          <div class="kpi-label">Realized P&L</div>
          <div class="kpi-val" id="kpiReInr">₹0</div>
          <div class="kpi-sub" id="kpiReUsd">$0.00</div>
        </div>
      </div>

      <div class="deposit-bar">
        <div style="font-size:12.5px;">
          <strong style="color:#86efac;">+ Add Virtual Money</strong>
          <span style="color:var(--muted); margin-left:6px;">(Top up without resetting open/closed trades)</span>
        </div>
        <div style="display:flex; flex-wrap:wrap; gap:6px; align-items:center;">
          <button class="mini" onclick="setDep(100000)">+₹1L</button>
          <button class="mini" onclick="setDep(500000)">+₹5L</button>
          <button class="mini" onclick="setDep(2500000)">+₹25L</button>
          <button class="mini" onclick="setDep(10000000)">+₹1 Cr</button>
          <input id="depositAmt" type="number" value="1000000" step="100000" min="1000" style="width:120px;" />
          <select id="depositTarget">
            <option value="SHARK">CoinSwitch / Shark (Margin)</option>
            <option value="DELTA">Delta Exchange (Buy)</option>
            <option value="SPLIT">Split (25% Delta / 75% Shark)</option>
          </select>
          <button id="depositBtn" class="toggle-on">Add Virtual Money</button>
        </div>
      </div>

      <div class="controls" style="margin-bottom:0;">
        <div class="field"><label>Live MTM Mode</label>
          <select id="algoMtmMode">
            <option value="MARK">Exchange Mark Price (Video)</option>
            <option value="WORST_CASE">Worst-Case Liquidation (Bid/Ask)</option>
          </select>
        </div>
        <div class="field"><label>Algo Assets</label>
          <select id="algoAssets">
            <option value="ALL">All (BTC + ETH + Gold)</option>
            <option value="BTC">BTC Only</option>
            <option value="ETH">ETH Only</option>
            <option value="XAUT">Gold (XAUT) Only</option>
          </select>
        </div>
        <div class="field"><label>Min Return (%)</label><input id="algoMinReturn" type="number" value="50" step="5" style="width:82px;" /></div>
        <div class="field"><label>Book Usage (%)</label><input id="algoLiqPct" type="number" value="50" step="5" min="5" max="100" style="width:82px;" /></div>
        <div class="field"><label>Max Cap/Trade (%)</label><input id="algoMaxAlloc" type="number" value="20" step="5" min="5" max="100" style="width:88px;" /></div>
        <div class="field"><label>Max Trades</label><input id="algoMaxTrades" type="number" value="5" min="1" max="20" style="width:72px;" /></div>
        <div class="field"><label>Min Lot</label><input id="algoMinQty" type="number" value="0.01" step="0.01" min="0.01" style="width:72px;" /></div>
        <div class="field"><label>Delta ₹</label><input id="algoDeltaRate" type="number" value="85" step="0.5" style="width:68px;" /></div>
        <div class="field"><label>Shark ₹</label><input id="algoSharkRate" type="number" value="102" step="0.5" style="width:68px;" /></div>
        <div class="field"><label>Short Margin (% Spot)</label><input id="algoShortMargin" type="number" value="10" step="1" min="0" max="50" style="width:92px;" /></div>
        <div class="field"><label>Slippage (%)</label><input id="algoSlippage" type="number" value="0" step="0.5" min="0" max="20" style="width:76px;" /></div>
        <div class="field"><label>Fee Ovr ($/leg, 0=Real)</label><input id="algoFee" type="number" value="0" step="0.5" min="0" style="width:95px;" /></div>
        <div class="field"><label>Disaster Hedge</label>
          <select id="algoHedgeEnabled">
            <option value="false">OFF (Standard Video)</option>
            <option value="true">ON (Buy Far-OTM Wing)</option>
          </select>
        </div>
        <div class="field"><label>Hedge OTM (%)</label><input id="algoHedgeOtm" type="number" value="10" step="1" min="1" max="50" style="width:76px;" /></div>
        <div class="field"><label>Max Hedge (% Spread)</label><input id="algoHedgeCost" type="number" value="20" step="5" min="1" max="90" style="width:92px;" /></div>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Open Paper Positions (USD & INR Breakdown)</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Asset</th><th>Contract & Status</th><th>Qty (D / CS)</th>
              <th>Traded Amt (₹ / $)</th><th>Buy / Sell ($)</th>
              <th>Live (D / B)</th><th>Unrealized P&L (₹ | $)</th><th>ROI %</th><th>Actions</th>
            </tr>
          </thead>
          <tbody id="openBody"><tr><td colspan="9" style="color:var(--muted); text-align:center;">No open paper positions.</td></tr></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Ended Paper Trades History (USD & INR)</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Closed At (IST)</th><th>Asset</th><th>Contract</th><th>Qty</th><th>Reason</th>
              <th>Traded Amt (₹ / $)</th><th>Entry / Exit ($)</th><th>Fees ($)</th><th>Realized P&L (₹ | $)</th><th>ROI %</th><th>Graph</th>
            </tr>
          </thead>
          <tbody id="closedBody"><tr><td colspan="11" style="color:var(--muted); text-align:center;">No ended paper trades yet.</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <div id="graphModal" class="modal-bg" onclick="if(event.target===this) closeGraph()">
    <div class="modal-box">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:10px;">
        <strong id="graphTitle" style="font-size:15px;">Trade P&L Timeline</strong>
        <button class="mini danger" onclick="closeGraph()">Close</button>
      </div>
      <div id="graphMeta" style="font-size:12.5px; color:var(--muted); margin-bottom:10px;"></div>
      <div id="graphSvgWrap" style="background:#0b0f17; border:1px solid var(--border); border-radius:8px; padding:10px;"></div>
    </div>
  </div>

  <script>
    let algoEnabled = false;
    let pollTimer = null;
    let configSynced = false;

    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function fmtUsd(v) {{ return (v >= 0 ? "+$" : "-$") + Math.abs(v).toFixed(2); }}
    function fmtInr(v) {{ return (v >= 0 ? "+₹" : "-₹") + Math.abs(Math.round(v)).toLocaleString("en-IN"); }}
    function setDep(v) {{ document.getElementById("depositAmt").value = v; }}

    function syncConfigInputs(cfg) {{
      if (!cfg) return;
      document.getElementById("algoMtmMode").value = cfg.mtm_mode || "MARK";
      document.getElementById("algoAssets").value = cfg.assets || "ALL";
      document.getElementById("algoMinReturn").value = cfg.min_return_pct ?? 50;
      document.getElementById("algoLiqPct").value = cfg.liquidity_usage_pct ?? 50;
      document.getElementById("algoMaxAlloc").value = cfg.max_alloc_pct ?? 20;
      document.getElementById("algoMaxTrades").value = cfg.max_open_trades ?? 5;
      document.getElementById("algoMinQty").value = cfg.min_qty ?? 0.01;
      document.getElementById("algoDeltaRate").value = cfg.delta_rate ?? 85;
      document.getElementById("algoSharkRate").value = cfg.shark_rate ?? 102;
      document.getElementById("algoShortMargin").value = cfg.short_margin_pct ?? 10;
      document.getElementById("algoSlippage").value = cfg.slippage_pct ?? 0;
      document.getElementById("algoFee").value = cfg.fee_per_leg_usd ?? 0;
      document.getElementById("algoHedgeEnabled").value = cfg.hedge_enabled ? "true" : "false";
      document.getElementById("algoHedgeOtm").value = cfg.hedge_otm_pct ?? 10;
      document.getElementById("algoHedgeCost").value = cfg.hedge_max_cost_pct ?? 20;
    }}

    function renderPaper(p) {{
      if (!p) return;
      if (!configSynced && p.config) {{
        syncConfigInputs(p.config);
        configSynced = true;
      }}
      algoEnabled = !!p.algo_enabled;
      const btn = document.getElementById("toggleAlgoBtn");
      btn.textContent = algoEnabled ? "Start Paper Algo: ON" : "Start Paper Algo: OFF";
      btn.className = algoEnabled ? "toggle-on" : "";

      document.getElementById("kpiEquityInr").textContent = "₹" + Math.round(p.equity_inr).toLocaleString("en-IN");
      document.getElementById("kpiEquityUsd").textContent = "~$" + Number(p.equity_usd).toLocaleString("en-US", {{minimumFractionDigits:2, maximumFractionDigits:2}});
      document.getElementById("kpiCashInr").textContent = "₹" + Math.round(p.delta_cash_inr).toLocaleString("en-IN") + " / ₹" + Math.round(p.shark_cash_inr).toLocaleString("en-IN");
      document.getElementById("kpiCashUsd").textContent = "$" + Number(p.delta_cash_usd).toFixed(2) + " / $" + Number(p.shark_cash_usd).toFixed(2);

      const unInr = document.getElementById("kpiUnInr");
      unInr.textContent = fmtInr(p.unrealized_pnl_inr);
      unInr.style.color = p.unrealized_pnl_inr >= 0 ? "var(--green)" : "var(--red)";
      document.getElementById("kpiUnUsd").textContent = fmtUsd(p.unrealized_pnl_usd);

      const reInr = document.getElementById("kpiReInr");
      reInr.textContent = fmtInr(p.realized_pnl_inr);
      reInr.style.color = p.realized_pnl_inr >= 0 ? "var(--green)" : "var(--red)";
      document.getElementById("kpiReUsd").textContent = fmtUsd(p.realized_pnl_usd);

      const isWorst = (p.config && p.config.mtm_mode === "WORST_CASE");
      const altLabel = isWorst ? "Mark" : "Worst";

      const openBody = document.getElementById("openBody");
      if (!p.open_positions || p.open_positions.length === 0) {{
        openBody.innerHTML = '<tr><td colspan="9" style="color:var(--muted); text-align:center;">No open paper positions.</td></tr>';
      }} else {{
        openBody.innerHTML = p.open_positions.map(pos => `
          <tr>
            <td class="${{assetClass(pos.asset)}}">${{pos.asset}}</td>
            <td>
              ${{pos.expiry}} $${{pos.strike}} ${{pos.type}}
              ${{pos.shark_settled ? '<div><span class="badge-decay">1:30PM DECAYED → WAITING DELTA 5:30PM</span></div>' : ''}}
              ${{pos.hedge_strike ? '<div style="font-size:10.5px;color:#93c5fd;">Hedge Wing: $' + pos.hedge_strike + '</div>' : ''}}
            </td>
            <td>${{pos.qty}} (${{pos.delta_lots}} / ${{pos.cs_lots}})</td>
            <td>₹${{Math.round(pos.traded_amount_inr || 0).toLocaleString("en-IN")}}<div style="color:var(--muted);font-size:11px;">$${{Number(pos.traded_amount_usd || 0).toFixed(2)}}</div></td>
            <td>$${{pos.entry_buy_usd}} / $${{pos.entry_sell_usd}}</td>
            <td>
              $${{Number(isWorst ? pos.current_delta_bid : pos.current_delta_mark).toFixed(2)}} / $${{Number(isWorst ? pos.current_bybit_ask : pos.current_bybit_mark).toFixed(2)}}
              <div style="color:var(--muted);font-size:10.5px;">${{isWorst ? 'Bid/Ask' : 'Mark'}}</div>
            </td>
            <td style="color:${{pos.unrealized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">
              ${{fmtInr(pos.unrealized_inr)}} | ${{fmtUsd(pos.unrealized_usd)}}
              <div style="color:var(--muted);font-size:11px;font-weight:400;">${{altLabel}}: ${{fmtInr(pos.alt_unrealized_inr || 0)}}</div>
            </td>
            <td style="color:${{(pos.roi_pct || 0) >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">
              ${{Number(pos.roi_pct || 0).toFixed(2)}}%
              <div style="color:var(--muted);font-size:11px;font-weight:400;">${{altLabel}}: ${{Number(pos.alt_roi_pct || 0).toFixed(2)}}%</div>
            </td>
            <td>
              <button class="mini" onclick="openGraph('${{pos.id}}')">📈 Graph</button>
              <button class="mini danger" onclick="closePaper('${{pos.id}}')">Close</button>
            </td>
          </tr>
        `).join("");
      }}

      const closedBody = document.getElementById("closedBody");
      if (!p.closed_trades || p.closed_trades.length === 0) {{
        closedBody.innerHTML = '<tr><td colspan="11" style="color:var(--muted); text-align:center;">No ended paper trades yet.</td></tr>';
      }} else {{
        closedBody.innerHTML = p.closed_trades.map(t => `
          <tr>
            <td>${{t.closed_at}}</td>
            <td class="${{assetClass(t.asset)}}">${{t.asset}}</td>
            <td>${{t.expiry}} $${{t.strike}} ${{t.type}}</td>
            <td>${{t.qty}}</td>
            <td style="font-size:11px;">${{t.reason}}</td>
            <td>₹${{Math.round(t.traded_amount_inr || 0).toLocaleString("en-IN")}}<div style="color:var(--muted);font-size:11px;">$${{Number(t.traded_amount_usd || 0).toFixed(2)}}</div></td>
            <td>$${{t.entry_buy_usd}}/$${{t.entry_sell_usd}} → $${{t.exit_delta_usd}}/$${{t.exit_shark_usd}}</td>
            <td>$${{Number(t.total_fees_usd || 0).toFixed(2)}}</td>
            <td style="color:${{t.realized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">${{fmtInr(t.realized_inr)}} | ${{fmtUsd(t.realized_usd)}}</td>
            <td style="color:${{(t.roi_pct || 0) >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">${{Number(t.roi_pct || 0).toFixed(2)}}%</td>
            <td><button class="mini" onclick="openGraph('${{t.id}}')">📈 Graph</button></td>
          </tr>
        `).join("");
      }}
    }}

    async function tickPaper(force = false) {{
      clearTimeout(pollTimer);
      try {{
        const res = await fetch("/api/paper/tick" + (force ? "?force=true" : ""));
        const data = await res.json();
        document.getElementById("lastUpdate").textContent = `${{data.timestamp_utc}} (${{data.latency_ms}}ms${{data.cached ? ' Cached' : ''}})`;
        const errBanner = document.getElementById("errorBanner");
        if (data.errors && data.errors.length > 0) {{
          errBanner.style.display = "block";
          errBanner.textContent = data.errors.join(" | ");
        }} else {{
          errBanner.style.display = "none";
        }}
        renderPaper(data.paper);
      }} catch (e) {{
        document.getElementById("errorBanner").style.display = "block";
        document.getElementById("errorBanner").textContent = "Paper tick error: " + e.message;
      }} finally {{
        pollTimer = setTimeout(() => tickPaper(false), 2500);
      }}
    }}

    async function closePaper(id) {{
      const res = await fetch("/api/paper/close/" + encodeURIComponent(id), {{method: "POST"}});
      const data = await res.json();
      renderPaper(data.paper);
    }}

    async function openGraph(id) {{
      const res = await fetch("/api/paper/history/" + encodeURIComponent(id));
      const d = await res.json();
      if (!d.ok) {{ alert(d.message || "History not found"); return; }}
      const tr = d.trade;
      document.getElementById("graphTitle").textContent = `${{tr.asset}} ${{tr.expiry}} $${{tr.strike}} ${{tr.type}} (Qty: ${{tr.qty}})`;
      document.getElementById("graphMeta").innerHTML =
        `Traded Amt: <strong>₹${{Math.round(tr.traded_amount_inr).toLocaleString("en-IN")}}</strong> (Buy ₹${{Math.round(tr.buy_cost_inr).toLocaleString("en-IN")}} + Margin ₹${{Math.round(tr.margin_locked_inr).toLocaleString("en-IN")}}) &nbsp;|&nbsp; MFE: <strong style="color:var(--green);">${{fmtInr(tr.max_profit_inr)}}</strong> &nbsp;|&nbsp; MAE: <strong style="color:var(--red);">${{fmtInr(tr.max_drawdown_inr)}}</strong> &nbsp;|&nbsp; Points: ${{tr.pnl_history.length}}`;
      const pts = tr.pnl_history || [];
      const wrap = document.getElementById("graphSvgWrap");
      if (pts.length < 2) {{
        wrap.innerHTML = '<div style="color:var(--muted);padding:20px;text-align:center;">Collecting timeline points...</div>';
      }} else {{
        const W = 800, H = 240, pad = 28;
        const vals = pts.map(p => p.inr);
        const mn = Math.min(...vals, 0), mx = Math.max(...vals, 0);
        const span = Math.max(mx - mn, 1);
        const xy = pts.map((p, i) => [
          pad + (i / (pts.length - 1)) * (W - 2 * pad),
          H - pad - ((p.inr - mn) / span) * (H - 2 * pad)
        ]);
        const poly = xy.map(c => c[0].toFixed(1) + "," + c[1].toFixed(1)).join(" ");
        const zeroY = H - pad - ((0 - mn) / span) * (H - 2 * pad);
        const lastColor = vals[vals.length - 1] >= 0 ? "#22c55e" : "#ef4444";
        wrap.innerHTML = `<svg viewBox="0 0 ${{W}} ${{H}}" style="width:100%;height:auto;">
          <line x1="${{pad}}" y1="${{zeroY.toFixed(1)}}" x2="${{W - pad}}" y2="${{zeroY.toFixed(1)}}" stroke="#334155" stroke-dasharray="4,4"/>
          <polyline fill="none" stroke="${{lastColor}}" stroke-width="2.5" points="${{poly}}"/>
          <text x="${{pad}}" y="16" fill="#8b9bb4" font-size="11">Max: ${{fmtInr(mx)}} | Min: ${{fmtInr(mn)}} | Start: ${{pts[0].t}} | End: ${{pts[pts.length-1].t}} IST</text>
        </svg>`;
      }}
      document.getElementById("graphModal").style.display = "flex";
    }}
    function closeGraph() {{ document.getElementById("graphModal").style.display = "none"; }}

    async function pushAlgoConfig(toggleState) {{
      const payload = {{
        algo_enabled: toggleState !== undefined ? toggleState : algoEnabled,
        mtm_mode: document.getElementById("algoMtmMode").value,
        assets: document.getElementById("algoAssets").value,
        min_return_pct: parseFloat(document.getElementById("algoMinReturn").value) || 50,
        liquidity_usage_pct: parseFloat(document.getElementById("algoLiqPct").value) || 50,
        max_alloc_pct: parseFloat(document.getElementById("algoMaxAlloc").value) || 20,
        max_open_trades: parseInt(document.getElementById("algoMaxTrades").value) || 5,
        min_qty: parseFloat(document.getElementById("algoMinQty").value) || 0.01,
        delta_rate: parseFloat(document.getElementById("algoDeltaRate").value) || 85,
        shark_rate: parseFloat(document.getElementById("algoSharkRate").value) || 102,
        short_margin_pct: parseFloat(document.getElementById("algoShortMargin").value) ?? 10,
        slippage_pct: parseFloat(document.getElementById("algoSlippage").value) || 0,
        fee_per_leg_usd: parseFloat(document.getElementById("algoFee").value) || 0,
        hedge_enabled: document.getElementById("algoHedgeEnabled").value === "true",
        hedge_otm_pct: parseFloat(document.getElementById("algoHedgeOtm").value) || 10,
        hedge_max_cost_pct: parseFloat(document.getElementById("algoHedgeCost").value) || 20,
      }};
      const res = await fetch("/api/paper/config", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify(payload)
      }});
      const data = await res.json();
      renderPaper(data.paper);
    }}

    document.getElementById("depositBtn").addEventListener("click", async () => {{
      const amt = parseFloat(document.getElementById("depositAmt").value) || 0;
      const target = document.getElementById("depositTarget").value;
      const res = await fetch("/api/paper/deposit", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{amount_inr: amt, target: target}})
      }});
      const data = await res.json();
      const toast = document.getElementById("toastBanner");
      if (!data.ok) {{
        alert(data.message);
      }} else {{
        toast.style.display = "block";
        toast.textContent = data.message;
        renderPaper(data.paper);
      }}
    }});

    document.getElementById("algoMtmMode").addEventListener("change", () => pushAlgoConfig(algoEnabled));
    document.getElementById("toggleAlgoBtn").addEventListener("click", () => pushAlgoConfig(!algoEnabled));
    document.getElementById("saveAlgoBtn").addEventListener("click", () => pushAlgoConfig(algoEnabled));
    document.getElementById("exportCsvBtn").addEventListener("click", () => {{ window.location.href = "/api/paper/export"; }});
    document.getElementById("resetPaperBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/paper/reset", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{starting_capital_inr: 10000000, shark_split_pct: 75}})
      }});
      const data = await res.json();
      configSynced = false;
      renderPaper(data.paper);
    }});

    tickPaper(false);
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
        <h1>Gold Detector v6</h1>
        <div class="nav">
          <a href="/">1. Live Scanner</a>
          <a href="/paper">2. Paper Trading Algo</a>
          <a href="/live" class="active">3. Live API Vault</a>
        </div>
      </div>
      <div class="status"><span id="vaultBadge">Checking vault...</span></div>
    </header>

    <div id="vaultToast" class="toast"></div>
    <div id="vaultErr" class="error-banner"></div>

    <div class="card" style="max-width:640px;">
      <h3 style="margin-top:0; font-size:16px;">PIN-Protected Exchange API Vault</h3>
      <p style="font-size:12.5px; color:var(--muted);">API keys are stored locally on your Oracle Cloud server in <code>live_vault.json</code> and masked in the UI.</p>
      <div class="controls" style="flex-direction:column; align-items:stretch;">
        <div class="field"><label>Vault PIN (min 4 chars)</label><input id="vPin" type="password" placeholder="Enter PIN" /></div>
        <div class="field"><label>Delta Exchange API Key</label><input id="vDeltaKey" type="text" placeholder="Optional update" /></div>
        <div class="field"><label>Delta Exchange API Secret</label><input id="vDeltaSec" type="password" placeholder="Optional update" /></div>
        <div class="field"><label>Bybit / Shark API Key</label><input id="vBybitKey" type="text" placeholder="Optional update" /></div>
        <div class="field"><label>Bybit / Shark API Secret</label><input id="vBybitSec" type="password" placeholder="Optional update" /></div>
        <button id="saveVaultBtn" class="primary">Save / Update Vault</button>
      </div>
    </div>
  </div>
  <script>
    async function loadVaultStatus() {{
      const res = await fetch("/api/live/status");
      const d = await res.json();
      document.getElementById("vaultBadge").textContent =
        `PIN: ${{d.pin_set ? 'Set' : 'Not Set'}} | Delta: ${{d.delta_configured ? d.delta_key_masked : 'Empty'}} | Bybit: ${{d.bybit_configured ? d.bybit_key_masked : 'Empty'}}`;
    }}
    document.getElementById("saveVaultBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/live/save", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{
          pin: document.getElementById("vPin").value,
          delta_key: document.getElementById("vDeltaKey").value,
          delta_secret: document.getElementById("vDeltaSec").value,
          bybit_key: document.getElementById("vBybitKey").value,
          bybit_secret: document.getElementById("vBybitSec").value,
        }})
      }});
      const d = await res.json();
      const ok = document.getElementById("vaultToast");
      const err = document.getElementById("vaultErr");
      if (d.ok) {{
        err.style.display = "none"; ok.style.display = "block"; ok.textContent = d.message;
        loadVaultStatus();
      }} else {{
        ok.style.display = "none"; err.style.display = "block"; err.textContent = d.message;
      }}
    }});
    loadVaultStatus();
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
    print("Starting Gold Detector v6 on port 8000 ...")
    uvicorn.run(app, host="0.0.0.0", port=8000)
