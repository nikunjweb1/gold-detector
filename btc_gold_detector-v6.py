"""
Gold Detector v6 — Live Scanner, 24/7 Paper Trading Algo & Live API Vault
Compares Delta Exchange India (5:30 PM IST expiry, ₹85/USD) vs. CoinSwitch / Shark / Bybit (1:30 PM IST expiry, ₹102/USDT)
for BTC, ETH, and Gold (XAUT) Call & Put options.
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
import traceback
from typing import Any, Dict, List, Optional, Tuple
import uuid

from fastapi import Body, FastAPI, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
import requests
import uvicorn

app = FastAPI(title="Gold Detector v6 — Scanner, Paper Algo & Live Vault")

@app.exception_handler(Exception)
async def global_json_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    return JSONResponse(
        status_code=500,
        content={
            "ok": False,
            "errors": [f"Server error ({type(exc).__name__}): {exc}"],
            "rows": [],
            "detail": traceback.format_exc(limit=4),
        },
    )

IST_TZ = timezone(timedelta(hours=5, minutes=30))
DIRECT_BYBIT_TICKERS_URL = "https://api.bybit.com/v5/market/tickers"
DEFAULT_BYBIT_PROXY_URL = "https://blue-frog-fe85.nikunjweb1.workers.dev"
DELTA_TICKERS_URL = "https://api.india.delta.exchange/v2/tickers"

PROXY_CONFIG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "proxy_config.json")
LEDGER_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_ledger.json")
VAULT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "live_vault.json")

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json", "User-Agent": "GoldDetectorV6/1.0"})

MONTH_MAP = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

SUPPORTED_ASSETS = ("BTC", "ETH", "XAUT")
ASSET_MIN_QTY = {"BTC": 0.01, "ETH": 0.10, "XAUT": 0.01}

DELTA_RE = re.compile(r"^([CP])-(BTC|ETH|XAUT)-(\d+(?:\.\d+)?)-(\d{6})$")
BYBIT_RE = re.compile(r"^(BTC|ETH|XAUT)-(\d{1,2})([A-Z]{3})(\d{2})-(\d+(?:\.\d+)?)-([CP])(?:-(?:USDT|USDC))?$")


def now_ist_str() -> str:
    return datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M:%S IST")


def safe_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        f = float(val)
        return default if (math.isnan(f) or math.isinf(f)) else f
    except (TypeError, ValueError):
        return default


def asset_min_qty(asset: str) -> float:
    return ASSET_MIN_QTY.get(str(asset).upper(), 0.01)


def delta_multiplier(asset: str) -> float:
    """Delta Exchange contract multiplier: 1000 contracts = 1 BTC; 100 contracts = 1 ETH or 1 XAUT."""
    return 1000.0 if str(asset).upper() == "BTC" else 100.0


def atomic_write_json(path: str, data: Any) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp, path)


def load_bybit_proxy_url() -> str:
    env_url = os.environ.get("BYBIT_PROXY_URL", "").strip()
    if env_url:
        return env_url.rstrip("/")
    if os.path.exists(PROXY_CONFIG_FILE):
        try:
            with open(PROXY_CONFIG_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            u = str(data.get("bybit_proxy_url") or "").strip().rstrip("/")
            if u:
                return u
        except Exception:
            pass
    return DEFAULT_BYBIT_PROXY_URL


def save_bybit_proxy_url(url: str) -> str:
    cleaned = str(url or "").strip().rstrip("/")
    if not cleaned:
        cleaned = DEFAULT_BYBIT_PROXY_URL
    atomic_write_json(PROXY_CONFIG_FILE, {"bybit_proxy_url": cleaned, "updated_at": now_ist_str()})
    return cleaned


def get_bybit_tickers_url() -> str:
    proxy = load_bybit_proxy_url()
    if not proxy:
        return DIRECT_BYBIT_TICKERS_URL
    if proxy.endswith("/v5/market/tickers"):
        return proxy
    return proxy + "/v5/market/tickers"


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


def calc_exchange_fee_usd(
    exchange: str,
    spot_price: float,
    option_price: float,
    qty: float,
    is_settlement: bool = False,
) -> float:
    """
    Real exchange fee model:
    - OTM expiry (option_price <= 0 on settlement) = $0.00
    - Delta India: 0.015% of Spot notional, capped at 3.5% of option price (+18% GST)
    - Shark/CoinSwitch/Bybit: 0.012% of Spot notional, capped at 7% of option price (+18% GST)
    - Fallback if spot_price <= 0: cap % of option price (+18% GST)
    """
    if qty <= 0 or option_price <= 0:
        return 0.0
    ex = str(exchange).upper()
    if "DELTA" in ex:
        notional_pct = 0.00015
        cap_pct = 0.035
    else:
        notional_pct = 0.00012
        cap_pct = 0.070

    if spot_price > 0:
        raw_per_unit = min(notional_pct * spot_price, cap_pct * option_price)
    else:
        raw_per_unit = cap_pct * option_price
    return round(raw_per_unit * qty * 1.18, 4)


def calc_short_margin_inr(
    sell_price_usd: float,
    qty: float,
    shark_rate: float,
    spot_price: float,
    short_margin_spot_pct: float = 10.0,
) -> float:
    """
    Spot-aware short option margin:
    max(1.5x option premium, short_margin_spot_pct% of Spot notional, ₹500 min floor)
    """
    prem_margin = sell_price_usd * qty * shark_rate * 1.5
    spot_margin = (spot_price * (max(0.0, short_margin_spot_pct) / 100.0) * qty * shark_rate) if spot_price > 0 else 0.0
    return round(max(prem_margin, spot_margin, 500.0), 2)


def calculate_dynamic_trade_size(
    asset: str,
    delta_contracts_avail: float,
    bybit_units_avail: float,
    buy_price_usd: float,
    sell_price_usd: float,
    spot_price: float,
    liquidity_usage_pct: float,
    min_qty: float,
    max_trade_inr: float,
    delta_rate: float,
    shark_rate: float,
    short_margin_spot_pct: float = 10.0,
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

    eff_min_qty = max(float(min_qty), asset_min_qty(asset))
    raw_qty = bottleneck * (max(1.0, min(100.0, liquidity_usage_pct)) / 100.0)

    unit_fee_d = calc_exchange_fee_usd("DELTA", spot_price, buy_price_usd, 1.0)
    unit_buy_inr = (buy_price_usd + unit_fee_d) * delta_rate
    unit_spot_margin = (spot_price * (max(0.0, short_margin_spot_pct) / 100.0) * shark_rate) if spot_price > 0 else 0.0
    unit_margin_inr = max(sell_price_usd * shark_rate * 1.5, unit_spot_margin, 1.0)
    unit_capital_inr = unit_buy_inr + unit_margin_inr

    max_qty_by_cap = max_trade_inr / unit_capital_inr if unit_capital_inr > 0 else 0.0
    if max_trade_inr < (500.0 + unit_buy_inr * eff_min_qty):
        max_qty_by_cap = 0.0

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
        "effective_min_qty": eff_min_qty,
    }


def compute_trade_breakdown(
    qty: float,
    buy_price_usd: float,
    sell_price_usd: float,
    spot_price: float = 0.0,
    delta_rate: float = 85.0,
    shark_rate: float = 102.0,
    buy_exchange: str = "Delta",
    sell_exchange: str = "CoinSwitch / Bybit",
) -> Dict[str, float]:
    buy_gross_usd = buy_price_usd * qty
    sell_gross_usd = sell_price_usd * qty
    fee_buy_usd = calc_exchange_fee_usd(buy_exchange, spot_price, buy_price_usd, qty)
    fee_sell_usd = calc_exchange_fee_usd(sell_exchange, spot_price, sell_price_usd, qty)
    total_fees_usd = fee_buy_usd + fee_sell_usd

    gross_spread_usd = sell_gross_usd - buy_gross_usd
    net_profit_usd = gross_spread_usd - total_fees_usd

    buy_rate = delta_rate if "DELTA" in buy_exchange.upper() else shark_rate
    sell_rate = shark_rate if "DELTA" not in sell_exchange.upper() else delta_rate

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
        "fee_delta_usd": round(fee_buy_usd, 4),
        "fee_shark_usd": round(fee_sell_usd, 4),
        "total_fees_usd": round(total_fees_usd, 4),
        "gross_spread_usd": round(gross_spread_usd, 2),
        "net_profit_usd": round(net_profit_usd, 2),
        "buy_gross_inr": round(buy_gross_inr, 2),
        "sell_gross_inr": round(sell_gross_inr, 2),
        "fee_delta_inr": round(fee_buy_inr, 2),
        "fee_shark_inr": round(fee_sell_inr, 2),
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
    max_trade_inr: float = 2000000.0,
    delta_rate: float = 85.0,
    shark_rate: float = 102.0,
    short_margin_spot_pct: float = 10.0,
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

        try:
            exp_dt = datetime.strptime(expiry_iso, "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
            if now_utc >= exp_dt:
                continue
        except ValueError:
            pass

        d = delta_map[key]
        b = bybit_map[key]
        spot = safe_float(d.get("spot")) or safe_float(b.get("spot"))

        if direction in ("SELL_COINSWITCH_BUY_DELTA", "SELL_SHARK_BUY_DELTA"):
            buy_ex = "Delta"
            sell_ex = "CoinSwitch / Bybit"
            buy_price = safe_float(d.get("ask"))
            delta_avail = safe_float(d.get("ask_size"))
            sell_price = safe_float(b.get("bid"))
            bybit_avail = safe_float(b.get("bid_size"))
            early_buy_exit = safe_float(d.get("bid"))
            early_sell_exit = safe_float(b.get("ask"))
        else:
            buy_ex = "CoinSwitch / Bybit"
            sell_ex = "Delta"
            buy_price = safe_float(b.get("ask"))
            bybit_avail = safe_float(b.get("ask_size"))
            sell_price = safe_float(d.get("bid"))
            delta_avail = safe_float(d.get("bid_size"))
            early_buy_exit = safe_float(b.get("bid"))
            early_sell_exit = safe_float(d.get("ask"))

        if only_liquid and (buy_price <= 0 or sell_price <= 0 or delta_avail <= 0 or bybit_avail <= 0):
            continue
        if buy_price <= 0:
            continue

        spread_usd = sell_price - buy_price
        video_return_pct = (spread_usd / buy_price) * 100.0

        sizing = calculate_dynamic_trade_size(
            asset=asset,
            delta_contracts_avail=delta_avail,
            bybit_units_avail=bybit_avail,
            buy_price_usd=buy_price,
            sell_price_usd=sell_price,
            spot_price=spot,
            liquidity_usage_pct=liquidity_usage_pct,
            min_qty=min_qty,
            max_trade_inr=max_trade_inr,
            delta_rate=delta_rate,
            shark_rate=shark_rate,
            short_margin_spot_pct=short_margin_spot_pct,
        )

        ref_qty = sizing["suggested_qty"] if sizing["suggested_qty"] > 0 else sizing["effective_min_qty"]
        bd = compute_trade_breakdown(ref_qty, buy_price, sell_price, spot, delta_rate, shark_rate, buy_ex, sell_ex)
        ref_margin_inr = calc_short_margin_inr(sell_price, ref_qty, shark_rate, spot, short_margin_spot_pct)
        ref_traded_inr = bd["buy_total_inr"] + ref_margin_inr

        decay_roi_pct = (bd["net_profit_inr"] / ref_traded_inr * 100.0) if ref_traded_inr > 0 else 0.0

        exit_fee_d = calc_exchange_fee_usd(buy_ex, spot, early_buy_exit, ref_qty) * (delta_rate if "DELTA" in buy_ex.upper() else shark_rate)
        exit_fee_s = calc_exchange_fee_usd(sell_ex, spot, early_sell_exit, ref_qty) * (shark_rate if "DELTA" not in sell_ex.upper() else delta_rate)
        early_buy_proceeds_inr = (early_buy_exit * ref_qty * (delta_rate if "DELTA" in buy_ex.upper() else shark_rate)) - exit_fee_d
        early_sell_buyback_inr = (early_sell_exit * ref_qty * (shark_rate if "DELTA" not in sell_ex.upper() else delta_rate)) + exit_fee_s
        worst_pnl_inr = (early_buy_proceeds_inr - bd["buy_total_inr"]) + (bd["sell_net_inr"] - early_sell_buyback_inr)
        worst_roi_pct = (worst_pnl_inr / ref_traded_inr * 100.0) if ref_traded_inr > 0 else 0.0

        basis = str(roi_basis or "VIDEO").upper()
        if basis == "WORST_CASE":
            active_ret = worst_roi_pct
        elif basis == "DECAY_ROI":
            active_ret = decay_roi_pct
        else:
            active_ret = video_return_pct

        if active_ret < min_return_pct:
            continue

        rows.append({
            "asset": asset,
            "type": opt_label,
            "strike": strike,
            "expiry": expiry_iso,
            "delta_symbol": d.get("symbol", ""),
            "bybit_symbol": b.get("symbol", ""),
            "delta_bid": safe_float(d.get("bid")),
            "delta_ask": safe_float(d.get("ask")),
            "delta_mark": safe_float(d.get("mark")),
            "delta_ask_size": safe_float(d.get("ask_size")),
            "bybit_bid": safe_float(b.get("bid")),
            "bybit_ask": safe_float(b.get("ask")),
            "bybit_mark": safe_float(b.get("mark")),
            "bybit_bid_size": safe_float(b.get("bid_size")),
            "buy_exchange": buy_ex,
            "sell_exchange": sell_ex,
            "buy_price": round(buy_price, 2),
            "sell_price": round(sell_price, 2),
            "spread_usd": round(spread_usd, 2),
            "return_pct": round(video_return_pct, 2),
            "decay_roi_pct": round(decay_roi_pct, 2),
            "worst_roi_pct": round(worst_roi_pct, 2),
            "active_return_pct": round(active_ret, 2),
            "spot": round(spot, 2),
            **sizing,
        })

    rows.sort(key=lambda r: r["active_return_pct"], reverse=True)
    return rows

class PaperTradingEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self._last_disk_save = 0.0
        self.starting_capital_inr = 10000000.0
        self.total_deposited_inr = 0.0
        self.algo_enabled = False
        self.delta_cash_inr = 2500000.0
        self.shark_cash_inr = 7500000.0
        self.config: Dict[str, Any] = self._default_config()
        self.open_positions: List[Dict[str, Any]] = []
        self.closed_trades: List[Dict[str, Any]] = []
        if not self._load_ledger():
            self.reset(starting_capital_inr=10000000.0, save=True)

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
            "mtm_mode": "MARK",
            "short_margin_spot_pct": 10.0,
            "slippage_pct": 0.0,
            "hedge_enabled": False,
            "hedge_otm_dist_pct": 10.0,
            "hedge_max_cost_pct": 20.0,
        }

    def _migrate_ledger_locked(self) -> None:
        defaults = self._default_config()
        if not isinstance(self.config, dict):
            self.config = dict(defaults)
        for k, v in defaults.items():
            if k not in self.config or self.config[k] is None:
                self.config[k] = v

        d_rate_def = safe_float(self.config.get("delta_rate"), 85.0)
        s_rate_def = safe_float(self.config.get("shark_rate"), 102.0)

        clean_open: List[Dict[str, Any]] = []
        for pos in (self.open_positions or []):
            if not isinstance(pos, dict):
                continue
            qty = safe_float(pos.get("qty"), 0.01)
            asset = str(pos.get("asset") or "BTC").upper()
            pos["asset"] = asset
            pos.setdefault("id", str(uuid.uuid4())[:8])
            pos.setdefault("opened_at", now_ist_str())
            pos.setdefault("mode", "AUTO")
            pos.setdefault("type", "CALL")
            pos["strike"] = safe_float(pos.get("strike"), 0.0)
            pos.setdefault("expiry", datetime.now(timezone.utc).strftime("%Y-%m-%d"))
            pos["qty"] = qty
            pos.setdefault("delta_lots", int(round(qty * delta_multiplier(asset))))
            pos.setdefault("cs_lots", int(round((qty * delta_multiplier(asset)) / 10.0)))
            pos["entry_buy_usd"] = safe_float(pos.get("entry_buy_usd"), 0.0)
            pos["entry_sell_usd"] = safe_float(pos.get("entry_sell_usd"), 0.0)
            pos.setdefault("delta_rate", d_rate_def)
            pos.setdefault("shark_rate", s_rate_def)
            pos.setdefault("buy_cost_inr", round(pos["entry_buy_usd"] * qty * pos["delta_rate"], 2))
            pos.setdefault("sell_credit_inr", round(pos["entry_sell_usd"] * qty * pos["shark_rate"], 2))
            pos.setdefault("margin_locked_inr", round(max(pos["entry_sell_usd"] * qty * pos["shark_rate"] * 1.5, 500.0), 2))
            pos.setdefault("traded_amount_inr", round(pos["buy_cost_inr"] + pos["margin_locked_inr"], 2))
            pos.setdefault("traded_amount_usd", round((pos["buy_cost_inr"] / max(1.0, pos["delta_rate"])) + (pos["margin_locked_inr"] / max(1.0, pos["shark_rate"])), 2))
            pos.setdefault("entry_fees_usd", 0.0)
            pos.setdefault("entry_fees_inr", 0.0)
            pos.setdefault("expected_profit_usd", 0.0)
            pos.setdefault("expected_profit_inr", 0.0)
            pos.setdefault("fx_bonus_inr", 0.0)
            pos.setdefault("return_pct_entry", 0.0)
            pos.setdefault("liquidity_tier", "MODERATE")
            pos.setdefault("bottleneck_units", qty)
            pos.setdefault("live_spot", 0.0)
            pos.setdefault("current_delta_bid", pos["entry_buy_usd"])
            pos.setdefault("current_bybit_ask", pos["entry_sell_usd"])
            pos.setdefault("current_delta_mark", pos["entry_buy_usd"])
            pos.setdefault("current_bybit_mark", pos["entry_sell_usd"])
            pos.setdefault("short_decayed", False)
            pos.setdefault("short_settled_usd", 0.0)
            pos.setdefault("short_settlement_inr", 0.0)
            pos.setdefault("short_exit_fee_inr", 0.0)
            pos.setdefault("hedge_info", None)
            pos.setdefault("unrealized_inr", 0.0)
            pos.setdefault("unrealized_usd", 0.0)
            pos.setdefault("unrealized_roi_pct", 0.0)
            pos.setdefault("alt_unrealized_inr", 0.0)
            pos.setdefault("alt_unrealized_usd", 0.0)
            pos.setdefault("alt_unrealized_roi_pct", 0.0)
            pos.setdefault("mae_inr", 0.0)
            pos.setdefault("mfe_inr", 0.0)
            if not isinstance(pos.get("pnl_history"), list):
                pos["pnl_history"] = []
            clean_open.append(pos)
        self.open_positions = clean_open

        clean_closed: List[Dict[str, Any]] = []
        for t in (self.closed_trades or []):
            if not isinstance(t, dict):
                continue
            t.setdefault("id", str(uuid.uuid4())[:8])
            t.setdefault("opened_at", "")
            t.setdefault("closed_at", "")
            t.setdefault("reason", "CLOSED")
            t.setdefault("mode", "AUTO")
            t.setdefault("asset", "BTC")
            t.setdefault("type", "CALL")
            t["strike"] = safe_float(t.get("strike"), 0.0)
            t.setdefault("expiry", "")
            t["qty"] = safe_float(t.get("qty"), 0.0)
            t["entry_buy_usd"] = safe_float(t.get("entry_buy_usd"), 0.0)
            t["entry_sell_usd"] = safe_float(t.get("entry_sell_usd"), 0.0)
            t["exit_delta_usd"] = safe_float(t.get("exit_delta_usd"), 0.0)
            t["exit_shark_usd"] = safe_float(t.get("exit_shark_usd"), 0.0)
            t["total_fees_usd"] = safe_float(t.get("total_fees_usd"), 0.0)
            t["realized_usd"] = safe_float(t.get("realized_usd"), 0.0)
            t["realized_inr"] = safe_float(t.get("realized_inr"), 0.0)
            t.setdefault("buy_cost_inr", 0.0)
            t.setdefault("margin_locked_inr", 0.0)
            t.setdefault("traded_amount_inr", round(safe_float(t.get("buy_cost_inr")) + safe_float(t.get("margin_locked_inr")), 2))
            t.setdefault("traded_amount_usd", 0.0)
            t.setdefault("roi_pct", round((t["realized_inr"] / t["traded_amount_inr"] * 100.0), 2) if t["traded_amount_inr"] > 0 else 0.0)
            t.setdefault("mae_inr", 0.0)
            t.setdefault("mfe_inr", 0.0)
            if not isinstance(t.get("pnl_history"), list):
                t["pnl_history"] = []
            clean_closed.append(t)
        self.closed_trades = clean_closed

    def _load_ledger(self) -> bool:
        if not os.path.exists(LEDGER_FILE):
            return False
        try:
            with open(LEDGER_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.starting_capital_inr = safe_float(data.get("starting_capital_inr"), 10000000.0)
            self.total_deposited_inr = safe_float(data.get("total_deposited_inr"), 0.0)
            self.algo_enabled = bool(data.get("algo_enabled", False))
            self.delta_cash_inr = safe_float(data.get("delta_cash_inr"), 2500000.0)
            self.shark_cash_inr = safe_float(data.get("shark_cash_inr"), 7500000.0)
            if isinstance(data.get("config"), dict):
                self.config.update(data["config"])
            self.open_positions = data.get("open_positions") or []
            self.closed_trades = data.get("closed_trades") or []
            self._migrate_ledger_locked()
            return True
        except Exception:
            return False

    def _save_ledger_locked(self, force: bool = False) -> None:
        now_ts = time.time()
        if not force and (now_ts - self._last_disk_save) < 15.0:
            return
        try:
            payload = {
                "starting_capital_inr": self.starting_capital_inr,
                "total_deposited_inr": self.total_deposited_inr,
                "algo_enabled": self.algo_enabled,
                "delta_cash_inr": self.delta_cash_inr,
                "shark_cash_inr": self.shark_cash_inr,
                "config": self.config,
                "open_positions": self.open_positions,
                "closed_trades": self.closed_trades[:100],
                "saved_at": now_ist_str(),
            }
            atomic_write_json(LEDGER_FILE, payload)
            self._last_disk_save = now_ts
        except Exception:
            pass

    def reset(self, starting_capital_inr: float = 10000000.0, save: bool = True) -> None:
        with self.lock:
            cap = max(1000.0, float(starting_capital_inr))
            delta_part = round(cap * 0.25, 2)
            shark_part = round(cap - delta_part, 2)
            self.algo_enabled = False
            self.starting_capital_inr = cap
            self.total_deposited_inr = 0.0
            self.delta_cash_inr = delta_part
            self.shark_cash_inr = shark_part
            self.config = self._default_config()
            self.open_positions = []
            self.closed_trades = []
            if save:
                self._save_ledger_locked(force=True)

    def deposit_virtual_money(self, amount_inr: float, target: str = "SHARK") -> Tuple[bool, str]:
        amt = safe_float(amount_inr, 0.0)
        if amt <= 0:
            return False, "Deposit amount must be greater than ₹0."
        tgt = str(target or "SHARK").upper()
        with self.lock:
            if tgt == "DELTA":
                self.delta_cash_inr = round(self.delta_cash_inr + amt, 2)
            elif tgt == "SPLIT":
                d_add = round(amt * 0.25, 2)
                s_add = round(amt - d_add, 2)
                self.delta_cash_inr = round(self.delta_cash_inr + d_add, 2)
                self.shark_cash_inr = round(self.shark_cash_inr + s_add, 2)
            else:
                self.shark_cash_inr = round(self.shark_cash_inr + amt, 2)
            self.total_deposited_inr = round(self.total_deposited_inr + amt, 2)
            self._save_ledger_locked(force=True)
            return True, f"Added ₹{amt:,.0f} virtual capital ({tgt})."

    def _recompute_all_mtm_locked(self) -> None:
        for pos in self.open_positions:
            self._refresh_pos_mtm_fields_locked(pos)

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "assets", "min_return_pct", "max_open_trades", "liquidity_usage_pct",
                "min_qty", "max_alloc_pct", "delta_rate", "shark_rate", "mtm_mode",
                "short_margin_spot_pct", "slippage_pct",
                "hedge_enabled", "hedge_otm_dist_pct", "hedge_max_cost_pct",
            ):
                if k in updates and updates[k] is not None:
                    if k == "assets":
                        self.config[k] = str(updates[k]).upper()
                    elif k == "mtm_mode":
                        m = str(updates[k]).upper()
                        self.config[k] = m if m in ("MARK", "WORST_CASE") else "MARK"
                    elif k == "max_open_trades":
                        self.config[k] = max(1, int(updates[k]))
                    elif k == "hedge_enabled":
                        self.config[k] = bool(updates[k])
                    else:
                        self.config[k] = float(updates[k])
            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])
            self._recompute_all_mtm_locked()
            self._save_ledger_locked(force=True)
            return dict(self.config)

    def _calc_mtm_pair(self, pos: Dict[str, Any], use_worst: bool) -> Tuple[float, float, float]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        spot = safe_float(pos.get("live_spot"))

        d_price = safe_float(pos.get("current_delta_bid")) if use_worst else (safe_float(pos.get("current_delta_mark")) or safe_float(pos.get("current_delta_bid")))
        b_price = safe_float(pos.get("current_bybit_ask")) if use_worst else (safe_float(pos.get("current_bybit_mark")) or safe_float(pos.get("current_bybit_ask")))

        if use_worst:
            d_exit_fee_usd = calc_exchange_fee_usd("DELTA", spot, d_price, qty)
            delta_mtm_inr = (d_price * qty * d_rate) - (d_exit_fee_usd * d_rate) - pos["buy_cost_inr"]
            delta_mtm_usd = (d_price - pos["entry_buy_usd"]) * qty - d_exit_fee_usd
        else:
            delta_mtm_inr = (d_price * qty * d_rate) - pos["buy_cost_inr"]
            delta_mtm_usd = (d_price - pos["entry_buy_usd"]) * qty

        if pos.get("short_decayed"):
            s_settled = safe_float(pos.get("short_settled_usd"))
            shark_mtm_inr = pos["sell_credit_inr"] - safe_float(pos.get("short_settlement_inr"))
            shark_mtm_usd = (pos["entry_sell_usd"] - s_settled) * qty - (safe_float(pos.get("short_exit_fee_inr")) / max(1.0, s_rate))
        else:
            if use_worst:
                s_exit_fee_usd = calc_exchange_fee_usd("SHARK", spot, b_price, qty)
                shark_mtm_inr = pos["sell_credit_inr"] - ((b_price * qty * s_rate) + (s_exit_fee_usd * s_rate))
                shark_mtm_usd = (pos["entry_sell_usd"] - b_price) * qty - s_exit_fee_usd
            else:
                shark_mtm_inr = pos["sell_credit_inr"] - (b_price * qty * s_rate)
                shark_mtm_usd = (pos["entry_sell_usd"] - b_price) * qty

        entry_fee_d = safe_float(pos.get("entry_fees_usd")) / 2.0
        mtm_inr = round(delta_mtm_inr + shark_mtm_inr, 2)
        mtm_usd = round(delta_mtm_usd + shark_mtm_usd - safe_float(pos.get("entry_fees_usd")), 2)
        traded_inr = safe_float(pos.get("traded_amount_inr"), 1.0)
        roi_pct = round((mtm_inr / traded_inr) * 100.0, 2) if traded_inr > 0 else 0.0
        return mtm_inr, mtm_usd, roi_pct

    def _refresh_pos_mtm_fields_locked(self, pos: Dict[str, Any]) -> None:
        is_worst = (str(self.config.get("mtm_mode", "MARK")).upper() == "WORST_CASE")
        u_inr, u_usd, u_roi = self._calc_mtm_pair(pos, is_worst)
        alt_inr, alt_usd, alt_roi = self._calc_mtm_pair(pos, not is_worst)
        pos["unrealized_inr"] = u_inr
        pos["unrealized_usd"] = u_usd
        pos["unrealized_roi_pct"] = u_roi
        pos["alt_unrealized_inr"] = alt_inr
        pos["alt_unrealized_usd"] = alt_usd
        pos["alt_unrealized_roi_pct"] = alt_roi

    def _find_hedge_wing_locked(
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
        spread = max(0.01, float(row["spread_usd"]))
        target_dist = float(self.config.get("hedge_otm_dist_pct", 10.0)) / 100.0
        max_cost = spread * (float(self.config.get("hedge_max_cost_pct", 20.0)) / 100.0)
        target_strike = short_strike * (1.0 + target_dist) if opt_code == "C" else short_strike * (1.0 - target_dist)

        candidates: List[Tuple[float, float, float]] = []
        for k, q in bybit_map.items():
            if k[0] == asset and k[1] == opt_code and k[2] == expiry:
                st = float(k[3])
                ask = safe_float(q.get("ask"))
                if ask <= 0:
                    continue
                if (opt_code == "C" and st > short_strike) or (opt_code == "P" and st < short_strike):
                    candidates.append((st, ask, abs(st - target_strike)))
        if not candidates:
            return None
        within_budget = [c for c in candidates if c[1] <= max_cost]
        chosen = min(within_budget, key=lambda x: x[2]) if within_budget else min(candidates, key=lambda x: x[1])
        return {
            "strike": chosen[0],
            "ask_usd": round(chosen[1], 2),
            "wing_width": round(abs(chosen[0] - short_strike), 2),
        }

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
        spot = safe_float(row.get("spot"))
        slip_pct = max(0.0, float(self.config.get("slippage_pct", 0.0))) / 100.0
        spot_margin_pct = max(0.0, float(self.config.get("short_margin_spot_pct", 10.0)))

        raw_buy = float(row["buy_price"])
        raw_sell = float(row["sell_price"])
        buy_price = round(raw_buy * (1.0 + slip_pct), 4)
        sell_price = round(max(0.01, raw_sell * (1.0 - slip_pct)), 4)

        breakdown = compute_trade_breakdown(qty, buy_price, sell_price, spot, d_rate, s_rate)
        if breakdown["net_profit_inr"] <= 0:
            return None

        buy_cost_inr = breakdown["buy_total_inr"]
        sell_credit_inr = breakdown["sell_net_inr"]
        margin_locked_inr = calc_short_margin_inr(sell_price, qty, s_rate, spot, spot_margin_pct)
        traded_amount_inr = round(buy_cost_inr + margin_locked_inr, 2)
        traded_amount_usd = round((buy_cost_inr / max(1.0, d_rate)) + (margin_locked_inr / max(1.0, s_rate)), 2)

        if buy_cost_inr > self.delta_cash_inr or margin_locked_inr > self.shark_cash_inr:
            return None

        self.delta_cash_inr = round(self.delta_cash_inr - buy_cost_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr - margin_locked_inr, 2)

        cur_d_bid = safe_float(row.get("delta_bid"))
        cur_b_ask = safe_float(row.get("bybit_ask")) or sell_price
        cur_d_mark = safe_float(row.get("delta_mark")) or buy_price
        cur_b_mark = safe_float(row.get("bybit_mark")) or sell_price
        hedge_info = self._find_hedge_wing_locked(row, bybit_map) if bybit_map else None

        pos: Dict[str, Any] = {
            "id": str(uuid.uuid4())[:8],
            "opened_at": now_ist_str(),
            "mode": source_mode,
            "asset": row["asset"],
            "type": row["type"],
            "strike": float(row["strike"]),
            "expiry": row["expiry"],
            "qty": qty,
            "delta_lots": int(round(qty * delta_multiplier(row["asset"]))),
            "cs_lots": int(round((qty * delta_multiplier(row["asset"])) / 10.0)),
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
            "entry_fees_usd": breakdown["total_fees_usd"],
            "entry_fees_inr": breakdown["total_fees_inr"],
            "buy_cost_inr": buy_cost_inr,
            "sell_credit_inr": sell_credit_inr,
            "margin_locked_inr": margin_locked_inr,
            "traded_amount_inr": traded_amount_inr,
            "traded_amount_usd": traded_amount_usd,
            "live_spot": spot,
            "current_delta_bid": cur_d_bid,
            "current_bybit_ask": cur_b_ask,
            "current_delta_mark": cur_d_mark,
            "current_bybit_mark": cur_b_mark,
            "short_decayed": False,
            "short_settled_usd": 0.0,
            "short_settlement_inr": 0.0,
            "short_exit_fee_inr": 0.0,
            "hedge_info": hedge_info,
            "unrealized_inr": 0.0,
            "unrealized_usd": 0.0,
            "unrealized_roi_pct": 0.0,
            "alt_unrealized_inr": 0.0,
            "alt_unrealized_usd": 0.0,
            "alt_unrealized_roi_pct": 0.0,
            "mae_inr": 0.0,
            "mfe_inr": 0.0,
            "pnl_history": [],
        }
        self._refresh_pos_mtm_fields_locked(pos)
        pos["mae_inr"] = min(0.0, pos["unrealized_inr"])
        pos["mfe_inr"] = max(0.0, pos["unrealized_inr"])
        pos["pnl_history"].append({
            "t": datetime.now(IST_TZ).strftime("%H:%M:%S"),
            "pnl_inr": pos["unrealized_inr"],
            "d_bid": cur_d_bid,
            "b_ask": cur_b_ask,
        })
        self.open_positions.append(pos)
        self._save_ledger_locked(force=True)
        return pos

    def open_manual_trade(self, row: Dict[str, Any], qty: Optional[float] = None) -> Tuple[Optional[Dict[str, Any]], str]:
        with self.lock:
            use_qty = float(qty) if (qty is not None and float(qty) > 0) else float(row.get("suggested_qty") or 0.0)
            if use_qty <= 0:
                return None, "Insufficient liquidity or capital for minimum trade size."
            pos = self._open_trade_locked(row, use_qty, source_mode="MANUAL")
            if pos is None:
                return None, "Insufficient cash/margin (or net profit <= ₹0 after real fees)."
            return pos, "OK"

    def _settle_short_leg_locked(self, pos: Dict[str, Any], intrinsic_usd: float, spot: float) -> None:
        if pos.get("short_decayed"):
            return
        qty = pos["qty"]
        s_rate = pos["shark_rate"]
        fee_usd = calc_exchange_fee_usd("SHARK", spot, intrinsic_usd, qty, is_settlement=True) if intrinsic_usd > 0 else 0.0
        fee_inr = round(fee_usd * s_rate, 2)
        settlement_inr = round((intrinsic_usd * qty * s_rate) + fee_inr, 2)

        self.shark_cash_inr = round(self.shark_cash_inr + pos["margin_locked_inr"] + pos["sell_credit_inr"] - settlement_inr, 2)
        pos["short_decayed"] = True
        pos["short_settled_usd"] = round(intrinsic_usd, 4)
        pos["short_settlement_inr"] = settlement_inr
        pos["short_exit_fee_inr"] = fee_inr

    def _close_position_locked(
        self,
        pos: Dict[str, Any],
        delta_exit_usd: float,
        shark_exit_usd: float,
        reason: str,
        is_delta_expiry: bool = False,
        is_manual_early: bool = False,
    ) -> Dict[str, Any]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        spot = safe_float(pos.get("live_spot"))

        if is_delta_expiry:
            delta_exit_fee_usd = calc_exchange_fee_usd("DELTA", spot, delta_exit_usd, qty, is_settlement=True) if delta_exit_usd > 0 else 0.0
        elif is_manual_early:
            delta_exit_fee_usd = calc_exchange_fee_usd("DELTA", spot, delta_exit_usd, qty)
        else:
            delta_exit_fee_usd = 0.0

        delta_exit_fee_inr = round(delta_exit_fee_usd * d_rate, 2)
        delta_proceeds_inr = round((delta_exit_usd * qty * d_rate) - delta_exit_fee_inr, 2)
        self.delta_cash_inr = round(self.delta_cash_inr + delta_proceeds_inr, 2)

        if pos.get("short_decayed"):
            shark_exit_usd = safe_float(pos.get("short_settled_usd"))
            shark_exit_fee_inr = safe_float(pos.get("short_exit_fee_inr"))
            shark_exit_fee_usd = round(shark_exit_fee_inr / max(1.0, s_rate), 4)
            shark_buyback_inr = safe_float(pos.get("short_settlement_inr"))
        else:
            shark_exit_fee_usd = calc_exchange_fee_usd("SHARK", spot, shark_exit_usd, qty) if (is_manual_early and shark_exit_usd > 0) else 0.0
            shark_exit_fee_inr = round(shark_exit_fee_usd * s_rate, 2)
            shark_buyback_inr = round((shark_exit_usd * qty * s_rate) + shark_exit_fee_inr, 2)
            self.shark_cash_inr = round(self.shark_cash_inr + pos["margin_locked_inr"] + pos["sell_credit_inr"] - shark_buyback_inr, 2)

        realized_inr = round((delta_proceeds_inr - pos["buy_cost_inr"]) + (pos["sell_credit_inr"] - shark_buyback_inr), 2)
        total_fees_usd = round(safe_float(pos.get("entry_fees_usd")) + delta_exit_fee_usd + shark_exit_fee_usd, 4)
        realized_usd = round(
            (delta_exit_usd - pos["entry_buy_usd"]) * qty
            + (pos["entry_sell_usd"] - shark_exit_usd) * qty
            - total_fees_usd,
            2,
        )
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
            "exit_shark_usd": round(shark_exit_usd, 2),
            "total_fees_usd": round(total_fees_usd, 2),
            "buy_cost_inr": pos["buy_cost_inr"],
            "margin_locked_inr": pos["margin_locked_inr"],
            "traded_amount_inr": traded_inr,
            "traded_amount_usd": pos.get("traded_amount_usd", 0.0),
            "roi_pct": roi_pct,
            "realized_usd": realized_usd,
            "realized_inr": realized_inr,
            "mae_inr": pos.get("mae_inr", 0.0),
            "mfe_inr": pos.get("mfe_inr", 0.0),
            "pnl_history": pos.get("pnl_history", []),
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
                        delta_exit_usd=safe_float(pos.get("current_delta_bid")),
                        shark_exit_usd=safe_float(pos.get("current_bybit_ask")) or pos["entry_sell_usd"],
                        reason="MANUAL_CLOSE",
                        is_delta_expiry=False,
                        is_manual_early=True,
                    )
            return None

    def get_trade_history(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for pos in self.open_positions:
                if pos["id"] == trade_id:
                    return dict(pos)
            for t in self.closed_trades:
                if t["id"] == trade_id:
                    return dict(t)
            return None

    def process_tick(
        self,
        delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
        bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
    ) -> None:
        now_utc = datetime.now(timezone.utc)
        now_ist = datetime.now(IST_TZ).strftime("%H:%M:%S")
        with self.lock:
            remaining: List[Dict[str, Any]] = []
            for pos in self.open_positions:
                opt_code = "C" if pos["type"] == "CALL" else "P"
                key = (pos["asset"], opt_code, pos["expiry"], float(pos["strike"]))
                d_quote = delta_map.get(key)
                b_quote = bybit_map.get(key)

                if d_quote is not None:
                    pos["current_delta_bid"] = safe_float(d_quote.get("bid"), 0.0)
                    if safe_float(d_quote.get("mark")) > 0:
                        pos["current_delta_mark"] = safe_float(d_quote.get("mark"))
                if b_quote is not None:
                    if safe_float(b_quote.get("ask")) > 0:
                        pos["current_bybit_ask"] = safe_float(b_quote.get("ask"))
                    if safe_float(b_quote.get("mark")) > 0:
                        pos["current_bybit_mark"] = safe_float(b_quote.get("mark"))

                live_spot = safe_float((b_quote or {}).get("spot")) or safe_float((d_quote or {}).get("spot"))
                if live_spot > 0:
                    pos["live_spot"] = live_spot
                else:
                    live_spot = safe_float(pos.get("live_spot"))

                try:
                    shark_exp_utc = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                    delta_exp_utc = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=12, minute=0, tzinfo=timezone.utc)
                except ValueError:
                    shark_exp_utc = now_utc + timedelta(days=1)
                    delta_exp_utc = now_utc + timedelta(days=1)

                if (not pos.get("short_decayed")) and now_utc >= shark_exp_utc and live_spot > 0:
                    short_intrinsic = max(0.0, live_spot - pos["strike"]) if pos["type"] == "CALL" else max(0.0, pos["strike"] - live_spot)
                    self._settle_short_leg_locked(pos, short_intrinsic, live_spot)

                if pos.get("short_decayed") and now_utc >= delta_exp_utc and live_spot > 0:
                    delta_intrinsic = max(0.0, live_spot - pos["strike"]) if pos["type"] == "CALL" else max(0.0, pos["strike"] - live_spot)
                    self._close_position_locked(
                        pos,
                        delta_exit_usd=delta_intrinsic,
                        shark_exit_usd=safe_float(pos.get("short_settled_usd")),
                        reason="AUTO_DECAY_1:30PM_&_5:30PM_IST",
                        is_delta_expiry=True,
                        is_manual_early=False,
                    )
                    continue

                self._refresh_pos_mtm_fields_locked(pos)
                pos["mae_inr"] = round(min(safe_float(pos.get("mae_inr")), pos["unrealized_inr"]), 2)
                pos["mfe_inr"] = round(max(safe_float(pos.get("mfe_inr")), pos["unrealized_inr"]), 2)
                hist = pos.get("pnl_history") or []
                if not hist or hist[-1].get("t") != now_ist:
                    hist.append({
                        "t": now_ist,
                        "pnl_inr": pos["unrealized_inr"],
                        "d_bid": pos["current_delta_bid"],
                        "b_ask": pos["current_bybit_ask"],
                    })
                    if len(hist) > 2000:
                        hist = hist[-2000:]
                    pos["pnl_history"] = hist
                remaining.append(pos)

            self.open_positions = remaining

            if self.algo_enabled and len(self.open_positions) < int(self.config["max_open_trades"]):
                open_keys = {(p["asset"], p["type"], p["expiry"], float(p["strike"])) for p in self.open_positions}
                locked_cap = sum(
                    p["buy_cost_inr"] + (0.0 if p.get("short_decayed") else p["margin_locked_inr"])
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
                    short_margin_spot_pct=float(self.config.get("short_margin_spot_pct", 10.0)),
                    roi_basis="VIDEO",
                )

                for row in candidates:
                    if len(self.open_positions) >= int(self.config["max_open_trades"]):
                        break
                    r_key = (row["asset"], row["type"], row["expiry"], float(row["strike"]))
                    if r_key in open_keys:
                        continue
                    eff_min = max(float(self.config["min_qty"]), asset_min_qty(row["asset"]))
                    if row["suggested_qty"] >= eff_min:
                        opened = self._open_trade_locked(row, row["suggested_qty"], source_mode="AUTO", bybit_map=bybit_map)
                        if opened:
                            open_keys.add(r_key)

            self._save_ledger_locked(force=False)

    def _lite_pos(self, pos: Dict[str, Any]) -> Dict[str, Any]:
        out = {k: v for k, v in pos.items() if k != "pnl_history"}
        out["history_count"] = len(pos.get("pnl_history") or [])
        return out

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            d_rate = max(1.0, float(self.config["delta_rate"]))
            s_rate = max(1.0, float(self.config["shark_rate"]))
            locked_delta_inr = sum(p["buy_cost_inr"] for p in self.open_positions)
            locked_shark_inr = sum((0.0 if p.get("short_decayed") else p["margin_locked_inr"]) for p in self.open_positions)
            locked_inr = locked_delta_inr + locked_shark_inr

            unrealized_inr = sum(p["unrealized_inr"] for p in self.open_positions)
            unrealized_usd = sum(p["unrealized_usd"] for p in self.open_positions)
            realized_inr = sum(t["realized_inr"] for t in self.closed_trades)
            realized_usd = sum(t["realized_usd"] for t in self.closed_trades)
            equity_inr = self.delta_cash_inr + self.shark_cash_inr + locked_inr + unrealized_inr
            equity_usd = (self.delta_cash_inr + locked_delta_inr) / d_rate + (self.shark_cash_inr + locked_shark_inr) / s_rate + unrealized_usd

            return {
                "algo_enabled": self.algo_enabled,
                "starting_capital_inr": round(self.starting_capital_inr, 2),
                "total_deposited_inr": round(self.total_deposited_inr, 2),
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
                "open_positions": [self._lite_pos(p) for p in self.open_positions],
                "closed_trades": [self._lite_pos(t) for t in self.closed_trades[:50]],
            }


PAPER_ENGINE = PaperTradingEngine()

MARKET_CACHE_LOCK = threading.Lock()
MARKET_CACHE: Dict[str, Any] = {
    "ts": 0.0,
    "delta_map": {},
    "bybit_map": {},
    "errors": [],
    "latency_ms": 0,
    "timestamp_ist": "",
}
MARKET_CACHE_TTL_SEC = 2.0


def _get_market_snapshot(force_refresh: bool = False) -> Tuple[Dict[Tuple[str, str, str, float], Dict[str, Any]], Dict[Tuple[str, str, str, float], Dict[str, Any]], List[str], int, str, bool]:
    now_ts = time.time()
    with MARKET_CACHE_LOCK:
        if (not force_refresh) and MARKET_CACHE["ts"] > 0 and (now_ts - MARKET_CACHE["ts"]) < MARKET_CACHE_TTL_SEC:
            return (
                MARKET_CACHE["delta_map"],
                MARKET_CACHE["bybit_map"],
                list(MARKET_CACHE["errors"]),
                0,
                MARKET_CACHE["timestamp_ist"] or now_ist_str(),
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

    try:
        PAPER_ENGINE.process_tick(delta_map, bybit_map)
    except Exception as exc:
        errors.append(f"Paper tick warning: {exc}")

    latency_ms = round((time.time() - started) * 1000)
    ts_str = now_ist_str()

    with MARKET_CACHE_LOCK:
        MARKET_CACHE["ts"] = time.time()
        MARKET_CACHE["delta_map"] = delta_map
        MARKET_CACHE["bybit_map"] = bybit_map
        MARKET_CACHE["errors"] = list(errors)
        MARKET_CACHE["latency_ms"] = latency_ms
        MARKET_CACHE["timestamp_ist"] = ts_str

    return delta_map, bybit_map, errors, latency_ms, ts_str, False


def _run_market_fetch(
    asset_upper: str,
    min_return: float,
    option_type: str,
    direction: str,
    only_liquid: bool,
    roi_basis: str = "VIDEO",
    force_refresh: bool = False,
) -> Dict[str, Any]:
    delta_map, bybit_map, errors, latency_ms, ts_str, cached = _get_market_snapshot(force_refresh=force_refresh)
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
        short_margin_spot_pct=float(cfg.get("short_margin_spot_pct", 10.0)),
        roi_basis=roi_basis,
    )

    return {
        "timestamp_utc": ts_str,
        "latency_ms": latency_ms,
        "cached": cached,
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
                _get_market_snapshot(force_refresh=False)
        except Exception:
            pass
        time.sleep(5.0)


@app.on_event("startup")
def start_background_loop() -> None:
    t = threading.Thread(target=_background_paper_loop, daemon=True)
    t.start()


def _hash_pin(pin: str) -> str:
    return hashlib.sha256(pin.encode("utf-8")).hexdigest()


def _mask_key(val: str) -> str:
    if not val:
        return ""
    if len(val) <= 8:
        return "*" * len(val)
    return val[:4] + ("*" * (len(val) - 8)) + val[-4:]


def _load_vault() -> Dict[str, Any]:
    if not os.path.exists(VAULT_FILE):
        return {"pin_hash": "", "live_trading_enabled": False, "delta_key": "", "delta_secret": "", "bybit_key": "", "bybit_secret": ""}
    try:
        with open(VAULT_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"pin_hash": "", "live_trading_enabled": False, "delta_key": "", "delta_secret": "", "bybit_key": "", "bybit_secret": ""}


@app.get("/api/proxy")
def get_proxy_status() -> JSONResponse:
    return JSONResponse({"ok": True, "bybit_proxy_url": load_bybit_proxy_url()})


@app.post("/api/proxy")
def set_proxy_status(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    saved = save_bybit_proxy_url(str(payload.get("bybit_proxy_url") or ""))
    with MARKET_CACHE_LOCK:
        MARKET_CACHE["ts"] = 0.0
    return JSONResponse({"ok": True, "bybit_proxy_url": saved})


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
    delta_map, bybit_map, errors, latency_ms, ts_str, cached = _get_market_snapshot(force_refresh=force)
    return JSONResponse({
        "timestamp_utc": ts_str,
        "latency_ms": latency_ms,
        "cached": cached,
        "delta_contracts": len(delta_map),
        "bybit_contracts": len(bybit_map),
        "errors": errors,
        "paper": PAPER_ENGINE.snapshot(),
    })


@app.get("/api/paper/history/{trade_id}")
def get_paper_history(trade_id: str) -> JSONResponse:
    item = PAPER_ENGINE.get_trade_history(trade_id)
    if not item:
        return JSONResponse({"ok": False, "message": "Trade not found"}, status_code=404)
    return JSONResponse({"ok": True, "trade": item})


@app.post("/api/paper/config")
def update_paper_config(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    cfg = PAPER_ENGINE.update_config(payload)
    return JSONResponse({"ok": True, "config": cfg, "paper": PAPER_ENGINE.snapshot()})


@app.post("/api/paper/deposit")
def deposit_paper_capital(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    amt = safe_float(payload.get("amount_inr"), 0.0)
    target = str(payload.get("target") or "SHARK").upper()
    ok, msg = PAPER_ENGINE.deposit_virtual_money(amt, target)
    return JSONResponse({"ok": ok, "message": msg, "paper": PAPER_ENGINE.snapshot()})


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
    cap = safe_float(payload.get("starting_capital_inr"), 10000000.0)
    PAPER_ENGINE.reset(starting_capital_inr=max(1000.0, cap), save=True)
    return JSONResponse({"ok": True, "paper": PAPER_ENGINE.snapshot()})


@app.get("/api/paper/export")
def export_paper_csv() -> PlainTextResponse:
    snap = PAPER_ENGINE.snapshot()
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "ID", "Opened At", "Closed At", "Reason", "Mode", "Asset", "Type", "Strike", "Expiry",
        "Qty", "Buy Cost (INR)", "Margin Locked (INR)", "Traded Amount (INR)", "Traded Amount ($)",
        "Entry Buy ($)", "Entry Sell ($)", "Exit Delta ($)", "Exit Shark ($)",
        "Total Fees ($)", "Realized ($)", "Realized (INR)", "ROI (%)",
    ])
    for t in snap["closed_trades"]:
        writer.writerow([
            t["id"], t["opened_at"], t["closed_at"], t["reason"], t["mode"], t["asset"], t["type"],
            t["strike"], t["expiry"], t["qty"], t.get("buy_cost_inr", 0), t.get("margin_locked_inr", 0),
            t.get("traded_amount_inr", 0), t.get("traded_amount_usd", 0),
            t["entry_buy_usd"], t["entry_sell_usd"], t["exit_delta_usd"], t["exit_shark_usd"],
            t.get("total_fees_usd", 0), t["realized_usd"], t["realized_inr"], t.get("roi_pct", 0),
        ])
    return PlainTextResponse(output.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=paper_trades.csv"})


@app.get("/api/live/status")
def live_vault_status() -> JSONResponse:
    v = _load_vault()
    return JSONResponse({
        "pin_configured": bool(v.get("pin_hash")),
        "live_trading_enabled": bool(v.get("live_trading_enabled", False)),
        "delta_key_masked": _mask_key(v.get("delta_key", "")),
        "bybit_key_masked": _mask_key(v.get("bybit_key", "")),
    })


@app.post("/api/live/save")
def live_vault_save(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    pin = str(payload.get("pin") or "").strip()
    if len(pin) < 4:
        return JSONResponse({"ok": False, "message": "PIN must be at least 4 characters."})
    v = _load_vault()
    if v.get("pin_hash") and v["pin_hash"] != _hash_pin(pin):
        return JSONResponse({"ok": False, "message": "Incorrect PIN."})
    v["pin_hash"] = _hash_pin(pin)
    if payload.get("delta_key"):
        v["delta_key"] = str(payload["delta_key"]).strip()
    if payload.get("delta_secret"):
        v["delta_secret"] = str(payload["delta_secret"]).strip()
    if payload.get("bybit_key"):
        v["bybit_key"] = str(payload["bybit_key"]).strip()
    if payload.get("bybit_secret"):
        v["bybit_secret"] = str(payload["bybit_secret"]).strip()
    if "live_trading_enabled" in payload:
        v["live_trading_enabled"] = bool(payload["live_trading_enabled"])
    atomic_write_json(VAULT_FILE, v)
    return JSONResponse({"ok": True, "message": "Vault updated."})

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
  .proxy-card { background: rgba(59, 130, 246, 0.10); border: 1px solid rgba(59, 130, 246, 0.45); border-radius: 10px; padding: 12px 15px; margin-bottom: 14px; display: flex; flex-wrap: wrap; gap: 10px; align-items: center; justify-content: space-between; }
  .deposit-bar { background: rgba(34, 197, 94, 0.08); border: 1px solid rgba(34, 197, 94, 0.35); border-radius: 8px; padding: 10px 12px; margin-bottom: 12px; display: flex; flex-wrap: wrap; gap: 8px; align-items: center; justify-content: space-between; }
  .controls { display: flex; flex-wrap: wrap; gap: 10px; align-items: end; margin-bottom: 12px; }
  .field { display: flex; flex-direction: column; gap: 4px; font-size: 12px; color: var(--muted); }
  input, select, button { background: #0e1420; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 6px 9px; font-size: 13px; }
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
  .toast { background: rgba(34, 197, 94, 0.15); border: 1px solid var(--green); color: #86efac; padding: 10px; border-radius: 8px; margin-bottom: 12px; font-size: 13px; display: none; }
  .modal-backdrop { position: fixed; inset: 0; background: rgba(0,0,0,0.72); display: none; align-items: center; justify-content: center; z-index: 999; padding: 16px; }
  .modal-card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; max-width: 780px; width: 100%; padding: 18px; }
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
      <div style="font-size:13px;">
        <strong style="color:#93c5fd;">Bybit Cloudflare Worker Proxy URL</strong>
        <span id="proxyStatus" style="margin-left:8px; font-size:12px; color:var(--muted);">Default: {DEFAULT_BYBIT_PROXY_URL}</span>
      </div>
      <div style="display:flex; gap:8px; align-items:center; flex-wrap:wrap;">
        <input id="proxyUrlInput" type="text" placeholder="https://your-worker.workers.dev" value="{DEFAULT_BYBIT_PROXY_URL}" style="min-width:300px;" />
        <button id="saveProxyBtn" class="primary mini">Save Proxy URL</button>
        <button id="resetProxyBtn" class="mini">Reset Default</button>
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
            <option value="DECAY_ROI">Decay ROI % (Entry Fees Only)</option>
            <option value="WORST_CASE">Worst-Case Early Exit ROI %</option>
          </select>
        </div>
        <div class="field"><label>Min Return (%)</label><input id="minReturn" type="number" value="50" step="5" style="width:90px;" /></div>
        <div class="field"><label>Type</label>
          <select id="optionType">
            <option value="ALL">All</option>
            <option value="CALL">CALL</option>
            <option value="PUT">PUT</option>
          </select>
        </div>
        <div class="field"><label>Direction</label>
          <select id="direction">
            <option value="SELL_COINSWITCH_BUY_DELTA">Sell CoinSwitch/Bybit (1:30 PM) → Buy Delta (5:30 PM)</option>
            <option value="SELL_DELTA_BUY_COINSWITCH">Sell Delta → Buy CoinSwitch/Bybit</option>
          </select>
        </div>
        <div class="field"><label><input id="onlyLiquid" type="checkbox" checked /> Only Liquid</label></div>
        <button id="refreshNow" class="primary">Refresh Now</button>
        <button id="toggleAuto" class="toggle-on">Auto-Refresh: ON</button>
      </div>
    </div>

    <div class="grid">
      <div class="card" style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Asset</th><th>Type</th><th>Strike</th><th>Expiry</th>
              <th>Buy ($)</th><th>Sell ($)</th><th>Spread</th>
              <th>Video / Decay %</th><th>Worst ROI %</th>
              <th>Liquidity (D/B)</th><th>Qty</th><th>Paper</th>
            </tr>
          </thead>
          <tbody id="tableBody">
            <tr><td colspan="12" style="text-align:center; color:var(--muted);">Loading live option chains...</td></tr>
          </tbody>
        </table>
      </div>

      <div class="card">
        <h3 style="margin:0 0 6px 0; font-size:15px;">Step-by-Step USD & INR Calculator</h3>
        <div id="calcContract" style="font-size:12px; color:var(--gold); margin-bottom:10px;">Click any row to load into calculator</div>
        <div class="controls">
          <div class="field"><label>Qty</label><input id="calcQty" type="number" value="0.10" step="0.01" style="width:75px;" /></div>
          <div class="field"><label>Buy ($)</label><input id="calcBuy" type="number" value="10" step="0.5" style="width:75px;" /></div>
          <div class="field"><label>Sell ($)</label><input id="calcSell" type="number" value="20" step="0.5" style="width:75px;" /></div>
          <div class="field"><label>Delta ₹</label><input id="deltaRate" type="number" value="85" step="0.5" style="width:70px;" /></div>
          <div class="field"><label>Shark ₹</label><input id="sharkRate" type="number" value="102" step="0.5" style="width:70px;" /></div>
        </div>
        <table class="math-table">
          <thead><tr><th>Step</th><th>USD ($)</th><th>INR (₹)</th></tr></thead>
          <tbody id="mathBody"></tbody>
        </table>
      </div>
    </div>
  </div>

  <script>
    let autoRefresh = true;
    let scanTimer = null;
    let latestRows = [];
    let selectedSpot = 70000;

    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function tierClass(t) {{ return t === "GOOD" ? "tier-good" : (t === "MODERATE" ? "tier-mod" : "tier-thin"); }}

    function updateCalc() {{
      const qty = parseFloat(document.getElementById("calcQty").value) || 0;
      const buy = parseFloat(document.getElementById("calcBuy").value) || 0;
      const sell = parseFloat(document.getElementById("calcSell").value) || 0;
      const dRate = parseFloat(document.getElementById("deltaRate").value) || 85;
      const sRate = parseFloat(document.getElementById("sharkRate").value) || 102;

      const buyUsd = buy * qty;
      const sellUsd = sell * qty;
      const feeD = Math.min(0.00015 * selectedSpot, 0.035 * buy) * qty * 1.18;
      const feeS = Math.min(0.00012 * selectedSpot, 0.070 * sell) * qty * 1.18;
      const buyInr = (buyUsd + feeD) * dRate;
      const sellInr = (sellUsd - feeS) * sRate;
      const netUsd = (sellUsd - buyUsd) - (feeD + feeS);
      const netInr = sellInr - buyInr;

      document.getElementById("mathBody").innerHTML = `
        <tr><td>1. Buy Leg + Fee<span class="formula-hint">Delta Ask × ₹${{dRate}}</span></td><td>$${{(buyUsd + feeD).toFixed(2)}}</td><td>₹${{Math.round(buyInr).toLocaleString()}}</td></tr>
        <tr><td>2. Sell Leg - Fee<span class="formula-hint">Shark Bid × ₹${{sRate}}</span></td><td>$${{(sellUsd - feeS).toFixed(2)}}</td><td>₹${{Math.round(sellInr).toLocaleString()}}</td></tr>
        <tr><td><strong>Net Profit (Auto-Decay)</strong><span class="formula-hint">₹0 OTM exit fee</span></td><td style="color:${{netUsd >= 0 ? 'var(--green)' : 'var(--red)'}}"><strong>$${{netUsd.toFixed(2)}}</strong></td><td style="color:${{netInr >= 0 ? 'var(--green)' : 'var(--red)'}}"><strong>₹${{Math.round(netInr).toLocaleString()}}</strong></td></tr>
      `;
    }}

    function scheduleNextScan() {{
      if (scanTimer) clearTimeout(scanTimer);
      if (autoRefresh) scanTimer = setTimeout(() => fetchScan(false), 2500);
    }}

    async function fetchScan(force = false) {{
      try {{
        const qs = new URLSearchParams({{
          asset: document.getElementById("assetFilter").value,
          roi_basis: document.getElementById("roiBasis").value,
          min_return: document.getElementById("minReturn").value || 0,
          option_type: document.getElementById("optionType").value,
          direction: document.getElementById("direction").value,
          only_liquid: document.getElementById("onlyLiquid").checked ? "true" : "false",
          force: force ? "true" : "false",
        }});
        const res = await fetch("/api/scan?" + qs.toString());
        const rawText = await res.text();
        let data = null;
        try {{
          data = JSON.parse(rawText);
        }} catch (parseErr) {{
          throw new Error("HTTP " + res.status + ": " + rawText.slice(0, 140));
        }}

        const errBanner = document.getElementById("errorBanner");
        if (data.errors && data.errors.length > 0) {{
          errBanner.style.display = "block";
          errBanner.textContent = data.errors.join(" | ");
        }} else {{
          errBanner.style.display = "none";
        }}

        if (data.bybit_proxy_url) {{
          document.getElementById("proxyStatus").textContent = "Active: " + data.bybit_proxy_url;
        }}
        document.getElementById("metaStats").textContent =
          `Delta: ${{data.delta_contracts || 0}} | Bybit: ${{data.bybit_contracts || 0}} | Matches: ${{data.matched_opportunities || 0}} (${{data.latency_ms || 0}}ms${{data.cached ? ' Cached' : ''}})`;
        document.getElementById("lastUpdate").textContent = data.timestamp_utc || "—";

        latestRows = data.rows || [];
        const tbody = document.getElementById("tableBody");
        if (latestRows.length === 0) {{
          tbody.innerHTML = `<tr><td colspan="12" style="text-align:center; color:var(--muted);">No opportunities matching Min Return. Lower Min Return to 0% to inspect live spreads.</td></tr>`;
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
              <td><span class="${{r.return_pct >= 100 ? 'ret-high' : (r.return_pct < 0 ? 'ret-neg' : '')}}">${{r.return_pct.toFixed(1)}}%</span> <span style="color:var(--muted); font-size:11px;">(${{r.decay_roi_pct.toFixed(1)}}%)</span></td>
              <td class="${{r.worst_roi_pct >= 0 ? 'ret-high' : 'ret-neg'}}">${{r.worst_roi_pct.toFixed(1)}}%</td>
              <td>${{r.delta_units}} / ${{r.bybit_units}} <span class="${{tierClass(r.liquidity_tier)}}">(${{r.liquidity_tier}})</span></td>
              <td><strong>${{r.suggested_qty}}</strong></td>
              <td><button class="mini primary" onclick="event.stopPropagation(); manualPaper(${{idx}})">Send</button></td>
            </tr>
          `).join("");
        }}
      }} catch (e) {{
        document.getElementById("errorBanner").style.display = "block";
        document.getElementById("errorBanner").textContent = "Scanner error: " + e.message;
      }} finally {{
        scheduleNextScan();
      }}
    }}

    function selectRow(idx) {{
      const r = latestRows[idx];
      if (!r) return;
      selectedSpot = r.spot || 70000;
      document.getElementById("calcContract").textContent = `${{r.asset}} ${{r.expiry}} $${{r.strike}} ${{r.type}} (${{r.return_pct.toFixed(1)}}%)`;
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
        toast.innerHTML = `Opened paper trade for <strong>${{r.asset}} ${{r.expiry}} $${{r.strike}} ${{r.type}}</strong> (Qty: ${{data.position.qty}}). <a href="/paper" style="color:#fff; text-decoration:underline; margin-left:8px;">Open Paper Trading Page →</a>`;
      }}
    }}

    document.getElementById("saveProxyBtn").addEventListener("click", async () => {{
      const url = document.getElementById("proxyUrlInput").value.trim();
      const res = await fetch("/api/proxy", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{bybit_proxy_url: url}})}});
      const data = await res.json();
      document.getElementById("proxyUrlInput").value = data.bybit_proxy_url;
      document.getElementById("proxyStatus").textContent = "Saved: " + data.bybit_proxy_url;
      fetchScan(true);
    }});

    document.getElementById("resetProxyBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/proxy", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{bybit_proxy_url: "{DEFAULT_BYBIT_PROXY_URL}"}})}});
      const data = await res.json();
      document.getElementById("proxyUrlInput").value = data.bybit_proxy_url;
      document.getElementById("proxyStatus").textContent = "Default: " + data.bybit_proxy_url;
      fetchScan(true);
    }});

    document.getElementById("toggleAuto").addEventListener("click", () => {{
      autoRefresh = !autoRefresh;
      const btn = document.getElementById("toggleAuto");
      const dot = document.getElementById("liveDot");
      const txt = document.getElementById("statusText");
      if (autoRefresh) {{
        btn.textContent = "Auto-Refresh: ON"; btn.className = "toggle-on"; dot.className = "dot"; txt.textContent = "Live (2.5s)";
        fetchScan(true);
      }} else {{
        btn.textContent = "Auto-Refresh: OFF"; btn.className = ""; dot.className = "dot paused"; txt.textContent = "Paused";
        if (scanTimer) clearTimeout(scanTimer);
      }}
    }});

    document.getElementById("refreshNow").addEventListener("click", () => fetchScan(true));
    ["assetFilter", "roiBasis", "minReturn", "optionType", "direction", "onlyLiquid"].forEach(id => {{
      document.getElementById(id).addEventListener("change", () => fetchScan(true));
    }});
    ["calcQty", "deltaRate", "sharkRate", "calcBuy", "calcSell"].forEach(id => {{
      document.getElementById(id).addEventListener("input", updateCalc);
    }});

    updateCalc();
    fetchScan(true);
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
        <span><span class="dot"></span> Live Algo Tick (2.5s)</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>
    <div id="toastBanner" class="toast"></div>

    <div class="card">
      <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:12px;">
        <h3 style="margin:0; font-size:16px;">Paper Trading Algo Controls <span style="font-size:12px; color:var(--muted); font-weight:400;">(2-Stage Auto-Decay: 1:30 PM & 5:30 PM IST)</span></h3>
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
          <div class="kpi-sub" id="kpiEquityUsd">~$102,941.18</div>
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
        <div style="display:flex; align-items:center; gap:8px; flex-wrap:wrap;">
          <strong style="color:#86efac; font-size:13px;">+ Add Virtual Money</strong>
          <button class="mini" onclick="quickDeposit(100000)">+₹1L</button>
          <button class="mini" onclick="quickDeposit(500000)">+₹5L</button>
          <button class="mini" onclick="quickDeposit(2500000)">+₹25L</button>
          <button class="mini" onclick="quickDeposit(10000000)">+₹1 Cr</button>
        </div>
        <div style="display:flex; align-items:center; gap:8px; flex-wrap:wrap;">
          <input id="depositAmt" type="number" value="1000000" min="1000" step="50000" style="width:125px;" />
          <select id="depositTarget">
            <option value="SHARK">CoinSwitch / Shark (Margin)</option>
            <option value="DELTA">Delta Exchange (Buy)</option>
            <option value="SPLIT">Split (25% Delta / 75% Shark)</option>
          </select>
          <button id="depositBtn" class="toggle-on mini">Add Virtual Cash</button>
        </div>
      </div>

      <div class="controls" style="margin-bottom:0;">
        <div class="field"><label>Live Unrealized P&L (MTM Mode)</label>
          <select id="algoMtmMode">
            <option value="MARK">Exchange Mark Price (Video Mode)</option>
            <option value="WORST_CASE">Worst-Case Liquidation (Bid / Ask)</option>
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
        <div class="field"><label>Min Return (%)</label><input id="algoMinReturn" type="number" value="50" step="5" style="width:85px;" /></div>
        <div class="field"><label>Book Usage (%)</label><input id="algoLiqPct" type="number" value="50" step="5" min="5" max="100" style="width:85px;" /></div>
        <div class="field"><label>Max Cap / Trade (%)</label><input id="algoMaxAlloc" type="number" value="20" step="5" min="5" max="100" style="width:90px;" /></div>
        <div class="field"><label>Max Open</label><input id="algoMaxTrades" type="number" value="5" min="1" max="20" style="width:70px;" /></div>
        <div class="field"><label>Min Lot</label><input id="algoMinQty" type="number" value="0.01" step="0.01" min="0.01" style="width:75px;" /></div>
        <div class="field"><label>Short Margin (% Spot)</label><input id="algoSpotMargin" type="number" value="10" step="1" min="0" max="100" style="width:90px;" /></div>
        <div class="field"><label>Slippage (%)</label><input id="algoSlippage" type="number" value="0" step="0.5" min="0" max="25" style="width:75px;" /></div>
        <div class="field"><label>Delta ₹</label><input id="algoDeltaRate" type="number" value="85" step="0.5" style="width:70px;" /></div>
        <div class="field"><label>Shark ₹</label><input id="algoSharkRate" type="number" value="102" step="0.5" style="width:70px;" /></div>
        <div class="field"><label>Disaster Hedge (OTM Wing)</label>
          <select id="algoHedgeEnabled">
            <option value="false">OFF (Standard Video Strategy)</option>
            <option value="true">ON (Buy Far-OTM Hedge)</option>
          </select>
        </div>
        <div class="field"><label>Hedge OTM (%)</label><input id="algoHedgeDist" type="number" value="10" step="1" min="1" max="50" style="width:75px;" /></div>
        <div class="field"><label>Max Hedge (% Spread)</label><input id="algoHedgeCost" type="number" value="20" step="5" min="1" max="80" style="width:85px;" /></div>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Open Paper Positions (USD, INR, Traded Amount & ROI %)</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Asset</th><th>Contract</th><th>Qty (D/CS)</th>
              <th>Traded Amt (₹ / $)</th><th>Entry (Buy / Sell)</th>
              <th>Live (D / CS)</th><th>Unrealized P&L ($ | ₹)</th><th>ROI %</th><th>Action</th>
            </tr>
          </thead>
          <tbody id="openBody"><tr><td colspan="9" style="color:var(--muted); text-align:center;">No open paper positions.</td></tr></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Ended Paper Trades History</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Closed At</th><th>Asset</th><th>Contract</th><th>Qty</th><th>Reason</th>
              <th>Traded Amt (₹ / $)</th><th>Entry / Exit ($)</th><th>Fees ($)</th><th>Realized P&L ($ | ₹)</th><th>ROI %</th><th>Graph</th>
            </tr>
          </thead>
          <tbody id="closedBody"><tr><td colspan="11" style="color:var(--muted); text-align:center;">No closed paper trades yet.</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <div id="graphModal" class="modal-backdrop" onclick="if(event.target===this) closeModal()">
    <div class="modal-card">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:10px;">
        <strong id="modalTitle" style="font-size:15px;">Trade P&L Graph</strong>
        <button class="mini" onclick="closeModal()">Close</button>
      </div>
      <div id="modalStats" style="font-size:12.5px; color:var(--muted); margin-bottom:10px;"></div>
      <canvas id="pnlCanvas" width="730" height="260" style="width:100%; background:#0b0f17; border:1px solid var(--border); border-radius:8px;"></canvas>
    </div>
  </div>

  <script>
    let algoEnabled = false;
    let paperTimer = null;
    let configSynced = false;

    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function fmtUsd(v) {{ return (v >= 0 ? "+$" : "-$") + Math.abs(v).toFixed(2); }}
    function fmtInr(v) {{ return (v >= 0 ? "+₹" : "-₹") + Math.abs(Math.round(v)).toLocaleString(); }}

    function syncConfigInputs(cfg) {{
      if (!cfg) return;
      document.getElementById("algoMtmMode").value = cfg.mtm_mode || "MARK";
      document.getElementById("algoAssets").value = cfg.assets || "ALL";
      document.getElementById("algoMinReturn").value = cfg.min_return_pct ?? 50;
      document.getElementById("algoLiqPct").value = cfg.liquidity_usage_pct ?? 50;
      document.getElementById("algoMaxAlloc").value = cfg.max_alloc_pct ?? 20;
      document.getElementById("algoMaxTrades").value = cfg.max_open_trades ?? 5;
      document.getElementById("algoMinQty").value = cfg.min_qty ?? 0.01;
      document.getElementById("algoSpotMargin").value = cfg.short_margin_spot_pct ?? 10;
      document.getElementById("algoSlippage").value = cfg.slippage_pct ?? 0;
      document.getElementById("algoDeltaRate").value = cfg.delta_rate ?? 85;
      document.getElementById("algoSharkRate").value = cfg.shark_rate ?? 102;
      document.getElementById("algoHedgeEnabled").value = cfg.hedge_enabled ? "true" : "false";
      document.getElementById("algoHedgeDist").value = cfg.hedge_otm_dist_pct ?? 10;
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

      document.getElementById("kpiEquityInr").textContent = "₹" + Math.round(p.equity_inr).toLocaleString();
      document.getElementById("kpiEquityUsd").textContent = "~$" + Number(p.equity_usd).toFixed(2);
      document.getElementById("kpiCashInr").textContent = "₹" + Math.round(p.delta_cash_inr).toLocaleString() + " / ₹" + Math.round(p.shark_cash_inr).toLocaleString();
      document.getElementById("kpiCashUsd").textContent = "$" + Number(p.delta_cash_usd).toFixed(2) + " / $" + Number(p.shark_cash_usd).toFixed(2);

      const unInr = document.getElementById("kpiUnInr");
      unInr.textContent = fmtInr(p.unrealized_pnl_inr);
      unInr.style.color = p.unrealized_pnl_inr >= 0 ? "var(--green)" : "var(--red)";
      document.getElementById("kpiUnUsd").textContent = fmtUsd(p.unrealized_pnl_usd);

      const reInr = document.getElementById("kpiReInr");
      reInr.textContent = fmtInr(p.realized_pnl_inr);
      reInr.style.color = p.realized_pnl_inr >= 0 ? "var(--green)" : "var(--red)";
      document.getElementById("kpiReUsd").textContent = fmtUsd(p.realized_pnl_usd);

      const isWorst = ((p.config && p.config.mtm_mode) === "WORST_CASE");
      const altLabel = isWorst ? "Mark" : "Worst";

      const openBody = document.getElementById("openBody");
      if (!p.open_positions || p.open_positions.length === 0) {{
        openBody.innerHTML = '<tr><td colspan="9" style="color:var(--muted); text-align:center;">No open paper positions. Turn on Paper Algo or send a trade from Live Scanner.</td></tr>';
      }} else {{
        openBody.innerHTML = p.open_positions.map(pos => {{
          const dShow = isWorst ? pos.current_delta_bid : (pos.current_delta_mark || pos.current_delta_bid);
          const bShow = pos.short_decayed ? pos.short_settled_usd : (isWorst ? pos.current_bybit_ask : (pos.current_bybit_mark || pos.current_bybit_ask));
          const stageBadge = pos.short_decayed ? '<div style="font-size:10.5px; color:var(--gold);">1:30PM DECAYED → WAITING DELTA 5:30PM</div>' : '';
          const hedgeBadge = pos.hedge_info ? `<div style="font-size:10.5px; color:#93c5fd;">Hedge: $${{pos.hedge_info.strike}} ($${{pos.hedge_info.ask_usd}})</div>` : '';
          return `
          <tr>
            <td class="${{assetClass(pos.asset)}}">${{pos.asset}}</td>
            <td>${{pos.expiry}} $${{pos.strike}} ${{pos.type}}${{stageBadge}}${{hedgeBadge}}</td>
            <td>${{pos.qty}} <span style="color:var(--muted);">(${{pos.delta_lots}}/${{pos.cs_lots}})</span></td>
            <td><strong>₹${{Math.round(pos.traded_amount_inr || 0).toLocaleString()}}</strong><div style="font-size:11px; color:var(--muted);">$${{Number(pos.traded_amount_usd || 0).toFixed(2)}}</div></td>
            <td>$${{pos.entry_buy_usd}} / $${{pos.entry_sell_usd}}</td>
            <td>$${{Number(dShow).toFixed(2)}} / $${{Number(bShow).toFixed(2)}}</td>
            <td style="color:${{pos.unrealized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">
              ${{fmtUsd(pos.unrealized_usd)}} | ${{fmtInr(pos.unrealized_inr)}}
              <div style="font-size:11px; font-weight:400; color:var(--muted);">${{altLabel}}: ${{fmtInr(pos.alt_unrealized_inr || 0)}}</div>
            </td>
            <td style="color:${{(pos.unrealized_roi_pct || 0) >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">
              ${{Number(pos.unrealized_roi_pct || 0).toFixed(2)}}%
              <div style="font-size:11px; font-weight:400; color:var(--muted);">${{altLabel}}: ${{Number(pos.alt_unrealized_roi_pct || 0).toFixed(2)}}%</div>
            </td>
            <td style="display:flex; gap:4px;">
              <button class="mini" onclick="openGraph('${{pos.id}}')">📈 Graph</button>
              <button class="mini danger" onclick="closePaper('${{pos.id}}')">Close</button>
            </td>
          </tr>
        `;}}).join("");
      }}

      const closedBody = document.getElementById("closedBody");
      if (!p.closed_trades || p.closed_trades.length === 0) {{
        closedBody.innerHTML = '<tr><td colspan="11" style="color:var(--muted); text-align:center;">No closed paper trades yet.</td></tr>';
      }} else {{
        closedBody.innerHTML = p.closed_trades.map(t => `
          <tr>
            <td>${{t.closed_at}}</td>
            <td class="${{assetClass(t.asset)}}">${{t.asset}}</td>
            <td>${{t.expiry}} $${{t.strike}} ${{t.type}}</td>
            <td>${{t.qty}}</td>
            <td style="font-size:11px;">${{t.reason}}</td>
            <td>₹${{Math.round(t.traded_amount_inr || 0).toLocaleString()}} <span style="color:var(--muted);">($${{Number(t.traded_amount_usd || 0).toFixed(2)}})</span></td>
            <td>$${{t.entry_buy_usd}}/$${{t.entry_sell_usd}} → $${{t.exit_delta_usd}}/$${{t.exit_shark_usd}}</td>
            <td>$${{Number(t.total_fees_usd || 0).toFixed(2)}}</td>
            <td style="color:${{t.realized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">
              ${{fmtUsd(t.realized_usd)}} | ${{fmtInr(t.realized_inr)}}
            </td>
            <td style="color:${{(t.roi_pct || 0) >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">${{Number(t.roi_pct || 0).toFixed(2)}}%</td>
            <td><button class="mini" onclick="openGraph('${{t.id}}')">📈 Graph</button></td>
          </tr>
        `).join("");
      }}
    }}

    function scheduleNextTick() {{
      if (paperTimer) clearTimeout(paperTimer);
      paperTimer = setTimeout(() => tickPaper(false), 2500);
    }}

    async function tickPaper(force = false) {{
      try {{
        const res = await fetch("/api/paper/tick" + (force ? "?force=true" : ""));
        const rawText = await res.text();
        let data = null;
        try {{
          data = JSON.parse(rawText);
        }} catch (e) {{
          throw new Error("HTTP " + res.status + ": " + rawText.slice(0, 140));
        }}
        document.getElementById("lastUpdate").textContent = (data.timestamp_utc || "—") + (data.cached ? " (Cached)" : "");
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
        scheduleNextTick();
      }}
    }}

    async function openGraph(tradeId) {{
      const res = await fetch("/api/paper/history/" + encodeURIComponent(tradeId));
      const data = await res.json();
      if (!data.ok || !data.trade) return;
      const tr = data.trade;
      document.getElementById("modalTitle").textContent = `${{tr.asset}} ${{tr.expiry}} $${{tr.strike}} ${{tr.type}} (Qty: ${{tr.qty}})`;
      document.getElementById("modalStats").innerHTML =
        `Traded Amt: <strong>₹${{Math.round(tr.traded_amount_inr || 0).toLocaleString()}}</strong> (Buy ₹${{Math.round(tr.buy_cost_inr || 0).toLocaleString()}} + Margin ₹${{Math.round(tr.margin_locked_inr || 0).toLocaleString()}}) | MAE: <strong style="color:var(--red);">₹${{Math.round(tr.mae_inr || 0).toLocaleString()}}</strong> | MFE: <strong style="color:var(--green);">₹${{Math.round(tr.mfe_inr || 0).toLocaleString()}}</strong> | Points: ${{(tr.pnl_history || []).length}}`;
      document.getElementById("graphModal").style.display = "flex";

      const canvas = document.getElementById("pnlCanvas");
      const ctx = canvas.getContext("2d");
      ctx.clearRect(0, 0, canvas.width, canvas.height);
      const pts = tr.pnl_history || [];
      if (pts.length === 0) return;

      const vals = pts.map(p => p.pnl_inr);
      let minV = Math.min(0, ...vals), maxV = Math.max(0, ...vals);
      if (maxV === minV) {{ maxV += 100; minV -= 100; }}
      const padL = 62, padR = 16, padT = 20, padB = 28;
      const w = canvas.width - padL - padR, h = canvas.height - padT - padB;
      const yFor = v => padT + h - ((v - minV) / (maxV - minV)) * h;

      ctx.strokeStyle = "#334155";
      ctx.beginPath();
      const y0 = yFor(0);
      ctx.moveTo(padL, y0); ctx.lineTo(padL + w, y0); ctx.stroke();

      ctx.strokeStyle = "#f5b731";
      ctx.lineWidth = 2;
      ctx.beginPath();
      pts.forEach((pt, idx) => {{
        const x = padL + (pts.length === 1 ? w / 2 : (idx / (pts.length - 1)) * w);
        const y = yFor(pt.pnl_inr);
        if (idx === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
      }});
      ctx.stroke();

      ctx.fillStyle = "#8b9bb4";
      ctx.font = "11px sans-serif";
      ctx.fillText("₹" + Math.round(maxV).toLocaleString(), 6, padT + 8);
      ctx.fillText("₹0", 6, y0 + 4);
      ctx.fillText("₹" + Math.round(minV).toLocaleString(), 6, padT + h);
      ctx.fillText(pts[0].t, padL, canvas.height - 8);
      ctx.fillText(pts[pts.length - 1].t, canvas.width - 75, canvas.height - 8);
    }}

    function closeModal() {{ document.getElementById("graphModal").style.display = "none"; }}

    async function closePaper(id) {{
      const res = await fetch("/api/paper/close/" + encodeURIComponent(id), {{method: "POST"}});
      const data = await res.json();
      renderPaper(data.paper);
    }}

    async function quickDeposit(amt) {{
      document.getElementById("depositAmt").value = amt;
      await doDeposit();
    }}

    async function doDeposit() {{
      const amt = parseFloat(document.getElementById("depositAmt").value) || 0;
      const target = document.getElementById("depositTarget").value;
      const res = await fetch("/api/paper/deposit", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{amount_inr: amt, target}})
      }});
      const data = await res.json();
      const toast = document.getElementById("toastBanner");
      toast.style.display = "block";
      toast.textContent = data.message || "Deposited.";
      if (data.paper) renderPaper(data.paper);
    }}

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
        short_margin_spot_pct: parseFloat(document.getElementById("algoSpotMargin").value) ?? 10,
        slippage_pct: parseFloat(document.getElementById("algoSlippage").value) || 0,
        delta_rate: parseFloat(document.getElementById("algoDeltaRate").value) || 85,
        shark_rate: parseFloat(document.getElementById("algoSharkRate").value) || 102,
        hedge_enabled: document.getElementById("algoHedgeEnabled").value === "true",
        hedge_otm_dist_pct: parseFloat(document.getElementById("algoHedgeDist").value) || 10,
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

    document.getElementById("toggleAlgoBtn").addEventListener("click", () => pushAlgoConfig(!algoEnabled));
    document.getElementById("saveAlgoBtn").addEventListener("click", () => pushAlgoConfig(algoEnabled));
    document.getElementById("algoMtmMode").addEventListener("change", () => pushAlgoConfig(algoEnabled));
    document.getElementById("depositBtn").addEventListener("click", doDeposit);
    document.getElementById("exportCsvBtn").addEventListener("click", () => {{ window.location.href = "/api/paper/export"; }});
    document.getElementById("resetPaperBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/paper/reset", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{starting_capital_inr: 10000000}})}});
      const data = await res.json();
      renderPaper(data.paper);
    }});

    tickPaper(true);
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
      <div class="status"><span>PIN-Protected API Vault</span></div>
    </header>

    <div id="vaultBanner" class="toast"></div>
    <div class="card" style="max-width:680px;">
      <h3 style="margin-top:0;">Exchange API Credentials (Safety Lock: Paper First)</h3>
      <p style="font-size:13px; color:var(--muted);">API keys are saved locally on your Oracle server in <code>live_vault.json</code>. Live auto-execution stays disabled unless explicitly unlocked with your PIN.</p>
      <div class="controls">
        <div class="field"><label>Vault PIN (4+ chars)</label><input id="vaultPin" type="password" placeholder="Set or enter PIN" /></div>
        <div class="field"><label>Live Trading Mode</label>
          <select id="liveEnabled">
            <option value="false">LOCKED (OFF)</option>
            <option value="true">UNLOCKED (READY)</option>
          </select>
        </div>
      </div>
      <div class="controls">
        <div class="field"><label>Delta India API Key</label><input id="deltaKey" type="text" placeholder="Optional" style="min-width:240px;" /></div>
        <div class="field"><label>Delta India Secret</label><input id="deltaSecret" type="password" placeholder="Optional" style="min-width:240px;" /></div>
      </div>
      <div class="controls">
        <div class="field"><label>Bybit / Shark API Key</label><input id="bybitKey" type="text" placeholder="Optional" style="min-width:240px;" /></div>
        <div class="field"><label>Bybit / Shark Secret</label><input id="bybitSecret" type="password" placeholder="Optional" style="min-width:240px;" /></div>
      </div>
      <button id="saveVaultBtn" class="primary">Save Vault</button>
      <div id="vaultStatus" style="margin-top:12px; font-size:12.5px; color:var(--muted);">Loading vault status...</div>
    </div>
  </div>
  <script>
    async function loadVault() {{
      const res = await fetch("/api/live/status");
      const d = await res.json();
      document.getElementById("liveEnabled").value = d.live_trading_enabled ? "true" : "false";
      document.getElementById("vaultStatus").textContent =
        `PIN Configured: ${{d.pin_configured ? "Yes" : "No"}} | Live Lock: ${{d.live_trading_enabled ? "UNLOCKED" : "LOCKED"}} | Delta Key: ${{d.delta_key_masked || "None"}} | Bybit Key: ${{d.bybit_key_masked || "None"}}`;
    }}
    document.getElementById("saveVaultBtn").addEventListener("click", async () => {{
      const payload = {{
        pin: document.getElementById("vaultPin").value,
        live_trading_enabled: document.getElementById("liveEnabled").value === "true",
        delta_key: document.getElementById("deltaKey").value,
        delta_secret: document.getElementById("deltaSecret").value,
        bybit_key: document.getElementById("bybitKey").value,
        bybit_secret: document.getElementById("bybitSecret").value,
      }};
      const res = await fetch("/api/live/save", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify(payload)}});
      const d = await res.json();
      const b = document.getElementById("vaultBanner");
      b.style.display = "block";
      b.textContent = d.message;
      loadVault();
    }});
    loadVault();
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
    print("Starting Gold Detector v6 on port 8000 (Default Proxy:", DEFAULT_BYBIT_PROXY_URL, ")")
    uvicorn.run(app, host="0.0.0.0", port=8000)
