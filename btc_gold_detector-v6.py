"""
Gold Detector v6 — Fast Cached Scanner, Paper Trading Engine & Live API Vault
Compares Delta Exchange India (5:30 PM IST expiry, ₹85/USD) vs. CoinSwitch / Shark / Bybit (1:30 PM IST expiry, ₹102/USDT)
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

app = FastAPI(title="Gold Detector v6 — Fast Scanner & Paper Algo")

DELTA_TICKERS_URL = "https://api.india.delta.exchange/v2/tickers"
DIRECT_BYBIT_TICKERS_URL = "https://api.bybit.com/v5/market/tickers"
DEFAULT_BYBIT_PROXY_URL = "https://blue-frog-fe85.nikunjweb1.workers.dev"
PROXY_CONFIG_FILE = "proxy_config.json"
LEDGER_FILE = "paper_ledger.json"
VAULT_FILE = "live_vault.json"

IST_TZ = timezone(timedelta(hours=5, minutes=30))

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json"})

MONTH_MAP = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

SUPPORTED_ASSETS = ("BTC", "ETH", "XAUT")
ASSET_MIN_QTY = {"BTC": 0.01, "ETH": 0.10, "XAUT": 0.01}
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
    return datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M:%S IST")


def delta_multiplier(asset: str) -> float:
    """Delta Exchange contract multiplier: 1000 contracts = 1 BTC; 100 contracts = 1 ETH or 1 XAUT."""
    return 1000.0 if asset.upper() == "BTC" else 100.0


def asset_min_order_qty(asset: str, global_min: float = 0.01) -> float:
    return max(global_min, ASSET_MIN_QTY.get(asset.upper(), 0.01))


def load_bybit_proxy_url() -> str:
    if os.path.exists(PROXY_CONFIG_FILE):
        try:
            with open(PROXY_CONFIG_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                url = str(data.get("bybit_proxy_url") or "").strip().rstrip("/")
                if url:
                    return url
        except Exception:
            pass
    return DEFAULT_BYBIT_PROXY_URL


def save_bybit_proxy_url(url: str) -> str:
    clean = (url or "").strip().rstrip("/")
    with open(PROXY_CONFIG_FILE, "w", encoding="utf-8") as f:
        json.dump({"bybit_proxy_url": clean}, f, indent=2)
    return clean


def get_bybit_tickers_url() -> str:
    proxy = load_bybit_proxy_url()
    if proxy:
        if "/v5/market/tickers" in proxy:
            return proxy
        return f"{proxy}/v5/market/tickers"
    return DIRECT_BYBIT_TICKERS_URL


def parse_delta_symbol(symbol: str) -> Optional[Tuple[str, str, str, float]]:
    m = DELTA_RE.match(symbol.strip().upper())
    if not m:
        return None
    opt_type, asset, strike_str, ddmmyy = m.groups()
    day, month, year = int(ddmmyy[0:2]), int(ddmmyy[2:4]), 2000 + int(ddmmyy[4:6])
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
        parsed[key] = {
            "symbol": symbol,
            "bid": safe_float(quotes.get("best_bid")),
            "ask": safe_float(quotes.get("best_ask")),
            "bid_size": safe_float(quotes.get("bid_size")),
            "ask_size": safe_float(quotes.get("ask_size")),
            "mark": safe_float(item.get("mark_price")),
            "spot": safe_float(item.get("spot_price")),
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
    qty: float,
    spot_usd: float,
    option_price_usd: float,
    notional_pct: float = 0.015,
    cap_pct: float = 12.5,
    gst_pct: float = 18.0,
) -> float:
    """Real exchange option fee: min(notional_pct% * Spot, cap_pct% * OptionPrice) * Qty * (1 + GST%)."""
    if qty <= 0 or option_price_usd <= 0:
        return 0.0
    notional_fee = (spot_usd * (notional_pct / 100.0)) if spot_usd > 0 else float("inf")
    cap_fee = option_price_usd * (cap_pct / 100.0)
    base_per_unit = min(notional_fee, cap_fee)
    return base_per_unit * qty * (1.0 + gst_pct / 100.0)


def calc_short_margin_inr(
    qty: float,
    sell_price_usd: float,
    spot_usd: float,
    shark_rate: float,
    short_margin_pct: float = 10.0,
) -> float:
    """Realistic short option margin: max(1.5x premium, short_margin_pct% of spot, ₹500 minimum)."""
    if qty <= 0:
        return 0.0
    prem_margin = sell_price_usd * qty * shark_rate * 1.5
    spot_margin = (spot_usd * (short_margin_pct / 100.0) * qty * shark_rate) if spot_usd > 0 else 0.0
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
    delta_notional_pct: float = 0.015,
    delta_cap_pct: float = 12.5,
    shark_notional_pct: float = 0.010,
    shark_cap_pct: float = 3.5,
    gst_pct: float = 18.0,
    short_margin_pct: float = 10.0,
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

    eff_min_qty = asset_min_order_qty(asset, min_qty)
    raw_qty = bottleneck * (max(1.0, min(100.0, liquidity_usage_pct)) / 100.0)

    unit_fee_d = calc_exchange_fee_usd(1.0, spot_usd, buy_price_usd, delta_notional_pct, delta_cap_pct, gst_pct)
    unit_buy_inr = (buy_price_usd + unit_fee_d) * delta_rate
    unit_margin_inr = max(
        sell_price_usd * shark_rate * 1.5,
        (spot_usd * (short_margin_pct / 100.0) * shark_rate) if spot_usd > 0 else 0.0,
    )
    unit_cap_inr = unit_buy_inr + max(unit_margin_inr, 1.0)

    # Account for ₹500 minimum short margin floor so sizing doesn't exceed max_trade_inr
    avail_for_qty = max_trade_inr
    if unit_margin_inr > 0 and (raw_qty * unit_margin_inr) < 500.0:
        avail_for_qty = max(0.0, max_trade_inr - 500.0)
        unit_cap_inr = max(unit_buy_inr, 1.0)

    max_qty_by_cap = avail_for_qty / unit_cap_inr if unit_cap_inr > 0 else 0.0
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
    }


def compute_trade_breakdown(
    qty: float,
    buy_price_usd: float,
    sell_price_usd: float,
    spot_usd: float = 0.0,
    delta_rate: float = 85.0,
    shark_rate: float = 102.0,
    delta_notional_pct: float = 0.015,
    delta_cap_pct: float = 12.5,
    shark_notional_pct: float = 0.010,
    shark_cap_pct: float = 3.5,
    gst_pct: float = 18.0,
) -> Dict[str, float]:
    buy_gross_usd = buy_price_usd * qty
    sell_gross_usd = sell_price_usd * qty

    fee_delta_usd = calc_exchange_fee_usd(qty, spot_usd, buy_price_usd, delta_notional_pct, delta_cap_pct, gst_pct)
    fee_shark_usd = calc_exchange_fee_usd(qty, spot_usd, sell_price_usd, shark_notional_pct, shark_cap_pct, gst_pct)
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
        "fee_delta_usd": round(fee_delta_usd, 2),
        "fee_shark_usd": round(fee_shark_usd, 2),
        "total_fees_usd": round(total_fees_usd, 2),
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
    delta_notional_pct: float = 0.015,
    delta_cap_pct: float = 12.5,
    shark_notional_pct: float = 0.010,
    shark_cap_pct: float = 3.5,
    gst_pct: float = 18.0,
    short_margin_pct: float = 10.0,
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

        # Skip contracts whose 1:30 PM IST (08:00 UTC) leg already expired
        exp_dt = datetime.strptime(expiry_iso, "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
        if now_utc >= exp_dt:
            continue

        d = delta_map[key]
        b = bybit_map[key]

        if direction in ("SELL_COINSWITCH_BUY_DELTA", "SELL_SHARK_BUY_DELTA"):
            buy_ex, sell_ex = "Delta", "CoinSwitch / Bybit"
            buy_price, delta_avail = d["ask"], d["ask_size"]
            sell_price, bybit_avail = b["bid"], b["bid_size"]
            rev_d_exit, rev_b_exit = d["bid"], b["ask"]
        else:
            buy_ex, sell_ex = "CoinSwitch / Bybit", "Delta"
            buy_price, bybit_avail = b["ask"], b["ask_size"]
            sell_price, delta_avail = d["bid"], d["bid_size"]
            rev_d_exit, rev_b_exit = d["ask"], b["bid"]

        if only_liquid and (buy_price <= 0 or sell_price <= 0 or delta_avail <= 0 or bybit_avail <= 0):
            continue
        if buy_price <= 0:
            continue

        spot_usd = float(d["spot"] or b["spot"] or 0.0)
        spread_usd = sell_price - buy_price
        return_pct = (spread_usd / buy_price) * 100.0

        # Entry-only Decay ROI % (entry fees + entry Bid/Ask only; ₹0 exit fee at auto-decay)
        bd_entry = compute_trade_breakdown(
            1.0, buy_price, sell_price, spot_usd,
            delta_rate, shark_rate, delta_notional_pct, delta_cap_pct, shark_notional_pct, shark_cap_pct, gst_pct,
        )
        unit_margin_inr = max(
            sell_price * shark_rate * 1.5,
            (spot_usd * (short_margin_pct / 100.0) * shark_rate) if spot_usd > 0 else 0.0,
        )
        unit_cap_inr = bd_entry["buy_total_inr"] + max(unit_margin_inr, 1.0)
        decay_roi_pct = (bd_entry["net_profit_inr"] / unit_cap_inr) * 100.0 if unit_cap_inr > 0 else 0.0

        # Worst-case early exit ROI % (instant liquidation at opposing Bid/Ask + exit fees)
        exit_d_fee_inr = calc_exchange_fee_usd(1.0, spot_usd, rev_d_exit, delta_notional_pct, delta_cap_pct, gst_pct) * delta_rate
        exit_b_fee_inr = calc_exchange_fee_usd(1.0, spot_usd, rev_b_exit, shark_notional_pct, shark_cap_pct, gst_pct) * shark_rate
        worst_pnl_inr = ((rev_d_exit * delta_rate) - exit_d_fee_inr - bd_entry["buy_total_inr"]) + (
            bd_entry["sell_net_inr"] - (rev_b_exit * shark_rate) - exit_b_fee_inr
        )
        worst_roi_pct = (worst_pnl_inr / unit_cap_inr) * 100.0 if unit_cap_inr > 0 else 0.0

        if roi_basis == "WORST_CASE":
            active_metric = worst_roi_pct
        elif roi_basis == "DECAY_ROI":
            active_metric = decay_roi_pct
        else:
            active_metric = return_pct

        if active_metric < min_return_pct:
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
            "decay_roi_pct": round(decay_roi_pct, 2),
            "worst_roi_pct": round(worst_roi_pct, 2),
            "active_metric": round(active_metric, 2),
            "spot": round(spot_usd, 2),
            **sizing,
        })

    rows.sort(key=lambda r: r["active_metric"], reverse=True)
    return rows

class PaperTradingEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self._last_disk_save_ts = 0.0
        self._dirty = False
        self.reset(starting_capital_inr=100000.0, persist=False)
        self._load_ledger()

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
            "delta_notional_pct": 0.015,
            "delta_cap_pct": 12.5,
            "shark_notional_pct": 0.010,
            "shark_cap_pct": 3.5,
            "gst_pct": 18.0,
            "short_margin_pct": 10.0,
            "slippage_pct": 0.0,
            "mtm_mode": "MARK",
            "hedge_enabled": False,
            "hedge_otm_pct": 10.0,
            "hedge_max_cost_pct": 20.0,
        }

    def reset(self, starting_capital_inr: float = 100000.0, persist: bool = True) -> None:
        with self.lock:
            half = round(starting_capital_inr / 2.0, 2)
            self.algo_enabled = False
            self.starting_capital_inr = starting_capital_inr
            self.delta_cash_inr = half
            self.shark_cash_inr = half
            self.config: Dict[str, Any] = self._default_config()
            self.open_positions: List[Dict[str, Any]] = []
            self.closed_trades: List[Dict[str, Any]] = []
            if persist:
                self._save_ledger_locked(force=True)

    def _load_ledger(self) -> None:
        if not os.path.exists(LEDGER_FILE):
            return
        try:
            with open(LEDGER_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            with self.lock:
                self.algo_enabled = bool(data.get("algo_enabled", False))
                self.starting_capital_inr = safe_float(data.get("starting_capital_inr"), 100000.0)
                self.delta_cash_inr = safe_float(data.get("delta_cash_inr"), self.starting_capital_inr / 2.0)
                self.shark_cash_inr = safe_float(data.get("shark_cash_inr"), self.starting_capital_inr / 2.0)
                cfg = self._default_config()
                cfg.update(data.get("config") or {})
                self.config = cfg
                self.open_positions = list(data.get("open_positions") or [])
                self.closed_trades = list(data.get("closed_trades") or [])
        except Exception:
            pass

    def _save_ledger_locked(self, force: bool = False) -> None:
        now = time.time()
        if not force and (not self._dirty or (now - self._last_disk_save_ts) < 15.0):
            return
        payload = {
            "algo_enabled": self.algo_enabled,
            "starting_capital_inr": self.starting_capital_inr,
            "delta_cash_inr": self.delta_cash_inr,
            "shark_cash_inr": self.shark_cash_inr,
            "config": self.config,
            "open_positions": self.open_positions,
            "closed_trades": self.closed_trades[:100],
        }
        tmp_path = f"{LEDGER_FILE}.tmp"
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(payload, f)
            os.replace(tmp_path, LEDGER_FILE)
            self._last_disk_save_ts = now
            self._dirty = False
        except Exception:
            pass

    def _compute_mtm_pair(self, pos: Dict[str, Any]) -> Tuple[float, float, float, float]:
        """Returns (mark_inr, mark_usd, worst_inr, worst_usd)."""
        qty = float(pos["qty"])
        d_rate = float(pos["delta_rate"])
        s_rate = float(pos["shark_rate"])
        spot = float(pos.get("spot_usd") or 0.0)
        shark_decayed = bool(pos.get("shark_decayed", False))

        cur_d_bid = float(pos.get("current_delta_bid", pos["entry_buy_usd"]))
        cur_b_ask = float(pos.get("current_bybit_ask", pos["entry_sell_usd"]))
        cur_d_mark = float(pos.get("current_delta_mark") or cur_d_bid)
        cur_b_mark = float(pos.get("current_bybit_mark") or cur_b_ask)

        d_not = float(pos.get("delta_notional_pct", self.config["delta_notional_pct"]))
        d_cap = float(pos.get("delta_cap_pct", self.config["delta_cap_pct"]))
        s_not = float(pos.get("shark_notional_pct", self.config["shark_notional_pct"]))
        s_cap = float(pos.get("shark_cap_pct", self.config["shark_cap_pct"]))
        gst = float(pos.get("gst_pct", self.config["gst_pct"]))

        # Mark Price mode (entry-only fees; ₹0 exit fee assumed for auto-decay)
        d_mark_pnl_inr = (cur_d_mark * qty * d_rate) - float(pos["buy_cost_inr"])
        if shark_decayed:
            s_mark_pnl_inr = float(pos.get("shark_realized_inr", 0.0))
            s_mark_usd_leg = float(pos.get("shark_realized_usd", 0.0))
        else:
            s_mark_pnl_inr = float(pos["sell_credit_inr"]) - (cur_b_mark * qty * s_rate)
            s_mark_usd_leg = (float(pos["entry_sell_usd"]) - cur_b_mark) * qty - float(pos.get("entry_fee_shark_usd", 0.0))

        mark_inr = round(d_mark_pnl_inr + s_mark_pnl_inr, 2)
        d_mark_usd_leg = (cur_d_mark - float(pos["entry_buy_usd"])) * qty - float(pos.get("entry_fee_delta_usd", 0.0))
        mark_usd = round(d_mark_usd_leg + s_mark_usd_leg, 2)

        # Worst-Case Liquidation mode (instant Bid/Ask close + exit fees)
        exit_d_fee_usd = calc_exchange_fee_usd(qty, spot, cur_d_bid, d_not, d_cap, gst)
        d_worst_pnl_inr = ((cur_d_bid - exit_d_fee_usd) * qty * 0.0)  # placeholder avoided below
        d_worst_pnl_inr = ((cur_d_bid * qty - exit_d_fee_usd) * d_rate) - float(pos["buy_cost_inr"])
        d_worst_usd_leg = (cur_d_bid - float(pos["entry_buy_usd"])) * qty - float(pos.get("entry_fee_delta_usd", 0.0)) - exit_d_fee_usd

        if shark_decayed:
            s_worst_pnl_inr = float(pos.get("shark_realized_inr", 0.0))
            s_worst_usd_leg = float(pos.get("shark_realized_usd", 0.0))
        else:
            exit_s_fee_usd = calc_exchange_fee_usd(qty, spot, cur_b_ask, s_not, s_cap, gst)
            s_worst_pnl_inr = float(pos["sell_credit_inr"]) - ((cur_b_ask * qty + exit_s_fee_usd) * s_rate)
            s_worst_usd_leg = (float(pos["entry_sell_usd"]) - cur_b_ask) * qty - float(pos.get("entry_fee_shark_usd", 0.0)) - exit_s_fee_usd

        worst_inr = round(d_worst_pnl_inr + s_worst_pnl_inr, 2)
        worst_usd = round(d_worst_usd_leg + s_worst_usd_leg, 2)

        return mark_inr, mark_usd, worst_inr, worst_usd

    def _apply_active_mtm_locked(self, pos: Dict[str, Any]) -> None:
        mark_inr, mark_usd, worst_inr, worst_usd = self._compute_mtm_pair(pos)
        traded_inr = float(pos.get("traded_amount_inr") or (float(pos["buy_cost_inr"]) + float(pos["margin_locked_inr"])))
        mode = str(self.config.get("mtm_mode", "MARK")).upper()

        if mode == "WORST_CASE":
            u_inr, u_usd = worst_inr, worst_usd
            alt_inr, alt_usd = mark_inr, mark_usd
        else:
            u_inr, u_usd = mark_inr, mark_usd
            alt_inr, alt_usd = worst_inr, worst_usd

        pos["unrealized_inr"] = u_inr
        pos["unrealized_usd"] = u_usd
        pos["roi_pct"] = round((u_inr / traded_inr) * 100.0, 2) if traded_inr > 0 else 0.0
        pos["alt_unrealized_inr"] = alt_inr
        pos["alt_unrealized_usd"] = alt_usd
        pos["alt_roi_pct"] = round((alt_inr / traded_inr) * 100.0, 2) if traded_inr > 0 else 0.0
        pos["max_profit_inr"] = round(max(float(pos.get("max_profit_inr", u_inr)), u_inr), 2)
        pos["max_loss_inr"] = round(min(float(pos.get("max_loss_inr", u_inr)), u_inr), 2)

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "assets", "min_return_pct", "max_open_trades", "liquidity_usage_pct",
                "min_qty", "max_alloc_pct", "delta_rate", "shark_rate",
                "delta_notional_pct", "delta_cap_pct", "shark_notional_pct", "shark_cap_pct",
                "gst_pct", "short_margin_pct", "slippage_pct", "mtm_mode",
                "hedge_enabled", "hedge_otm_pct", "hedge_max_cost_pct",
            ):
                if k in updates and updates[k] is not None:
                    if k in ("assets", "mtm_mode"):
                        self.config[k] = str(updates[k]).upper()
                    elif k == "max_open_trades":
                        self.config[k] = max(1, int(updates[k]))
                    elif k == "hedge_enabled":
                        self.config[k] = bool(updates[k])
                    else:
                        self.config[k] = float(updates[k])
            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])

            for pos in self.open_positions:
                self._apply_active_mtm_locked(pos)
            self._save_ledger_locked(force=True)
            return dict(self.config)

    def _open_trade_locked(self, row: Dict[str, Any], qty: float, source_mode: str = "AUTO") -> Optional[Dict[str, Any]]:
        if qty <= 0:
            return None
        d_rate = float(self.config["delta_rate"])
        s_rate = float(self.config["shark_rate"])
        d_not = float(self.config["delta_notional_pct"])
        d_cap = float(self.config["delta_cap_pct"])
        s_not = float(self.config["shark_notional_pct"])
        s_cap = float(self.config["shark_cap_pct"])
        gst = float(self.config["gst_pct"])
        short_margin_pct = float(self.config["short_margin_pct"])
        slip_pct = max(0.0, float(self.config.get("slippage_pct", 0.0)))

        raw_buy = float(row["buy_price"])
        raw_sell = float(row["sell_price"])
        buy_price = round(raw_buy * (1.0 + slip_pct / 100.0), 4)
        sell_price = round(max(0.01, raw_sell * (1.0 - slip_pct / 100.0)), 4)
        spot_usd = float(row.get("spot") or 0.0)

        breakdown = compute_trade_breakdown(
            qty, buy_price, sell_price, spot_usd,
            d_rate, s_rate, d_not, d_cap, s_not, s_cap, gst,
        )
        if breakdown["net_profit_inr"] <= 0 and source_mode == "AUTO":
            return None

        buy_cost_inr = breakdown["buy_total_inr"]
        sell_credit_inr = breakdown["sell_net_inr"]
        margin_locked_inr = calc_short_margin_inr(qty, sell_price, spot_usd, s_rate, short_margin_pct)
        traded_amount_inr = round(buy_cost_inr + margin_locked_inr, 2)
        traded_amount_usd = round((buy_cost_inr / d_rate) + (margin_locked_inr / s_rate), 2)

        if buy_cost_inr > self.delta_cash_inr or margin_locked_inr > self.shark_cash_inr:
            return None

        self.delta_cash_inr = round(self.delta_cash_inr - buy_cost_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr - margin_locked_inr, 2)

        cur_d_bid = float(row.get("delta_bid") if row.get("delta_bid") is not None else buy_price)
        cur_b_ask = float(row.get("bybit_ask") if row.get("bybit_ask") is not None else sell_price)
        cur_d_mark = float(row.get("delta_mark") or cur_d_bid or buy_price)
        cur_b_mark = float(row.get("bybit_mark") or cur_b_ask or sell_price)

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
            "spot_usd": spot_usd,
            "entry_buy_usd": buy_price,
            "entry_sell_usd": sell_price,
            "expected_profit_usd": breakdown["net_profit_usd"],
            "expected_profit_inr": breakdown["net_profit_inr"],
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
            "entry_fee_shark_usd": breakdown["fee_shark_usd"],
            "entry_fees_usd": breakdown["total_fees_usd"],
            "entry_fees_inr": breakdown["total_fees_inr"],
            "buy_cost_inr": buy_cost_inr,
            "sell_credit_inr": sell_credit_inr,
            "margin_locked_inr": margin_locked_inr,
            "traded_amount_inr": traded_amount_inr,
            "traded_amount_usd": traded_amount_usd,
            "current_delta_bid": cur_d_bid,
            "current_bybit_ask": cur_b_ask,
            "current_delta_mark": cur_d_mark,
            "current_bybit_mark": cur_b_mark,
            "shark_decayed": False,
            "shark_exit_usd": None,
            "shark_exit_fee_usd": 0.0,
            "shark_realized_inr": 0.0,
            "shark_realized_usd": 0.0,
            "status_note": "OPEN (BOTH LEGS)",
            "unrealized_inr": 0.0,
            "unrealized_usd": 0.0,
            "roi_pct": 0.0,
            "alt_unrealized_inr": 0.0,
            "alt_unrealized_usd": 0.0,
            "alt_roi_pct": 0.0,
            "max_profit_inr": 0.0,
            "max_loss_inr": 0.0,
            "pnl_history": [],
        }
        self._apply_active_mtm_locked(pos)
        pos["pnl_history"].append({
            "t": now_ist_str(),
            "u": pos["unrealized_inr"],
            "d": round(cur_d_mark, 2),
            "s": round(cur_b_mark, 2),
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
                return None, "Insufficient virtual cash/margin on Delta or CoinSwitch/Shark."
            return pos, "OK"

    def _settle_shark_leg_130pm_locked(self, pos: Dict[str, Any], intrinsic_usd: float, spot_usd: float) -> None:
        if pos.get("shark_decayed"):
            return
        qty = float(pos["qty"])
        s_rate = float(pos["shark_rate"])
        s_not = float(pos.get("shark_notional_pct", self.config["shark_notional_pct"]))
        s_cap = float(pos.get("shark_cap_pct", self.config["shark_cap_pct"]))
        gst = float(pos.get("gst_pct", self.config["gst_pct"]))

        # ₹0 exit fee ONLY when OTM (intrinsic == 0); ITM charges settlement fee
        shark_exit_fee_usd = calc_exchange_fee_usd(qty, spot_usd, intrinsic_usd, s_not, s_cap, gst) if intrinsic_usd > 0 else 0.0
        shark_buyback_inr = (intrinsic_usd * qty * s_rate) + (shark_exit_fee_usd * s_rate)

        self.shark_cash_inr = round(self.shark_cash_inr + float(pos["margin_locked_inr"]) + float(pos["sell_credit_inr"]) - shark_buyback_inr, 2)
        pos["shark_decayed"] = True
        pos["shark_exit_usd"] = round(intrinsic_usd, 2)
        pos["shark_exit_fee_usd"] = round(shark_exit_fee_usd, 4)
        pos["shark_realized_inr"] = round(float(pos["sell_credit_inr"]) - shark_buyback_inr, 2)
        pos["shark_realized_usd"] = round((float(pos["entry_sell_usd"]) - intrinsic_usd) * qty - float(pos.get("entry_fee_shark_usd", 0.0)) - shark_exit_fee_usd, 2)
        pos["margin_locked_inr"] = 0.0
        pos["status_note"] = "1:30PM DECAYED -> WAITING DELTA 5:30PM"
        self._dirty = True

    def _close_position_locked(
        self,
        pos: Dict[str, Any],
        delta_exit_usd: float,
        shark_exit_usd: float,
        reason: str,
        charge_delta_fee: bool = True,
        charge_shark_fee: bool = True,
    ) -> Dict[str, Any]:
        qty = float(pos["qty"])
        d_rate = float(pos["delta_rate"])
        s_rate = float(pos["shark_rate"])
        spot = float(pos.get("spot_usd") or 0.0)
        d_not = float(pos.get("delta_notional_pct", self.config["delta_notional_pct"]))
        d_cap = float(pos.get("delta_cap_pct", self.config["delta_cap_pct"]))
        s_not = float(pos.get("shark_notional_pct", self.config["shark_notional_pct"]))
        s_cap = float(pos.get("shark_cap_pct", self.config["shark_cap_pct"]))
        gst = float(pos.get("gst_pct", self.config["gst_pct"]))

        delta_exit_fee_usd = calc_exchange_fee_usd(qty, spot, delta_exit_usd, d_not, d_cap, gst) if (charge_delta_fee and delta_exit_usd > 0) else 0.0
        delta_proceeds_inr = (delta_exit_usd * qty * d_rate) - (delta_exit_fee_usd * d_rate)
        self.delta_cash_inr = round(self.delta_cash_inr + delta_proceeds_inr, 2)
        delta_pnl_inr = delta_proceeds_inr - float(pos["buy_cost_inr"])
        delta_pnl_usd = (delta_exit_usd - float(pos["entry_buy_usd"])) * qty - float(pos.get("entry_fee_delta_usd", 0.0)) - delta_exit_fee_usd

        if pos.get("shark_decayed"):
            final_shark_exit = float(pos.get("shark_exit_usd") or 0.0)
            shark_exit_fee_usd = float(pos.get("shark_exit_fee_usd") or 0.0)
            shark_pnl_inr = float(pos.get("shark_realized_inr") or 0.0)
            shark_pnl_usd = float(pos.get("shark_realized_usd") or 0.0)
        else:
            final_shark_exit = shark_exit_usd
            shark_exit_fee_usd = calc_exchange_fee_usd(qty, spot, shark_exit_usd, s_not, s_cap, gst) if (charge_shark_fee and shark_exit_usd > 0) else 0.0
            shark_buyback_inr = (shark_exit_usd * qty * s_rate) + (shark_exit_fee_usd * s_rate)
            self.shark_cash_inr = round(self.shark_cash_inr + float(pos["margin_locked_inr"]) + float(pos["sell_credit_inr"]) - shark_buyback_inr, 2)
            shark_pnl_inr = float(pos["sell_credit_inr"]) - shark_buyback_inr
            shark_pnl_usd = (float(pos["entry_sell_usd"]) - shark_exit_usd) * qty - float(pos.get("entry_fee_shark_usd", 0.0)) - shark_exit_fee_usd

        realized_inr = round(delta_pnl_inr + shark_pnl_inr, 2)
        realized_usd = round(delta_pnl_usd + shark_pnl_usd, 2)
        total_fees_usd = round(float(pos["entry_fees_usd"]) + delta_exit_fee_usd + shark_exit_fee_usd, 2)
        traded_inr = float(pos.get("traded_amount_inr") or 1.0)
        traded_usd = float(pos.get("traded_amount_usd") or 1.0)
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
            "exit_shark_usd": round(final_shark_exit, 2),
            "total_fees_usd": total_fees_usd,
            "buy_cost_inr": pos["buy_cost_inr"],
            "margin_locked_inr": pos.get("traded_amount_inr", 0.0) - pos["buy_cost_inr"],
            "traded_amount_inr": traded_inr,
            "traded_amount_usd": traded_usd,
            "roi_pct": roi_pct,
            "realized_usd": realized_usd,
            "realized_inr": realized_inr,
            "max_profit_inr": pos.get("max_profit_inr", realized_inr),
            "max_loss_inr": pos.get("max_loss_inr", realized_inr),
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
                        delta_exit_usd=float(pos.get("current_delta_bid", pos["entry_buy_usd"])),
                        shark_exit_usd=float(pos.get("current_bybit_ask", pos["entry_sell_usd"])),
                        reason="MANUAL_CLOSE",
                        charge_delta_fee=True,
                        charge_shark_fee=True,
                    )
            return None

    def get_trade_history(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for pos in self.open_positions:
                if pos["id"] == trade_id:
                    return {
                        "id": pos["id"],
                        "asset": pos["asset"],
                        "type": pos["type"],
                        "strike": pos["strike"],
                        "expiry": pos["expiry"],
                        "opened_at": pos["opened_at"],
                        "traded_amount_inr": pos.get("traded_amount_inr", 0.0),
                        "buy_cost_inr": pos.get("buy_cost_inr", 0.0),
                        "margin_locked_inr": pos.get("margin_locked_inr", 0.0),
                        "max_profit_inr": pos.get("max_profit_inr", 0.0),
                        "max_loss_inr": pos.get("max_loss_inr", 0.0),
                        "pnl_history": list(pos.get("pnl_history", [])),
                    }
            for tr in self.closed_trades:
                if tr["id"] == trade_id:
                    return {
                        "id": tr["id"],
                        "asset": tr["asset"],
                        "type": tr["type"],
                        "strike": tr["strike"],
                        "expiry": tr["expiry"],
                        "opened_at": tr["opened_at"],
                        "traded_amount_inr": tr.get("traded_amount_inr", 0.0),
                        "buy_cost_inr": tr.get("buy_cost_inr", 0.0),
                        "margin_locked_inr": tr.get("margin_locked_inr", 0.0),
                        "max_profit_inr": tr.get("max_profit_inr", 0.0),
                        "max_loss_inr": tr.get("max_loss_inr", 0.0),
                        "pnl_history": list(tr.get("pnl_history", [])),
                    }
            return None

    def process_tick(
        self,
        delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
        bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
    ) -> None:
        now_utc = datetime.now(timezone.utc)
        now_ist = now_ist_str()
        with self.lock:
            remaining: List[Dict[str, Any]] = []
            for pos in self.open_positions:
                opt_code = "C" if pos["type"] == "CALL" else "P"
                key = (pos["asset"], opt_code, pos["expiry"], float(pos["strike"]))
                d_quote = delta_map.get(key)
                b_quote = bybit_map.get(key)

                if d_quote is not None:
                    pos["current_delta_bid"] = max(0.0, float(d_quote["bid"]))
                    if float(d_quote.get("mark") or 0.0) > 0:
                        pos["current_delta_mark"] = float(d_quote["mark"])
                if b_quote is not None:
                    if float(b_quote.get("ask") or 0.0) > 0:
                        pos["current_bybit_ask"] = float(b_quote["ask"])
                    if float(b_quote.get("mark") or 0.0) > 0:
                        pos["current_bybit_mark"] = float(b_quote["mark"])

                live_spot = float((b_quote or d_quote or {}).get("spot") or 0.0)
                if live_spot > 0:
                    pos["spot_usd"] = live_spot

                expiry_130pm_utc = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                expiry_530pm_utc = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=12, minute=0, tzinfo=timezone.utc)

                # Guard: never settle at expiry if live_spot == 0
                if now_utc >= expiry_130pm_utc and not pos.get("shark_decayed") and live_spot > 0:
                    intrinsic = max(0.0, live_spot - float(pos["strike"])) if pos["type"] == "CALL" else max(0.0, float(pos["strike"]) - live_spot)
                    self._settle_shark_leg_130pm_locked(pos, intrinsic, live_spot)

                if now_utc >= expiry_530pm_utc and live_spot > 0:
                    intrinsic = max(0.0, live_spot - float(pos["strike"])) if pos["type"] == "CALL" else max(0.0, float(pos["strike"]) - live_spot)
                    self._close_position_locked(
                        pos,
                        delta_exit_usd=intrinsic,
                        shark_exit_usd=float(pos.get("shark_exit_usd") or intrinsic),
                        reason="AUTO_DECAY_1:30PM_&_5:30PM_IST",
                        charge_delta_fee=(intrinsic > 0),
                        charge_shark_fee=(intrinsic > 0),
                    )
                    continue

                self._apply_active_mtm_locked(pos)
                hist = pos.setdefault("pnl_history", [])
                if not hist or hist[-1]["t"] != now_ist:
                    hist.append({
                        "t": now_ist,
                        "u": pos["unrealized_inr"],
                        "d": round(float(pos.get("current_delta_mark") or pos["current_delta_bid"]), 2),
                        "s": round(float(pos.get("current_bybit_mark") or pos["current_bybit_ask"]), 2),
                    })
                    if len(hist) > 2000:
                        del hist[0]
                    self._dirty = True
                remaining.append(pos)

            self.open_positions = remaining

            if self.algo_enabled and len(self.open_positions) < int(self.config["max_open_trades"]):
                open_keys = {(p["asset"], p["type"], p["expiry"], float(p["strike"])) for p in self.open_positions}
                locked_inr = sum(float(p["buy_cost_inr"]) + float(p["margin_locked_inr"]) for p in self.open_positions)
                total_cap = self.delta_cash_inr + self.shark_cash_inr + locked_inr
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
                    short_margin_pct=float(self.config["short_margin_pct"]),
                )

                for row in candidates:
                    if len(self.open_positions) >= int(self.config["max_open_trades"]):
                        break
                    r_key = (row["asset"], row["type"], row["expiry"], float(row["strike"]))
                    if r_key in open_keys:
                        continue
                    if row["suggested_qty"] >= asset_min_order_qty(row["asset"], float(self.config["min_qty"])):
                        opened = self._open_trade_locked(row, row["suggested_qty"], source_mode="AUTO")
                        if opened:
                            open_keys.add(r_key)

            self._save_ledger_locked(force=False)

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            d_rate = float(self.config["delta_rate"])
            s_rate = float(self.config["shark_rate"])
            locked_inr = sum(float(p["buy_cost_inr"]) + float(p["margin_locked_inr"]) for p in self.open_positions)
            unrealized_inr = sum(float(p["unrealized_inr"]) for p in self.open_positions)
            unrealized_usd = sum(float(p["unrealized_usd"]) for p in self.open_positions)
            realized_inr = sum(float(t["realized_inr"]) for t in self.closed_trades)
            realized_usd = sum(float(t["realized_usd"]) for t in self.closed_trades)
            equity_inr = self.delta_cash_inr + self.shark_cash_inr + locked_inr + unrealized_inr

            # Exact currency-separated USD equity (no average FX rate distortion)
            delta_locked_inr = sum(float(p["buy_cost_inr"]) for p in self.open_positions)
            shark_locked_inr = sum(float(p["margin_locked_inr"]) for p in self.open_positions)
            equity_usd = (
                (self.delta_cash_inr + delta_locked_inr) / d_rate
                + (self.shark_cash_inr + shark_locked_inr) / s_rate
                + unrealized_usd
            )

            # Strip pnl_history from routine tick snapshots (loaded on-demand via /api/paper/history/{id})
            slim_open = []
            for p in self.open_positions:
                cp = {k: v for k, v in p.items() if k != "pnl_history"}
                cp["history_count"] = len(p.get("pnl_history") or [])
                slim_open.append(cp)

            slim_closed = []
            for t in self.closed_trades[:50]:
                ct = {k: v for k, v in t.items() if k != "pnl_history"}
                ct["history_count"] = len(t.get("pnl_history") or [])
                slim_closed.append(ct)

            return {
                "algo_enabled": self.algo_enabled,
                "starting_capital_inr": round(self.starting_capital_inr, 2),
                "starting_capital_usd": round((self.starting_capital_inr / 2.0 / d_rate) + (self.starting_capital_inr / 2.0 / s_rate), 2),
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
                "open_positions": slim_open,
                "closed_trades": slim_closed,
            }


PAPER_ENGINE = PaperTradingEngine()

_CACHE_LOCK = threading.Lock()
_FETCH_LOCK = threading.Lock()
_MARKET_CACHE: Dict[str, Any] = {
    "ts": 0.0,
    "delta_map": {},
    "bybit_map": {},
    "errors": [],
    "timestamp_ist": "",
}
CACHE_TTL_SEC = 2.0


def _get_cached_market_data(force_refresh: bool = False) -> Tuple[Dict[Any, Any], Dict[Any, Any], List[str], str, bool]:
    now = time.time()
    with _CACHE_LOCK:
        if not force_refresh and _MARKET_CACHE["ts"] > 0 and (now - _MARKET_CACHE["ts"]) < CACHE_TTL_SEC:
            return (
                _MARKET_CACHE["delta_map"],
                _MARKET_CACHE["bybit_map"],
                list(_MARKET_CACHE["errors"]),
                _MARKET_CACHE["timestamp_ist"],
                True,
            )

    with _FETCH_LOCK:
        now = time.time()
        with _CACHE_LOCK:
            if not force_refresh and _MARKET_CACHE["ts"] > 0 and (now - _MARKET_CACHE["ts"]) < CACHE_TTL_SEC:
                return (
                    _MARKET_CACHE["delta_map"],
                    _MARKET_CACHE["bybit_map"],
                    list(_MARKET_CACHE["errors"]),
                    _MARKET_CACHE["timestamp_ist"],
                    True,
                )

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

        ts_ist = now_ist_str()
        if delta_map or bybit_map:
            PAPER_ENGINE.process_tick(delta_map, bybit_map)

        with _CACHE_LOCK:
            _MARKET_CACHE["ts"] = time.time()
            _MARKET_CACHE["delta_map"] = delta_map
            _MARKET_CACHE["bybit_map"] = bybit_map
            _MARKET_CACHE["errors"] = list(errors)
            _MARKET_CACHE["timestamp_ist"] = ts_ist

        return delta_map, bybit_map, errors, ts_ist, False


def _run_market_fetch(
    asset_upper: str,
    min_return: float,
    option_type: str,
    direction: str,
    only_liquid: bool,
    roi_basis: str = "VIDEO",
    force_refresh: bool = False,
) -> Dict[str, Any]:
    started = time.time()
    delta_map, bybit_map, errors, ts_ist, cache_hit = _get_cached_market_data(force_refresh=force_refresh)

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
        gst_pct=float(cfg["gst_pct"]),
        short_margin_pct=float(cfg["short_margin_pct"]),
    )

    return {
        "timestamp_ist": ts_ist or now_ist_str(),
        "latency_ms": round((time.time() - started) * 1000),
        "cache_hit": cache_hit,
        "bybit_proxy_url": load_bybit_proxy_url(),
        "delta_contracts": len(delta_map),
        "bybit_contracts": len(bybit_map),
        "matched_opportunities": len(rows),
        "errors": errors,
        "rows": rows,
        "paper": snap,
    }


def _background_paper_loop() -> None:
    while True:
        try:
            if PAPER_ENGINE.algo_enabled or PAPER_ENGINE.open_positions:
                _get_cached_market_data(force_refresh=False)
        except Exception:
            pass
        time.sleep(3.0)


@app.on_event("startup")
def _start_bg_thread() -> None:
    t = threading.Thread(target=_background_paper_loop, daemon=True)
    t.start()


def _load_vault() -> Dict[str, Any]:
    if os.path.exists(VAULT_FILE):
        try:
            with open(VAULT_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {"pin": "1234", "delta_key": "", "delta_secret": "", "bybit_key": "", "bybit_secret": "", "live_enabled": False}


def _save_vault(data: Dict[str, Any]) -> None:
    with open(VAULT_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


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


@app.get("/api/proxy")
def get_proxy_status() -> JSONResponse:
    return JSONResponse({"bybit_proxy_url": load_bybit_proxy_url(), "effective_url": get_bybit_tickers_url()})


@app.post("/api/proxy")
def set_proxy_url(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    saved = save_bybit_proxy_url(str(payload.get("bybit_proxy_url") or ""))
    with _CACHE_LOCK:
        _MARKET_CACHE["ts"] = 0.0
    return JSONResponse({"ok": True, "bybit_proxy_url": saved or DEFAULT_BYBIT_PROXY_URL, "effective_url": get_bybit_tickers_url()})


@app.post("/api/proxy/clear")
def clear_proxy_url() -> JSONResponse:
    if os.path.exists(PROXY_CONFIG_FILE):
        try:
            os.remove(PROXY_CONFIG_FILE)
        except Exception:
            pass
    with _CACHE_LOCK:
        _MARKET_CACHE["ts"] = 0.0
    return JSONResponse({"ok": True, "bybit_proxy_url": DEFAULT_BYBIT_PROXY_URL, "effective_url": get_bybit_tickers_url()})


@app.get("/api/paper/tick")
def paper_tick() -> JSONResponse:
    res = _run_market_fetch("ALL", 50.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True, "VIDEO", False)
    res.pop("rows", None)
    return JSONResponse(res)


@app.get("/api/paper/history/{trade_id}")
def get_paper_history(trade_id: str) -> JSONResponse:
    hist = PAPER_ENGINE.get_trade_history(trade_id)
    if hist is None:
        return JSONResponse({"ok": False, "message": "Trade not found"}, status_code=404)
    return JSONResponse({"ok": True, **hist})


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
        "ID", "Opened At", "Closed At", "Reason", "Mode", "Asset", "Type", "Strike", "Expiry",
        "Qty", "Entry Buy ($)", "Entry Sell ($)", "Exit Delta ($)", "Exit Shark ($)",
        "Total Fees ($)", "Buy Cost (INR)", "Margin Locked (INR)", "Traded Amount (INR)", "Traded Amount ($)",
        "ROI %", "Realized ($)", "Realized (INR)",
    ])
    for t in snap["closed_trades"]:
        writer.writerow([
            t["id"], t["opened_at"], t["closed_at"], t["reason"], t["mode"], t["asset"], t["type"],
            t["strike"], t["expiry"], t["qty"], t["entry_buy_usd"], t["entry_sell_usd"],
            t["exit_delta_usd"], t["exit_shark_usd"], t.get("total_fees_usd", 0),
            t.get("buy_cost_inr", 0), t.get("margin_locked_inr", 0),
            t.get("traded_amount_inr", 0), t.get("traded_amount_usd", 0),
            t.get("roi_pct", 0), t["realized_usd"], t["realized_inr"],
        ])
    return PlainTextResponse(output.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=paper_trades.csv"})


@app.get("/api/live/status")
def live_vault_status(pin: str = Query(default="")) -> JSONResponse:
    v = _load_vault()
    if pin != v.get("pin", "1234"):
        return JSONResponse({"ok": False, "message": "Invalid PIN"}, status_code=403)
    return JSONResponse({
        "ok": True,
        "live_enabled": bool(v.get("live_enabled", False)),
        "has_delta": bool(v.get("delta_key")),
        "has_bybit": bool(v.get("bybit_key")),
        "delta_key_masked": (v.get("delta_key", "")[:4] + "****") if v.get("delta_key") else "",
        "bybit_key_masked": (v.get("bybit_key", "")[:4] + "****") if v.get("bybit_key") else "",
    })


@app.post("/api/live/save")
def live_vault_save(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    v = _load_vault()
    if str(payload.get("pin", "")) != v.get("pin", "1234"):
        return JSONResponse({"ok": False, "message": "Invalid PIN"}, status_code=403)
    for k in ("delta_key", "delta_secret", "bybit_key", "bybit_secret"):
        if payload.get(k):
            v[k] = str(payload[k]).strip()
    if payload.get("new_pin"):
        v["pin"] = str(payload["new_pin"]).strip()
    if "live_enabled" in payload:
        v["live_enabled"] = bool(payload["live_enabled"])
    _save_vault(v)
    return JSONResponse({"ok": True, "message": "Vault saved securely on server."})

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
  .proxy-card { background: rgba(59, 130, 246, 0.08); border: 1px solid #2563eb; border-radius: 10px; padding: 12px 15px; margin-bottom: 14px; }
  .controls { display: flex; flex-wrap: wrap; gap: 10px; align-items: end; margin-bottom: 12px; }
  .field { display: flex; flex-direction: column; gap: 4px; font-size: 12px; color: var(--muted); }
  input, select, button { background: #0e1420; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 6px 9px; font-size: 13px; }
  button { cursor: pointer; font-weight: 600; }
  button.primary { background: var(--gold); color: #111; border-color: var(--gold); }
  button.blue-btn { background: #2563eb; color: #fff; border-color: #2563eb; }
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
      <div style="display:flex; flex-wrap:wrap; gap:10px; align-items:center; justify-content:space-between;">
        <div style="font-size:12.5px; color:#93c5fd; font-weight:600;">
          Bybit Cloudflare Worker Proxy URL <span style="font-weight:400; color:var(--muted);">(Built-in default active — override anytime)</span>
        </div>
        <div style="display:flex; flex:1; min-width:280px; gap:8px;">
          <input type="text" id="proxyUrlInput" value="{DEFAULT_BYBIT_PROXY_URL}" placeholder="https://your-worker.workers.dev" style="flex:1;" />
          <button class="blue-btn" onclick="saveProxyUrl()">Save Proxy URL</button>
          <button onclick="clearProxyUrl()">Reset Default</button>
        </div>
      </div>
    </div>

    <div id="errorBanner" class="error-banner"></div>
    <div id="toastBanner" class="toast"></div>

    <div class="grid">
      <div class="card">
        <div class="controls">
          <div class="field">
            <label>Asset</label>
            <select id="assetFilter">
              <option value="ALL">ALL (BTC, ETH, XAUT)</option>
              <option value="BTC">BTC</option>
              <option value="ETH">ETH</option>
              <option value="XAUT">XAUT (Gold)</option>
            </select>
          </div>
          <div class="field">
            <label>ROI / Return Basis</label>
            <select id="roiBasis">
              <option value="VIDEO">Video Strategy (Entry Spread %)</option>
              <option value="DECAY_ROI">Decay ROI % (Entry Fees Only)</option>
              <option value="WORST_CASE">Worst-Case Early Exit ROI %</option>
            </select>
          </div>
          <div class="field">
            <label>Min Return / ROI (%)</label>
            <input type="number" id="minReturn" value="50" step="5" style="width:90px;" />
          </div>
          <div class="field">
            <label>Type</label>
            <select id="optionType">
              <option value="ALL">ALL</option>
              <option value="CALL">CALL</option>
              <option value="PUT">PUT</option>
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
              <option value="true">Active Bids & Asks Only</option>
              <option value="false">Show Zero-Bid Contracts</option>
            </select>
          </div>
          <button id="toggleAuto" class="toggle-on">Auto-Refresh: ON</button>
          <button id="refreshNow" class="primary">Refresh Now</button>
        </div>

        <div style="overflow-x:auto;">
          <table>
            <thead>
              <tr>
                <th>Asset</th>
                <th>Type</th>
                <th>Strike</th>
                <th>Expiry</th>
                <th>Buy Ask ($)</th>
                <th>Sell Bid ($)</th>
                <th>Spread ($)</th>
                <th>Video Ret %</th>
                <th>Decay ROI %</th>
                <th>Worst ROI %</th>
                <th>Units (D / B)</th>
                <th>Auto Qty</th>
                <th>Action</th>
              </tr>
            </thead>
            <tbody id="tableBody">
              <tr><td colspan="13" style="text-align:center; color: var(--muted);">Loading live option chains...</td></tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <h3 style="margin-top:0; font-size:15px;">Step-by-Step USD & INR Breakdown</h3>
        <div id="calcContract" style="font-size:12.5px; color:var(--gold); margin-bottom:10px;">Click any row in the scanner table to inspect exact math.</div>

        <div class="controls" style="margin-bottom:8px;">
          <div class="field"><label>Qty</label><input type="number" id="calcQty" value="0.1" step="0.01" style="width:75px;"></div>
          <div class="field"><label>Buy Ask ($)</label><input type="number" id="calcBuy" value="35" step="0.5" style="width:80px;"></div>
          <div class="field"><label>Sell Bid ($)</label><input type="number" id="calcSell" value="70" step="0.5" style="width:80px;"></div>
          <div class="field"><label>Spot ($)</label><input type="number" id="calcSpot" value="85000" step="100" style="width:90px;"></div>
        </div>
        <div class="controls" style="margin-bottom:8px;">
          <div class="field"><label>Delta ₹/$</label><input type="number" id="deltaRate" value="85" step="0.5" style="width:75px;"></div>
          <div class="field"><label>Shark ₹/USDT</label><input type="number" id="sharkRate" value="102" step="0.5" style="width:85px;"></div>
          <div class="field"><label>GST %</label><input type="number" id="calcGst" value="18" step="1" style="width:65px;"></div>
        </div>

        <table class="math-table">
          <thead><tr><th>Line Item</th><th>USD / USDT</th><th>INR (₹)</th></tr></thead>
          <tbody id="mathBody"></tbody>
        </table>
      </div>
    </div>
  </div>

  <script>
    let autoRefresh = true;
    let scanTimer = null;
    let scanInFlight = false;
    let latestRows = [];

    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function tierClass(t) {{ return t === "GOOD" ? "tier-good" : (t === "MODERATE" ? "tier-mod" : "tier-thin"); }}

    function calcFee(qty, spot, price, notPct, capPct, gstPct) {{
      if (qty <= 0 || price <= 0) return 0;
      const notFee = spot > 0 ? spot * (notPct / 100) : Infinity;
      const capFee = price * (capPct / 100);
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
      const feeDUsd = calcFee(qty, spot, buy, 0.015, 12.5, gst);
      const feeSUsd = calcFee(qty, spot, sell, 0.010, 3.5, gst);
      const totFeesUsd = feeDUsd + feeSUsd;

      const buyGrossInr = buyGrossUsd * dRate;
      const feeDInr = feeDUsd * dRate;
      const buyTotInr = buyGrossInr + feeDInr;

      const sellGrossInr = sellGrossUsd * sRate;
      const feeSInr = feeSUsd * sRate;
      const sellNetInr = sellGrossInr - feeSInr;

      const netUsd = (sellGrossUsd - buyGrossUsd) - totFeesUsd;
      const netInr = sellNetInr - buyTotInr;
      const fxBonusInr = (sellGrossUsd - feeSUsd) * (sRate - dRate);

      document.getElementById("mathBody").innerHTML = `
        <tr><td>Buy Leg (Delta @ ₹${{dRate}}) <span class="formula-hint">${{qty}} × $${{buy.toFixed(2)}}</span></td><td>-$${{buyGrossUsd.toFixed(2)}}</td><td>-₹${{buyGrossInr.toFixed(2)}}</td></tr>
        <tr><td>Sell Leg (Shark @ ₹${{sRate}}) <span class="formula-hint">${{qty}} × $${{sell.toFixed(2)}}</span></td><td>+$${{sellGrossUsd.toFixed(2)}}</td><td>+₹${{sellGrossInr.toFixed(2)}}</td></tr>
        <tr><td>Entry Fees + ${{gst}}% GST <span class="formula-hint">D: $${{feeDUsd.toFixed(2)}} | S: $${{feeSUsd.toFixed(2)}}</span></td><td>-$${{totFeesUsd.toFixed(2)}}</td><td>-₹${{(feeDInr + feeSInr).toFixed(2)}}</td></tr>
        <tr><td>FX Spread Bonus <span class="formula-hint">₹${{sRate}} − ₹${{dRate}} on net USDT</span></td><td>—</td><td class="ret-high">+₹${{fxBonusInr.toFixed(2)}}</td></tr>
        <tr><td><strong>Net Decay Profit (₹0 Exit Fee)</strong></td><td class="${{netUsd >= 0 ? 'ret-high' : 'ret-neg'}}"><strong>$${{netUsd.toFixed(2)}}</strong></td><td class="${{netInr >= 0 ? 'ret-high' : 'ret-neg'}}"><strong>₹${{netInr.toFixed(2)}}</strong></td></tr>
      `;
    }}

    async function saveProxyUrl() {{
      const val = document.getElementById("proxyUrlInput").value.trim();
      const res = await fetch("/api/proxy", {{ method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{bybit_proxy_url: val}}) }});
      const data = await res.json();
      if (data.ok) {{
        document.getElementById("proxyUrlInput").value = data.bybit_proxy_url;
        fetchScan(true);
      }}
    }}

    async function clearProxyUrl() {{
      const res = await fetch("/api/proxy/clear", {{ method: "POST" }});
      const data = await res.json();
      document.getElementById("proxyUrlInput").value = data.bybit_proxy_url;
      fetchScan(true);
    }}

    function scheduleNextScan() {{
      if (scanTimer) clearTimeout(scanTimer);
      if (autoRefresh) {{
        scanTimer = setTimeout(() => fetchScan(false), 2500);
      }}
    }}

    async function fetchScan(force = false) {{
      if (scanInFlight && !force) return;
      if (scanTimer) {{ clearTimeout(scanTimer); scanTimer = null; }}
      scanInFlight = true;
      try {{
        const asset = document.getElementById("assetFilter").value;
        const roiBasis = document.getElementById("roiBasis").value;
        const minReturn = document.getElementById("minReturn").value || 0;
        const optionType = document.getElementById("optionType").value;
        const direction = document.getElementById("direction").value;
        const onlyLiquid = document.getElementById("onlyLiquid").value;

        const url = `/api/scan?asset=${{asset}}&min_return=${{minReturn}}&option_type=${{optionType}}&direction=${{direction}}&only_liquid=${{onlyLiquid}}&roi_basis=${{roiBasis}}&force=${{force}}`;
        const res = await fetch(url);
        const data = await res.json();

        const errBanner = document.getElementById("errorBanner");
        if (data.errors && data.errors.length > 0) {{
          errBanner.style.display = "block";
          errBanner.textContent = data.errors.join(" | ");
        }} else {{
          errBanner.style.display = "none";
        }}

        const cacheTag = data.cache_hit ? " [Cached]" : "";
        document.getElementById("metaStats").textContent =
          `Delta: ${{data.delta_contracts}} | Bybit: ${{data.bybit_contracts}} | Matches: ${{data.matched_opportunities}} (${{data.latency_ms}}ms${{cacheTag}})`;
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
            <td class="${{r.decay_roi_pct >= 0 ? 'ret-high' : 'ret-neg'}}">${{r.decay_roi_pct.toFixed(1)}}%</td>
            <td class="${{r.worst_roi_pct >= 0 ? 'ret-high' : 'ret-neg'}}">${{r.worst_roi_pct.toFixed(1)}}%</td>
            <td>${{r.delta_units}} / ${{r.bybit_units}} <span class="${{tierClass(r.liquidity_tier)}}">(${{r.liquidity_tier}})</span></td>
            <td><strong>${{r.suggested_qty}}</strong></td>
            <td><button class="mini primary" onclick="event.stopPropagation(); manualPaper(${{idx}})">Send to Paper</button></td>
          </tr>
        `).join("");
      }} catch (e) {{
        document.getElementById("errorBanner").style.display = "block";
        document.getElementById("errorBanner").textContent = "Scanner connection error: " + e.message;
      }} finally {{
        scanInFlight = false;
        scheduleNextScan();
      }}
    }}

    function selectRow(idx) {{
      const r = latestRows[idx];
      if (!r) return;
      document.getElementById("calcContract").textContent = `${{r.asset}} ${{r.expiry}} $${{r.strike}} ${{r.type}} (Video: ${{r.return_pct.toFixed(1)}}% | Decay ROI: ${{r.decay_roi_pct.toFixed(1)}}%)`;
      document.getElementById("calcBuy").value = r.buy_price;
      document.getElementById("calcSell").value = r.sell_price;
      document.getElementById("calcSpot").value = r.spot || 85000;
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
        btn.textContent = "Auto-Refresh: ON"; btn.className = "toggle-on"; dot.className = "dot"; txt.textContent = "Live (2.5s)";
        fetchScan(false);
      }} else {{
        btn.textContent = "Auto-Refresh: OFF"; btn.className = ""; dot.className = "dot paused"; txt.textContent = "Paused";
        if (scanTimer) {{ clearTimeout(scanTimer); scanTimer = null; }}
      }}
    }});

    document.getElementById("refreshNow").addEventListener("click", () => fetchScan(true));
    ["assetFilter", "roiBasis", "minReturn", "optionType", "direction", "onlyLiquid"].forEach(id => {{
      document.getElementById(id).addEventListener("change", () => fetchScan(false));
    }});
    ["calcQty", "calcBuy", "calcSell", "calcSpot", "deltaRate", "sharkRate", "calcGst"].forEach(id => {{
      document.getElementById(id).addEventListener("input", updateCalc);
    }});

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
    .stats-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 12px; margin-bottom: 16px; }}
    .stat-box {{ background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 13px; }}
    .stat-box .lbl {{ font-size: 11.5px; color: var(--muted); text-transform: uppercase; }}
    .stat-box .val {{ font-size: 20px; font-weight: 700; margin-top: 4px; }}
    .stat-box .sub {{ font-size: 12px; color: var(--muted); margin-top: 2px; }}
    .modal-bg {{ display: none; position: fixed; inset: 0; background: rgba(0,0,0,0.75); z-index: 999; align-items: center; justify-content: center; padding: 16px; }}
    .modal-card {{ background: var(--card); border: 1px solid var(--border); border-radius: 12px; max-width: 820px; width: 100%; padding: 18px; }}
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
          <a href="/live">3. Live API Vault</a>
        </div>
      </div>
      <div class="status">
        <span><span id="paperDot" class="dot paused"></span> <span id="paperStatusText">Algo OFF</span></span>
        <span id="paperLatency">—</span>
        <span id="paperLastTick">—</span>
      </div>
    </header>

    <div class="stats-grid">
      <div class="stat-box"><div class="lbl">Total Portfolio Equity</div><div id="eqInr" class="val">₹1,00,000</div><div id="eqUsd" class="sub">$1,083.33</div></div>
      <div class="stat-box"><div class="lbl">Delta Free Cash (₹85/$)</div><div id="dCash" class="val">₹50,000</div><div id="dCashUsd" class="sub">$588.24</div></div>
      <div class="stat-box"><div class="lbl">CoinSwitch/Shark Cash (₹102/USDT)</div><div id="sCash" class="val">₹50,000</div><div id="sCashUsd" class="sub">$490.20</div></div>
      <div class="stat-box"><div class="lbl">Unrealized P&L (Open)</div><div id="uPnl" class="val">₹0.00</div><div id="uPnlUsd" class="sub">$0.00</div></div>
      <div class="stat-box"><div class="lbl">Realized P&L (Closed)</div><div id="rPnl" class="val">₹0.00</div><div id="rPnlUsd" class="sub">$0.00</div></div>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:10px;">
        <h3 style="margin:0; font-size:15px;">Algo Rules, MTM Mode & Real Exchange Fees</h3>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button id="toggleAlgoBtn" class="primary" onclick="toggleAlgo()">Turn Algo ON</button>
          <a href="/api/paper/export" style="text-decoration:none;"><button>Export CSV</button></a>
          <button class="danger" onclick="resetPaper()">Reset ₹1,00,000</button>
        </div>
      </div>

      <div class="controls">
        <div class="field"><label>Assets</label><select id="cfgAssets"><option value="ALL">ALL</option><option value="BTC">BTC</option><option value="ETH">ETH</option><option value="XAUT">XAUT</option></select></div>
        <div class="field"><label>Min Return (%)</label><input type="number" id="cfgMinRet" value="50" style="width:75px;"></div>
        <div class="field"><label>Max Open Trades</label><input type="number" id="cfgMaxOpen" value="3" style="width:75px;"></div>
        <div class="field"><label>Liquidity Use (%)</label><input type="number" id="cfgLiqPct" value="50" style="width:75px;"></div>
        <div class="field"><label>Max Alloc / Trade (%)</label><input type="number" id="cfgMaxAlloc" value="20" style="width:80px;"></div>
        <div class="field"><label>Delta ₹/$</label><input type="number" id="cfgDRate" value="85" step="0.5" style="width:70px;"></div>
        <div class="field"><label>Shark ₹/USDT</label><input type="number" id="cfgSRate" value="102" step="0.5" style="width:75px;"></div>
        <div class="field">
          <label>Live Unrealized P&L (MTM Mode)</label>
          <select id="cfgMtmMode" onchange="applyConfig()">
            <option value="MARK">Exchange Mark Price (No Fake Spread Loss)</option>
            <option value="WORST_CASE">Worst-Case Liquidation (Bid / Ask)</option>
          </select>
        </div>
      </div>

      <div class="controls">
        <div class="field"><label>Delta Notional (%)</label><input type="number" id="cfgDNot" value="0.015" step="0.001" style="width:85px;"></div>
        <div class="field"><label>Delta Cap (%)</label><input type="number" id="cfgDCap" value="12.5" step="0.5" style="width:75px;"></div>
        <div class="field"><label>Shark Notional (%)</label><input type="number" id="cfgSNot" value="0.010" step="0.001" style="width:85px;"></div>
        <div class="field"><label>Shark Cap (%)</label><input type="number" id="cfgSCap" value="3.5" step="0.5" style="width:75px;"></div>
        <div class="field"><label>GST (%)</label><input type="number" id="cfgGst" value="18" step="1" style="width:65px;"></div>
        <div class="field"><label>Short Margin (% Spot)</label><input type="number" id="cfgMarginPct" value="10" step="1" style="width:85px;"></div>
        <div class="field"><label>Slippage Buffer (%)</label><input type="number" id="cfgSlipPct" value="0" step="0.5" style="width:85px;"></div>
        <div class="field">
          <label>Disaster Hedge (Far-OTM Wing)</label>
          <select id="cfgHedge">
            <option value="false">OFF (Standard Video Strategy)</option>
            <option value="true">ON (Buy Far-OTM Wing)</option>
          </select>
        </div>
        <button class="primary" onclick="applyConfig()">Apply Settings</button>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Open Paper Positions (USD & INR Breakdown)</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Contract</th>
              <th>Status</th>
              <th>Qty / Lots</th>
              <th>Entry (D / CS)</th>
              <th>Live (D / CS)</th>
              <th>Traded Amt (₹ / $)</th>
              <th>Unrealized P&L</th>
              <th>ROI %</th>
              <th>Action</th>
            </tr>
          </thead>
          <tbody id="openBody">
            <tr><td colspan="9" style="text-align:center; color:var(--muted);">No open paper trades yet.</td></tr>
          </tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Ended Paper Trades History</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Closed At (IST)</th>
              <th>Contract</th>
              <th>Reason</th>
              <th>Qty</th>
              <th>Entry (D / CS)</th>
              <th>Exit (D / CS)</th>
              <th>Traded Amt (₹ / $)</th>
              <th>ROI %</th>
              <th>Realized P&L</th>
              <th>Graph</th>
            </tr>
          </thead>
          <tbody id="closedBody">
            <tr><td colspan="10" style="text-align:center; color:var(--muted);">No closed trades yet.</td></tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>

  <div id="graphModal" class="modal-bg" onclick="if(event.target===this) closeGraph()">
    <div class="modal-card">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:10px;">
        <strong id="graphTitle">Trade P&L Timeline</strong>
        <button onclick="closeGraph()">Close</button>
      </div>
      <div id="graphStats" style="display:flex; gap:14px; flex-wrap:wrap; font-size:12.5px; margin-bottom:10px; color:var(--muted);"></div>
      <div id="graphSvgWrap" style="background:#0e1420; border:1px solid var(--border); border-radius:8px; padding:10px;"></div>
    </div>
  </div>

  <script>
    let latestPaper = null;
    let paperTimer = null;
    let paperInFlight = false;
    let cfgLoaded = false;

    function fmtInr(v) {{
      const s = v >= 0 ? "" : "-";
      return s + "₹" + Math.abs(v).toLocaleString("en-IN", {{minimumFractionDigits: 2, maximumFractionDigits: 2}});
    }}

    function syncCfgInputs(c) {{
      if (!c || cfgLoaded) return;
      document.getElementById("cfgAssets").value = c.assets || "ALL";
      document.getElementById("cfgMinRet").value = c.min_return_pct ?? 50;
      document.getElementById("cfgMaxOpen").value = c.max_open_trades ?? 3;
      document.getElementById("cfgLiqPct").value = c.liquidity_usage_pct ?? 50;
      document.getElementById("cfgMaxAlloc").value = c.max_alloc_pct ?? 20;
      document.getElementById("cfgDRate").value = c.delta_rate ?? 85;
      document.getElementById("cfgSRate").value = c.shark_rate ?? 102;
      document.getElementById("cfgMtmMode").value = c.mtm_mode || "MARK";
      document.getElementById("cfgDNot").value = c.delta_notional_pct ?? 0.015;
      document.getElementById("cfgDCap").value = c.delta_cap_pct ?? 12.5;
      document.getElementById("cfgSNot").value = c.shark_notional_pct ?? 0.010;
      document.getElementById("cfgSCap").value = c.shark_cap_pct ?? 3.5;
      document.getElementById("cfgGst").value = c.gst_pct ?? 18;
      document.getElementById("cfgMarginPct").value = c.short_margin_pct ?? 10;
      document.getElementById("cfgSlipPct").value = c.slippage_pct ?? 0;
      document.getElementById("cfgHedge").value = String(Boolean(c.hedge_enabled));
      cfgLoaded = true;
    }}

    function renderPaper(p) {{
      latestPaper = p;
      syncCfgInputs(p.config);
      document.getElementById("eqInr").textContent = fmtInr(p.equity_inr);
      document.getElementById("eqUsd").textContent = `$${{p.equity_usd.toFixed(2)}}`;
      document.getElementById("dCash").textContent = fmtInr(p.delta_cash_inr);
      document.getElementById("dCashUsd").textContent = `$${{p.delta_cash_usd.toFixed(2)}}`;
      document.getElementById("sCash").textContent = fmtInr(p.shark_cash_inr);
      document.getElementById("sCashUsd").textContent = `$${{p.shark_cash_usd.toFixed(2)}}`;

      const uEl = document.getElementById("uPnl");
      uEl.textContent = fmtInr(p.unrealized_pnl_inr);
      uEl.style.color = p.unrealized_pnl_inr >= 0 ? "var(--green)" : "var(--red)";
      document.getElementById("uPnlUsd").textContent = `$${{p.unrealized_pnl_usd.toFixed(2)}}`;

      const rEl = document.getElementById("rPnl");
      rEl.textContent = fmtInr(p.realized_pnl_inr);
      rEl.style.color = p.realized_pnl_inr >= 0 ? "var(--green)" : "var(--red)";
      document.getElementById("rPnlUsd").textContent = `$${{p.realized_pnl_usd.toFixed(2)}}`;

      const btn = document.getElementById("toggleAlgoBtn");
      const dot = document.getElementById("paperDot");
      const st = document.getElementById("paperStatusText");
      if (p.algo_enabled) {{
        btn.textContent = "Turn Algo OFF"; btn.className = "toggle-on"; dot.className = "dot"; st.textContent = "Algo RUNNING (24/7)";
      }} else {{
        btn.textContent = "Turn Algo ON"; btn.className = "primary"; dot.className = "dot paused"; st.textContent = "Algo OFF";
      }}

      const isWorst = (p.config?.mtm_mode || "MARK") === "WORST_CASE";
      const openBody = document.getElementById("openBody");
      if (!p.open_positions.length) {{
        openBody.innerHTML = `<tr><td colspan="9" style="text-align:center; color:var(--muted);">No open paper trades yet.</td></tr>`;
      }} else {{
        openBody.innerHTML = p.open_positions.map(pos => {{
          const liveD = isWorst ? pos.current_delta_bid : pos.current_delta_mark;
          const liveS = pos.shark_decayed ? pos.shark_exit_usd : (isWorst ? pos.current_bybit_ask : pos.current_bybit_mark);
          const altLabel = isWorst ? "Mark" : "Worst";
          return `
            <tr>
              <td><strong>${{pos.asset}} ${{pos.type}} $${{Number(pos.strike).toLocaleString()}}</strong><br><span style="font-size:11px; color:var(--muted);">${{pos.expiry}} | ${{pos.opened_at}}</span></td>
              <td style="font-size:11.5px; color:${{pos.shark_decayed ? 'var(--gold)' : 'var(--green)'}};">${{pos.status_note}}</td>
              <td>${{pos.qty}} <br><span style="font-size:11px; color:var(--muted);">D:${{pos.delta_lots}} / CS:${{pos.cs_lots}}</span></td>
              <td>$${{pos.entry_buy_usd.toFixed(2)}} / $${{pos.entry_sell_usd.toFixed(2)}}</td>
              <td>$${{Number(liveD).toFixed(2)}} / $${{Number(liveS).toFixed(2)}}</td>
              <td>${{fmtInr(pos.traded_amount_inr)}}<br><span style="font-size:11px; color:var(--muted);">$${{pos.traded_amount_usd.toFixed(2)}}</span></td>
              <td class="${{pos.unrealized_inr >= 0 ? 'ret-high' : 'ret-neg'}}">${{fmtInr(pos.unrealized_inr)}} ($${{pos.unrealized_usd.toFixed(2)}})<br><span style="font-size:11px; color:var(--muted);">${{altLabel}}: ${{fmtInr(pos.alt_unrealized_inr)}}</span></td>
              <td class="${{pos.roi_pct >= 0 ? 'ret-high' : 'ret-neg'}}"><strong>${{pos.roi_pct.toFixed(2)}}%</strong><br><span style="font-size:11px; color:var(--muted);">${{altLabel}}: ${{pos.alt_roi_pct.toFixed(2)}}%</span></td>
              <td style="display:flex; gap:5px;">
                <button class="mini" onclick="openGraph('${{pos.id}}')">📈 Graph (${{pos.history_count || 0}})</button>
                <button class="mini danger" onclick="closeTrade('${{pos.id}}')">Close</button>
              </td>
            </tr>
          `;
        }}).join("");
      }}

      const closedBody = document.getElementById("closedBody");
      if (!p.closed_trades.length) {{
        closedBody.innerHTML = `<tr><td colspan="10" style="text-align:center; color:var(--muted);">No closed trades yet.</td></tr>`;
      }} else {{
        closedBody.innerHTML = p.closed_trades.map(t => `
          <tr>
            <td style="font-size:11.5px;">${{t.closed_at}}</td>
            <td><strong>${{t.asset}} ${{t.type}} $${{Number(t.strike).toLocaleString()}}</strong><br><span style="font-size:11px; color:var(--muted);">${{t.expiry}}</span></td>
            <td style="font-size:11.5px;">${{t.reason}}</td>
            <td>${{t.qty}}</td>
            <td>$${{t.entry_buy_usd.toFixed(2)}} / $${{t.entry_sell_usd.toFixed(2)}}</td>
            <td>$${{t.exit_delta_usd.toFixed(2)}} / $${{t.exit_shark_usd.toFixed(2)}}</td>
            <td>${{fmtInr(t.traded_amount_inr || 0)}}<br><span style="font-size:11px; color:var(--muted);">$${{(t.traded_amount_usd || 0).toFixed(2)}}</span></td>
            <td class="${{(t.roi_pct || 0) >= 0 ? 'ret-high' : 'ret-neg'}}"><strong>${{(t.roi_pct || 0).toFixed(2)}}%</strong></td>
            <td class="${{t.realized_inr >= 0 ? 'ret-high' : 'ret-neg'}}">${{fmtInr(t.realized_inr)}} ($${{t.realized_usd.toFixed(2)}})</td>
            <td><button class="mini" onclick="openGraph('${{t.id}}')">📈 Graph</button></td>
          </tr>
        `).join("");
      }}
    }}

    function scheduleNextPaper() {{
      if (paperTimer) clearTimeout(paperTimer);
      paperTimer = setTimeout(tickPaper, 2500);
    }}

    async function tickPaper() {{
      if (paperInFlight) return;
      if (paperTimer) {{ clearTimeout(paperTimer); paperTimer = null; }}
      paperInFlight = true;
      try {{
        const res = await fetch("/api/paper/tick");
        const data = await res.json();
        document.getElementById("paperLatency").textContent = `${{data.latency_ms}}ms${{data.cache_hit ? ' [Cached]' : ''}}`;
        document.getElementById("paperLastTick").textContent = data.timestamp_ist;
        if (data.paper) renderPaper(data.paper);
      }} catch (e) {{
        console.error(e);
      }} finally {{
        paperInFlight = false;
        scheduleNextPaper();
      }}
    }}

    async function applyConfig(extra = {{}}) {{
      const payload = {{
        assets: document.getElementById("cfgAssets").value,
        min_return_pct: parseFloat(document.getElementById("cfgMinRet").value) || 0,
        max_open_trades: parseInt(document.getElementById("cfgMaxOpen").value) || 3,
        liquidity_usage_pct: parseFloat(document.getElementById("cfgLiqPct").value) || 50,
        max_alloc_pct: parseFloat(document.getElementById("cfgMaxAlloc").value) || 20,
        delta_rate: parseFloat(document.getElementById("cfgDRate").value) || 85,
        shark_rate: parseFloat(document.getElementById("cfgSRate").value) || 102,
        mtm_mode: document.getElementById("cfgMtmMode").value,
        delta_notional_pct: parseFloat(document.getElementById("cfgDNot").value) || 0.015,
        delta_cap_pct: parseFloat(document.getElementById("cfgDCap").value) || 12.5,
        shark_notional_pct: parseFloat(document.getElementById("cfgSNot").value) || 0.010,
        shark_cap_pct: parseFloat(document.getElementById("cfgSCap").value) || 3.5,
        gst_pct: parseFloat(document.getElementById("cfgGst").value) || 18,
        short_margin_pct: parseFloat(document.getElementById("cfgMarginPct").value) || 10,
        slippage_pct: parseFloat(document.getElementById("cfgSlipPct").value) || 0,
        hedge_enabled: document.getElementById("cfgHedge").value === "true",
        ...extra,
      }};
      const res = await fetch("/api/paper/config", {{
        method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify(payload)
      }});
      const data = await res.json();
      if (data.paper) renderPaper(data.paper);
    }}

    function toggleAlgo() {{
      const next = !(latestPaper && latestPaper.algo_enabled);
      applyConfig({{algo_enabled: next}});
    }}

    async function closeTrade(id) {{
      const res = await fetch(`/api/paper/close/${{id}}`, {{method: "POST"}});
      const data = await res.json();
      if (data.paper) renderPaper(data.paper);
    }}

    async function resetPaper() {{
      if (!confirm("Reset paper account to ₹1,00,000 and clear positions?")) return;
      const res = await fetch("/api/paper/reset", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{starting_capital_inr: 100000}})}});
      const data = await res.json();
      if (data.paper) renderPaper(data.paper);
    }}

    async function openGraph(id) {{
      const modal = document.getElementById("graphModal");
      document.getElementById("graphTitle").textContent = "Loading trade history...";
      document.getElementById("graphSvgWrap").innerHTML = "";
      modal.style.display = "flex";
      const res = await fetch(`/api/paper/history/${{id}}`);
      const data = await res.json();
      if (!data.ok) {{
        document.getElementById("graphTitle").textContent = "History unavailable";
        return;
      }}
      const pts = data.pnl_history || [];
      document.getElementById("graphTitle").textContent = `${{data.asset}} ${{data.type}} $${{Number(data.strike).toLocaleString()}} (${{data.expiry}}) — ${{pts.length}} pts`;
      document.getElementById("graphStats").innerHTML = `
        <span>Traded Amt: <strong>${{fmtInr(data.traded_amount_inr || 0)}}</strong> (Buy: ${{fmtInr(data.buy_cost_inr || 0)}} + Margin: ${{fmtInr(data.margin_locked_inr || 0)}})</span>
        <span class="ret-high">MFE (Max Profit): <strong>${{fmtInr(data.max_profit_inr || 0)}}</strong></span>
        <span class="ret-neg">MAE (Max Loss): <strong>${{fmtInr(data.max_loss_inr || 0)}}</strong></span>
      `;
      if (pts.length < 2) {{
        document.getElementById("graphSvgWrap").innerHTML = `<div style="padding:20px; text-align:center; color:var(--muted);">Waiting for at least 2 price ticks...</div>`;
        return;
      }}
      const W = 760, H = 240, pad = 28;
      const vals = pts.map(p => p.u);
      const minV = Math.min(0, ...vals), maxV = Math.max(1, ...vals);
      const span = (maxV - minV) || 1;
      const coords = pts.map((p, i) => {{
        const x = pad + (i / (pts.length - 1)) * (W - 2 * pad);
        const y = H - pad - ((p.u - minV) / span) * (H - 2 * pad);
        return `${{x.toFixed(1)}},${{y.toFixed(1)}}`;
      }}).join(" ");
      const zeroY = H - pad - ((0 - minV) / span) * (H - 2 * pad);
      document.getElementById("graphSvgWrap").innerHTML = `
        <svg viewBox="0 0 ${{W}} ${{H}}" style="width:100%; height:auto;">
          <line x1="${{pad}}" y1="${{zeroY.toFixed(1)}}" x2="${{W - pad}}" y2="${{zeroY.toFixed(1)}}" stroke="#334155" stroke-dasharray="4 4" />
          <polyline fill="none" stroke="#f5b731" stroke-width="2" points="${{coords}}" />
          <text x="${{pad}}" y="16" fill="#8b9bb4" font-size="11">Max: ${{fmtInr(maxV)}} | Start: ${{pts[0].t}}</text>
          <text x="${{pad}}" y="${{H - 6}}" fill="#8b9bb4" font-size="11">Min: ${{fmtInr(minV)}} | Latest: ${{pts[pts.length - 1].t}}</text>
        </svg>
      `;
    }}

    function closeGraph() {{
      document.getElementById("graphModal").style.display = "none";
    }}

    tickPaper();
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
    </header>

    <div class="card" style="max-width:620px;">
      <h3 style="margin-top:0;">PIN-Protected Exchange API Keys</h3>
      <p style="font-size:12.5px; color:var(--muted);">Default PIN is <strong>1234</strong>. Keys are stored only on your Oracle Cloud server in <code>live_vault.json</code>.</p>
      <div class="controls">
        <div class="field"><label>Current PIN</label><input type="password" id="vaultPin" value="1234" style="width:110px;"></div>
        <button class="primary" onclick="unlockVault()">Unlock / Check Status</button>
      </div>
      <div id="vaultStatus" style="font-size:12.5px; margin-bottom:12px; color:var(--gold);">Locked — enter PIN to view status.</div>
      <div class="controls">
        <div class="field" style="flex:1; min-width:220px;"><label>Delta API Key</label><input type="password" id="dKey" placeholder="Delta API Key"></div>
        <div class="field" style="flex:1; min-width:220px;"><label>Delta API Secret</label><input type="password" id="dSec" placeholder="Delta API Secret"></div>
      </div>
      <div class="controls">
        <div class="field" style="flex:1; min-width:220px;"><label>Bybit API Key</label><input type="password" id="bKey" placeholder="Bybit API Key"></div>
        <div class="field" style="flex:1; min-width:220px;"><label>Bybit API Secret</label><input type="password" id="bSec" placeholder="Bybit API Secret"></div>
      </div>
      <div class="controls">
        <div class="field"><label>New PIN (optional)</label><input type="password" id="newPin" placeholder="Leave blank"></div>
        <button class="primary" onclick="saveVault()">Save API Keys</button>
      </div>
    </div>
  </div>

  <script>
    async function unlockVault() {{
      const pin = document.getElementById("vaultPin").value;
      const res = await fetch(`/api/live/status?pin=${{encodeURIComponent(pin)}}`);
      const data = await res.json();
      const el = document.getElementById("vaultStatus");
      if (!data.ok) {{
        el.textContent = "Invalid PIN.";
        el.style.color = "var(--red)";
      }} else {{
        el.textContent = `Unlocked! Delta Key: ${{data.delta_key_masked || 'Not set'}} | Bybit Key: ${{data.bybit_key_masked || 'Not set'}}`;
        el.style.color = "var(--green)";
      }}
    }}
    async function saveVault() {{
      const res = await fetch("/api/live/save", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{
          pin: document.getElementById("vaultPin").value,
          delta_key: document.getElementById("dKey").value,
          delta_secret: document.getElementById("dSec").value,
          bybit_key: document.getElementById("bKey").value,
          bybit_secret: document.getElementById("bSec").value,
          new_pin: document.getElementById("newPin").value,
        }}),
      }});
      const data = await res.json();
      alert(data.message || "Saved");
      unlockVault();
    }}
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
    print("Starting Gold Detector v6 on port 8000", flush=True)
    uvicorn.run(app, host="0.0.0.0", port=8000)
