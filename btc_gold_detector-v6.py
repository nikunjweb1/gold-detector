"""
Gold Detector v6 — Live Arbitrage Scanner, 24/7 ROI Tracker & Paper Trading Engine
Compares Delta Exchange India (5:30 PM IST expiry, ₹85/USD) vs. CoinSwitch / Shark / Bybit (1:30 PM IST expiry, ₹102/USDT)
for BTC, ETH, and Gold (XAUT) Call & Put options.

Pages:
    http://localhost:8000/       -> Live Arbitrage Scanner & Daily ROI Opportunity Tracker (50%-400%+)
    http://localhost:8000/paper  -> Paper Trading Algo Engine & Portfolio Ledger (₹1 Cr Default, 25/75 Split)
    http://localhost:8000/live   -> PIN-Protected Live API Vault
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

from fastapi import Body, FastAPI, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
import requests
import uvicorn

app = FastAPI(title="Gold Detector v6 — Scanner, ROI Tracker & Paper Algo")

IST_TZ = timezone(timedelta(hours=5, minutes=30))
DELTA_TICKERS_URL = "https://api.india.delta.exchange/v2/tickers"
DIRECT_BYBIT_TICKERS_URL = "https://api.bybit.com/v5/market/tickers"
DEFAULT_BYBIT_PROXY_URL = "https://blue-frog-fe85.nikunjweb1.workers.dev"

PROXY_CONFIG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "proxy_config.json")
LEDGER_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_ledger.json")
ROI_STATS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "roi_stats.json")
VAULT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "live_vault.json")

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json", "User-Agent": "GoldDetectorV6/1.0"})

MONTH_MAP = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

SUPPORTED_ASSETS = ("BTC", "ETH", "XAUT")
ASSET_MIN_QTY: Dict[str, float] = {"BTC": 0.01, "ETH": 0.10, "XAUT": 0.01}
ROI_TIERS = (50, 100, 150, 200, 300, 400)

DELTA_RE = re.compile(r"^([CP])-(BTC|ETH|XAUT)-(\d+(?:\.\d+)?)-(\d{6})$")
BYBIT_RE = re.compile(r"^(BTC|ETH|XAUT)-(\d{1,2})([A-Z]{3})(\d{2})-(\d+(?:\.\d+)?)-([CP])(?:-(?:USDT|USDC))?$")


def now_ist() -> datetime:
    return datetime.now(IST_TZ)


def fmt_ist(dt: Optional[datetime] = None) -> str:
    return (dt or now_ist()).strftime("%Y-%m-%d %H:%M:%S IST")


def safe_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        return float(val)
    except (TypeError, ValueError):
        return default


def asset_min_qty(asset: str, configured_min: float = 0.01) -> float:
    return max(float(configured_min or 0.01), ASSET_MIN_QTY.get(asset.upper(), 0.01))


def delta_multiplier(asset: str) -> float:
    return 1000.0 if asset.upper() == "BTC" else 100.0


def _atomic_write_json(path: str, payload: Any) -> None:
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.replace(tmp, path)


def load_proxy_url() -> str:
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


def save_proxy_url(url: str) -> str:
    clean = str(url or "").strip().rstrip("/")
    _atomic_write_json(PROXY_CONFIG_FILE, {"bybit_proxy_url": clean})
    return clean or DEFAULT_BYBIT_PROXY_URL


def get_bybit_tickers_url() -> str:
    proxy = load_proxy_url()
    if proxy:
        if proxy.endswith("/v5/market/tickers"):
            return proxy
        return f"{proxy}/v5/market/tickers"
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


def calculate_exchange_fee_usd(
    exchange: str,
    qty: float,
    option_price_usd: float,
    spot_price_usd: float,
    is_settlement: bool = False,
) -> float:
    """
    Real exchange option fees (incl. 18% GST):
    - Delta Exchange India: 0.015% of Spot (or 0.015% settlement), capped at 10% (12.5% trade) of option price, + 18% GST.
    - Shark / CoinSwitch / Bybit: 0.02% trade (0.015% ITM settlement) of Spot, capped at 7% (12.5% ITM) of option price, + 18% GST.
    - OTM expiry (option_price_usd <= 0): $0.00 fee.
    """
    if qty <= 0 or option_price_usd <= 0:
        return 0.0
    ex = exchange.upper()
    if ex == "DELTA":
        notional_rate = 0.00015
        cap_rate = 0.10 if is_settlement else 0.125
        gst = 1.18
    else:
        notional_rate = 0.00015 if is_settlement else 0.00020
        cap_rate = 0.125 if is_settlement else 0.07
        gst = 1.18

    notional_fee = spot_price_usd * notional_rate if spot_price_usd > 0 else option_price_usd * cap_rate
    per_unit_fee = min(notional_fee, option_price_usd * cap_rate) * gst
    return round(per_unit_fee * qty, 4)


def compute_short_margin_inr(
    sell_price_usd: float,
    spot_usd: float,
    qty: float,
    shark_rate: float,
    short_margin_pct: float = 10.0,
) -> float:
    """Realistic short margin: max(1.5x option premium, short_margin_pct% of Spot, ₹500 floor)."""
    if qty <= 0:
        return 0.0
    premium_margin = sell_price_usd * qty * shark_rate * 1.5
    spot_margin = (spot_usd * (max(0.0, short_margin_pct) / 100.0) * qty * shark_rate) if spot_usd > 0 else 0.0
    return round(max(premium_margin, spot_margin, 500.0), 2)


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

    buy_fee_1 = calculate_exchange_fee_usd("DELTA", 1.0, buy_price_usd, spot_usd)
    unit_buy_inr = (buy_price_usd + buy_fee_1) * delta_rate
    unit_margin_inr = max(
        sell_price_usd * shark_rate * 1.5,
        (spot_usd * (max(0.0, short_margin_pct) / 100.0) * shark_rate) if spot_usd > 0 else 0.0,
        1.0,
    )
    unit_capital_inr = unit_buy_inr + unit_margin_inr
    max_qty_by_cap = max_trade_inr / unit_capital_inr if unit_capital_inr > 0 else 0.0

    capped_qty = min(raw_qty, max_qty_by_cap)
    sized_qty = math.floor((capped_qty * 100.0) + 1e-9) / 100.0
    # Sync with the ₹500 minimum margin lock
    while sized_qty >= eff_min_qty:
        actual_buy = (buy_price_usd * sized_qty + calculate_exchange_fee_usd("DELTA", sized_qty, buy_price_usd, spot_usd)) * delta_rate
        actual_margin = compute_short_margin_inr(sell_price_usd, spot_usd, sized_qty, shark_rate, short_margin_pct)
        if (actual_buy + actual_margin) <= max_trade_inr * 1.02 or sized_qty <= eff_min_qty:
            break
        sized_qty = round(sized_qty - 0.01, 2)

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
    buy_exchange: str = "DELTA",
    sell_exchange: str = "SHARK",
) -> Dict[str, float]:
    buy_gross_usd = buy_price_usd * qty
    sell_gross_usd = sell_price_usd * qty
    fee_buy_usd = calculate_exchange_fee_usd(buy_exchange, qty, buy_price_usd, spot_usd)
    fee_sell_usd = calculate_exchange_fee_usd(sell_exchange, qty, sell_price_usd, spot_usd)
    total_fees_usd = fee_buy_usd + fee_sell_usd

    gross_spread_usd = sell_gross_usd - buy_gross_usd
    net_profit_usd = gross_spread_usd - total_fees_usd

    b_rate = delta_rate if buy_exchange.upper() == "DELTA" else shark_rate
    s_rate = shark_rate if sell_exchange.upper() != "DELTA" else delta_rate

    buy_gross_inr = buy_gross_usd * b_rate
    sell_gross_inr = sell_gross_usd * s_rate
    fee_buy_inr = fee_buy_usd * b_rate
    fee_sell_inr = fee_sell_usd * s_rate
    total_fees_inr = fee_buy_inr + fee_sell_inr

    buy_total_inr = buy_gross_inr + fee_buy_inr
    sell_net_inr = sell_gross_inr - fee_sell_inr
    fx_bonus_inr = (sell_gross_usd - fee_sell_usd) * (s_rate - b_rate)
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
    max_trade_inr: float = 2000000.0,
    delta_rate: float = 85.0,
    shark_rate: float = 102.0,
    short_margin_pct: float = 10.0,
    roi_basis: str = "VIDEO",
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
        spot = d["spot"] or b["spot"] or 0.0

        if direction in ("SELL_COINSWITCH_BUY_DELTA", "SELL_SHARK_BUY_DELTA"):
            buy_ex = "Delta"
            sell_ex = "CoinSwitch / Bybit"
            buy_price = d["ask"]
            delta_avail = d["ask_size"]
            sell_price = b["bid"]
            bybit_avail = b["bid_size"]
            exit_buy_leg = d["bid"]
            exit_sell_leg = b["ask"]
            b_ex_code, s_ex_code = "DELTA", "SHARK"
            b_rate, s_rate = delta_rate, shark_rate
        else:
            buy_ex = "CoinSwitch / Bybit"
            sell_ex = "Delta"
            buy_price = b["ask"]
            bybit_avail = b["ask_size"]
            sell_price = d["bid"]
            delta_avail = d["bid_size"]
            exit_buy_leg = b["bid"]
            exit_sell_leg = d["ask"]
            b_ex_code, s_ex_code = "SHARK", "DELTA"
            b_rate, s_rate = shark_rate, delta_rate

        if only_liquid and (buy_price <= 0 or sell_price <= 0 or delta_avail <= 0 or bybit_avail <= 0):
            continue
        if buy_price <= 0:
            continue

        spread_usd = sell_price - buy_price
        return_pct = (spread_usd / buy_price) * 100.0

        sizing = calculate_dynamic_trade_size(
            asset=asset,
            delta_contracts_avail=delta_avail,
            bybit_units_avail=bybit_avail,
            buy_price_usd=buy_price,
            sell_price_usd=sell_price,
            spot_usd=spot,
            liquidity_usage_pct=liquidity_usage_pct,
            min_qty=min_qty,
            max_trade_inr=max_trade_inr,
            delta_rate=delta_rate,
            shark_rate=shark_rate,
            short_margin_pct=short_margin_pct,
        )
        ref_qty = max(sizing["suggested_qty"], sizing["eff_min_qty"])
        bd = compute_trade_breakdown(ref_qty, buy_price, sell_price, spot, delta_rate, shark_rate, b_ex_code, s_ex_code)
        margin_ref_inr = compute_short_margin_inr(sell_price, spot, ref_qty, s_rate, short_margin_pct)
        traded_amt_inr = bd["buy_total_inr"] + margin_ref_inr
        decay_roi_pct = (bd["net_profit_inr"] / traded_amt_inr * 100.0) if traded_amt_inr > 0 else 0.0

        # Worst-case early exit (close immediately at opposing bid/ask + exit fees)
        exit_b_fee = calculate_exchange_fee_usd(b_ex_code, ref_qty, exit_buy_leg, spot)
        exit_s_fee = calculate_exchange_fee_usd(s_ex_code, ref_qty, exit_sell_leg, spot)
        worst_pnl_inr = ((exit_buy_leg * ref_qty - exit_b_fee) * b_rate - bd["buy_total_inr"]) + (
            bd["sell_net_inr"] - (exit_sell_leg * ref_qty + exit_s_fee) * s_rate
        )
        worst_roi_pct = (worst_pnl_inr / traded_amt_inr * 100.0) if traded_amt_inr > 0 else 0.0

        active_metric = worst_roi_pct if str(roi_basis).upper() == "WORST" else return_pct
        if active_metric < min_return_pct:
            continue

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
            "traded_amt_inr": round(traded_amt_inr, 2),
            "spot": round(spot, 2),
            **sizing,
        })

    sort_key = "worst_roi_pct" if str(roi_basis).upper() == "WORST" else "return_pct"
    rows.sort(key=lambda r: r[sort_key], reverse=True)
    return rows


class RoiOpportunityTracker:
    """
    24/7 IST Daily ROI Opportunity Tracker.
    Counts distinct opportunity appearances (no duplicate counting while a contract stays in the same tier)
    across 50%, 100%, 150%, 200%, 300%, and 400%+ ROI, with exact IST timestamps and hourly breakdown.
    """

    def __init__(self, stats_file: str = ROI_STATS_FILE) -> None:
        self.lock = threading.Lock()
        self.stats_file = stats_file
        self.days: Dict[str, Dict[str, Any]] = {}
        self.active_state: Dict[Tuple[str, str, str, float], int] = {}
        self._current_day: str = now_ist().strftime("%Y-%m-%d")
        self._last_save_ts: float = 0.0
        self._load()

    def _empty_day(self, day_str: str) -> Dict[str, Any]:
        return {
            "date_ist": day_str,
            "counts": {str(t): 0 for t in ROI_TIERS},
            "last_seen": {str(t): None for t in ROI_TIERS},
            "hourly": {f"{h:02d}": {str(t): 0 for t in ROI_TIERS} for h in range(24)},
            "peak_roi_pct": 0.0,
            "peak_contract": None,
            "peak_time_ist": None,
            "events": [],
        }

    def _ensure_day(self, day_str: str) -> Dict[str, Any]:
        if day_str not in self.days:
            self.days[day_str] = self._empty_day(day_str)
            # Keep last 7 days only
            if len(self.days) > 7:
                for old_k in sorted(self.days.keys())[:-7]:
                    self.days.pop(old_k, None)
        return self.days[day_str]

    def _load(self) -> None:
        if not os.path.exists(self.stats_file):
            self._ensure_day(self._current_day)
            return
        try:
            with open(self.stats_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict) and isinstance(data.get("days"), dict):
                self.days = data["days"]
            self._ensure_day(self._current_day)
        except Exception:
            self.days = {}
            self._ensure_day(self._current_day)

    def _save_locked(self, force: bool = False) -> None:
        now_ts = time.time()
        if not force and (now_ts - self._last_save_ts) < 60.0:
            return
        try:
            _atomic_write_json(self.stats_file, {"days": self.days})
            self._last_save_ts = now_ts
        except Exception:
            pass

    def record_rows(self, rows: List[Dict[str, Any]], now_dt: Optional[datetime] = None) -> None:
        dt = now_dt or now_ist()
        day_str = dt.strftime("%Y-%m-%d")
        hour_str = dt.strftime("%H")
        time_str = dt.strftime("%H:%M:%S")

        with self.lock:
            rolled_over = (day_str != self._current_day)
            if rolled_over:
                self._current_day = day_str
                self.active_state.clear()
            day_rec = self._ensure_day(day_str)

            new_keys_seen: Dict[Tuple[str, str, str, float], int] = {}
            high_tier_hit = False

            for r in rows:
                roi = float(r.get("return_pct") or 0.0)
                if roi < ROI_TIERS[0]:
                    continue
                if float(r.get("buy_price") or 0.0) <= 0 or float(r.get("sell_price") or 0.0) <= 0:
                    continue

                key = (str(r["asset"]), str(r["type"]), str(r["expiry"]), float(r["strike"]))
                highest_tier = max(t for t in ROI_TIERS if roi >= t)
                new_keys_seen[key] = highest_tier
                prev_tier = self.active_state.get(key, 0)

                if roi > float(day_rec.get("peak_roi_pct") or 0.0):
                    day_rec["peak_roi_pct"] = round(roi, 2)
                    day_rec["peak_contract"] = f"{r['asset']} {r['expiry']} ${r['strike']} {r['type']}"
                    day_rec["peak_time_ist"] = f"{time_str} IST"

                if highest_tier > prev_tier:
                    crossed = [t for t in ROI_TIERS if prev_tier < t <= highest_tier]
                    for t in crossed:
                        ts_key = str(t)
                        day_rec["counts"][ts_key] = int(day_rec["counts"].get(ts_key, 0)) + 1
                        day_rec["last_seen"][ts_key] = f"{time_str} IST"
                        day_rec["hourly"][hour_str][ts_key] = int(day_rec["hourly"][hour_str].get(ts_key, 0)) + 1
                    if highest_tier >= 200:
                        high_tier_hit = True
                    day_rec["events"].insert(0, {
                        "time_ist": f"{time_str} IST",
                        "hour_ist": hour_str,
                        "tier": highest_tier,
                        "crossed_tiers": crossed,
                        "asset": r["asset"],
                        "contract": f"{r['expiry']} ${r['strike']} {r['type']}",
                        "roi_pct": round(roi, 2),
                        "decay_roi_pct": round(float(r.get("decay_roi_pct") or 0.0), 2),
                        "worst_roi_pct": round(float(r.get("worst_roi_pct") or 0.0), 2),
                        "buy_price": r["buy_price"],
                        "sell_price": r["sell_price"],
                        "spot": r.get("spot", 0.0),
                    })
                    if len(day_rec["events"]) > 250:
                        day_rec["events"] = day_rec["events"][:250]

            self.active_state = new_keys_seen
            self._save_locked(force=(rolled_over or high_tier_hit))

    def get_summary(self, date_ist: Optional[str] = None) -> Dict[str, Any]:
        with self.lock:
            target = date_ist or now_ist().strftime("%Y-%m-%d")
            day_rec = self._ensure_day(target)
            # Find peak hour for >= 50% and >= 100%
            best_hour_50 = None
            best_cnt_50 = 0
            best_hour_100 = None
            best_cnt_100 = 0
            active_hours: List[Dict[str, Any]] = []
            for h in range(24):
                hs = f"{h:02d}"
                hmap = day_rec["hourly"].get(hs, {})
                c50 = int(hmap.get("50", 0))
                c100 = int(hmap.get("100", 0))
                if c50 > best_cnt_50:
                    best_cnt_50 = c50
                    best_hour_50 = f"{hs}:00–{hs}:59 IST"
                if c100 > best_cnt_100:
                    best_cnt_100 = c100
                    best_hour_100 = f"{hs}:00–{hs}:59 IST"
                if any(int(hmap.get(str(t), 0)) > 0 for t in ROI_TIERS):
                    active_hours.append({
                        "hour_label": f"{hs}:00–{hs}:59 IST",
                        **{str(t): int(hmap.get(str(t), 0)) for t in ROI_TIERS},
                    })
            return {
                "date_ist": target,
                "available_dates": sorted(self.days.keys(), reverse=True),
                "counts": dict(day_rec["counts"]),
                "last_seen": dict(day_rec["last_seen"]),
                "peak_roi_pct": day_rec.get("peak_roi_pct", 0.0),
                "peak_contract": day_rec.get("peak_contract"),
                "peak_time_ist": day_rec.get("peak_time_ist"),
                "best_hour_50": best_hour_50,
                "best_hour_100": best_hour_100,
                "hourly_rows": active_hours,
                "events": list(day_rec["events"][:200]),
            }


ROI_TRACKER = RoiOpportunityTracker()


class PaperTradingEngine:
    def __init__(self, ledger_file: str = LEDGER_FILE) -> None:
        self.lock = threading.Lock()
        self.ledger_file = ledger_file
        self.algo_enabled = False
        self.starting_capital_inr = 10000000.0
        self.total_deposited_inr = 10000000.0
        self.delta_cash_inr = 2500000.0
        self.shark_cash_inr = 7500000.0
        self.config: Dict[str, Any] = self._default_config()
        self.open_positions: List[Dict[str, Any]] = []
        self.closed_trades: List[Dict[str, Any]] = []
        self._last_save_ts: float = 0.0
        if os.path.exists(self.ledger_file):
            self._load_ledger()
        else:
            self.reset(starting_capital_inr=10000000.0, save=False)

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
            "short_margin_pct": 10.0,
            "slippage_pct": 0.0,
            "mtm_mode": "MARK",
            "hedge_enabled": False,
            "hedge_otm_pct": 10.0,
            "hedge_max_cost_pct": 20.0,
        }

    def _migrate_ledger_locked(self) -> None:
        defaults = self._default_config()
        for k, v in defaults.items():
            if k not in self.config or self.config[k] is None:
                self.config[k] = v
        if not hasattr(self, "total_deposited_inr") or not self.total_deposited_inr:
            self.total_deposited_inr = self.starting_capital_inr

        for pos in self.open_positions:
            pos.setdefault("short_decayed", False)
            pos.setdefault("short_expiry_usd", 0.0)
            pos.setdefault("short_exit_fee_usd", 0.0)
            pos.setdefault("short_decayed_at", None)
            pos.setdefault("live_spot", float(pos.get("spot_entry") or 0.0))
            pos.setdefault("spot_entry", float(pos.get("live_spot") or 0.0))
            pos.setdefault("current_delta_mark", float(pos.get("current_delta_bid") or pos.get("entry_buy_usd") or 0.0))
            pos.setdefault("current_bybit_mark", float(pos.get("current_bybit_ask") or pos.get("entry_sell_usd") or 0.0))
            pos.setdefault("hedge_cost_inr", 0.0)
            pos.setdefault("hedge_strike", None)
            pos.setdefault("hedge_entry_usd", 0.0)
            pos.setdefault("traded_amount_inr", round(float(pos.get("buy_cost_inr", 0.0)) + float(pos.get("margin_locked_inr", 0.0)) + float(pos.get("hedge_cost_inr", 0.0)), 2))
            pos.setdefault("pnl_history", [])
            pos.setdefault("last_hist_ts", 0.0)
            pos.setdefault("max_profit_inr", float(pos.get("unrealized_inr", 0.0)))
            pos.setdefault("max_drawdown_inr", min(0.0, float(pos.get("unrealized_inr", 0.0))))
            pos.setdefault("alt_unrealized_inr", float(pos.get("unrealized_inr", 0.0)))
            pos.setdefault("alt_roi_pct", 0.0)
            pos.setdefault("unrealized_roi_pct", 0.0)

        for t in self.closed_trades:
            t.setdefault("traded_amount_inr", round(float(t.get("buy_cost_inr", 0.0)) + float(t.get("margin_locked_inr", 0.0)), 2))
            ta = float(t.get("traded_amount_inr") or 0.0)
            t.setdefault("roi_pct", round((float(t.get("realized_inr", 0.0)) / ta * 100.0) if ta > 0 else 0.0, 2))
            t.setdefault("pnl_history", [])

    def _load_ledger(self) -> None:
        try:
            with open(self.ledger_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            with self.lock:
                self.algo_enabled = bool(data.get("algo_enabled", False))
                self.starting_capital_inr = float(data.get("starting_capital_inr", 10000000.0))
                self.total_deposited_inr = float(data.get("total_deposited_inr", self.starting_capital_inr))
                self.delta_cash_inr = float(data.get("delta_cash_inr", 2500000.0))
                self.shark_cash_inr = float(data.get("shark_cash_inr", 7500000.0))
                self.config = {**self._default_config(), **(data.get("config") or {})}
                self.open_positions = list(data.get("open_positions") or [])
                self.closed_trades = list(data.get("closed_trades") or [])
                self._migrate_ledger_locked()
        except Exception:
            self.reset(starting_capital_inr=10000000.0, save=False)

    def _save_ledger_locked(self, force: bool = False) -> None:
        now_ts = time.time()
        if not force and (now_ts - self._last_save_ts) < 300.0:
            return
        payload = {
            "algo_enabled": self.algo_enabled,
            "starting_capital_inr": self.starting_capital_inr,
            "total_deposited_inr": self.total_deposited_inr,
            "delta_cash_inr": self.delta_cash_inr,
            "shark_cash_inr": self.shark_cash_inr,
            "config": self.config,
            "open_positions": self.open_positions,
            "closed_trades": self.closed_trades[:100],
        }
        try:
            _atomic_write_json(self.ledger_file, payload)
            self._last_save_ts = now_ts
        except Exception:
            pass

    def reset(self, starting_capital_inr: float = 10000000.0, save: bool = True) -> None:
        with self.lock:
            delta_part = round(starting_capital_inr * 0.25, 2)
            shark_part = round(starting_capital_inr - delta_part, 2)
            self.algo_enabled = False
            self.starting_capital_inr = round(starting_capital_inr, 2)
            self.total_deposited_inr = round(starting_capital_inr, 2)
            self.delta_cash_inr = delta_part
            self.shark_cash_inr = shark_part
            self.config = self._default_config()
            self.open_positions = []
            self.closed_trades = []
            if save:
                self._save_ledger_locked(force=True)

    def deposit_virtual_money(self, amount_inr: float, target: str = "SHARK") -> Tuple[bool, str]:
        amt = round(float(amount_inr or 0.0), 2)
        if amt <= 0:
            return False, "Deposit amount must be greater than ₹0."
        tgt = str(target or "SHARK").upper()
        with self.lock:
            if tgt == "DELTA":
                self.delta_cash_inr = round(self.delta_cash_inr + amt, 2)
            elif tgt == "SPLIT_25_75":
                d_add = round(amt * 0.25, 2)
                s_add = round(amt - d_add, 2)
                self.delta_cash_inr = round(self.delta_cash_inr + d_add, 2)
                self.shark_cash_inr = round(self.shark_cash_inr + s_add, 2)
            else:
                self.shark_cash_inr = round(self.shark_cash_inr + amt, 2)
            self.total_deposited_inr = round(self.total_deposited_inr + amt, 2)
            self._save_ledger_locked(force=True)
        return True, f"Added ₹{amt:,.0f} to {tgt}."

    def _recompute_position_mtm_locked(self, pos: Dict[str, Any]) -> None:
        qty = float(pos["qty"])
        d_rate = float(pos["delta_rate"])
        s_rate = float(pos["shark_rate"])
        spot = float(pos.get("live_spot") or pos.get("spot_entry") or 0.0)
        cur_d_bid = float(pos.get("current_delta_bid") or 0.0)
        cur_d_mark = float(pos.get("current_delta_mark") or cur_d_bid)
        cur_b_ask = float(pos.get("current_bybit_ask") or 0.0)
        cur_b_mark = float(pos.get("current_bybit_mark") or cur_b_ask)

        # MARK mode: Buy-time-only fees & bid/ask (no exit fee deducted while open)
        d_mark_inr = (cur_d_mark * qty * d_rate) - float(pos["buy_cost_inr"])
        if pos.get("short_decayed"):
            s_exit_usd = float(pos.get("short_expiry_usd") or 0.0)
            s_exit_fee = float(pos.get("short_exit_fee_usd") or 0.0)
            s_mark_inr = float(pos["sell_credit_inr"]) - ((s_exit_usd * qty + s_exit_fee) * s_rate)
            s_worst_inr = s_mark_inr
            s_mark_usd = (float(pos["entry_sell_usd"]) - s_exit_usd) * qty - s_exit_fee
            s_worst_usd = s_mark_usd
        else:
            s_mark_inr = float(pos["sell_credit_inr"]) - (cur_b_mark * qty * s_rate)
            s_exit_fee_worst = calculate_exchange_fee_usd("SHARK", qty, cur_b_ask, spot)
            s_worst_inr = float(pos["sell_credit_inr"]) - ((cur_b_ask * qty + s_exit_fee_worst) * s_rate)
            s_mark_usd = (float(pos["entry_sell_usd"]) - cur_b_mark) * qty
            s_worst_usd = (float(pos["entry_sell_usd"]) - cur_b_ask) * qty - s_exit_fee_worst

        d_exit_fee_worst = calculate_exchange_fee_usd("DELTA", qty, cur_d_bid, spot)
        d_worst_inr = ((cur_d_bid * qty - d_exit_fee_worst) * d_rate) - float(pos["buy_cost_inr"])

        hedge_cost_inr = float(pos.get("hedge_cost_inr") or 0.0)
        mark_inr = round(d_mark_inr + s_mark_inr - hedge_cost_inr, 2)
        worst_inr = round(d_worst_inr + s_worst_inr - hedge_cost_inr, 2)

        entry_fees = float(pos.get("entry_fees_usd") or 0.0)
        mark_usd = round((cur_d_mark - float(pos["entry_buy_usd"])) * qty + s_mark_usd - entry_fees, 2)
        worst_usd = round((cur_d_bid - float(pos["entry_buy_usd"])) * qty + s_worst_usd - entry_fees - d_exit_fee_worst, 2)

        mode = str(self.config.get("mtm_mode", "MARK")).upper()
        ta = float(pos.get("traded_amount_inr") or 1.0)
        if mode == "WORST_CASE":
            pos["unrealized_inr"] = worst_inr
            pos["unrealized_usd"] = worst_usd
            pos["unrealized_roi_pct"] = round((worst_inr / ta) * 100.0, 2) if ta > 0 else 0.0
            pos["alt_unrealized_inr"] = mark_inr
            pos["alt_roi_pct"] = round((mark_inr / ta) * 100.0, 2) if ta > 0 else 0.0
        else:
            pos["unrealized_inr"] = mark_inr
            pos["unrealized_usd"] = mark_usd
            pos["unrealized_roi_pct"] = round((mark_inr / ta) * 100.0, 2) if ta > 0 else 0.0
            pos["alt_unrealized_inr"] = worst_inr
            pos["alt_roi_pct"] = round((worst_inr / ta) * 100.0, 2) if ta > 0 else 0.0

        pos["max_profit_inr"] = round(max(float(pos.get("max_profit_inr", pos["unrealized_inr"])), pos["unrealized_inr"]), 2)
        pos["max_drawdown_inr"] = round(min(float(pos.get("max_drawdown_inr", 0.0)), pos["unrealized_inr"]), 2)

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "assets", "min_return_pct", "max_open_trades", "liquidity_usage_pct",
                "min_qty", "max_alloc_pct", "delta_rate", "shark_rate",
                "short_margin_pct", "slippage_pct", "mtm_mode",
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
                self._recompute_position_mtm_locked(pos)
            self._save_ledger_locked(force=True)
            return dict(self.config)

    def _find_best_hedge_locked(
        self,
        row: Dict[str, Any],
        qty: float,
        bybit_map: Optional[Dict[Tuple[str, str, str, float], Dict[str, Any]]],
    ) -> Tuple[Optional[float], float]:
        if not self.config.get("hedge_enabled") or not bybit_map:
            return None, 0.0
        asset = row["asset"]
        opt_code = "C" if row["type"] == "CALL" else "P"
        expiry = row["expiry"]
        k_short = float(row["strike"])
        otm_pct = float(self.config.get("hedge_otm_pct") or 10.0) / 100.0
        max_cost_pct = float(self.config.get("hedge_max_cost_pct") or 20.0) / 100.0
        spread_usd = max(0.01, float(row["sell_price"]) - float(row["buy_price"]))
        budget_usd = spread_usd * max_cost_pct
        target_strike = k_short * (1.0 + otm_pct) if opt_code == "C" else k_short * (1.0 - otm_pct)

        candidates: List[Tuple[float, float, float]] = []
        for (a, oc, exp, k_h), q in bybit_map.items():
            if a != asset or oc != opt_code or exp != expiry:
                continue
            ask_h = float(q.get("ask") or 0.0)
            if ask_h <= 0:
                continue
            if opt_code == "C" and k_h <= k_short:
                continue
            if opt_code == "P" and k_h >= k_short:
                continue
            candidates.append((abs(k_h - target_strike), k_h, ask_h))

        if not candidates:
            return None, 0.0
        within_budget = [c for c in candidates if c[2] <= budget_usd]
        pool = within_budget if within_budget else sorted(candidates, key=lambda x: x[2])
        pool.sort(key=lambda x: x[0])
        _, best_k, best_ask = pool[0]
        return best_k, best_ask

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
        margin_pct = float(self.config.get("short_margin_pct") or 10.0)
        slip_pct = max(0.0, float(self.config.get("slippage_pct") or 0.0)) / 100.0
        spot = float(row.get("spot") or 0.0)

        buy_price = round(float(row["buy_price"]) * (1.0 + slip_pct), 4)
        sell_price = round(float(row["sell_price"]) * max(0.01, 1.0 - slip_pct), 4)
        breakdown = compute_trade_breakdown(qty, buy_price, sell_price, spot, d_rate, s_rate, "DELTA", "SHARK")

        buy_cost_inr = breakdown["buy_total_inr"]
        sell_credit_inr = breakdown["sell_net_inr"]
        margin_locked_inr = compute_short_margin_inr(sell_price, spot, qty, s_rate, margin_pct)

        hedge_strike, hedge_ask_usd = self._find_best_hedge_locked(row, qty, bybit_map)
        hedge_fee_usd = calculate_exchange_fee_usd("SHARK", qty, hedge_ask_usd, spot) if hedge_ask_usd > 0 else 0.0
        hedge_cost_inr = round((hedge_ask_usd * qty + hedge_fee_usd) * s_rate, 2) if hedge_ask_usd > 0 else 0.0

        if buy_cost_inr > self.delta_cash_inr or (margin_locked_inr + hedge_cost_inr) > self.shark_cash_inr:
            return None

        self.delta_cash_inr = round(self.delta_cash_inr - buy_cost_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr - margin_locked_inr - hedge_cost_inr, 2)

        cur_d_bid = float(row.get("delta_bid") if row.get("delta_bid") is not None else buy_price)
        cur_d_mark = float(row.get("delta_mark") or cur_d_bid or buy_price)
        cur_b_ask = float(row.get("bybit_ask") if row.get("bybit_ask") is not None else sell_price)
        cur_b_mark = float(row.get("bybit_mark") or cur_b_ask or sell_price)
        traded_amt_inr = round(buy_cost_inr + margin_locked_inr + hedge_cost_inr, 2)

        now_ts = time.time()
        pos: Dict[str, Any] = {
            "id": str(uuid.uuid4())[:8],
            "opened_at": fmt_ist(),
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
            "spot_entry": spot,
            "live_spot": spot,
            "expected_profit_usd": breakdown["net_profit_usd"],
            "expected_profit_inr": breakdown["net_profit_inr"],
            "fx_bonus_inr": breakdown["fx_bonus_inr"],
            "return_pct_entry": row["return_pct"],
            "liquidity_tier": row.get("liquidity_tier", "MODERATE"),
            "bottleneck_units": row.get("bottleneck_units", qty),
            "delta_rate": d_rate,
            "shark_rate": s_rate,
            "entry_fees_usd": breakdown["total_fees_usd"],
            "entry_fees_inr": breakdown["total_fees_inr"],
            "buy_cost_inr": buy_cost_inr,
            "sell_credit_inr": sell_credit_inr,
            "margin_locked_inr": margin_locked_inr,
            "hedge_strike": hedge_strike,
            "hedge_entry_usd": round(hedge_ask_usd, 2),
            "hedge_cost_inr": hedge_cost_inr,
            "traded_amount_inr": traded_amt_inr,
            "current_delta_bid": cur_d_bid,
            "current_delta_mark": cur_d_mark,
            "current_bybit_ask": cur_b_ask,
            "current_bybit_mark": cur_b_mark,
            "short_decayed": False,
            "short_expiry_usd": 0.0,
            "short_exit_fee_usd": 0.0,
            "short_decayed_at": None,
            "unrealized_inr": 0.0,
            "unrealized_usd": 0.0,
            "unrealized_roi_pct": 0.0,
            "alt_unrealized_inr": 0.0,
            "alt_roi_pct": 0.0,
            "max_profit_inr": 0.0,
            "max_drawdown_inr": 0.0,
            "last_hist_ts": now_ts,
            "pnl_history": [],
        }
        self._recompute_position_mtm_locked(pos)
        pos["pnl_history"].append({
            "t": now_ist().strftime("%H:%M:%S"),
            "ts": round(now_ts),
            "inr": pos["unrealized_inr"],
            "usd": pos["unrealized_usd"],
            "roi": pos["unrealized_roi_pct"],
            "d_bid": cur_d_bid,
            "b_ask": cur_b_ask,
            "spot": spot,
        })
        self.open_positions.append(pos)
        self._save_ledger_locked(force=True)
        return pos

    def open_manual_trade(self, row: Dict[str, Any], qty: Optional[float] = None) -> Tuple[Optional[Dict[str, Any]], str]:
        with self.lock:
            use_qty = float(qty) if (qty is not None and float(qty) > 0) else float(row.get("suggested_qty") or 0.0)
            eff_min = asset_min_qty(str(row.get("asset", "BTC")), float(self.config.get("min_qty", 0.01)))
            if use_qty < eff_min:
                return None, f"Minimum order size for {row.get('asset', 'this asset')} is {eff_min} units."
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
        delta_fee_usd: float = 0.0,
        shark_fee_usd: float = 0.0,
    ) -> Dict[str, Any]:
        qty = float(pos["qty"])
        d_rate = float(pos["delta_rate"])
        s_rate = float(pos["shark_rate"])
        spot = float(pos.get("live_spot") or pos.get("spot_entry") or 0.0)

        d_exit_fee_inr = delta_fee_usd * d_rate
        s_exit_fee_inr = shark_fee_usd * s_rate

        delta_proceeds_inr = (delta_exit_usd * qty * d_rate) - d_exit_fee_inr
        shark_buyback_inr = (shark_exit_usd * qty * s_rate) + s_exit_fee_inr

        self.delta_cash_inr = round(self.delta_cash_inr + delta_proceeds_inr, 2)
        if pos.get("short_decayed"):
            # Margin & net short credit already settled at 1:30 PM IST
            pass
        else:
            self.shark_cash_inr = round(self.shark_cash_inr + float(pos["margin_locked_inr"]) + float(pos["sell_credit_inr"]) - shark_buyback_inr, 2)

        hedge_cost_inr = float(pos.get("hedge_cost_inr") or 0.0)
        realized_inr = round(
            (delta_proceeds_inr - float(pos["buy_cost_inr"])) + (float(pos["sell_credit_inr"]) - shark_buyback_inr) - hedge_cost_inr,
            2,
        )
        total_fees_usd = float(pos["entry_fees_usd"]) + delta_fee_usd + shark_fee_usd
        realized_usd = round(
            (delta_exit_usd - float(pos["entry_buy_usd"])) * qty
            + (float(pos["entry_sell_usd"]) - shark_exit_usd) * qty
            - total_fees_usd,
            2,
        )
        ta = float(pos.get("traded_amount_inr") or 1.0)
        roi_pct = round((realized_inr / ta) * 100.0, 2) if ta > 0 else 0.0

        hist = list(pos.get("pnl_history") or [])
        hist.append({
            "t": now_ist().strftime("%H:%M:%S"),
            "ts": round(time.time()),
            "inr": realized_inr,
            "usd": realized_usd,
            "roi": roi_pct,
            "d_bid": round(delta_exit_usd, 2),
            "b_ask": round(shark_exit_usd, 2),
            "spot": spot,
        })

        closed = {
            "id": pos["id"],
            "opened_at": pos["opened_at"],
            "closed_at": fmt_ist(),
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
            "total_fees_usd": round(total_fees_usd, 4),
            "traded_amount_inr": ta,
            "realized_usd": realized_usd,
            "realized_inr": realized_inr,
            "roi_pct": roi_pct,
            "max_profit_inr": pos.get("max_profit_inr", realized_inr),
            "max_drawdown_inr": pos.get("max_drawdown_inr", 0.0),
            "pnl_history": hist,
        }
        self.closed_trades.insert(0, closed)
        if len(self.closed_trades) > 100:
            self.closed_trades = self.closed_trades[:100]
        self._save_ledger_locked(force=True)
        return closed

    def close_trade_by_id(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for idx, pos in enumerate(self.open_positions):
                if pos["id"] == trade_id:
                    self.open_positions.pop(idx)
                    qty = float(pos["qty"])
                    spot = float(pos.get("live_spot") or pos.get("spot_entry") or 0.0)
                    d_exit = float(pos.get("current_delta_bid") or 0.0)
                    d_fee = calculate_exchange_fee_usd("DELTA", qty, d_exit, spot)
                    if pos.get("short_decayed"):
                        s_exit = float(pos.get("short_expiry_usd") or 0.0)
                        s_fee = float(pos.get("short_exit_fee_usd") or 0.0)
                    else:
                        s_exit = float(pos.get("current_bybit_ask") or pos["entry_sell_usd"])
                        s_fee = calculate_exchange_fee_usd("SHARK", qty, s_exit, spot)
                    return self._close_position_locked(
                        pos, delta_exit_usd=d_exit, shark_exit_usd=s_exit,
                        reason="MANUAL_CLOSE", delta_fee_usd=d_fee, shark_fee_usd=s_fee,
                    )
            return None

    def get_trade_history(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for p in self.open_positions:
                if p["id"] == trade_id:
                    return {
                        "id": p["id"],
                        "label": f"{p['asset']} {p['expiry']} ${p['strike']} {p['type']}",
                        "status": "OPEN",
                        "pnl_history": list(p.get("pnl_history") or []),
                    }
            for t in self.closed_trades:
                if t["id"] == trade_id:
                    return {
                        "id": t["id"],
                        "label": f"{t['asset']} {t['expiry']} ${t['strike']} {t['type']} ({t['reason']})",
                        "status": "CLOSED",
                        "pnl_history": list(t.get("pnl_history") or []),
                    }
        return None

    def process_tick(
        self,
        delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
        bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
        now_utc_override: Optional[datetime] = None,
    ) -> None:
        now_utc = now_utc_override or datetime.now(timezone.utc)
        now_ts = time.time()
        with self.lock:
            remaining: List[Dict[str, Any]] = []
            for pos in self.open_positions:
                opt_code = "C" if pos["type"] == "CALL" else "P"
                key = (pos["asset"], opt_code, pos["expiry"], float(pos["strike"]))
                d_quote = delta_map.get(key)
                b_quote = bybit_map.get(key)

                # Update live quotes (allow genuine 0.0 bid when quote is present)
                if d_quote is not None:
                    pos["current_delta_bid"] = float(d_quote["bid"])
                    if d_quote.get("mark", 0.0) > 0:
                        pos["current_delta_mark"] = float(d_quote["mark"])
                    if d_quote.get("spot", 0.0) > 0:
                        pos["live_spot"] = float(d_quote["spot"])

                if b_quote is not None and not pos.get("short_decayed"):
                    if b_quote.get("ask", 0.0) > 0:
                        pos["current_bybit_ask"] = float(b_quote["ask"])
                    if b_quote.get("mark", 0.0) > 0:
                        pos["current_bybit_mark"] = float(b_quote["mark"])
                    if b_quote.get("spot", 0.0) > 0 and not pos.get("live_spot"):
                        pos["live_spot"] = float(b_quote["spot"])

                live_spot = float(pos.get("live_spot") or 0.0)
                short_exp_dt = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                delta_exp_dt = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=12, minute=0, tzinfo=timezone.utc)

                # Stage 1: 1:30 PM IST (08:00 UTC) — Shark/Bybit short leg decays
                if not pos.get("short_decayed") and now_utc >= short_exp_dt and live_spot > 0:
                    intrinsic_s = max(0.0, live_spot - float(pos["strike"])) if pos["type"] == "CALL" else max(0.0, float(pos["strike"]) - live_spot)
                    qty = float(pos["qty"])
                    s_fee = calculate_exchange_fee_usd("SHARK", qty, intrinsic_s, live_spot, is_settlement=True) if intrinsic_s > 0 else 0.0
                    s_buyback_inr = (intrinsic_s * qty + s_fee) * float(pos["shark_rate"])
                    self.shark_cash_inr = round(
                        self.shark_cash_inr + float(pos["margin_locked_inr"]) + float(pos["sell_credit_inr"]) - s_buyback_inr,
                        2,
                    )
                    pos["short_decayed"] = True
                    pos["short_expiry_usd"] = round(intrinsic_s, 4)
                    pos["short_exit_fee_usd"] = round(s_fee, 4)
                    pos["short_decayed_at"] = fmt_ist()
                    pos["margin_locked_inr"] = 0.0
                    self._save_ledger_locked(force=True)

                # Stage 2: 5:30 PM IST (12:00 UTC) — Delta long leg decays & trade closes
                if pos.get("short_decayed") and now_utc >= delta_exp_dt and live_spot > 0:
                    intrinsic_d = max(0.0, live_spot - float(pos["strike"])) if pos["type"] == "CALL" else max(0.0, float(pos["strike"]) - live_spot)
                    qty = float(pos["qty"])
                    d_fee = calculate_exchange_fee_usd("DELTA", qty, intrinsic_d, live_spot, is_settlement=True) if intrinsic_d > 0 else 0.0
                    self._close_position_locked(
                        pos,
                        delta_exit_usd=intrinsic_d,
                        shark_exit_usd=float(pos.get("short_expiry_usd") or 0.0),
                        reason="AUTO_DECAY_1:30PM_&_5:30PM_IST",
                        delta_fee_usd=d_fee,
                        shark_fee_usd=float(pos.get("short_exit_fee_usd") or 0.0),
                    )
                    continue

                self._recompute_position_mtm_locked(pos)

                # Record 5-minute (300s) historical graph point
                if (now_ts - float(pos.get("last_hist_ts") or 0.0)) >= 300.0:
                    pos["last_hist_ts"] = now_ts
                    hist = pos.setdefault("pnl_history", [])
                    hist.append({
                        "t": now_ist().strftime("%H:%M:%S"),
                        "ts": round(now_ts),
                        "inr": pos["unrealized_inr"],
                        "usd": pos["unrealized_usd"],
                        "roi": pos["unrealized_roi_pct"],
                        "d_bid": round(float(pos.get("current_delta_bid") or 0.0), 2),
                        "b_ask": round(float(pos.get("current_bybit_ask") or 0.0), 2),
                        "spot": round(live_spot, 2),
                    })
                    if len(hist) > 2000:
                        pos["pnl_history"] = hist[-2000:]

                remaining.append(pos)
            self.open_positions = remaining
            self._save_ledger_locked(force=False)

            if not self.algo_enabled:
                return
            if len(self.open_positions) >= int(self.config["max_open_trades"]):
                return

            open_keys = {(p["asset"], p["type"], p["expiry"], float(p["strike"])) for p in self.open_positions}
            locked_inr = sum(float(p["buy_cost_inr"]) + float(p["margin_locked_inr"]) + float(p.get("hedge_cost_inr") or 0.0) for p in self.open_positions)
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
                liquidity_usage_pct=float(self.config["liquidity_usage_pct"]),
                min_qty=float(self.config["min_qty"]),
                max_trade_inr=max_trade_inr,
                delta_rate=float(self.config["delta_rate"]),
                shark_rate=float(self.config["shark_rate"]),
                short_margin_pct=float(self.config.get("short_margin_pct") or 10.0),
                roi_basis="VIDEO",
            )

            for row in candidates:
                if len(self.open_positions) >= int(self.config["max_open_trades"]):
                    break
                # Skip contracts whose 1:30 PM IST short leg has already expired
                short_exp_dt = datetime.strptime(row["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                if now_utc >= short_exp_dt:
                    continue
                r_key = (row["asset"], row["type"], row["expiry"], float(row["strike"]))
                if r_key in open_keys:
                    continue
                eff_min = asset_min_qty(row["asset"], float(self.config["min_qty"]))
                if row["suggested_qty"] >= eff_min:
                    opened = self._open_trade_locked(row, row["suggested_qty"], source_mode="AUTO", bybit_map=bybit_map)
                    if opened:
                        open_keys.add(r_key)

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            d_rate = float(self.config["delta_rate"])
            s_rate = float(self.config["shark_rate"])
            locked_delta_inr = sum(float(p["buy_cost_inr"]) for p in self.open_positions)
            locked_shark_inr = sum(float(p["margin_locked_inr"]) + float(p.get("hedge_cost_inr") or 0.0) for p in self.open_positions)
            locked_inr = locked_delta_inr + locked_shark_inr
            unrealized_inr = sum(float(p["unrealized_inr"]) for p in self.open_positions)
            unrealized_usd = sum(float(p["unrealized_usd"]) for p in self.open_positions)
            realized_inr = sum(float(t["realized_inr"]) for t in self.closed_trades)
            realized_usd = sum(float(t["realized_usd"]) for t in self.closed_trades)
            equity_inr = self.delta_cash_inr + self.shark_cash_inr + locked_inr + unrealized_inr
            equity_usd = ((self.delta_cash_inr + locked_delta_inr) / d_rate) + ((self.shark_cash_inr + locked_shark_inr) / s_rate) + unrealized_usd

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
                "open_positions": slim_open,
                "closed_trades": slim_closed,
            }


PAPER_ENGINE = PaperTradingEngine()


_MARKET_CACHE_LOCK = threading.Lock()
_MARKET_CACHE: Dict[str, Any] = {
    "ts": 0.0,
    "delta_map": {},
    "bybit_map": {},
    "errors": [],
    "latency_ms": 0,
}


@app.exception_handler(Exception)
async def _global_json_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    return JSONResponse(
        status_code=500,
        content={"ok": False, "error": str(exc), "errors": [f"Server error: {exc}"]},
    )


def _get_market_data(force_refresh: bool = False, cache_ttl: float = 2.0) -> Tuple[Dict[Tuple[str, str, str, float], Dict[str, Any]], Dict[Tuple[str, str, str, float], Dict[str, Any]], List[str], int, bool]:
    now_ts = time.time()
    with _MARKET_CACHE_LOCK:
        if not force_refresh and (now_ts - _MARKET_CACHE["ts"]) < cache_ttl and (_MARKET_CACHE["delta_map"] or _MARKET_CACHE["bybit_map"]):
            return (
                _MARKET_CACHE["delta_map"],
                _MARKET_CACHE["bybit_map"],
                list(_MARKET_CACHE["errors"]),
                _MARKET_CACHE["latency_ms"],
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

    latency_ms = round((time.time() - started) * 1000)

    # Record 24/7 ROI opportunities (50%, 100%, 150%, 200%, 300%, 400%+)
    try:
        cfg = PAPER_ENGINE.config
        roi_rows = compute_arbitrage_rows(
            delta_map=delta_map,
            bybit_map=bybit_map,
            asset_filter="ALL",
            min_return_pct=50.0,
            option_type="ALL",
            direction="SELL_COINSWITCH_BUY_DELTA",
            only_liquid=True,
            liquidity_usage_pct=float(cfg.get("liquidity_usage_pct", 50.0)),
            min_qty=float(cfg.get("min_qty", 0.01)),
            max_trade_inr=2000000.0,
            delta_rate=float(cfg.get("delta_rate", 85.0)),
            shark_rate=float(cfg.get("shark_rate", 102.0)),
            short_margin_pct=float(cfg.get("short_margin_pct", 10.0)),
            roi_basis="VIDEO",
        )
        ROI_TRACKER.record_rows(roi_rows)
    except Exception:
        pass

    with _MARKET_CACHE_LOCK:
        _MARKET_CACHE["ts"] = time.time()
        _MARKET_CACHE["delta_map"] = delta_map
        _MARKET_CACHE["bybit_map"] = bybit_map
        _MARKET_CACHE["errors"] = list(errors)
        _MARKET_CACHE["latency_ms"] = latency_ms

    return delta_map, bybit_map, errors, latency_ms, False


def _run_market_fetch(
    asset_upper: str,
    min_return: float,
    option_type: str,
    direction: str,
    only_liquid: bool,
    roi_basis: str = "VIDEO",
    force_refresh: bool = False,
) -> Dict[str, Any]:
    delta_map, bybit_map, errors, latency_ms, cached = _get_market_data(force_refresh=force_refresh)

    try:
        PAPER_ENGINE.process_tick(delta_map, bybit_map)
    except Exception as exc:
        errors.append(f"Paper tick warning: {exc}")

    snap = PAPER_ENGINE.snapshot()
    cfg = snap["config"]
    max_trade_inr = max(1000.0, snap["equity_inr"] * (float(cfg["max_alloc_pct"]) / 100.0))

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
        roi_basis=roi_basis,
    )

    return {
        "timestamp_utc": fmt_ist(),
        "latency_ms": 1 if cached else latency_ms,
        "cached": cached,
        "bybit_proxy_url": load_proxy_url(),
        "delta_contracts": len(delta_map),
        "bybit_contracts": len(bybit_map),
        "matched_opportunities": len(rows),
        "errors": errors,
        "rows": rows,
        "roi_stats": ROI_TRACKER.get_summary(),
        "paper": snap,
    }


def _background_paper_loop() -> None:
    while True:
        try:
            delta_map, bybit_map, _, _, _ = _get_market_data(force_refresh=False, cache_ttl=2.0)
            if delta_map or bybit_map:
                PAPER_ENGINE.process_tick(delta_map, bybit_map)
        except Exception:
            pass
        time.sleep(3.0)


@app.on_event("startup")
def _start_bg_loop() -> None:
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
    force: bool = Query(default=False),
) -> JSONResponse:
    return JSONResponse(_run_market_fetch(asset.upper(), min_return, option_type, direction, only_liquid, roi_basis, force_refresh=force))


@app.get("/api/roi-stats")
def get_roi_stats(date_ist: Optional[str] = Query(default=None)) -> JSONResponse:
    return JSONResponse({"ok": True, **ROI_TRACKER.get_summary(date_ist)})


@app.get("/api/roi-stats/export")
def export_roi_stats_csv(date_ist: Optional[str] = Query(default=None)) -> PlainTextResponse:
    summary = ROI_TRACKER.get_summary(date_ist)
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["Date (IST)", "Time (IST)", "Hour (IST)", "Tier (%+)", "Asset", "Contract", "Video ROI (%)", "Decay ROI (%)", "Worst ROI (%)", "Buy ($)", "Sell ($)", "Spot ($)"])
    for ev in summary["events"]:
        writer.writerow([
            summary["date_ist"], ev["time_ist"], ev["hour_ist"], f">={ev['tier']}%",
            ev["asset"], ev["contract"], ev["roi_pct"], ev["decay_roi_pct"], ev["worst_roi_pct"],
            ev["buy_price"], ev["sell_price"], ev["spot"],
        ])
    return PlainTextResponse(
        output.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=roi_opportunities_{summary['date_ist']}.csv"},
    )


@app.post("/api/proxy-config")
def update_proxy_config(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    saved = save_proxy_url(str(payload.get("bybit_proxy_url") or ""))
    with _MARKET_CACHE_LOCK:
        _MARKET_CACHE["ts"] = 0.0
    return JSONResponse({"ok": True, "bybit_proxy_url": saved})


@app.get("/api/paper/tick")
def paper_tick() -> JSONResponse:
    res = _run_market_fetch("ALL", 50.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True, "VIDEO", force_refresh=False)
    res.pop("rows", None)
    res.pop("roi_stats", None)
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
    cap = safe_float(payload.get("starting_capital_inr"), 10000000.0)
    PAPER_ENGINE.reset(starting_capital_inr=max(1000.0, cap))
    return JSONResponse({"ok": True, "paper": PAPER_ENGINE.snapshot()})


@app.post("/api/paper/deposit")
def deposit_paper_account(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    amt = safe_float(payload.get("amount_inr"), 0.0)
    target = str(payload.get("target") or "SHARK")
    ok, msg = PAPER_ENGINE.deposit_virtual_money(amt, target)
    return JSONResponse({"ok": ok, "message": msg, "paper": PAPER_ENGINE.snapshot()})


@app.get("/api/paper/history/{trade_id}")
def get_paper_trade_history(trade_id: str) -> JSONResponse:
    hist = PAPER_ENGINE.get_trade_history(trade_id)
    if not hist:
        return JSONResponse({"ok": False, "error": "Trade not found"}, status_code=404)
    return JSONResponse({"ok": True, **hist})


@app.get("/api/paper/export")
def export_paper_csv() -> PlainTextResponse:
    snap = PAPER_ENGINE.snapshot()
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "ID", "Opened At", "Closed At", "Reason", "Mode", "Asset", "Type", "Strike", "Expiry", "Qty",
        "Entry Buy ($)", "Entry Sell ($)", "Exit Delta ($)", "Exit Shark ($)", "Total Fees ($)",
        "Traded Amount (INR)", "Realized ($)", "Realized (INR)", "ROI (%)",
    ])
    for t in snap["closed_trades"]:
        writer.writerow([
            t["id"], t["opened_at"], t["closed_at"], t["reason"], t["mode"], t["asset"], t["type"],
            t["strike"], t["expiry"], t["qty"], t["entry_buy_usd"], t["entry_sell_usd"],
            t["exit_delta_usd"], t["exit_shark_usd"], t.get("total_fees_usd", 0),
            t.get("traded_amount_inr", 0), t["realized_usd"], t["realized_inr"], t.get("roi_pct", 0),
        ])
    return PlainTextResponse(output.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=paper_trades.csv"})


class LiveVaultManager:
    def __init__(self, vault_file: str = VAULT_FILE) -> None:
        self.lock = threading.Lock()
        self.vault_file = vault_file
        self.unlocked = False
        self.pin_hash = ""
        self.keys: Dict[str, Dict[str, str]] = {"delta": {}, "bybit": {}, "coinswitch": {}}
        self._load()

    def _hash_pin(self, pin: str) -> str:
        return hashlib.sha256(f"gd6:{pin}".encode("utf-8")).hexdigest()

    def _load(self) -> None:
        if os.path.exists(self.vault_file):
            try:
                with open(self.vault_file, "r", encoding="utf-8") as f:
                    d = json.load(f)
                self.pin_hash = str(d.get("pin_hash") or "")
                self.keys = d.get("keys") or {"delta": {}, "bybit": {}, "coinswitch": {}}
            except Exception:
                pass

    def _save(self) -> None:
        _atomic_write_json(self.vault_file, {"pin_hash": self.pin_hash, "keys": self.keys})

    def status(self) -> Dict[str, Any]:
        with self.lock:
            return {
                "pin_configured": bool(self.pin_hash),
                "unlocked": self.unlocked,
                "configured": {ex: bool(self.keys.get(ex, {}).get("api_key")) for ex in ("delta", "bybit", "coinswitch")},
            }

    def setup_pin(self, pin: str) -> Tuple[bool, str]:
        if len(str(pin or "").strip()) < 4:
            return False, "PIN must be at least 4 characters."
        with self.lock:
            if self.pin_hash:
                return False, "PIN already configured."
            self.pin_hash = self._hash_pin(str(pin).strip())
            self.unlocked = True
            self._save()
        return True, "PIN created and vault unlocked."

    def unlock(self, pin: str) -> Tuple[bool, str]:
        with self.lock:
            if not self.pin_hash:
                return False, "No PIN configured yet."
            if self._hash_pin(str(pin).strip()) != self.pin_hash:
                return False, "Incorrect PIN."
            self.unlocked = True
        return True, "Unlocked."

    def lock_vault(self) -> None:
        with self.lock:
            self.unlocked = False

    def save_keys(self, exchange: str, api_key: str, api_secret: str) -> Tuple[bool, str]:
        ex = exchange.lower()
        if ex not in ("delta", "bybit", "coinswitch"):
            return False, "Unsupported exchange."
        with self.lock:
            if not self.unlocked:
                return False, "Unlock vault first."
            self.keys[ex] = {"api_key": api_key.strip(), "api_secret": api_secret.strip()}
            self._save()
        return True, f"Saved {ex.upper()} API keys."


LIVE_VAULT = LiveVaultManager()


@app.get("/api/live/status")
def live_status() -> JSONResponse:
    return JSONResponse({"ok": True, **LIVE_VAULT.status()})


@app.post("/api/live/setup")
def live_setup(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok, msg = LIVE_VAULT.setup_pin(str(payload.get("pin") or ""))
    return JSONResponse({"ok": ok, "message": msg, **LIVE_VAULT.status()})


@app.post("/api/live/unlock")
def live_unlock(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok, msg = LIVE_VAULT.unlock(str(payload.get("pin") or ""))
    return JSONResponse({"ok": ok, "message": msg, **LIVE_VAULT.status()})


@app.post("/api/live/lock")
def live_lock() -> JSONResponse:
    LIVE_VAULT.lock_vault()
    return JSONResponse({"ok": True, **LIVE_VAULT.status()})


@app.post("/api/live/save-keys")
def live_save_keys(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok, msg = LIVE_VAULT.save_keys(
        str(payload.get("exchange") or ""),
        str(payload.get("api_key") or ""),
        str(payload.get("api_secret") or ""),
    )
    return JSONResponse({"ok": ok, "message": msg, **LIVE_VAULT.status()})


SHARED_CSS = """
  :root {
    --bg: #0b0f17; --card: #121824; --border: #1e293b;
    --text: #e2e8f0; --muted: #94a3b8; --green: #10b981;
    --red: #ef4444; --amber: #f59e0b; --blue: #3b82f6; --purple: #a855f7;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0; padding: 20px; background: var(--bg); color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  }
  .container { max-width: 1440px; margin: 0 auto; }
  header {
    display: flex; flex-wrap: wrap; justify-content: space-between;
    align-items: center; gap: 12px; margin-bottom: 16px;
  }
  h1 { margin: 0; font-size: 21px; }
  .nav { display: flex; gap: 8px; flex-wrap: wrap; }
  .nav a {
    text-decoration: none; color: var(--muted); background: var(--card);
    border: 1px solid var(--border); padding: 7px 14px; border-radius: 8px;
    font-size: 13px; font-weight: 600;
  }
  .nav a.active { color: #fff; background: var(--blue); border-color: var(--blue); }
  .status { display: flex; align-items: center; gap: 14px; font-size: 13px; color: var(--muted); flex-wrap: wrap; }
  .dot {
    width: 9px; height: 9px; border-radius: 50%; background: var(--green);
    display: inline-block; box-shadow: 0 0 8px var(--green);
  }
  .dot.err { background: var(--red); box-shadow: 0 0 8px var(--red); }
  .card {
    background: var(--card); border: 1px solid var(--border);
    border-radius: 10px; padding: 14px 16px; margin-bottom: 16px;
  }
  .controls { display: flex; flex-wrap: wrap; gap: 12px; align-items: flex-end; }
  .field { display: flex; flex-direction: column; gap: 5px; }
  label { font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.4px; }
  input, select, button {
    background: #0e1420; color: var(--text); border: 1px solid var(--border);
    border-radius: 6px; padding: 8px 10px; font-size: 13px;
  }
  button { cursor: pointer; font-weight: 600; }
  button.primary { background: var(--blue); border-color: var(--blue); color: #fff; }
  button.toggle-on { background: var(--green); border-color: var(--green); color: #052e16; }
  button.danger { background: #7f1d1d; border-color: #991b1b; color: #fecaca; }
  button.mini { padding: 4px 9px; font-size: 11px; }
  .error-banner {
    display: none; background: #3b1219; border: 1px solid var(--red);
    color: #fecaca; padding: 10px 14px; border-radius: 8px; margin-bottom: 14px; font-size: 13px;
  }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th {
    text-align: left; padding: 9px 10px; border-bottom: 1px solid var(--border);
    color: var(--muted); font-size: 11px; text-transform: uppercase;
  }
  td { padding: 9px 10px; border-bottom: 1px solid #172030; white-space: nowrap; }
  tr:hover td { background: #161e2e; }
  .asset-btc { color: var(--amber); font-weight: 700; }
  .asset-eth { color: var(--blue); font-weight: 700; }
  .asset-xaut { color: #eab308; font-weight: 700; }
  .pill { padding: 2px 7px; border-radius: 4px; font-size: 11px; font-weight: 700; }
  .pill-c { background: #064e3b; color: #6ee7b7; }
  .pill-p { background: #4c1d95; color: #ddd6fe; }
  .pill-good { background: #064e3b; color: #6ee7b7; }
  .pill-mod { background: #78350f; color: #fde68a; }
  .pill-thin { background: #7f1d1d; color: #fecaca; }
  .ret { color: var(--green); font-weight: 700; }
  .roi-grid { display: grid; grid-template-columns: repeat(6, 1fr); gap: 10px; margin-bottom: 12px; }
  @media (max-width: 900px) { .roi-grid { grid-template-columns: repeat(3, 1fr); } }
  @media (max-width: 520px) { .roi-grid { grid-template-columns: repeat(2, 1fr); } }
  .roi-box {
    background: #0e1420; border: 1px solid var(--border); border-radius: 8px; padding: 10px 12px;
  }
  .roi-box .t-lbl { font-size: 11px; color: var(--muted); font-weight: 700; }
  .roi-box .t-cnt { font-size: 20px; font-weight: 800; color: var(--green); margin-top: 2px; }
  .roi-box .t-sub { font-size: 11px; color: var(--muted); margin-top: 2px; }
"""


SCANNER_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Live Arbitrage Scanner</title>
  <style>{SHARED_CSS}</style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:18px; flex-wrap:wrap;">
        <h1>Gold Detector v6</h1>
        <div class="nav">
          <a href="/" class="active">1. Live Scanner</a>
          <a href="/paper">2. Paper Trading Algo</a>
          <a href="/live">3. Live Trading (PIN)</a>
        </div>
      </div>
      <div class="status">
        <span><span id="liveDot" class="dot"></span> <span id="statusText">Live (2.5s)</span></span>
        <span id="contractStats">Delta: — | Bybit: —</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>

    <div class="card" style="border-color:#1d4ed8; background:#0f172a;">
      <div style="display:flex; flex-wrap:wrap; gap:10px; align-items:flex-end;">
        <div class="field" style="flex:1; min-width:260px;">
          <label>Bybit Cloudflare Worker Proxy URL (Default Built-In — Optional Override)</label>
          <input id="proxyUrlInput" type="text" value="{DEFAULT_BYBIT_PROXY_URL}" placeholder="https://your-worker.workers.dev" />
        </div>
        <button id="saveProxyBtn" class="primary">Save Proxy URL</button>
        <button id="clearProxyBtn">Reset Default</button>
        <span id="proxyStatus" style="font-size:12px; color:#93c5fd;"></span>
      </div>
    </div>

    <div class="card controls">
      <div class="field">
        <label>Asset</label>
        <select id="assetFilter">
          <option value="ALL">All (BTC + ETH + Gold)</option>
          <option value="BTC">BTC</option>
          <option value="ETH">ETH</option>
          <option value="XAUT">Gold (XAUT)</option>
        </select>
      </div>
      <div class="field">
        <label>ROI / Return Basis</label>
        <select id="roiBasis">
          <option value="VIDEO">Video Strategy (Entry Spread %)</option>
          <option value="WORST">Worst-Case Early Exit ROI %</option>
        </select>
      </div>
      <div class="field">
        <label>Min Return (%)</label>
        <input id="minReturn" type="number" value="50" step="5" style="width:90px;" />
      </div>
      <div class="field">
        <label>Option Type</label>
        <select id="optionType">
          <option value="ALL">Calls & Puts</option>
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
      <button id="refreshNow" class="primary">Refresh Now</button>
    </div>

    <div class="card">
      <div style="font-size:13px; color:var(--muted); margin-bottom:10px;">
        Matched Live Opportunities: <strong id="oppCount" style="color:var(--text);">0</strong>
        <span style="margin-left:12px;">Click <strong>Send to Paper</strong> on any row to simulate it with live 24/7 MTM tracking.</span>
      </div>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Asset</th><th>Type</th><th>Expiry</th><th>Strike</th><th>Spot</th>
              <th>Buy ($)</th><th>Sell ($)</th><th>Spread ($)</th>
              <th>Video Ret %</th><th>Worst ROI %</th><th>Book (D / B Units)</th>
              <th>Tier / Qty</th><th>Action</th>
            </tr>
          </thead>
          <tbody id="tableBody">
            <tr><td colspan="13" style="text-align:center; color:var(--muted);">Loading live option chains...</td></tr>
          </tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:12px;">
        <div>
          <h3 style="margin:0; font-size:16px;">24/7 Daily ROI Opportunity Tracker <span style="font-size:12px; color:var(--muted); font-weight:400;">(IST Day — Counts distinct appearances)</span></h3>
          <div id="roiPeakBanner" style="font-size:12px; color:var(--muted); margin-top:4px;">Loading today's stats...</div>
        </div>
        <div style="display:flex; gap:8px; align-items:center; flex-wrap:wrap;">
          <select id="roiDateSelect"></select>
          <select id="roiTierFilter">
            <option value="50">All (≥ 50%)</option>
            <option value="100">≥ 100%</option>
            <option value="150">≥ 150%</option>
            <option value="200">≥ 200%</option>
            <option value="300">≥ 300%</option>
            <option value="400">≥ 400%</option>
          </select>
          <button id="exportRoiCsvBtn">Export ROI CSV</button>
        </div>
      </div>

      <div class="roi-grid" id="roiTierGrid"></div>

      <div style="display:grid; grid-template-columns: 1fr 1.5fr; gap:14px;">
        <div style="overflow-x:auto;">
          <h4 style="margin:0 0 8px 0; font-size:13px; color:var(--muted);">Hourly Breakdown (IST)</h4>
          <table>
            <thead>
              <tr><th>Hour (IST)</th><th>50+</th><th>100+</th><th>150+</th><th>200+</th><th>300+</th><th>400+</th></tr>
            </thead>
            <tbody id="roiHourlyBody"><tr><td colspan="7" style="text-align:center; color:var(--muted);">No opportunities recorded yet today.</td></tr></tbody>
          </table>
        </div>
        <div style="overflow-x:auto; max-height:340px; overflow-y:auto;">
          <h4 style="margin:0 0 8px 0; font-size:13px; color:var(--muted);">Exact Time Log (Newest First)</h4>
          <table>
            <thead>
              <tr><th>Time (IST)</th><th>Tier</th><th>Asset</th><th>Contract</th><th>Video ROI %</th><th>Worst ROI %</th><th>Buy / Sell ($)</th></tr>
            </thead>
            <tbody id="roiEventsBody"><tr><td colspan="7" style="text-align:center; color:var(--muted);">Waiting for opportunities ≥ 50%...</td></tr></tbody>
          </table>
        </div>
      </div>
    </div>
  </div>

  <script>
    let latestRows = [];
    let latestRoiStats = null;
    let pollTimer = null;
    let proxyDirty = false;

    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function tierPill(t) {{
      if (t === "GOOD") return '<span class="pill pill-good">GOOD</span>';
      if (t === "MODERATE") return '<span class="pill pill-mod">MOD</span>';
      return '<span class="pill pill-thin">THIN</span>';
    }}

    async function parseJsonSafe(res) {{
      const txt = await res.text();
      try {{ return JSON.parse(txt); }}
      catch (e) {{ throw new Error(`HTTP ${{res.status}}: ${{txt.slice(0, 120)}}`); }}
    }}

    function renderRoiStats(stats) {{
      if (!stats) return;
      latestRoiStats = stats;

      const dateSel = document.getElementById("roiDateSelect");
      const curVal = dateSel.value || stats.date_ist;
      if (stats.available_dates && stats.available_dates.length) {{
        dateSel.innerHTML = stats.available_dates.map(d => `<option value="${{d}}">${{d}} (IST)</option>`).join("");
        if (stats.available_dates.includes(curVal)) dateSel.value = curVal;
      }}

      const peakTxt = stats.peak_contract
        ? `Peak Today: <strong style="color:var(--green);">${{stats.peak_roi_pct}}%</strong> (${{stats.peak_contract}} at ${{stats.peak_time_ist}})`
        : "Peak Today: —";
      const bestHrTxt = stats.best_hour_50 ? ` | Busiest Hour (≥50%): <strong>${{stats.best_hour_50}}</strong>` : "";
      const bestHr100 = stats.best_hour_100 ? ` | Busiest (≥100%): <strong>${{stats.best_hour_100}}</strong>` : "";
      document.getElementById("roiPeakBanner").innerHTML = peakTxt + bestHrTxt + bestHr100;

      const tiers = [50, 100, 150, 200, 300, 400];
      document.getElementById("roiTierGrid").innerHTML = tiers.map(t => {{
        const c = (stats.counts && stats.counts[String(t)]) || 0;
        const ls = (stats.last_seen && stats.last_seen[String(t)]) || "—";
        return `
          <div class="roi-box">
            <div class="t-lbl">ROI ≥ ${{t}}%</div>
            <div class="t-cnt">${{c}}x</div>
            <div class="t-sub">Last: ${{ls}}</div>
          </div>
        `;
      }}).join("");

      const hBody = document.getElementById("roiHourlyBody");
      if (!stats.hourly_rows || stats.hourly_rows.length === 0) {{
        hBody.innerHTML = '<tr><td colspan="7" style="text-align:center; color:var(--muted);">No opportunities recorded yet on this date.</td></tr>';
      }} else {{
        hBody.innerHTML = stats.hourly_rows.map(h => `
          <tr>
            <td><strong>${{h.hour_label}}</strong></td>
            <td class="ret">${{h["50"]}}</td>
            <td>${{h["100"]}}</td>
            <td>${{h["150"]}}</td>
            <td>${{h["200"]}}</td>
            <td>${{h["300"]}}</td>
            <td>${{h["400"]}}</td>
          </tr>
        `).join("");
      }}

      const minTier = parseInt(document.getElementById("roiTierFilter").value) || 50;
      const evs = (stats.events || []).filter(e => Number(e.roi_pct) >= minTier);
      const eBody = document.getElementById("roiEventsBody");
      if (evs.length === 0) {{
        eBody.innerHTML = `<tr><td colspan="7" style="text-align:center; color:var(--muted);">No events ≥ ${{minTier}}% on ${{stats.date_ist}}.</td></tr>`;
      }} else {{
        eBody.innerHTML = evs.slice(0, 100).map(e => `
          <tr>
            <td>${{e.time_ist}}</td>
            <td><span class="pill pill-good">≥${{e.tier}}%</span></td>
            <td class="${{assetClass(e.asset)}}">${{e.asset}}</td>
            <td>${{e.contract}}</td>
            <td class="ret">${{e.roi_pct}}%</td>
            <td style="color:${{e.worst_roi_pct >= 0 ? 'var(--green)' : 'var(--red)'}};">${{e.worst_roi_pct}}%</td>
            <td>$${{e.buy_price}} / $${{e.sell_price}}</td>
          </tr>
        `).join("");
      }}
    }}

    async function loadRoiDate(dateStr) {{
      try {{
        const res = await fetch("/api/roi-stats?date_ist=" + encodeURIComponent(dateStr));
        const data = await parseJsonSafe(res);
        if (data.ok) renderRoiStats(data);
      }} catch (e) {{}}
    }}

    async function sendToPaper(idx) {{
      const row = latestRows[idx];
      if (!row) return;
      try {{
        const res = await fetch("/api/paper/manual", {{
          method: "POST",
          headers: {{"Content-Type": "application/json"}},
          body: JSON.stringify({{row}})
        }});
        const data = await parseJsonSafe(res);
        alert(data.ok ? `Opened Paper Trade: ${{row.asset}} ${{row.expiry}} $${{row.strike}} ${{row.type}} (Qty ${{row.suggested_qty}})` : ("Cannot open: " + data.message));
      }} catch (e) {{
        alert("Error: " + e.message);
      }}
    }}

    async function fetchScan(forceRefresh = false) {{
      if (pollTimer) {{ clearTimeout(pollTimer); pollTimer = null; }}
      const params = new URLSearchParams({{
        asset: document.getElementById("assetFilter").value,
        roi_basis: document.getElementById("roiBasis").value,
        min_return: document.getElementById("minReturn").value || "0",
        option_type: document.getElementById("optionType").value,
        direction: document.getElementById("direction").value,
        only_liquid: document.getElementById("onlyLiquid").value,
        force: forceRefresh ? "true" : "false",
      }});
      const dot = document.getElementById("liveDot");
      const errBanner = document.getElementById("errorBanner");

      try {{
        const res = await fetch("/api/scan?" + params.toString());
        const data = await parseJsonSafe(res);
        if (!res.ok) throw new Error(data.error || "Scanner HTTP " + res.status);

        latestRows = data.rows || [];
        dot.className = "dot";
        document.getElementById("statusText").textContent = `Live (${{data.latency_ms}}ms${{data.cached ? " Cached" : ""}})`;
        document.getElementById("contractStats").textContent = `Delta: ${{data.delta_contracts}} | Bybit: ${{data.bybit_contracts}}`;
        document.getElementById("lastUpdate").textContent = data.timestamp_utc;
        document.getElementById("oppCount").textContent = data.matched_opportunities;

        if (!proxyDirty && data.bybit_proxy_url) {{
          document.getElementById("proxyUrlInput").value = data.bybit_proxy_url;
        }}

        if (data.errors && data.errors.length > 0) {{
          errBanner.style.display = "block";
          errBanner.textContent = data.errors.join(" | ");
        }} else {{
          errBanner.style.display = "none";
        }}

        const tbody = document.getElementById("tableBody");
        if (latestRows.length === 0) {{
          tbody.innerHTML = '<tr><td colspan="13" style="text-align:center; color:var(--muted);">No opportunities matching current filters. Lower Min Return to 0% to inspect live spreads.</td></tr>';
        }} else {{
          tbody.innerHTML = latestRows.map((r, i) => `
            <tr>
              <td class="${{assetClass(r.asset)}}">${{r.asset}}</td>
              <td><span class="pill ${{r.type === 'CALL' ? 'pill-c' : 'pill-p'}}">${{r.type}}</span></td>
              <td>${{r.expiry}}</td>
              <td>$${{Number(r.strike).toLocaleString()}}</td>
              <td>$${{Number(r.spot).toLocaleString()}}</td>
              <td>$${{r.buy_price}} <span style="color:var(--muted);">(${{r.buy_exchange}})</span></td>
              <td>$${{r.sell_price}} <span style="color:var(--muted);">(${{r.sell_exchange}})</span></td>
              <td>$${{r.spread_usd}}</td>
              <td class="ret">${{r.return_pct}}%</td>
              <td style="color:${{r.worst_roi_pct >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">${{r.worst_roi_pct}}%</td>
              <td>${{r.delta_units}} / ${{r.bybit_units}}</td>
              <td>${{tierPill(r.liquidity_tier)}} <strong>${{r.suggested_qty}}</strong></td>
              <td><button class="mini primary" onclick="sendToPaper(${{i}})">Send to Paper</button></td>
            </tr>
          `).join("");
        }}

        const todayIst = (data.roi_stats && data.roi_stats.date_ist) || "";
        const selDate = document.getElementById("roiDateSelect").value;
        if (!selDate || selDate === todayIst) {{
          renderRoiStats(data.roi_stats);
        }}
      }} catch (err) {{
        dot.className = "dot err";
        errBanner.style.display = "block";
        errBanner.textContent = "Scanner error: " + err.message;
      }} finally {{
        pollTimer = setTimeout(() => fetchScan(false), 2500);
      }}
    }}

    document.getElementById("proxyUrlInput").addEventListener("input", () => {{ proxyDirty = true; }});
    document.getElementById("saveProxyBtn").addEventListener("click", async () => {{
      const u = document.getElementById("proxyUrlInput").value.trim();
      const res = await fetch("/api/proxy-config", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{bybit_proxy_url: u}})}});
      const d = await parseJsonSafe(res);
      proxyDirty = false;
      document.getElementById("proxyStatus").textContent = "Saved: " + d.bybit_proxy_url;
      fetchScan(true);
    }});
    document.getElementById("clearProxyBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/proxy-config", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{bybit_proxy_url: ""}})}});
      const d = await parseJsonSafe(res);
      proxyDirty = false;
      document.getElementById("proxyUrlInput").value = d.bybit_proxy_url;
      document.getElementById("proxyStatus").textContent = "Reset to default Worker.";
      fetchScan(true);
    }});

    document.getElementById("refreshNow").addEventListener("click", () => fetchScan(true));
    ["assetFilter", "roiBasis", "minReturn", "optionType", "direction", "onlyLiquid"].forEach(id => {{
      document.getElementById(id).addEventListener("change", () => fetchScan(false));
    }});
    document.getElementById("roiTierFilter").addEventListener("change", () => renderRoiStats(latestRoiStats));
    document.getElementById("roiDateSelect").addEventListener("change", (e) => loadRoiDate(e.target.value));
    document.getElementById("exportRoiCsvBtn").addEventListener("click", () => {{
      const d = document.getElementById("roiDateSelect").value || "";
      window.location.href = "/api/roi-stats/export" + (d ? "?date_ist=" + encodeURIComponent(d) : "");
    }});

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
    .deposit-bar {{
      display: flex; flex-wrap: wrap; gap: 8px; align-items: flex-end;
      background: #0a1914; border: 1px solid #065f46; border-radius: 8px; padding: 10px 12px; margin-bottom: 14px;
    }}
    .modal-bg {{
      display: none; position: fixed; inset: 0; background: rgba(0,0,0,0.78);
      z-index: 999; align-items: center; justify-content: center; padding: 16px;
    }}
    .modal-box {{
      background: var(--card); border: 1px solid var(--border); border-radius: 12px;
      width: 100%; max-width: 860px; padding: 16px;
    }}
    .readout-bar {{
      background: #0e1420; border: 1px solid var(--border); border-radius: 8px;
      padding: 8px 12px; margin: 10px 0; font-size: 12px; display: flex; flex-wrap: wrap; gap: 14px; align-items: center;
    }}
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
          <a href="/live">3. Live Trading (PIN)</a>
        </div>
      </div>
      <div class="status">
        <span><span class="dot"></span> <span id="paperTickStatus">Live Algo Tick (2.5s)</span></span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>

    <div class="card">
      <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:12px;">
        <h3 style="margin:0; font-size:16px;">Paper Trading Algo Controls <span style="font-size:12px; color:var(--muted); font-weight:400;">(₹1 Cr Default • 25% Delta / 75% Shark • 2-Stage Decay)</span></h3>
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
        <div class="field">
          <label>+ Add Virtual Money (₹)</label>
          <input id="depositAmt" type="number" value="1000000" step="100000" min="1000" style="width:140px;" />
        </div>
        <div class="field">
          <label>Deposit To</label>
          <select id="depositTarget">
            <option value="SHARK">CoinSwitch / Shark (Margin)</option>
            <option value="DELTA">Delta Exchange (Buy)</option>
            <option value="SPLIT_25_75">Split (25% Delta / 75% Shark)</option>
          </select>
        </div>
        <button id="depositBtn" class="toggle-on">+ Add Money</button>
        <button class="mini" onclick="quickDeposit(100000)">+₹1L</button>
        <button class="mini" onclick="quickDeposit(500000)">+₹5L</button>
        <button class="mini" onclick="quickDeposit(2500000)">+₹25L</button>
        <button class="mini" onclick="quickDeposit(10000000)">+₹1 Cr</button>
        <span id="depositStatus" style="font-size:12px; color:#6ee7b7; margin-left:6px;"></span>
      </div>

      <div class="controls" style="margin-bottom:0;">
        <div class="field"><label>Algo Assets</label>
          <select id="algoAssets">
            <option value="ALL">All (BTC + ETH + Gold)</option>
            <option value="BTC">BTC Only</option>
            <option value="ETH">ETH Only</option>
            <option value="XAUT">Gold (XAUT) Only</option>
          </select>
        </div>
        <div class="field"><label>Live Unrealized P&L (MTM Mode)</label>
          <select id="algoMtmMode">
            <option value="MARK">Exchange Mark Price (Buy-Time Fees Only)</option>
            <option value="WORST_CASE">Worst-Case Liquidation (Bid / Ask)</option>
          </select>
        </div>
        <div class="field"><label>Min Return (%)</label><input id="algoMinReturn" type="number" value="50" step="5" style="width:85px;" /></div>
        <div class="field"><label>Book Usage (%)</label><input id="algoLiqPct" type="number" value="50" step="5" min="5" max="100" style="width:85px;" /></div>
        <div class="field"><label>Max Cap / Trade (%)</label><input id="algoMaxAlloc" type="number" value="20" step="5" min="5" max="100" style="width:90px;" /></div>
        <div class="field"><label>Max Open</label><input id="algoMaxTrades" type="number" value="3" min="1" max="20" style="width:70px;" /></div>
        <div class="field"><label>Min Lot</label><input id="algoMinQty" type="number" value="0.01" step="0.01" min="0.01" style="width:75px;" /></div>
        <div class="field"><label>Delta (₹)</label><input id="algoDeltaRate" type="number" value="85" step="0.5" style="width:75px;" /></div>
        <div class="field"><label>Shark (₹)</label><input id="algoSharkRate" type="number" value="102" step="0.5" style="width:75px;" /></div>
        <div class="field"><label>Short Margin (% Spot)</label><input id="algoMarginPct" type="number" value="10" step="1" min="1" max="100" style="width:95px;" /></div>
        <div class="field"><label>Slippage (%)</label><input id="algoSlippage" type="number" value="0" step="0.5" min="0" max="25" style="width:80px;" /></div>
        <div class="field"><label>Disaster Hedge (OTM Wing)</label>
          <select id="algoHedgeEnabled">
            <option value="false">OFF (Standard Video Strategy)</option>
            <option value="true">ON (Buy Far-OTM Wing)</option>
          </select>
        </div>
        <div class="field"><label>Hedge OTM (%)</label><input id="algoHedgeOtm" type="number" value="10" step="1" min="1" max="50" style="width:80px;" /></div>
        <div class="field"><label>Max Hedge Cost (%)</label><input id="algoHedgeCost" type="number" value="20" step="5" min="5" max="80" style="width:95px;" /></div>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Open Paper Positions (USD & INR Breakdown)</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Asset / Status</th><th>Contract</th><th>Qty (D / CS Lots)</th>
              <th>Buy Cost (Delta)</th><th>Sell Credit (Shark)</th><th>Traded Amt (₹ / $)</th>
              <th>Live (D Bid / B Ask)</th><th>Unrealized P&L ($ | ₹)</th><th>ROI %</th><th>Action</th>
            </tr>
          </thead>
          <tbody id="openBody"><tr><td colspan="10" style="color:var(--muted); text-align:center;">No open paper positions.</td></tr></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Ended Paper Trades History (USD & INR)</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Closed At</th><th>Asset</th><th>Contract</th><th>Qty</th><th>Reason</th>
              <th>Entry (Buy / Sell)</th><th>Exit (Delta / Shark)</th><th>Fees ($)</th>
              <th>Traded Amt (₹)</th><th>Realized P&L ($ | ₹)</th><th>ROI %</th><th>Graph</th>
            </tr>
          </thead>
          <tbody id="closedBody"><tr><td colspan="12" style="color:var(--muted); text-align:center;">No closed paper trades yet.</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <div id="graphModal" class="modal-bg">
    <div class="modal-box">
      <div style="display:flex; justify-content:space-between; align-items:center; gap:10px; flex-wrap:wrap;">
        <h3 id="graphTitle" style="margin:0; font-size:15px;">Trade P&L History (5-Min Intervals)</h3>
        <div style="display:flex; gap:8px;">
          <button id="unpinLineBtn" class="mini" style="display:none;">Unpin Line</button>
          <button id="closeGraphBtn" class="mini danger">Close</button>
        </div>
      </div>
      <div id="graphReadout" class="readout-bar">Move or click anywhere on the chart to inspect exact Time (IST), Profit, and Prices.</div>
      <canvas id="graphCanvas" width="820" height="320" style="width:100%; height:320px; background:#090d14; border-radius:8px; cursor:crosshair;"></canvas>
    </div>
  </div>

  <script>
    let algoEnabled = false;
    let pollTimer = null;
    let configSyncedOnce = false;
    let activePoints = [];
    let pinnedIdx = null;
    let hoverIdx = null;

    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function fmtUsd(v) {{ return (v >= 0 ? "+$" : "-$") + Math.abs(v).toFixed(2); }}
    function fmtInr(v) {{ return (v >= 0 ? "+₹" : "-₹") + Math.abs(Math.round(v)).toLocaleString(); }}

    async function parseJsonSafe(res) {{
      const txt = await res.text();
      try {{ return JSON.parse(txt); }}
      catch (e) {{ throw new Error(`HTTP ${{res.status}}: ${{txt.slice(0, 120)}}`); }}
    }}

    function syncInputsFromConfig(cfg) {{
      if (!cfg) return;
      document.getElementById("algoAssets").value = cfg.assets || "ALL";
      document.getElementById("algoMtmMode").value = cfg.mtm_mode || "MARK";
      document.getElementById("algoMinReturn").value = cfg.min_return_pct ?? 50;
      document.getElementById("algoLiqPct").value = cfg.liquidity_usage_pct ?? 50;
      document.getElementById("algoMaxAlloc").value = cfg.max_alloc_pct ?? 20;
      document.getElementById("algoMaxTrades").value = cfg.max_open_trades ?? 3;
      document.getElementById("algoMinQty").value = cfg.min_qty ?? 0.01;
      document.getElementById("algoDeltaRate").value = cfg.delta_rate ?? 85;
      document.getElementById("algoSharkRate").value = cfg.shark_rate ?? 102;
      document.getElementById("algoMarginPct").value = cfg.short_margin_pct ?? 10;
      document.getElementById("algoSlippage").value = cfg.slippage_pct ?? 0;
      document.getElementById("algoHedgeEnabled").value = cfg.hedge_enabled ? "true" : "false";
      document.getElementById("algoHedgeOtm").value = cfg.hedge_otm_pct ?? 10;
      document.getElementById("algoHedgeCost").value = cfg.hedge_max_cost_pct ?? 20;
    }}

    function renderPaper(p) {{
      if (!p) return;
      algoEnabled = !!p.algo_enabled;
      const btn = document.getElementById("toggleAlgoBtn");
      btn.textContent = algoEnabled ? "Start Paper Algo: ON" : "Start Paper Algo: OFF";
      btn.className = algoEnabled ? "toggle-on" : "";

      if (!configSyncedOnce && p.config) {{
        syncInputsFromConfig(p.config);
        configSyncedOnce = true;
      }} else if (p.config && p.config.mtm_mode) {{
        document.getElementById("algoMtmMode").value = p.config.mtm_mode;
      }}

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

      const altLabel = (p.config && p.config.mtm_mode === "WORST_CASE") ? "Mark" : "Worst";
      const openBody = document.getElementById("openBody");
      if (!p.open_positions || p.open_positions.length === 0) {{
        openBody.innerHTML = '<tr><td colspan="10" style="color:var(--muted); text-align:center;">No open paper positions. Turn on Paper Algo or send a trade from the Live Scanner page.</td></tr>';
      }} else {{
        openBody.innerHTML = p.open_positions.map(pos => {{
          const ta = Number(pos.traded_amount_inr || 0);
          const avgRate = (Number(pos.delta_rate || 85) + Number(pos.shark_rate || 102)) / 2.0;
          const statusBadge = pos.short_decayed
            ? '<div style="font-size:10px; color:#6ee7b7; margin-top:2px;">1:30PM DECAYED → WAITING DELTA 5:30PM</div>'
            : (pos.hedge_strike ? `<div style="font-size:10px; color:#93c5fd;">Hedge $${{pos.hedge_strike}}</div>` : "");
          return `
          <tr>
            <td><span class="${{assetClass(pos.asset)}}">${{pos.asset}}</span>${{statusBadge}}</td>
            <td>${{pos.expiry}} $${{pos.strike}} ${{pos.type}}</td>
            <td>${{pos.qty}} (${{pos.delta_lots}} / ${{pos.cs_lots}})</td>
            <td>$${{pos.entry_buy_usd}} <span style="color:var(--muted);">(₹${{Math.round(pos.buy_cost_inr).toLocaleString()}})</span></td>
            <td>$${{pos.entry_sell_usd}} <span style="color:var(--muted);">(₹${{Math.round(pos.sell_credit_inr).toLocaleString()}})</span></td>
            <td>₹${{Math.round(ta).toLocaleString()}}<div style="font-size:11px; color:var(--muted);">~$${{(ta / avgRate).toFixed(1)}}</div></td>
            <td>$${{Number(pos.current_delta_bid).toFixed(2)}} / $${{Number(pos.current_bybit_ask).toFixed(2)}}</td>
            <td style="color:${{pos.unrealized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">
              ${{fmtUsd(pos.unrealized_usd)}} | ${{fmtInr(pos.unrealized_inr)}}
              <div style="font-size:11px; color:var(--muted); font-weight:400;">${{altLabel}}: ${{fmtInr(pos.alt_unrealized_inr || 0)}}</div>
            </td>
            <td style="color:${{pos.unrealized_roi_pct >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">
              ${{Number(pos.unrealized_roi_pct || 0).toFixed(2)}}%
              <div style="font-size:11px; color:var(--muted); font-weight:400;">${{altLabel}}: ${{Number(pos.alt_roi_pct || 0).toFixed(2)}}%</div>
            </td>
            <td style="display:flex; gap:6px;">
              <button class="mini" onclick="openGraph('${{pos.id}}')">📈 Graph</button>
              <button class="mini danger" onclick="closePaper('${{pos.id}}')">Close</button>
            </td>
          </tr>
        `;}}).join("");
      }}

      const closedBody = document.getElementById("closedBody");
      if (!p.closed_trades || p.closed_trades.length === 0) {{
        closedBody.innerHTML = '<tr><td colspan="12" style="color:var(--muted); text-align:center;">No closed paper trades yet.</td></tr>';
      }} else {{
        closedBody.innerHTML = p.closed_trades.map(t => `
          <tr>
            <td>${{t.closed_at}}</td>
            <td class="${{assetClass(t.asset)}}">${{t.asset}}</td>
            <td>${{t.expiry}} $${{t.strike}} ${{t.type}}</td>
            <td>${{t.qty}}</td>
            <td>${{t.reason}}</td>
            <td>$${{t.entry_buy_usd}} / $${{t.entry_sell_usd}}</td>
            <td>$${{t.exit_delta_usd}} / $${{t.exit_shark_usd}}</td>
            <td>$${{Number(t.total_fees_usd || 0).toFixed(2)}}</td>
            <td>₹${{Math.round(t.traded_amount_inr || 0).toLocaleString()}}</td>
            <td style="color:${{t.realized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">
              ${{fmtUsd(t.realized_usd)}} | ${{fmtInr(t.realized_inr)}}
            </td>
            <td style="color:${{(t.roi_pct || 0) >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">${{Number(t.roi_pct || 0).toFixed(2)}}%</td>
            <td><button class="mini" onclick="openGraph('${{t.id}}')">📈 Graph</button></td>
          </tr>
        `).join("");
      }}
    }}

    function drawGraph() {{
      const canvas = document.getElementById("graphCanvas");
      const ctx = canvas.getContext("2d");
      const W = canvas.width, H = canvas.height;
      ctx.clearRect(0, 0, W, H);
      if (!activePoints || activePoints.length === 0) {{
        ctx.fillStyle = "#94a3b8";
        ctx.font = "13px sans-serif";
        ctx.fillText("No 5-minute data points recorded yet.", 24, 40);
        return;
      }}
      const padL = 64, padR = 20, padT = 20, padB = 30;
      const vals = activePoints.map(pt => Number(pt.inr));
      let minV = Math.min(0, ...vals), maxV = Math.max(0, ...vals);
      if (maxV === minV) {{ maxV += 100; minV -= 100; }}
      const span = maxV - minV;
      const xOf = i => padL + (activePoints.length === 1 ? (W - padL - padR) / 2 : (i / (activePoints.length - 1)) * (W - padL - padR));
      const yOf = v => padT + ((maxV - v) / span) * (H - padT - padB);

      // Zero line
      const y0 = yOf(0);
      ctx.strokeStyle = "#334155";
      ctx.lineWidth = 1;
      ctx.beginPath(); ctx.moveTo(padL, y0); ctx.lineTo(W - padR, y0); ctx.stroke();

      // Axis labels
      ctx.fillStyle = "#94a3b8";
      ctx.font = "11px sans-serif";
      ctx.fillText("₹" + Math.round(maxV).toLocaleString(), 6, padT + 8);
      ctx.fillText("₹0", 6, y0 + 4);
      ctx.fillText("₹" + Math.round(minV).toLocaleString(), 6, H - padB);
      ctx.fillText(activePoints[0].t + " IST", padL, H - 8);
      ctx.fillText(activePoints[activePoints.length - 1].t + " IST", W - 110, H - 8);

      // P&L curve
      ctx.strokeStyle = "#10b981";
      ctx.lineWidth = 2.2;
      ctx.beginPath();
      activePoints.forEach((pt, idx) => {{
        const x = xOf(idx), y = yOf(pt.inr);
        if (idx === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
      }});
      ctx.stroke();

      // Points
      activePoints.forEach((pt, idx) => {{
        ctx.fillStyle = pt.inr >= 0 ? "#10b981" : "#ef4444";
        ctx.beginPath(); ctx.arc(xOf(idx), yOf(pt.inr), 3, 0, Math.PI * 2); ctx.fill();
      }});

      // Vertical interactive data line
      const activeIdx = pinnedIdx !== null ? pinnedIdx : hoverIdx;
      if (activeIdx !== null && activePoints[activeIdx]) {{
        const pt = activePoints[activeIdx];
        const x = xOf(activeIdx), y = yOf(pt.inr);
        ctx.save();
        ctx.setLineDash([5, 4]);
        ctx.strokeStyle = "#f59e0b";
        ctx.lineWidth = 1.5;
        ctx.beginPath(); ctx.moveTo(x, padT); ctx.lineTo(x, H - padB); ctx.stroke();
        ctx.restore();

        ctx.fillStyle = "#f59e0b";
        ctx.beginPath(); ctx.arc(x, y, 5.5, 0, Math.PI * 2); ctx.fill();

        const pCol = pt.inr >= 0 ? "#10b981" : "#ef4444";
        document.getElementById("graphReadout").innerHTML = `
          <span><strong>Time:</strong> ${{pt.t}} IST</span>
          <span style="color:${{pCol}}; font-weight:700;"><strong>Profit:</strong> ${{fmtInr(pt.inr)}} (${{fmtUsd(pt.usd)}})</span>
          <span><strong>ROI:</strong> ${{Number(pt.roi || 0).toFixed(2)}}%</span>
          <span><strong>Delta Bid:</strong> $${{pt.d_bid ?? "—"}}</span>
          <span><strong>Bybit Ask:</strong> $${{pt.b_ask ?? "—"}}</span>
          <span><strong>Spot:</strong> $${{Number(pt.spot || 0).toLocaleString()}}</span>
          ${{pinnedIdx !== null ? '<span style="color:#f59e0b;">(Pinned)</span>' : ''}}
        `;
      }}
    }}

    function idxFromMouse(evt) {{
      if (!activePoints || activePoints.length === 0) return null;
      const canvas = document.getElementById("graphCanvas");
      const rect = canvas.getBoundingClientRect();
      const x = ((evt.clientX - rect.left) / rect.width) * canvas.width;
      const padL = 64, padR = 20;
      const ratio = Math.max(0, Math.min(1, (x - padL) / (canvas.width - padL - padR)));
      return Math.round(ratio * (activePoints.length - 1));
    }}

    const gCanvas = document.getElementById("graphCanvas");
    gCanvas.addEventListener("mousemove", (e) => {{
      if (pinnedIdx !== null) return;
      hoverIdx = idxFromMouse(e);
      drawGraph();
    }});
    gCanvas.addEventListener("click", (e) => {{
      pinnedIdx = idxFromMouse(e);
      document.getElementById("unpinLineBtn").style.display = "inline-block";
      drawGraph();
    }});
    document.getElementById("unpinLineBtn").addEventListener("click", () => {{
      pinnedIdx = null;
      document.getElementById("unpinLineBtn").style.display = "none";
      drawGraph();
    }});
    document.getElementById("closeGraphBtn").addEventListener("click", () => {{
      document.getElementById("graphModal").style.display = "none";
    }});

    async function openGraph(id) {{
      pinnedIdx = null; hoverIdx = null;
      document.getElementById("unpinLineBtn").style.display = "none";
      const res = await fetch("/api/paper/history/" + encodeURIComponent(id));
      const d = await parseJsonSafe(res);
      if (!d.ok) {{ alert(d.error || "No graph history"); return; }}
      activePoints = d.pnl_history || [];
      document.getElementById("graphTitle").textContent = `${{d.label}} — 5-Min History (${{activePoints.length}} pts)`;
      document.getElementById("graphModal").style.display = "flex";
      if (activePoints.length > 0) hoverIdx = activePoints.length - 1;
      drawGraph();
    }}

    async function tickPaper() {{
      if (pollTimer) {{ clearTimeout(pollTimer); pollTimer = null; }}
      try {{
        const res = await fetch("/api/paper/tick");
        const data = await parseJsonSafe(res);
        document.getElementById("lastUpdate").textContent = data.timestamp_utc;
        document.getElementById("paperTickStatus").textContent = `Live Algo (${{data.latency_ms}}ms${{data.cached ? " Cached" : ""}})`;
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
        pollTimer = setTimeout(tickPaper, 2500);
      }}
    }}

    async function closePaper(id) {{
      const res = await fetch("/api/paper/close/" + encodeURIComponent(id), {{method: "POST"}});
      const data = await parseJsonSafe(res);
      renderPaper(data.paper);
    }}

    async function pushAlgoConfig(toggleState) {{
      const payload = {{
        algo_enabled: toggleState !== undefined ? toggleState : algoEnabled,
        assets: document.getElementById("algoAssets").value,
        mtm_mode: document.getElementById("algoMtmMode").value,
        min_return_pct: parseFloat(document.getElementById("algoMinReturn").value) || 50,
        liquidity_usage_pct: parseFloat(document.getElementById("algoLiqPct").value) || 50,
        max_alloc_pct: parseFloat(document.getElementById("algoMaxAlloc").value) || 20,
        max_open_trades: parseInt(document.getElementById("algoMaxTrades").value) || 3,
        min_qty: parseFloat(document.getElementById("algoMinQty").value) || 0.01,
        delta_rate: parseFloat(document.getElementById("algoDeltaRate").value) || 85,
        shark_rate: parseFloat(document.getElementById("algoSharkRate").value) || 102,
        short_margin_pct: parseFloat(document.getElementById("algoMarginPct").value) || 10,
        slippage_pct: parseFloat(document.getElementById("algoSlippage").value) || 0,
        hedge_enabled: document.getElementById("algoHedgeEnabled").value === "true",
        hedge_otm_pct: parseFloat(document.getElementById("algoHedgeOtm").value) || 10,
        hedge_max_cost_pct: parseFloat(document.getElementById("algoHedgeCost").value) || 20,
      }};
      const res = await fetch("/api/paper/config", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify(payload)
      }});
      const data = await parseJsonSafe(res);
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
      const d = await parseJsonSafe(res);
      document.getElementById("depositStatus").textContent = d.message || "";
      if (d.paper) renderPaper(d.paper);
    }}

    document.getElementById("depositBtn").addEventListener("click", doDeposit);
    document.getElementById("algoMtmMode").addEventListener("change", () => pushAlgoConfig(algoEnabled));
    document.getElementById("toggleAlgoBtn").addEventListener("click", () => pushAlgoConfig(!algoEnabled));
    document.getElementById("saveAlgoBtn").addEventListener("click", () => pushAlgoConfig(algoEnabled));
    document.getElementById("exportCsvBtn").addEventListener("click", () => {{ window.location.href = "/api/paper/export"; }});
    document.getElementById("resetPaperBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/paper/reset", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{starting_capital_inr: 10000000}})}});
      const data = await parseJsonSafe(res);
      configSyncedOnce = false;
      renderPaper(data.paper);
    }});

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
  <title>Gold Detector v6 — Live Trading Vault (PIN)</title>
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
          <a href="/live" class="active">3. Live Trading (PIN)</a>
        </div>
      </div>
    </header>

    <div class="card" id="pinCard">
      <h3 style="margin-top:0;">PIN-Protected Live API Vault</h3>
      <p style="color:var(--muted); font-size:13px;">Store your Delta, Bybit, and CoinSwitch API keys locally on your server behind a PIN. Keys are never sent to any third party.</p>
      <div style="display:flex; gap:10px; align-items:flex-end; flex-wrap:wrap;">
        <div class="field">
          <label id="pinLabel">Enter PIN</label>
          <input id="pinInput" type="password" placeholder="4+ characters" />
        </div>
        <button id="pinActionBtn" class="primary">Unlock</button>
        <button id="lockBtn" class="danger" style="display:none;">Lock Vault</button>
        <span id="pinMsg" style="font-size:12px; color:var(--muted);"></span>
      </div>
    </div>

    <div class="card" id="keysCard" style="display:none;">
      <h3 style="margin-top:0;">Exchange API Credentials</h3>
      <div style="display:grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap:14px;">
        <div style="background:#0e1420; padding:12px; border-radius:8px; border:1px solid var(--border);">
          <div style="font-weight:700; margin-bottom:8px;">Delta Exchange India <span id="stDelta" style="font-size:11px; color:var(--muted);"></span></div>
          <div class="field" style="margin-bottom:8px;"><label>API Key</label><input id="deltaKey" type="password" /></div>
          <div class="field" style="margin-bottom:8px;"><label>API Secret</label><input id="deltaSecret" type="password" /></div>
          <button class="primary mini" onclick="saveEx('delta')">Save Delta Keys</button>
        </div>
        <div style="background:#0e1420; padding:12px; border-radius:8px; border:1px solid var(--border);">
          <div style="font-weight:700; margin-bottom:8px;">Bybit <span id="stBybit" style="font-size:11px; color:var(--muted);"></span></div>
          <div class="field" style="margin-bottom:8px;"><label>API Key</label><input id="bybitKey" type="password" /></div>
          <div class="field" style="margin-bottom:8px;"><label>API Secret</label><input id="bybitSecret" type="password" /></div>
          <button class="primary mini" onclick="saveEx('bybit')">Save Bybit Keys</button>
        </div>
        <div style="background:#0e1420; padding:12px; border-radius:8px; border:1px solid var(--border);">
          <div style="font-weight:700; margin-bottom:8px;">CoinSwitch PRO <span id="stCoinswitch" style="font-size:11px; color:var(--muted);"></span></div>
          <div class="field" style="margin-bottom:8px;"><label>API Key</label><input id="coinswitchKey" type="password" /></div>
          <div class="field" style="margin-bottom:8px;"><label>API Secret</label><input id="coinswitchSecret" type="password" /></div>
          <button class="primary mini" onclick="saveEx('coinswitch')">Save CoinSwitch Keys</button>
        </div>
      </div>
    </div>
  </div>
  <script>
    let pinConfigured = false;
    async function refreshStatus() {{
      const res = await fetch("/api/live/status");
      const d = await res.json();
      pinConfigured = !!d.pin_configured;
      document.getElementById("pinLabel").textContent = pinConfigured ? "Enter PIN to Unlock" : "Create New PIN (4+ chars)";
      document.getElementById("pinActionBtn").textContent = pinConfigured ? "Unlock Vault" : "Create PIN";
      document.getElementById("lockBtn").style.display = d.unlocked ? "inline-block" : "none";
      document.getElementById("keysCard").style.display = d.unlocked ? "block" : "none";
      if (d.configured) {{
        document.getElementById("stDelta").textContent = d.configured.delta ? "(Configured)" : "(Not set)";
        document.getElementById("stBybit").textContent = d.configured.bybit ? "(Configured)" : "(Not set)";
        document.getElementById("stCoinswitch").textContent = d.configured.coinswitch ? "(Configured)" : "(Not set)";
      }}
    }}
    document.getElementById("pinActionBtn").addEventListener("click", async () => {{
      const pin = document.getElementById("pinInput").value;
      const url = pinConfigured ? "/api/live/unlock" : "/api/live/setup";
      const res = await fetch(url, {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{pin}})}});
      const d = await res.json();
      document.getElementById("pinMsg").textContent = d.message || "";
      document.getElementById("pinInput").value = "";
      refreshStatus();
    }});
    document.getElementById("lockBtn").addEventListener("click", async () => {{
      await fetch("/api/live/lock", {{method: "POST"}});
      document.getElementById("pinMsg").textContent = "Locked.";
      refreshStatus();
    }});
    async function saveEx(ex) {{
      const res = await fetch("/api/live/save-keys", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{
          exchange: ex,
          api_key: document.getElementById(ex + "Key").value,
          api_secret: document.getElementById(ex + "Secret").value,
        }})
      }});
      const d = await res.json();
      document.getElementById("pinMsg").textContent = d.message || "";
      refreshStatus();
    }}
    refreshStatus();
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
    print("Starting Gold Detector v6 (Scanner: http://localhost:8000 | Paper Algo: http://localhost:8000/paper | Live Vault: http://localhost:8000/live) ...")
    uvicorn.run(app, host="0.0.0.0", port=8000)


