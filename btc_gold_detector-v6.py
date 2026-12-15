"""
Gold Detector v6 — Scanner, 24/7 Paper Algo Engine, Full Trade Graphs & PIN-Protected Live Vault
Compares Delta Exchange India (5:30 PM IST expiry, ₹85/USD) vs. CoinSwitch / Shark / Bybit (1:30 PM IST expiry, ₹102/USDT)
for BTC, ETH, and Gold (XAUT) Call & Put options.

Pages:
    http://localhost:8000/       -> Live Arbitrage Scanner & Step-by-Step USD/INR Calculator
    http://localhost:8000/paper  -> 24/7 Paper Trading Algo Engine, Full Graphs & Portfolio Ledger
    http://localhost:8000/live   -> PIN-Protected API Vault & Live Exchange Connections (Delta, Shark, CoinSwitch)

Requirements:
    pip install fastapi uvicorn requests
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
BYBIT_TICKERS_URL = os.environ.get("BYBIT_TICKERS_URL", "https://api.bybit.com/v5/market/tickers")
IST_TZ = timezone(timedelta(hours=5, minutes=30))
DATA_DIR = os.environ.get("GOLD_DATA_DIR", ".")
LEDGER_PATH = os.path.join(DATA_DIR, "paper_ledger.json")
VAULT_PATH = os.path.join(DATA_DIR, "live_vault.json")

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json"})

MONTH_MAP = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

SUPPORTED_ASSETS = ("BTC", "ETH", "XAUT")
DELTA_RE = re.compile(r"^([CP])-(BTC|ETH|XAUT)-(\d+(?:\.\d+)?)-(\d{6})$")
BYBIT_RE = re.compile(r"^(BTC|ETH|XAUT)-(\d{1,2})([A-Z]{3})(\d{2})-(\d+(?:\.\d+)?)-([CP])(?:-(?:USDT|USDC))?$")


def now_ist_str() -> str:
    return datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M:%S IST")


def to_ist_str(ts_str: str) -> str:
    if not ts_str:
        return now_ist_str()
    s = str(ts_str).strip()
    if s.endswith("IST"):
        return s
    for fmt in ("%Y-%m-%d %H:%M:%S UTC", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            dt = datetime.strptime(s, fmt).replace(tzinfo=timezone.utc)
            return dt.astimezone(IST_TZ).strftime("%Y-%m-%d %H:%M:%S IST")
        except ValueError:
            continue
    return s


def parse_ist_dt(ts_str: str) -> Optional[datetime]:
    s = to_ist_str(ts_str)
    try:
        return datetime.strptime(s, "%Y-%m-%d %H:%M:%S IST").replace(tzinfo=IST_TZ)
    except ValueError:
        return None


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


def delta_multiplier(asset: str) -> float:
    """Delta Exchange contract multiplier: 1000 contracts = 1 BTC; 100 contracts = 1 ETH or 1 XAUT."""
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
    params = {"category": "option", "baseCoin": base_coin}
    resp = SESSION.get(BYBIT_TICKERS_URL, params=params, timeout=timeout)
    resp.raise_for_status()
    payload = resp.json()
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


def calc_exchange_option_fee_usd(
    option_price_usd: float,
    spot_price_usd: float,
    qty: float,
    notional_pct: float,
    premium_cap_pct: float,
    gst_pct: float = 18.0,
) -> float:
    """
    Real exchange options fee formula:
    min(notional_pct% * spot, premium_cap_pct% * option_price) * qty * (1 + gst_pct/100).
    Returns 0 if option_price_usd <= 0 (e.g. OTM expiry settlement).
    """
    if option_price_usd <= 0 or qty <= 0:
        return 0.0
    notional_fee = (max(0.0, notional_pct) / 100.0) * max(0.0, spot_price_usd)
    cap_fee = (max(0.0, premium_cap_pct) / 100.0) * option_price_usd
    base_fee_per_unit = min(notional_fee, cap_fee) if notional_fee > 0 else cap_fee
    gst_mult = 1.0 + (max(0.0, gst_pct) / 100.0)
    return base_fee_per_unit * qty * gst_mult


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
    unit_fee_d = calc_exchange_option_fee_usd(buy_price_usd, spot_price_usd, 1.0, delta_notional_pct, delta_cap_pct, gst_pct)
    unit_capital_inr = ((buy_price_usd + unit_fee_d) * delta_rate) + max(sell_price_usd * shark_rate * 1.5, 1.0)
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
    spot_price_usd: float = 0.0,
    delta_rate: float = 85.0,
    shark_rate: float = 102.0,
    delta_notional_pct: float = 0.010,
    delta_cap_pct: float = 3.5,
    shark_notional_pct: float = 0.012,
    shark_cap_pct: float = 12.5,
    gst_pct: float = 18.0,
) -> Dict[str, float]:
    buy_gross_usd = buy_price_usd * qty
    sell_gross_usd = sell_price_usd * qty
    fee_delta_usd = calc_exchange_option_fee_usd(buy_price_usd, spot_price_usd, qty, delta_notional_pct, delta_cap_pct, gst_pct)
    fee_shark_usd = calc_exchange_option_fee_usd(sell_price_usd, spot_price_usd, qty, shark_notional_pct, shark_cap_pct, gst_pct)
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
        "buy_gross_usd": round(buy_gross_usd, 4),
        "sell_gross_usd": round(sell_gross_usd, 4),
        "fee_delta_usd": round(fee_delta_usd, 4),
        "fee_shark_usd": round(fee_shark_usd, 4),
        "total_fees_usd": round(total_fees_usd, 4),
        "gross_spread_usd": round(gross_spread_usd, 4),
        "net_profit_usd": round(net_profit_usd, 4),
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
    roi_basis: str = "VIDEO_STRATEGY",
    only_liquid: bool = True,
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
        spot = round(d["spot"] or b["spot"], 2)

        if direction in ("SELL_COINSWITCH_BUY_DELTA", "SELL_SHARK_BUY_DELTA"):
            buy_ex = "Delta"
            sell_ex = "CoinSwitch / Bybit"
            buy_price = d["ask"]
            delta_avail = d["ask_size"]
            sell_price = b["bid"]
            bybit_avail = b["bid_size"]
            # Worst-case early exit prices if closed immediately via market order:
            wc_buy_exit = d["bid"]
            wc_sell_exit = b["ask"]
        else:
            buy_ex = "CoinSwitch / Bybit"
            sell_ex = "Delta"
            buy_price = b["ask"]
            bybit_avail = b["ask_size"]
            sell_price = d["bid"]
            delta_avail = d["bid_size"]
            wc_buy_exit = b["bid"]
            wc_sell_exit = d["ask"]

        if only_liquid and (buy_price <= 0 or sell_price <= 0 or delta_avail <= 0 or bybit_avail <= 0):
            continue
        if buy_price <= 0:
            continue

        spread_usd = sell_price - buy_price
        return_pct = (spread_usd / buy_price) * 100.0

        # Net profit per 1 unit after real entry fees (Video Strategy)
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
        )

        # Worst-Case Early Exit ROI % (if closed immediately at opposing Bid/Ask + exit fees)
        wc_d_exit_fee = calc_exchange_option_fee_usd(wc_buy_exit, spot, 1.0, delta_notional_pct, delta_cap_pct, gst_pct)
        wc_s_exit_fee = calc_exchange_option_fee_usd(wc_sell_exit, spot, 1.0, shark_notional_pct, shark_cap_pct, gst_pct)
        wc_pnl_inr = ((wc_buy_exit - buy_price) * delta_rate - unit_bd["fee_delta_usd"] * delta_rate - wc_d_exit_fee * delta_rate) + (
            (sell_price - wc_sell_exit) * shark_rate - unit_bd["fee_shark_usd"] * shark_rate - wc_s_exit_fee * shark_rate
        )
        wc_capital_inr = unit_bd["buy_total_inr"] + max(sell_price * shark_rate * 1.5, 1.0)
        worst_case_roi_pct = (wc_pnl_inr / wc_capital_inr) * 100.0 if wc_capital_inr > 0 else -100.0

        active_metric_pct = worst_case_roi_pct if roi_basis == "WORST_CASE_ROI" else return_pct
        if active_metric_pct < min_return_pct:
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
            "net_profit_unit_inr": round(unit_bd["net_profit_inr"], 2),
            "spot": spot,
            **sizing,
        })

    sort_field = "worst_case_roi_pct" if roi_basis == "WORST_CASE_ROI" else "return_pct"
    rows.sort(key=lambda r: r[sort_field], reverse=True)
    return rows


def _normalize_history_points(raw_hist: Any) -> List[Dict[str, Any]]:
    if not isinstance(raw_hist, list):
        return []
    cleaned: List[Dict[str, Any]] = []
    for pt in raw_hist:
        if not isinstance(pt, dict):
            continue
        ts = to_ist_str(str(pt.get("ts") or ""))
        inr = safe_float(pt.get("inr"), 0.0)
        usd = safe_float(pt.get("usd"), 0.0)
        d_px = safe_float(pt.get("d_px"), 0.0)
        b_px = safe_float(pt.get("b_px"), 0.0)
        spot = safe_float(pt.get("spot"), 0.0)
        cleaned.append({
            "ts": ts,
            "inr": round(inr, 2),
            "usd": round(usd, 2),
            "d_px": round(d_px, 2),
            "b_px": round(b_px, 2),
            "spot": round(spot, 2),
        })
    return cleaned[-2000:]


def _append_history_point(hist: List[Dict[str, Any]], pt: Dict[str, Any], max_points: int = 2000) -> List[Dict[str, Any]]:
    if not hist:
        return [pt]
    last = hist[-1]
    # Always append if timestamp differs by >= 10s or price/PnL changed
    if (
        last.get("ts") == pt.get("ts")
        and last.get("inr") == pt.get("inr")
        and last.get("d_px") == pt.get("d_px")
        and last.get("b_px") == pt.get("b_px")
    ):
        return hist
    hist.append(pt)
    if len(hist) > max_points:
        # Keep first (entry), downsample middle evenly, keep recent tail
        head = hist[:1]
        tail = hist[-(max_points - 1):]
        hist = head + tail
    return hist


class PaperTradingEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.last_save_ts = 0.0
        self._init_defaults(starting_capital_inr=100000.0)
        self.load_from_disk()

    def _init_defaults(self, starting_capital_inr: float = 100000.0) -> None:
        self.starting_capital_inr = float(starting_capital_inr)
        self.delta_cash_inr = round(self.starting_capital_inr * 0.50, 2)
        self.shark_cash_inr = round(self.starting_capital_inr * 0.50, 2)
        self.algo_enabled = True
        self.config: Dict[str, Any] = {
            "algo_enabled": True,
            "mtm_mode": "MARK_PRICE",  # MARK_PRICE or WORST_CASE
            "assets": "ALL",
            "min_return_pct": 50.0,
            "max_open_trades": 5,
            "liquidity_usage_pct": 50.0,
            "min_qty": 0.01,
            "max_alloc_pct": 25.0,
            "delta_rate": 85.0,
            "shark_rate": 102.0,
            "delta_notional_pct": 0.010,
            "delta_cap_pct": 3.5,
            "shark_notional_pct": 0.012,
            "shark_cap_pct": 12.5,
            "gst_pct": 18.0,
            # Optional Disaster Hedge (OFF by default)
            "hedge_enabled": False,
            "hedge_max_cost_pct": 20.0,
            "hedge_target_otm_pct": 10.0,
        }
        self.open_positions: List[Dict[str, Any]] = []
        self.closed_trades: List[Dict[str, Any]] = []

    def _save_locked(self, force: bool = False) -> None:
        now = time.time()
        if not force and (now - self.last_save_ts) < 25.0:
            return
        payload = {
            "starting_capital_inr": self.starting_capital_inr,
            "delta_cash_inr": self.delta_cash_inr,
            "shark_cash_inr": self.shark_cash_inr,
            "algo_enabled": self.algo_enabled,
            "config": self.config,
            "open_positions": self.open_positions,
            "closed_trades": self.closed_trades[:2000],
        }
        try:
            tmp_path = LEDGER_PATH + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(payload, f)
            os.replace(tmp_path, LEDGER_PATH)
            self.last_save_ts = now
        except Exception:
            pass

    def load_from_disk(self) -> None:
        if not os.path.exists(LEDGER_PATH):
            return
        try:
            with open(LEDGER_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            return
        with self.lock:
            self.starting_capital_inr = safe_float(data.get("starting_capital_inr"), 100000.0)
            self.delta_cash_inr = safe_float(data.get("delta_cash_inr"), self.starting_capital_inr * 0.5)
            self.shark_cash_inr = safe_float(data.get("shark_cash_inr"), self.starting_capital_inr * 0.5)
            saved_cfg = data.get("config") or {}
            for k, v in saved_cfg.items():
                if k in self.config:
                    self.config[k] = v
            self.algo_enabled = bool(data.get("algo_enabled", self.config.get("algo_enabled", True)))
            self.config["algo_enabled"] = self.algo_enabled

            self.open_positions = []
            for p in (data.get("open_positions") or []):
                if not isinstance(p, dict):
                    continue
                p["opened_at"] = to_ist_str(p.get("opened_at", ""))
                p["pnl_history"] = _normalize_history_points(p.get("pnl_history"))
                traded_inr = safe_float(p.get("traded_amount_inr"), 0.0)
                if traded_inr <= 0:
                    traded_inr = round(safe_float(p.get("buy_cost_inr")) + safe_float(p.get("margin_locked_inr")) + safe_float(p.get("hedge_cost_inr")), 2)
                p["traded_amount_inr"] = traded_inr
                avg_rate = (safe_float(p.get("delta_rate"), 85.0) + safe_float(p.get("shark_rate"), 102.0)) / 2.0
                p["traded_amount_usd"] = safe_float(p.get("traded_amount_usd"), round(traded_inr / max(avg_rate, 1.0), 2))
                u_inr = safe_float(p.get("unrealized_inr"), 0.0)
                p["roi_pct"] = round((u_inr / traded_inr) * 100.0, 2) if traded_inr > 0 else 0.0
                self.open_positions.append(p)

            self.closed_trades = []
            for t in (data.get("closed_trades") or []):
                if not isinstance(t, dict):
                    continue
                t["opened_at"] = to_ist_str(t.get("opened_at", ""))
                t["closed_at"] = to_ist_str(t.get("closed_at", ""))
                t["pnl_history"] = _normalize_history_points(t.get("pnl_history"))
                traded_inr = safe_float(t.get("traded_amount_inr"), 0.0)
                if traded_inr <= 0:
                    traded_inr = round(safe_float(t.get("buy_cost_inr")) + safe_float(t.get("margin_locked_inr")) + safe_float(t.get("hedge_cost_inr")), 2)
                t["traded_amount_inr"] = traded_inr
                avg_rate = (safe_float(t.get("delta_rate"), 85.0) + safe_float(t.get("shark_rate"), 102.0)) / 2.0
                t["traded_amount_usd"] = safe_float(t.get("traded_amount_usd"), round(traded_inr / max(avg_rate, 1.0), 2))
                r_inr = safe_float(t.get("realized_inr"), 0.0)
                t["roi_pct"] = round((r_inr / traded_inr) * 100.0, 2) if traded_inr > 0 else 0.0
                self.closed_trades.append(t)

    def reset(self, starting_capital_inr: float = 100000.0) -> None:
        with self.lock:
            self._init_defaults(starting_capital_inr=starting_capital_inr)
            self._save_locked(force=True)

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "assets", "min_return_pct", "max_open_trades", "liquidity_usage_pct",
                "min_qty", "max_alloc_pct", "delta_rate", "shark_rate",
                "delta_notional_pct", "delta_cap_pct", "shark_notional_pct",
                "shark_cap_pct", "gst_pct", "mtm_mode",
                "hedge_max_cost_pct", "hedge_target_otm_pct",
            ):
                if k in updates and updates[k] is not None:
                    self.config[k] = updates[k]
            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])
                self.config["algo_enabled"] = self.algo_enabled
            if "hedge_enabled" in updates:
                self.config["hedge_enabled"] = bool(updates["hedge_enabled"])

            # Immediately recalculate MTM on open positions if mtm_mode changed
            for pos in self.open_positions:
                d_px, b_px = self._select_mtm_prices(pos)
                u_inr, u_usd = self._compute_mtm(pos, d_px, b_px)
                pos["unrealized_inr"] = u_inr
                pos["unrealized_usd"] = u_usd
                pos["mfe_inr"] = round(max(safe_float(pos.get("mfe_inr"), u_inr), u_inr), 2)
                pos["mae_inr"] = round(min(safe_float(pos.get("mae_inr"), u_inr), u_inr), 2)
                traded_inr = safe_float(pos.get("traded_amount_inr"), 0.0)
                pos["roi_pct"] = round((u_inr / traded_inr) * 100.0, 2) if traded_inr > 0 else 0.0

            self._save_locked(force=True)
            return dict(self.config)

    def _select_mtm_prices(self, pos: Dict[str, Any]) -> Tuple[float, float]:
        mode = str(self.config.get("mtm_mode", "MARK_PRICE")).upper()
        if mode == "WORST_CASE":
            d_px = safe_float(pos.get("current_delta_bid"), pos["entry_buy_usd"])
            b_px = safe_float(pos.get("current_bybit_ask"), pos["entry_sell_usd"])
        else:
            d_px = safe_float(pos.get("current_delta_mark"), 0.0)
            if d_px <= 0:
                d_px = safe_float(pos.get("current_delta_bid"), pos["entry_buy_usd"])
            b_px = safe_float(pos.get("current_bybit_mark"), 0.0)
            if b_px <= 0:
                b_px = safe_float(pos.get("current_bybit_ask"), pos["entry_sell_usd"])
        return d_px, b_px

    def _compute_mtm(self, pos: Dict[str, Any], cur_d_px: float, cur_b_px: float) -> Tuple[float, float]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]

        delta_mtm_inr = (cur_d_px * qty * d_rate) - pos["buy_cost_inr"]
        shark_mtm_inr = pos["sell_credit_inr"] - (cur_b_px * qty * s_rate)

        hedge_mtm_inr = 0.0
        hedge_mtm_usd = 0.0
        if pos.get("hedge_strike"):
            h_cur = safe_float(pos.get("current_hedge_px"), pos.get("hedge_entry_usd", 0.0))
            hedge_mtm_inr = (h_cur * qty * s_rate) - safe_float(pos.get("hedge_cost_inr"), 0.0)
            hedge_mtm_usd = (h_cur - safe_float(pos.get("hedge_entry_usd"), 0.0)) * qty

        mtm_inr = delta_mtm_inr + shark_mtm_inr + hedge_mtm_inr
        entry_fees_usd = safe_float(pos.get("entry_fees_usd"), 0.0)
        mtm_usd = (
            (cur_d_px - pos["entry_buy_usd"]) * qty
            + (pos["entry_sell_usd"] - cur_b_px) * qty
            + hedge_mtm_usd
            - entry_fees_usd
        )
        return round(mtm_inr, 2), round(mtm_usd, 2)

    def _find_best_hedge(
        self,
        asset: str,
        opt_label: str,
        expiry_iso: str,
        short_strike: float,
        qty: float,
        gross_spread_usd: float,
        bybit_map: Optional[Dict[Tuple[str, str, str, float], Dict[str, Any]]],
    ) -> Optional[Dict[str, Any]]:
        if not bybit_map or not self.config.get("hedge_enabled", False):
            return None
        opt_code = "C" if opt_label == "CALL" else "P"
        target_otm_pct = safe_float(self.config.get("hedge_target_otm_pct"), 10.0) / 100.0
        max_cost_pct = safe_float(self.config.get("hedge_max_cost_pct"), 20.0) / 100.0
        max_hedge_usd = max(0.0, gross_spread_usd * max_cost_pct)

        target_strike = short_strike * (1.0 + target_otm_pct) if opt_code == "C" else short_strike * (1.0 - target_otm_pct)
        candidates: List[Tuple[float, float, Dict[str, Any]]] = []
        for (a, oc, exp, k), q in bybit_map.items():
            if a != asset or oc != opt_code or exp != expiry_iso:
                continue
            if opt_code == "C" and k <= short_strike:
                continue
            if opt_code == "P" and k >= short_strike:
                continue
            ask_px = safe_float(q.get("ask"), 0.0)
            if ask_px <= 0:
                continue
            cost_usd = ask_px * qty
            candidates.append((abs(k - target_strike), cost_usd, {"strike": k, "quote": q}))

        if not candidates:
            return None
        within_budget = [c for c in candidates if c[1] <= max_hedge_usd]
        pool = within_budget if within_budget else sorted(candidates, key=lambda x: x[1])
        pool.sort(key=lambda x: x[0])
        chosen = pool[0][2]
        return {
            "strike": chosen["strike"],
            "ask": safe_float(chosen["quote"].get("ask"), 0.0),
            "bid": safe_float(chosen["quote"].get("bid"), 0.0),
            "mark": safe_float(chosen["quote"].get("mark"), 0.0),
            "symbol": chosen["quote"].get("symbol", ""),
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
        d_rate = safe_float(self.config["delta_rate"], 85.0)
        s_rate = safe_float(self.config["shark_rate"], 102.0)
        d_not = safe_float(self.config["delta_notional_pct"], 0.010)
        d_cap = safe_float(self.config["delta_cap_pct"], 3.5)
        s_not = safe_float(self.config["shark_notional_pct"], 0.012)
        s_cap = safe_float(self.config["shark_cap_pct"], 12.5)
        gst = safe_float(self.config["gst_pct"], 18.0)

        buy_price = safe_float(row["buy_price"])
        sell_price = safe_float(row["sell_price"])
        spot_price = safe_float(row.get("spot"), 0.0)

        breakdown = compute_trade_breakdown(
            qty=qty,
            buy_price_usd=buy_price,
            sell_price_usd=sell_price,
            spot_price_usd=spot_price,
            delta_rate=d_rate,
            shark_rate=s_rate,
            delta_notional_pct=d_not,
            delta_cap_pct=d_cap,
            shark_notional_pct=s_not,
            shark_cap_pct=s_cap,
            gst_pct=gst,
        )

        # Video strategy: net profit after real fees must be positive
        if breakdown["net_profit_inr"] <= 0:
            return None

        buy_cost_inr = breakdown["buy_total_inr"]
        sell_credit_inr = breakdown["sell_net_inr"]
        margin_locked_inr = round(max(sell_price * qty * s_rate * 1.5, 500.0), 2)

        hedge = self._find_best_hedge(
            asset=row["asset"],
            opt_label=row["type"],
            expiry_iso=row["expiry"],
            short_strike=float(row["strike"]),
            qty=qty,
            gross_spread_usd=breakdown["gross_spread_usd"],
            bybit_map=bybit_map,
        )
        hedge_strike = None
        hedge_entry_usd = 0.0
        hedge_cost_inr = 0.0
        hedge_fee_usd = 0.0
        max_loss_inr = None
        if hedge:
            hedge_strike = hedge["strike"]
            hedge_entry_usd = hedge["ask"]
            hedge_fee_usd = calc_exchange_option_fee_usd(hedge_entry_usd, spot_price, qty, s_not, s_cap, gst)
            hedge_cost_inr = round((hedge_entry_usd * qty + hedge_fee_usd) * s_rate, 2)
            wing_width_inr = abs(hedge_strike - float(row["strike"])) * qty * s_rate
            margin_locked_inr = round(min(margin_locked_inr, max(wing_width_inr, 250.0)), 2)
            max_loss_inr = round(max(0.0, wing_width_inr - sell_credit_inr + hedge_cost_inr), 2)

        total_shark_needed = margin_locked_inr + hedge_cost_inr
        if buy_cost_inr > self.delta_cash_inr or total_shark_needed > self.shark_cash_inr:
            return None

        self.delta_cash_inr = round(self.delta_cash_inr - buy_cost_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr - total_shark_needed, 2)

        cur_d_bid = safe_float(row.get("delta_bid"), buy_price) or buy_price
        cur_b_ask = safe_float(row.get("bybit_ask"), sell_price) or sell_price
        cur_d_mark = safe_float(row.get("delta_mark"), 0.0) or ((cur_d_bid + buy_price) / 2.0)
        cur_b_mark = safe_float(row.get("bybit_mark"), 0.0) or ((sell_price + cur_b_ask) / 2.0)

        traded_amount_inr = round(buy_cost_inr + margin_locked_inr + hedge_cost_inr, 2)
        avg_rate = (d_rate + s_rate) / 2.0
        traded_amount_usd = round(traded_amount_inr / max(avg_rate, 1.0), 2)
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
            "spot_entry": spot_price,
            "expected_profit_usd": round(breakdown["net_profit_usd"], 2),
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
            "entry_fees_usd": round(breakdown["total_fees_usd"] + hedge_fee_usd, 4),
            "entry_fees_inr": round(breakdown["total_fees_inr"] + hedge_fee_usd * s_rate, 2),
            "buy_cost_inr": buy_cost_inr,
            "sell_credit_inr": sell_credit_inr,
            "margin_locked_inr": margin_locked_inr,
            "hedge_strike": hedge_strike,
            "hedge_entry_usd": hedge_entry_usd,
            "hedge_cost_inr": hedge_cost_inr,
            "current_hedge_px": hedge_entry_usd,
            "max_loss_inr": max_loss_inr,
            "traded_amount_inr": traded_amount_inr,
            "traded_amount_usd": traded_amount_usd,
            "current_delta_bid": cur_d_bid,
            "current_bybit_ask": cur_b_ask,
            "current_delta_mark": cur_d_mark,
            "current_bybit_mark": cur_b_mark,
            "current_spot": spot_price,
            "unrealized_inr": 0.0,
            "unrealized_usd": 0.0,
            "roi_pct": 0.0,
            "mfe_inr": 0.0,
            "mae_inr": 0.0,
            "notes": "",
            "pnl_history": [],
        }

        d_px, b_px = self._select_mtm_prices(pos)
        u_inr, u_usd = self._compute_mtm(pos, d_px, b_px)
        pos["unrealized_inr"] = u_inr
        pos["unrealized_usd"] = u_usd
        pos["roi_pct"] = round((u_inr / traded_amount_inr) * 100.0, 2) if traded_amount_inr > 0 else 0.0
        pos["mfe_inr"] = u_inr
        pos["mae_inr"] = u_inr
        pos["pnl_history"] = [{
            "ts": opened_ts,
            "inr": u_inr,
            "usd": u_usd,
            "d_px": round(d_px, 2),
            "b_px": round(b_px, 2),
            "spot": round(spot_price, 2),
        }]

        self.open_positions.append(pos)
        self._save_locked(force=True)
        return pos

    def open_manual_trade(self, row: Dict[str, Any], qty: Optional[float] = None) -> Tuple[Optional[Dict[str, Any]], str]:
        with self.lock:
            use_qty = float(qty) if (qty is not None and float(qty) > 0) else float(row.get("suggested_qty") or 0.0)
            if use_qty <= 0:
                return None, "Insufficient liquidity or capital for minimum trade size."
            pos = self._open_trade_locked(row, use_qty, source_mode="MANUAL")
            if pos is None:
                return None, "Insufficient virtual cash/margin on Delta or CoinSwitch/Shark (or negative net profit after fees)."
            return pos, "OK"

    def _close_position_locked(
        self,
        pos: Dict[str, Any],
        delta_exit_usd: float,
        shark_exit_usd: float,
        reason: str,
        hedge_exit_usd: float = 0.0,
        is_expiry: bool = False,
    ) -> Dict[str, Any]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        spot = safe_float(pos.get("current_spot"), pos.get("spot_entry", 0.0))
        d_not = safe_float(pos.get("delta_notional_pct"), 0.010)
        d_cap = safe_float(pos.get("delta_cap_pct"), 3.5)
        s_not = safe_float(pos.get("shark_notional_pct"), 0.012)
        s_cap = safe_float(pos.get("shark_cap_pct"), 12.5)
        gst = safe_float(pos.get("gst_pct"), 18.0)

        # Delta exit fee (always charged if sold > 0)
        delta_exit_fee_usd = calc_exchange_option_fee_usd(delta_exit_usd, spot, qty, d_not, d_cap, gst)
        # Shark exit fee: $0 if expires OTM at 1:30 PM IST, otherwise charged on buyback/ITM settlement
        shark_exit_fee_usd = 0.0 if (is_expiry and shark_exit_usd <= 0) else calc_exchange_option_fee_usd(shark_exit_usd, spot, qty, s_not, s_cap, gst)
        hedge_exit_fee_usd = 0.0
        if pos.get("hedge_strike") and hedge_exit_usd > 0:
            hedge_exit_fee_usd = calc_exchange_option_fee_usd(hedge_exit_usd, spot, qty, s_not, s_cap, gst)

        delta_proceeds_inr = (delta_exit_usd * qty * d_rate) - (delta_exit_fee_usd * d_rate)
        shark_buyback_inr = (shark_exit_usd * qty * s_rate) + (shark_exit_fee_usd * s_rate)
        hedge_proceeds_inr = (hedge_exit_usd * qty * s_rate) - (hedge_exit_fee_usd * s_rate) if pos.get("hedge_strike") else 0.0

        self.delta_cash_inr = round(self.delta_cash_inr + delta_proceeds_inr, 2)
        self.shark_cash_inr = round(
            self.shark_cash_inr + pos["margin_locked_inr"] + pos["sell_credit_inr"] - shark_buyback_inr + hedge_proceeds_inr,
            2,
        )

        hedge_pnl_inr = hedge_proceeds_inr - safe_float(pos.get("hedge_cost_inr"), 0.0) if pos.get("hedge_strike") else 0.0
        realized_inr = round((delta_proceeds_inr - pos["buy_cost_inr"]) + (pos["sell_credit_inr"] - shark_buyback_inr) + hedge_pnl_inr, 2)
        total_fees_usd = safe_float(pos.get("entry_fees_usd"), 0.0) + delta_exit_fee_usd + shark_exit_fee_usd + hedge_exit_fee_usd

        hedge_pnl_usd = ((hedge_exit_usd - safe_float(pos.get("hedge_entry_usd"), 0.0)) * qty) if pos.get("hedge_strike") else 0.0
        realized_usd = round(
            (delta_exit_usd - pos["entry_buy_usd"]) * qty
            + (pos["entry_sell_usd"] - shark_exit_usd) * qty
            + hedge_pnl_usd
            - total_fees_usd,
            2,
        )

        closed_ts = now_ist_str()
        hist = list(pos.get("pnl_history") or [])
        hist = _append_history_point(hist, {
            "ts": closed_ts,
            "inr": realized_inr,
            "usd": realized_usd,
            "d_px": round(delta_exit_usd, 2),
            "b_px": round(shark_exit_usd, 2),
            "spot": round(spot, 2),
        })

        traded_inr = safe_float(pos.get("traded_amount_inr"), round(pos["buy_cost_inr"] + pos["margin_locked_inr"] + safe_float(pos.get("hedge_cost_inr"), 0.0), 2))
        traded_usd = safe_float(pos.get("traded_amount_usd"), round(traded_inr / max((d_rate + s_rate) / 2.0, 1.0), 2))
        roi_pct = round((realized_inr / traded_inr) * 100.0, 2) if traded_inr > 0 else 0.0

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
            "hedge_strike": pos.get("hedge_strike"),
            "hedge_cost_inr": safe_float(pos.get("hedge_cost_inr"), 0.0),
            "total_fees_usd": round(total_fees_usd, 4),
            "buy_cost_inr": pos["buy_cost_inr"],
            "margin_locked_inr": pos["margin_locked_inr"],
            "traded_amount_inr": traded_inr,
            "traded_amount_usd": traded_usd,
            "realized_usd": realized_usd,
            "realized_inr": realized_inr,
            "roi_pct": roi_pct,
            "mfe_inr": round(max(safe_float(pos.get("mfe_inr"), realized_inr), realized_inr), 2),
            "mae_inr": round(min(safe_float(pos.get("mae_inr"), realized_inr), realized_inr), 2),
            "notes": pos.get("notes", ""),
            "pnl_history": hist,
        }
        self.closed_trades.insert(0, closed)
        self._save_locked(force=True)
        return closed

    def close_trade_by_id(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for idx, pos in enumerate(self.open_positions):
                if pos["id"] == trade_id:
                    self.open_positions.pop(idx)
                    return self._close_position_locked(
                        pos,
                        delta_exit_usd=safe_float(pos.get("current_delta_bid"), pos["entry_buy_usd"]),
                        shark_exit_usd=safe_float(pos.get("current_bybit_ask"), pos["entry_sell_usd"]),
                        hedge_exit_usd=safe_float(pos.get("current_hedge_px"), 0.0),
                        reason="MANUAL_CLOSE",
                        is_expiry=False,
                    )
            return None

    def update_trade_notes(self, trade_id: str, notes: str) -> bool:
        with self.lock:
            for p in self.open_positions:
                if p["id"] == trade_id:
                    p["notes"] = notes
                    self._save_locked(force=True)
                    return True
            for t in self.closed_trades:
                if t["id"] == trade_id:
                    t["notes"] = notes
                    self._save_locked(force=True)
                    return True
            return False

    def get_trade_detail(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for p in self.open_positions:
                if p["id"] == trade_id:
                    d = dict(p)
                    d["status"] = "OPEN"
                    d["pnl_history"] = _normalize_history_points(p.get("pnl_history"))
                    return d
            for t in self.closed_trades:
                if t["id"] == trade_id:
                    d = dict(t)
                    d["status"] = "CLOSED"
                    d["pnl_history"] = _normalize_history_points(t.get("pnl_history"))
                    return d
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

                cur_d_bid = d_quote["bid"] if d_quote and d_quote["bid"] > 0 else safe_float(pos.get("current_delta_bid"), pos["entry_buy_usd"])
                cur_b_ask = b_quote["ask"] if b_quote and b_quote["ask"] > 0 else safe_float(pos.get("current_bybit_ask"), pos["entry_sell_usd"])
                cur_d_mark = d_quote["mark"] if d_quote and d_quote["mark"] > 0 else safe_float(pos.get("current_delta_mark"), cur_d_bid)
                cur_b_mark = b_quote["mark"] if b_quote and b_quote["mark"] > 0 else safe_float(pos.get("current_bybit_mark"), cur_b_ask)
                spot = (b_quote or d_quote or {}).get("spot") or safe_float(pos.get("current_spot"), pos.get("spot_entry", 0.0))

                pos["current_delta_bid"] = cur_d_bid
                pos["current_bybit_ask"] = cur_b_ask
                pos["current_delta_mark"] = cur_d_mark
                pos["current_bybit_mark"] = cur_b_mark
                pos["current_spot"] = spot

                if pos.get("hedge_strike"):
                    h_key = (pos["asset"], opt_code, pos["expiry"], float(pos["hedge_strike"]))
                    h_q = bybit_map.get(h_key)
                    if h_q:
                        h_px = safe_float(h_q.get("mark"), 0.0) or safe_float(h_q.get("bid"), 0.0)
                        if h_px > 0:
                            pos["current_hedge_px"] = h_px

                # 1:30 PM IST (08:00 UTC) expiry on Shark / CoinSwitch / Bybit -> close BOTH legs!
                expiry_dt = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                if now_utc >= expiry_dt:
                    intrinsic = 0.0
                    h_intrinsic = 0.0
                    if spot > 0:
                        if pos["type"] == "CALL":
                            intrinsic = max(0.0, spot - pos["strike"])
                            if pos.get("hedge_strike"):
                                h_intrinsic = max(0.0, spot - float(pos["hedge_strike"]))
                        else:
                            intrinsic = max(0.0, pos["strike"] - spot)
                            if pos.get("hedge_strike"):
                                h_intrinsic = max(0.0, float(pos["hedge_strike"]) - spot)
                    self._close_position_locked(
                        pos,
                        delta_exit_usd=cur_d_bid,
                        shark_exit_usd=intrinsic,
                        hedge_exit_usd=h_intrinsic,
                        reason="1:30PM_IST_EXPIRY (Both Legs Closed)",
                        is_expiry=True,
                    )
                else:
                    d_px, b_px = self._select_mtm_prices(pos)
                    u_inr, u_usd = self._compute_mtm(pos, d_px, b_px)
                    pos["unrealized_inr"] = u_inr
                    pos["unrealized_usd"] = u_usd
                    traded_inr = safe_float(pos.get("traded_amount_inr"), 0.0)
                    pos["roi_pct"] = round((u_inr / traded_inr) * 100.0, 2) if traded_inr > 0 else 0.0
                    pos["mfe_inr"] = round(max(safe_float(pos.get("mfe_inr"), u_inr), u_inr), 2)
                    pos["mae_inr"] = round(min(safe_float(pos.get("mae_inr"), u_inr), u_inr), 2)
                    pos["pnl_history"] = _append_history_point(
                        list(pos.get("pnl_history") or []),
                        {
                            "ts": now_ist,
                            "inr": u_inr,
                            "usd": u_usd,
                            "d_px": round(d_px, 2),
                            "b_px": round(b_px, 2),
                            "spot": round(spot, 2),
                        },
                    )
                    remaining.append(pos)
            self.open_positions = remaining

            if self.algo_enabled and len(self.open_positions) < int(self.config["max_open_trades"]):
                d_rate = safe_float(self.config["delta_rate"], 85.0)
                s_rate = safe_float(self.config["shark_rate"], 102.0)
                locked_inr = sum(p["buy_cost_inr"] + p["margin_locked_inr"] + safe_float(p.get("hedge_cost_inr"), 0.0) for p in self.open_positions)
                unrealized_inr = sum(p["unrealized_inr"] for p in self.open_positions)
                equity_inr = self.delta_cash_inr + self.shark_cash_inr + locked_inr + unrealized_inr
                max_trade_inr = equity_inr * (safe_float(self.config["max_alloc_pct"], 25.0) / 100.0)

                open_keys = {(p["asset"], p["type"], p["expiry"], float(p["strike"])) for p in self.open_positions}
                candidates = compute_arbitrage_rows(
                    delta_map=delta_map,
                    bybit_map=bybit_map,
                    asset_filter=str(self.config["assets"]),
                    min_return_pct=safe_float(self.config["min_return_pct"], 50.0),
                    option_type="ALL",
                    direction="SELL_COINSWITCH_BUY_DELTA",
                    roi_basis="VIDEO_STRATEGY",
                    only_liquid=True,
                    liquidity_usage_pct=safe_float(self.config["liquidity_usage_pct"], 50.0),
                    min_qty=safe_float(self.config["min_qty"], 0.01),
                    max_trade_inr=max_trade_inr,
                    delta_rate=d_rate,
                    shark_rate=s_rate,
                    delta_notional_pct=safe_float(self.config["delta_notional_pct"], 0.010),
                    delta_cap_pct=safe_float(self.config["delta_cap_pct"], 3.5),
                    shark_notional_pct=safe_float(self.config["shark_notional_pct"], 0.012),
                    shark_cap_pct=safe_float(self.config["shark_cap_pct"], 12.5),
                    gst_pct=safe_float(self.config["gst_pct"], 18.0),
                )

                for row in candidates:
                    if len(self.open_positions) >= int(self.config["max_open_trades"]):
                        break
                    row_exp_dt = datetime.strptime(row["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                    if now_utc >= row_exp_dt:
                        continue
                    r_key = (row["asset"], row["type"], row["expiry"], float(row["strike"]))
                    if r_key in open_keys:
                        continue
                    if row["suggested_qty"] >= safe_float(self.config["min_qty"], 0.01) and row["net_profit_unit_inr"] > 0:
                        opened = self._open_trade_locked(row, row["suggested_qty"], source_mode="AUTO", bybit_map=bybit_map)
                        if opened:
                            open_keys.add(r_key)

            self._save_locked(force=False)

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            d_rate = safe_float(self.config["delta_rate"], 85.0)
            s_rate = safe_float(self.config["shark_rate"], 102.0)
            locked_inr = sum(p["buy_cost_inr"] + p["margin_locked_inr"] + safe_float(p.get("hedge_cost_inr"), 0.0) for p in self.open_positions)
            unrealized_inr = sum(p["unrealized_inr"] for p in self.open_positions)
            unrealized_usd = sum(p["unrealized_usd"] for p in self.open_positions)
            realized_inr = sum(t["realized_inr"] for t in self.closed_trades)
            realized_usd = sum(t["realized_usd"] for t in self.closed_trades)
            equity_inr = self.delta_cash_inr + self.shark_cash_inr + locked_inr + unrealized_inr
            avg_rate = (d_rate + s_rate) / 2.0

            total_closed = len(self.closed_trades)
            wins = sum(1 for t in self.closed_trades if t["realized_inr"] > 0)
            win_rate = round((wins / total_closed) * 100.0, 1) if total_closed > 0 else 0.0
            avg_mfe = round(sum(safe_float(t.get("mfe_inr"), 0.0) for t in self.closed_trades) / total_closed, 2) if total_closed > 0 else 0.0
            avg_mae = round(sum(safe_float(t.get("mae_inr"), 0.0) for t in self.closed_trades) / total_closed, 2) if total_closed > 0 else 0.0

            # Trim pnl_history in list snapshot for fast UI polling; full history via /api/paper/trade/{id}
            open_slim = []
            for p in self.open_positions:
                pc = dict(p)
                pc["history_count"] = len(p.get("pnl_history") or [])
                pc.pop("pnl_history", None)
                open_slim.append(pc)

            closed_slim = []
            for t in self.closed_trades[:200]:
                tc = dict(t)
                tc["history_count"] = len(t.get("pnl_history") or [])
                tc.pop("pnl_history", None)
                closed_slim.append(tc)

            # Portfolio cumulative P&L curve (chronological)
            portfolio_curve = []
            cum_inr = 0.0
            peak_inr = 0.0
            for t in reversed(self.closed_trades[:2000]):
                cum_inr = round(cum_inr + safe_float(t.get("realized_inr"), 0.0), 2)
                peak_inr = max(peak_inr, cum_inr)
                dd_inr = round(cum_inr - peak_inr, 2)
                portfolio_curve.append({
                    "ts": t.get("closed_at", ""),
                    "label": f"{t.get('asset')} ${t.get('strike')} {t.get('type')}",
                    "trade_inr": t.get("realized_inr", 0.0),
                    "cum_inr": cum_inr,
                    "dd_inr": dd_inr,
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
                "total_closed": total_closed,
                "win_rate_pct": win_rate,
                "avg_mfe_inr": avg_mfe,
                "avg_mae_inr": avg_mae,
                "config": dict(self.config),
                "open_positions": open_slim,
                "closed_trades": closed_slim,
                "portfolio_curve": portfolio_curve,
            }


PAPER_ENGINE = PaperTradingEngine()


class LiveTradingEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.pin_hash: str = ""
        self.pin_salt: str = ""
        self.unlocked_key: Optional[bytes] = None
        self.encrypted_secrets: str = ""
        self.secrets_plain: Dict[str, Any] = {
            "delta_api_key": "",
            "delta_api_secret": "",
            "delta_base_url": "https://api.india.delta.exchange",
            "shark_api_key": "",
            "shark_api_secret": "",
            "shark_base_url": "https://api.sharkexchange.in",
            "coinswitch_api_key": "",
            "coinswitch_api_secret": "",
            "coinswitch_base_url": "https://coinswitch.co",
        }
        self.last_check: Dict[str, Any] = {}
        self.load_vault()

    def _derive_key(self, pin: str, salt_hex: str) -> bytes:
        return hashlib.pbkdf2_hmac("sha256", pin.encode("utf-8"), bytes.fromhex(salt_hex), 100000)

    def _xor_stream(self, data: bytes, key: bytes, nonce: bytes) -> bytes:
        out = bytearray()
        counter = 0
        while len(out) < len(data):
            block = hashlib.sha256(key + nonce + counter.to_bytes(4, "big")).digest()
            out.extend(block)
            counter += 1
        return bytes(a ^ b for a, b in zip(data, out[:len(data)]))

    def _encrypt_secrets(self, payload: Dict[str, Any]) -> str:
        if not self.unlocked_key:
            return ""
        raw = json.dumps(payload).encode("utf-8")
        nonce = secrets.token_bytes(16)
        ct = self._xor_stream(raw, self.unlocked_key, nonce)
        mac = hmac.new(self.unlocked_key, nonce + ct, hashlib.sha256).digest()
        return base64.b64encode(nonce + mac + ct).decode("ascii")

    def _decrypt_secrets(self, token: str, key: bytes) -> Dict[str, Any]:
        blob = base64.b64decode(token.encode("ascii"))
        nonce, mac, ct = blob[:16], blob[16:48], blob[48:]
        expected = hmac.new(key, nonce + ct, hashlib.sha256).digest()
        if not hmac.compare_digest(mac, expected):
            raise ValueError("Invalid PIN or corrupted vault")
        plain = self._xor_stream(ct, key, nonce)
        return json.loads(plain.decode("utf-8"))

    def load_vault(self) -> None:
        if not os.path.exists(VAULT_PATH):
            return
        try:
            with open(VAULT_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            with self.lock:
                self.pin_hash = data.get("pin_hash", "")
                self.pin_salt = data.get("pin_salt", "")
                self.encrypted_secrets = data.get("encrypted_secrets", "")
        except Exception:
            pass

    def _save_vault_locked(self) -> None:
        payload = {
            "pin_hash": self.pin_hash,
            "pin_salt": self.pin_salt,
            "encrypted_secrets": self._encrypt_secrets(self.secrets_plain) if self.unlocked_key else self.encrypted_secrets,
        }
        tmp = VAULT_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f)
        os.replace(tmp, VAULT_PATH)
        self.encrypted_secrets = payload["encrypted_secrets"]

    def status(self) -> Dict[str, Any]:
        with self.lock:
            has_pin = bool(self.pin_hash)
            unlocked = (not has_pin) or (self.unlocked_key is not None)
            masked = {}
            if unlocked:
                for k, v in self.secrets_plain.items():
                    if "secret" in k or "key" in k:
                        masked[k] = (v[:4] + "••••" + v[-4:]) if len(v) > 8 else ("••••" if v else "")
                    else:
                        masked[k] = v
            return {
                "has_pin": has_pin,
                "unlocked": unlocked,
                "masked": masked,
                "last_check": self.last_check,
            }

    def set_pin(self, pin: str) -> None:
        if not pin or len(pin.strip()) < 4:
            raise ValueError("PIN must be at least 4 characters.")
        with self.lock:
            self.pin_salt = secrets.token_hex(16)
            key = self._derive_key(pin.strip(), self.pin_salt)
            self.pin_hash = hashlib.sha256(key).hexdigest()
            self.unlocked_key = key
            self._save_vault_locked()

    def unlock(self, pin: str) -> bool:
        with self.lock:
            if not self.pin_hash:
                return True
            key = self._derive_key(pin.strip(), self.pin_salt)
            if hashlib.sha256(key).hexdigest() != self.pin_hash:
                return False
            if self.encrypted_secrets:
                self.secrets_plain = self._decrypt_secrets(self.encrypted_secrets, key)
            self.unlocked_key = key
            return True

    def lock_vault(self) -> None:
        with self.lock:
            if self.pin_hash:
                self.unlocked_key = None

    def save_keys(self, updates: Dict[str, Any]) -> None:
        with self.lock:
            if self.pin_hash and not self.unlocked_key:
                raise PermissionError("Vault is locked. Unlock with your PIN first.")
            for k in self.secrets_plain:
                if k in updates and updates[k] is not None:
                    val = str(updates[k]).strip()
                    if val and "••••" not in val:
                        self.secrets_plain[k] = val
                    elif k.endswith("_base_url") and val:
                        self.secrets_plain[k] = val
            self._save_vault_locked()

    def test_connections(self) -> Dict[str, Any]:
        with self.lock:
            if self.pin_hash and not self.unlocked_key:
                raise PermissionError("Vault is locked. Unlock with your PIN first.")
            sec = dict(self.secrets_plain)

        res: Dict[str, Any] = {}
        # 1. Delta India
        d_key = sec.get("delta_api_key", "")
        d_sec = sec.get("delta_api_secret", "")
        d_url = sec.get("delta_base_url", "https://api.india.delta.exchange").rstrip("/")
        if not d_key or not d_sec:
            res["delta"] = {"ok": False, "msg": "API Key/Secret not configured"}
        else:
            try:
                ts = str(int(time.time()))
                path = "/v2/wallet/balances"
                sig_data = "GET" + ts + path
                sig = hmac.new(d_sec.encode(), sig_data.encode(), hashlib.sha256).hexdigest()
                r = SESSION.get(
                    d_url + path,
                    headers={"api-key": d_key, "timestamp": ts, "signature": sig},
                    timeout=6.0,
                )
                if r.status_code == 200:
                    res["delta"] = {"ok": True, "msg": "Connected to Delta India"}
                else:
                    res["delta"] = {"ok": False, "msg": f"HTTP {r.status_code}: {r.text[:160]}"}
            except Exception as exc:
                res["delta"] = {"ok": False, "msg": str(exc)}

        # 2. Shark Exchange
        s_key = sec.get("shark_api_key", "")
        s_sec = sec.get("shark_api_secret", "")
        s_url = sec.get("shark_base_url", "https://api.sharkexchange.in").rstrip("/")
        if not s_key or not s_sec:
            res["shark"] = {"ok": False, "msg": "API Key/Secret not configured"}
        else:
            try:
                ts = str(int(time.time() * 1000))
                qs = f"timestamp={ts}"
                sig = hmac.new(s_sec.encode(), qs.encode(), hashlib.sha256).hexdigest()
                r = SESSION.get(
                    f"{s_url}/fapi/v1/balance?{qs}&signature={sig}",
                    headers={"X-MBX-APIKEY": s_key},
                    timeout=6.0,
                )
                if r.status_code in (200, 201):
                    res["shark"] = {"ok": True, "msg": "Connected to Shark Exchange"}
                else:
                    res["shark"] = {"ok": False, "msg": f"HTTP {r.status_code}: {r.text[:160]}"}
            except Exception as exc:
                res["shark"] = {"ok": False, "msg": str(exc)}

        # 3. CoinSwitch PRO
        c_key = sec.get("coinswitch_api_key", "")
        c_sec = sec.get("coinswitch_api_secret", "")
        if not c_key or not c_sec:
            res["coinswitch"] = {"ok": False, "msg": "API Key/Secret not configured (optional)"}
        else:
            res["coinswitch"] = {"ok": True, "msg": "Key stored (test via live order/balance endpoint)"}

        with self.lock:
            self.last_check = res
        return res


LIVE_ENGINE = LiveTradingEngine()

MARKET_CACHE: Dict[str, Any] = {
    "delta_map": {},
    "bybit_map": {},
    "errors": [],
    "last_fetch": 0.0,
}
MARKET_CACHE_LOCK = threading.Lock()
_BG_STARTED = False


def _refresh_market_cache(force: bool = False) -> Tuple[Dict[Any, Any], Dict[Any, Any], List[str]]:
    with MARKET_CACHE_LOCK:
        age = time.time() - MARKET_CACHE["last_fetch"]
        if not force and age < 2.0 and (MARKET_CACHE["delta_map"] or MARKET_CACHE["bybit_map"]):
            return MARKET_CACHE["delta_map"], MARKET_CACHE["bybit_map"], list(MARKET_CACHE["errors"])

    errors: List[str] = []
    delta_map: Dict[Any, Any] = {}
    bybit_map: Dict[Any, Any] = {}

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_delta = pool.submit(fetch_delta_options)
        f_bybit = pool.submit(fetch_bybit_options)
        try:
            delta_map = f_delta.result()
        except Exception as exc:
            errors.append(f"Delta error: {exc}")
        try:
            bybit_map, b_warns = f_bybit.result()
            errors.extend(b_warns)
        except Exception as exc:
            errors.append(f"Bybit error: {exc}")

    if delta_map or bybit_map:
        PAPER_ENGINE.process_tick(delta_map, bybit_map)

    with MARKET_CACHE_LOCK:
        if delta_map:
            MARKET_CACHE["delta_map"] = delta_map
        if bybit_map:
            MARKET_CACHE["bybit_map"] = bybit_map
        MARKET_CACHE["errors"] = errors
        MARKET_CACHE["last_fetch"] = time.time()
        return MARKET_CACHE["delta_map"], MARKET_CACHE["bybit_map"], errors


def _bg_worker() -> None:
    while True:
        try:
            _refresh_market_cache(force=True)
        except Exception:
            pass
        time.sleep(10.0)


@app.on_event("startup")
def _start_bg_loop() -> None:
    global _BG_STARTED
    if not _BG_STARTED:
        _BG_STARTED = True
        t = threading.Thread(target=_bg_worker, daemon=True)
        t.start()


def _run_market_fetch(
    asset_upper: str,
    min_return: float,
    option_type: str,
    direction: str,
    roi_basis: str,
    only_liquid: bool,
) -> Dict[str, Any]:
    started = time.time()
    delta_map, bybit_map, errors = _refresh_market_cache(force=False)
    snap = PAPER_ENGINE.snapshot()
    cfg = snap["config"]
    max_trade_inr = snap["equity_inr"] * (safe_float(cfg["max_alloc_pct"], 25.0) / 100.0)

    rows = compute_arbitrage_rows(
        delta_map=delta_map,
        bybit_map=bybit_map,
        asset_filter=asset_upper,
        min_return_pct=min_return,
        option_type=option_type.upper(),
        direction=direction,
        roi_basis=roi_basis.upper(),
        only_liquid=only_liquid,
        liquidity_usage_pct=safe_float(cfg["liquidity_usage_pct"], 50.0),
        min_qty=safe_float(cfg["min_qty"], 0.01),
        max_trade_inr=max_trade_inr,
        delta_rate=safe_float(cfg["delta_rate"], 85.0),
        shark_rate=safe_float(cfg["shark_rate"], 102.0),
        delta_notional_pct=safe_float(cfg["delta_notional_pct"], 0.010),
        delta_cap_pct=safe_float(cfg["delta_cap_pct"], 3.5),
        shark_notional_pct=safe_float(cfg["shark_notional_pct"], 0.012),
        shark_cap_pct=safe_float(cfg["shark_cap_pct"], 12.5),
        gst_pct=safe_float(cfg["gst_pct"], 18.0),
    )

    return {
        "timestamp_ist": now_ist_str(),
        "latency_ms": round((time.time() - started) * 1000),
        "delta_contracts": len(delta_map),
        "bybit_contracts": len(bybit_map),
        "matched_opportunities": len(rows),
        "errors": errors,
        "rows": rows,
        "paper": snap,
    }


@app.get("/api/scan")
def scan_market(
    asset: str = Query(default="ALL"),
    min_return: float = Query(default=50.0),
    option_type: str = Query(default="ALL"),
    direction: str = Query(default="SELL_COINSWITCH_BUY_DELTA"),
    roi_basis: str = Query(default="VIDEO_STRATEGY"),
    only_liquid: bool = Query(default=True),
) -> JSONResponse:
    return JSONResponse(_run_market_fetch(asset.upper(), min_return, option_type, direction, roi_basis, only_liquid))


@app.get("/api/paper/tick")
def paper_tick() -> JSONResponse:
    res = _run_market_fetch("ALL", 50.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", "VIDEO_STRATEGY", True)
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
def get_paper_trade_detail(trade_id: str) -> JSONResponse:
    detail = PAPER_ENGINE.get_trade_detail(trade_id)
    return JSONResponse({"ok": detail is not None, "trade": detail})


@app.post("/api/paper/trade/{trade_id}/notes")
def save_paper_trade_notes(trade_id: str, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    notes = str(payload.get("notes") or "")
    ok = PAPER_ENGINE.update_trade_notes(trade_id, notes)
    return JSONResponse({"ok": ok})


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
        "Strike", "Expiry", "Qty", "Traded Amount (INR)", "Traded Amount ($)",
        "Buy Cost (INR)", "Margin Locked (INR)", "Hedge Strike", "Hedge Cost (INR)",
        "Entry Buy ($)", "Entry Sell ($)", "Exit Delta ($)", "Exit Shark ($)",
        "Total Fees ($)", "MFE (INR)", "MAE (INR)", "Realized ($)", "Realized (INR)", "ROI (%)",
    ])
    for t in snap["closed_trades"]:
        writer.writerow([
            t["id"], t["opened_at"], t["closed_at"], t["reason"], t["mode"], t["asset"], t["type"],
            t["strike"], t["expiry"], t["qty"], t.get("traded_amount_inr", 0), t.get("traded_amount_usd", 0),
            t.get("buy_cost_inr", 0), t.get("margin_locked_inr", 0), t.get("hedge_strike") or "", t.get("hedge_cost_inr", 0),
            t["entry_buy_usd"], t["entry_sell_usd"], t["exit_delta_usd"], t["exit_shark_usd"],
            t.get("total_fees_usd", 0), t.get("mfe_inr", 0), t.get("mae_inr", 0),
            t["realized_usd"], t["realized_inr"], t.get("roi_pct", 0),
        ])
    return PlainTextResponse(output.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=paper_trades.csv"})


@app.get("/api/live/status")
def live_status() -> JSONResponse:
    return JSONResponse({"ok": True, **LIVE_ENGINE.status()})


@app.post("/api/live/pin/set")
def live_set_pin(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        LIVE_ENGINE.set_pin(str(payload.get("pin") or ""))
        return JSONResponse({"ok": True, **LIVE_ENGINE.status()})
    except Exception as exc:
        return JSONResponse({"ok": False, "message": str(exc)}, status_code=400)


@app.post("/api/live/pin/unlock")
def live_unlock_pin(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok = LIVE_ENGINE.unlock(str(payload.get("pin") or ""))
    return JSONResponse({"ok": ok, "message": "Unlocked" if ok else "Incorrect PIN", **LIVE_ENGINE.status()})


@app.post("/api/live/pin/lock")
def live_lock_pin() -> JSONResponse:
    LIVE_ENGINE.lock_vault()
    return JSONResponse({"ok": True, **LIVE_ENGINE.status()})


@app.post("/api/live/keys")
def live_save_keys(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        LIVE_ENGINE.save_keys(payload)
        return JSONResponse({"ok": True, **LIVE_ENGINE.status()})
    except Exception as exc:
        return JSONResponse({"ok": False, "message": str(exc)}, status_code=403)


@app.post("/api/live/test")
def live_test_connections() -> JSONResponse:
    try:
        res = LIVE_ENGINE.test_connections()
        return JSONResponse({"ok": True, "results": res, **LIVE_ENGINE.status()})
    except Exception as exc:
        return JSONResponse({"ok": False, "message": str(exc)}, status_code=403)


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
          <a href="/live">3. Live Algo & Vault</a>
        </div>
      </div>
      <div class="status">
        <span><span id="liveDot" class="dot"></span> <span id="statusText">Live (1s)</span></span>
        <span id="metaStats">Contracts: —</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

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
              <option value="VIDEO_STRATEGY">Video Strategy (Entry Spread %)</option>
              <option value="WORST_CASE_ROI">Worst-Case Early Exit ROI %</option>
            </select>
          </div>
          <div class="field"><label>Min Return / ROI (%)</label><input id="minReturn" type="number" value="50" step="10" style="width:90px;" /></div>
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
                <th>Buy ($)</th><th>Sell ($)</th><th>Spread</th>
                <th>Video Ret %</th><th>Worst ROI %</th><th>Liquidity (D / CS)</th><th>Qty</th><th>Paper</th>
              </tr>
            </thead>
            <tbody id="tableBody">
              <tr><td colspan="12" style="text-align:center; color: var(--muted);">Loading live market data...</td></tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <h3 style="margin-top:0; font-size:15px;">Step-by-Step Arbitrage Math (USD & INR)</h3>
        <div id="calcContract" style="font-size:12.5px; color:var(--gold); margin-bottom:10px;">Click any row on the left to load prices</div>
        <div class="controls" style="margin-bottom:8px;">
          <div class="field"><label>Qty (Units)</label><input id="calcQty" type="number" value="0.10" step="0.01" style="width:76px;" /></div>
          <div class="field"><label>Delta ₹/USD</label><input id="deltaRate" type="number" value="85" step="0.5" style="width:74px;" /></div>
          <div class="field"><label>Shark ₹/USDT</label><input id="sharkRate" type="number" value="102" step="0.5" style="width:74px;" /></div>
        </div>
        <div class="controls" style="margin-bottom:8px;">
          <div class="field"><label>Buy Price ($)</label><input id="calcBuy" type="number" value="10" step="0.5" style="width:88px;" /></div>
          <div class="field"><label>Sell Price ($)</label><input id="calcSell" type="number" value="25" step="0.5" style="width:88px;" /></div>
          <div class="field"><label>Spot ($)</label><input id="calcSpot" type="number" value="90000" step="100" style="width:94px;" /></div>
        </div>
        <div class="divider"></div>
        <table class="math-table">
          <thead><tr><th>Step (Real Exchange Fees + 18% GST)</th><th>USD ($)</th><th>INR (₹)</th></tr></thead>
          <tbody>
            <tr><td>1. Buy Leg <span class="formula-hint" id="hintBuy">—</span></td><td id="mBuyGrossUsd">$0.00</td><td id="mBuyGrossInr">₹0.00</td></tr>
            <tr><td>2. Delta Fee (0.01% / 3.5% cap + GST)</td><td id="mFeeDeltaUsd">$0.00</td><td id="mFeeDeltaInr">₹0.00</td></tr>
            <tr><td>3. Sell Leg <span class="formula-hint" id="hintSell">—</span></td><td id="mSellGrossUsd">$0.00</td><td id="mSellGrossInr">₹0.00</td></tr>
            <tr><td>4. Shark Fee (0.012% / 12.5% cap + GST)</td><td id="mFeeSharkUsd">$0.00</td><td id="mFeeSharkInr">₹0.00</td></tr>
            <tr><td><strong>5. Net Profit (Expiry OTM)</strong></td><td id="mNetUsd"><strong>$0.00</strong></td><td id="mNetInr"><strong>₹0.00</strong></td></tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>

  <script>
    let latestRows = [];
    let autoRefresh = true;
    let timer = null;
    let selectedAsset = "BTC";

    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function tierClass(t) {{ return t === "GOOD" ? "tier-good" : (t === "MODERATE" ? "tier-mod" : "tier-thin"); }}

    function calcFee(px, spot, qty, notPct, capPct, gstPct) {{
      if (px <= 0 || qty <= 0) return 0;
      const notFee = (notPct / 100) * Math.max(0, spot);
      const capFee = (capPct / 100) * px;
      const base = notFee > 0 ? Math.min(notFee, capFee) : capFee;
      return base * qty * (1 + gstPct / 100);
    }}

    function updateCalc() {{
      const qty = parseFloat(document.getElementById("calcQty").value) || 0;
      const dRate = parseFloat(document.getElementById("deltaRate").value) || 85;
      const sRate = parseFloat(document.getElementById("sharkRate").value) || 102;
      const buyPx = parseFloat(document.getElementById("calcBuy").value) || 0;
      const sellPx = parseFloat(document.getElementById("calcSell").value) || 0;
      const spot = parseFloat(document.getElementById("calcSpot").value) || 90000;

      const feeD = calcFee(buyPx, spot, qty, 0.010, 3.5, 18.0);
      const feeS = calcFee(sellPx, spot, qty, 0.012, 12.5, 18.0);

      const buyUsd = buyPx * qty;
      const sellUsd = sellPx * qty;
      const netUsd = (sellUsd - buyUsd) - (feeD + feeS);

      const buyInr = buyUsd * dRate;
      const sellInr = sellUsd * sRate;
      const feeDInr = feeD * dRate;
      const feeSInr = feeS * sRate;
      const netInr = (sellInr - feeSInr) - (buyInr + feeDInr);

      document.getElementById("hintBuy").textContent = `${{qty}} ${'{'}selectedAsset{'}'} @ $${{buyPx.toFixed(2)}} × ₹${{dRate}}`;
      document.getElementById("hintSell").textContent = `${{qty}} ${'{'}selectedAsset{'}'} @ $${{sellPx.toFixed(2)}} × ₹${{sRate}}`;
      document.getElementById("mBuyGrossUsd").textContent = `$${{buyUsd.toFixed(2)}}`;
      document.getElementById("mBuyGrossInr").textContent = `₹${{buyInr.toFixed(2)}}`;
      document.getElementById("mFeeDeltaUsd").textContent = `$${{feeD.toFixed(4)}}`;
      document.getElementById("mFeeDeltaInr").textContent = `₹${{feeDInr.toFixed(2)}}`;
      document.getElementById("mSellGrossUsd").textContent = `$${{sellUsd.toFixed(2)}}`;
      document.getElementById("mSellGrossInr").textContent = `₹${{sellInr.toFixed(2)}}`;
      document.getElementById("mFeeSharkUsd").textContent = `$${{feeS.toFixed(4)}}`;
      document.getElementById("mFeeSharkInr").textContent = `₹${{feeSInr.toFixed(2)}}`;
      document.getElementById("mNetUsd").innerHTML = `<strong style="color:${{netUsd >= 0 ? 'var(--green)' : 'var(--red)'}}">$${{netUsd.toFixed(2)}}</strong>`;
      document.getElementById("mNetInr").innerHTML = `<strong style="color:${{netInr >= 0 ? 'var(--green)' : 'var(--red)'}}">₹${{netInr.toFixed(2)}}</strong>`;
    }}

    async function fetchScan() {{
      const asset = document.getElementById("assetFilter").value;
      const minReturn = document.getElementById("minReturn").value || 0;
      const optionType = document.getElementById("optionType").value;
      const direction = document.getElementById("direction").value;
      const roiBasis = document.getElementById("roiBasis").value;
      const onlyLiquid = document.getElementById("onlyLiquid").value;

      try {{
        const url = `/api/scan?asset=${{asset}}&min_return=${{minReturn}}&option_type=${{optionType}}&direction=${{direction}}&roi_basis=${{roiBasis}}&only_liquid=${{onlyLiquid}}`;
        const res = await fetch(url);
        const data = await res.json();
        const err = document.getElementById("errorBanner");
        if (data.errors && data.errors.length > 0) {{
          err.style.display = "block";
          err.textContent = data.errors.join(" | ");
        }} else {{
          err.style.display = "none";
        }}

        document.getElementById("metaStats").textContent =
          `Delta: ${{data.delta_contracts}} | Bybit: ${{data.bybit_contracts}} | Matches: ${{data.matched_opportunities}} (${{data.latency_ms}}ms)`;
        document.getElementById("lastUpdate").textContent = data.timestamp_ist;

        latestRows = data.rows || [];
        const tbody = document.getElementById("tableBody");
        if (latestRows.length === 0) {{
          tbody.innerHTML = `<tr><td colspan="12" style="text-align:center; color: var(--muted);">No opportunities matching Min Return ≥ ${{minReturn}}% (${{roiBasis === 'WORST_CASE_ROI' ? 'Worst-Case ROI' : 'Video Strategy'}}).</td></tr>`;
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
    ["calcQty", "deltaRate", "sharkRate", "calcBuy", "calcSell", "calcSpot"].forEach(id => {{
      document.getElementById(id).addEventListener("input", updateCalc);
    }});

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
  <title>Gold Detector v6 — 24/7 Paper Trading & Graphs</title>
  <style>{SHARED_CSS}
    .kpi-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 10px; margin-bottom: 14px; }}
    .kpi {{ background: #0e1420; border: 1px solid var(--border); border-radius: 8px; padding: 10px 12px; }}
    .kpi .lbl {{ font-size: 11px; color: var(--muted); text-transform: uppercase; }}
    .kpi .val {{ font-size: 17px; font-weight: 700; margin-top: 3px; }}
    .kpi .sub {{ font-size: 11.5px; color: var(--muted); margin-top: 2px; }}
    .modal-backdrop {{ position: fixed; inset: 0; background: rgba(0,0,0,0.72); display: none; align-items: center; justify-content: center; z-index: 999; padding: 16px; }}
    .modal {{ background: var(--card); border: 1px solid var(--border); border-radius: 12px; max-width: 960px; width: 100%; max-height: 92vh; overflow-y: auto; padding: 18px; }}
    .chart-box {{ position: relative; background: #0b0f17; border: 1px solid var(--border); border-radius: 8px; padding: 10px; margin: 10px 0; }}
    .tooltip-box {{ position: absolute; pointer-events: none; background: rgba(19,26,38,0.96); border: 1px solid var(--gold); border-radius: 6px; padding: 7px 10px; font-size: 11.5px; display: none; z-index: 10; white-space: nowrap; }}
    .badge {{ display: inline-block; padding: 2px 6px; border-radius: 4px; font-size: 10.5px; font-weight: 700; background: rgba(59,130,246,0.18); color: #93c5fd; }}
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
          <a href="/live">3. Live Algo & Vault</a>
        </div>
      </div>
      <div class="status">
        <span><span id="liveDot" class="dot"></span> <span id="statusText">24/7 Server Active</span></span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div class="kpi-grid">
      <div class="kpi"><div class="lbl">Total Equity</div><div class="val" id="kEquity">₹100,000</div><div class="sub" id="kEquityUsd">$1,069</div></div>
      <div class="kpi"><div class="lbl">Delta Cash (₹85/$)</div><div class="val" id="kDeltaCash">₹50,000</div><div class="sub" id="kDeltaCashUsd">$588</div></div>
      <div class="kpi"><div class="lbl">Shark/CS Cash (₹102/$)</div><div class="val" id="kSharkCash">₹50,000</div><div class="sub" id="kSharkCashUsd">$490</div></div>
      <div class="kpi"><div class="lbl">Realized P&L</div><div class="val" id="kRealized">₹0.00</div><div class="sub" id="kRealizedUsd">$0.00</div></div>
      <div class="kpi"><div class="lbl">Unrealized P&L</div><div class="val" id="kUnrealized">₹0.00</div><div class="sub" id="kUnrealizedUsd">$0.00</div></div>
      <div class="kpi"><div class="lbl">Win Rate / Closed</div><div class="val" id="kWinRate">0%</div><div class="sub" id="kClosedCount">0 trades</div></div>
      <div class="kpi"><div class="lbl">Avg Max Profit (MFE)</div><div class="val" id="kMfe">₹0.00</div><div class="sub" id="kMae">Avg Max DD (MAE): ₹0.00</div></div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Algo Rules, MTM Mode, Real Exchange Fees & Optional Hedge</h3>
      <div class="controls">
        <button id="toggleAlgo" class="toggle-on">Auto-Algo: ON (Video Strategy)</button>
        <div class="field"><label>Live Unrealized P&L (MTM Mode)</label>
          <select id="mtmMode">
            <option value="MARK_PRICE">Exchange Mark Price (No Fake Spread Loss)</option>
            <option value="WORST_CASE">Worst-Case Liquidation (Bid / Ask)</option>
          </select>
        </div>
        <div class="field"><label>Assets</label>
          <select id="algoAssets">
            <option value="ALL">All (BTC + ETH + Gold)</option>
            <option value="BTC">BTC</option>
            <option value="ETH">ETH</option>
            <option value="XAUT">Gold (XAUT)</option>
          </select>
        </div>
        <div class="field"><label>Min Return (%)</label><input id="algoMinRet" type="number" value="50" style="width:74px;" /></div>
        <div class="field"><label>Max Open</label><input id="algoMaxOpen" type="number" value="5" style="width:66px;" /></div>
        <div class="field"><label>Liq Usage (%)</label><input id="algoLiqPct" type="number" value="50" style="width:74px;" /></div>
        <div class="field"><label>Max Cap (%)</label><input id="algoMaxAlloc" type="number" value="25" style="width:74px;" /></div>
        <div class="field"><label>Min Qty</label><input id="algoMinQty" type="number" value="0.01" step="0.01" style="width:70px;" /></div>
      </div>

      <div class="controls">
        <div class="field"><label>Delta ₹/$</label><input id="algoDeltaRate" type="number" value="85" step="0.5" style="width:68px;" /></div>
        <div class="field"><label>Shark ₹/$</label><input id="algoSharkRate" type="number" value="102" step="0.5" style="width:68px;" /></div>
        <div class="field"><label>Delta Fee %</label><input id="algoDNot" type="number" value="0.010" step="0.001" style="width:72px;" /></div>
        <div class="field"><label>Delta Cap %</label><input id="algoDCap" type="number" value="3.5" step="0.5" style="width:68px;" /></div>
        <div class="field"><label>Shark Fee %</label><input id="algoSNot" type="number" value="0.012" step="0.001" style="width:72px;" /></div>
        <div class="field"><label>Shark Cap %</label><input id="algoSCap" type="number" value="12.5" step="0.5" style="width:68px;" /></div>
        <div class="field"><label>GST %</label><input id="algoGst" type="number" value="18" step="1" style="width:60px;" /></div>
      </div>

      <div class="controls" style="margin-bottom:0;">
        <div class="field"><label>Disaster Hedge (Buy Far-OTM Wing on Sell Exchange)</label>
          <select id="hedgeEnabled">
            <option value="false">OFF (Standard Video Strategy)</option>
            <option value="true">ON (Buy Protective Far-OTM Wing)</option>
          </select>
        </div>
        <div class="field"><label>Target OTM Dist (%)</label><input id="hedgeOtmPct" type="number" value="10" step="1" style="width:82px;" /></div>
        <div class="field"><label>Max Hedge Cost (% Spread)</label><input id="hedgeMaxCostPct" type="number" value="20" step="1" style="width:94px;" /></div>
        <button id="saveCfg" class="primary">Apply Settings</button>
        <div class="field"><label>Reset Capital (₹)</label><input id="resetCap" type="number" value="100000" step="10000" style="width:95px;" /></div>
        <button id="resetBtn" class="danger">Reset Account</button>
        <a href="/api/paper/export"><button type="button">Export CSV</button></a>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Portfolio Cumulative P&L & Drawdown (Ended Trades)</h3>
      <div class="chart-box" id="portfolioChartWrap">
        <svg id="portfolioSvg" width="100%" height="190" viewBox="0 0 1000 190" preserveAspectRatio="none"></svg>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Open Paper Positions (1:30 PM IST Closes Both Legs)</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Opened At (IST)</th><th>Contract</th><th>Qty</th><th>Traded Amt (₹ / $)</th>
              <th>Entry (B / S)</th><th>Live (D / CS)</th><th>Fees ($)</th>
              <th>MFE / MAE (₹)</th><th>Unrealized P&L</th><th>ROI %</th><th>Action</th>
            </tr>
          </thead>
          <tbody id="openBody"><tr><td colspan="11" style="text-align:center; color:var(--muted);">No open paper positions.</td></tr></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Ended Paper Trades History</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Opened At (IST)</th><th>Closed At (IST)</th><th>Reason</th><th>Contract</th><th>Qty</th>
              <th>Traded Amt (₹ / $)</th><th>Entry → Exit</th><th>Fees ($)</th>
              <th>MFE / MAE (₹)</th><th>Realized P&L</th><th>ROI %</th><th>Graph</th>
            </tr>
          </thead>
          <tbody id="closedBody"><tr><td colspan="12" style="text-align:center; color:var(--muted);">No ended trades yet.</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <div id="graphModal" class="modal-backdrop">
    <div class="modal">
      <div style="display:flex; justify-content:space-between; align-items:center; gap:10px; flex-wrap:wrap;">
        <h3 id="modalTitle" style="margin:0; font-size:16px;">Trade Graph & Notes</h3>
        <div style="display:flex; gap:8px; align-items:center;">
          <select id="modalViewMode">
            <option value="PNL">P&L Curve (₹ & $)</option>
            <option value="PRICES">Option Prices (Delta vs Bybit/Shark $)</option>
          </select>
          <button onclick="closeGraphModal()">Close ✕</button>
        </div>
      </div>
      <div id="modalMeta" style="font-size:12px; color:var(--muted); margin-top:6px;"></div>
      <div class="chart-box" id="tradeChartBox">
        <div id="tradeTooltip" class="tooltip-box"></div>
        <svg id="tradeSvg" width="100%" height="270" viewBox="0 0 900 270"></svg>
      </div>
      <div class="field" style="margin-top:8px;">
        <label>Trade Strategy Notes (Saved to Server)</label>
        <textarea id="tradeNotes" rows="3" placeholder="Record why you took this trade, spread behavior, or lessons..."></textarea>
      </div>
      <div style="margin-top:8px; display:flex; justify-content:flex-end; gap:8px;">
        <button id="saveNotesBtn" class="primary">Save Notes</button>
      </div>
    </div>
  </div>

  <script>
    let paperState = null;
    let currentTradeDetail = null;
    let cfgLoaded = false;

    function fmtInr(v) {{
      const n = Number(v) || 0;
      return (n < 0 ? "-₹" : "₹") + Math.abs(n).toLocaleString("en-IN", {{minimumFractionDigits: 2, maximumFractionDigits: 2}});
    }}
    function fmtUsd(v) {{
      const n = Number(v) || 0;
      return (n < 0 ? "-$" : "$") + Math.abs(n).toFixed(2);
    }}
    function clr(v) {{ return (Number(v) || 0) >= 0 ? "var(--green)" : "var(--red)"; }}

    function applyConfigToInputs(cfg) {{
      if (!cfg) return;
      document.getElementById("mtmMode").value = cfg.mtm_mode || "MARK_PRICE";
      document.getElementById("algoAssets").value = cfg.assets || "ALL";
      document.getElementById("algoMinRet").value = cfg.min_return_pct ?? 50;
      document.getElementById("algoMaxOpen").value = cfg.max_open_trades ?? 5;
      document.getElementById("algoLiqPct").value = cfg.liquidity_usage_pct ?? 50;
      document.getElementById("algoMaxAlloc").value = cfg.max_alloc_pct ?? 25;
      document.getElementById("algoMinQty").value = cfg.min_qty ?? 0.01;
      document.getElementById("algoDeltaRate").value = cfg.delta_rate ?? 85;
      document.getElementById("algoSharkRate").value = cfg.shark_rate ?? 102;
      document.getElementById("algoDNot").value = cfg.delta_notional_pct ?? 0.010;
      document.getElementById("algoDCap").value = cfg.delta_cap_pct ?? 3.5;
      document.getElementById("algoSNot").value = cfg.shark_notional_pct ?? 0.012;
      document.getElementById("algoSCap").value = cfg.shark_cap_pct ?? 12.5;
      document.getElementById("algoGst").value = cfg.gst_pct ?? 18;
      document.getElementById("hedgeEnabled").value = cfg.hedge_enabled ? "true" : "false";
      document.getElementById("hedgeOtmPct").value = cfg.hedge_target_otm_pct ?? 10;
      document.getElementById("hedgeMaxCostPct").value = cfg.hedge_max_cost_pct ?? 20;

      const btn = document.getElementById("toggleAlgo");
      if (cfg.algo_enabled) {{
        btn.textContent = "Auto-Algo: ON (Video Strategy)";
        btn.className = "toggle-on";
      }} else {{
        btn.textContent = "Auto-Algo: OFF";
        btn.className = "";
      }}
    }}

    function drawPortfolioChart(curve) {{
      const svg = document.getElementById("portfolioSvg");
      if (!curve || curve.length === 0) {{
        svg.innerHTML = `<text x="500" y="95" text-anchor="middle" fill="#8b9bb4" font-size="13">No ended trades yet to plot portfolio curve.</text>`;
        return;
      }}
      const vals = curve.map(c => Number(c.cum_inr) || 0);
      const dds = curve.map(c => Number(c.dd_inr) || 0);
      const allV = vals.concat(dds).concat([0]);
      let minV = Math.min(...allV), maxV = Math.max(...allV);
      if (minV === maxV) {{ minV -= 100; maxV += 100; }}
      const pad = (maxV - minV) * 0.1;
      minV -= pad; maxV += pad;
      const W = 1000, H = 190, L = 70, R = 20, T = 16, B = 24;
      const xOf = i => L + (curve.length === 1 ? (W - L - R) / 2 : (i / (curve.length - 1)) * (W - L - R));
      const yOf = v => T + ((maxV - v) / (maxV - minV)) * (H - T - B);
      const y0 = yOf(0);
      const ptsCum = curve.map((c, i) => `${{xOf(i).toFixed(1)}},${{yOf(Number(c.cum_inr) || 0).toFixed(1)}}`).join(" ");
      const ptsDd = curve.map((c, i) => `${{xOf(i).toFixed(1)}},${{yOf(Number(c.dd_inr) || 0).toFixed(1)}}`).join(" ");
      svg.innerHTML = `
        <line x1="${{L}}" y1="${{y0}}" x2="${{W-R}}" y2="${{y0}}" stroke="#334155" stroke-dasharray="4 4"/>
        <text x="${{L-6}}" y="${{T+8}}" text-anchor="end" fill="#8b9bb4" font-size="11">${{fmtInr(maxV)}}</text>
        <text x="${{L-6}}" y="${{H-B}}" text-anchor="end" fill="#8b9bb4" font-size="11">${{fmtInr(minV)}}</text>
        <polyline fill="none" stroke="#ef4444" stroke-width="1.5" opacity="0.65" points="${{ptsDd}}"/>
        <polyline fill="none" stroke="#22c55e" stroke-width="2.5" points="${{ptsCum}}"/>
      `;
    }}

    function renderPaper(p) {{
      if (!p) return;
      paperState = p;
      if (!cfgLoaded) {{
        applyConfigToInputs(p.config);
        cfgLoaded = true;
      }}
      document.getElementById("kEquity").textContent = fmtInr(p.equity_inr);
      document.getElementById("kEquityUsd").textContent = fmtUsd(p.equity_usd);
      document.getElementById("kDeltaCash").textContent = fmtInr(p.delta_cash_inr);
      document.getElementById("kDeltaCashUsd").textContent = fmtUsd(p.delta_cash_usd);
      document.getElementById("kSharkCash").textContent = fmtInr(p.shark_cash_inr);
      document.getElementById("kSharkCashUsd").textContent = fmtUsd(p.shark_cash_usd);

      const rEl = document.getElementById("kRealized");
      rEl.textContent = fmtInr(p.realized_pnl_inr); rEl.style.color = clr(p.realized_pnl_inr);
      document.getElementById("kRealizedUsd").textContent = fmtUsd(p.realized_pnl_usd);

      const uEl = document.getElementById("kUnrealized");
      uEl.textContent = fmtInr(p.unrealized_pnl_inr); uEl.style.color = clr(p.unrealized_pnl_inr);
      document.getElementById("kUnrealizedUsd").textContent = fmtUsd(p.unrealized_pnl_usd);

      document.getElementById("kWinRate").textContent = `${{p.win_rate_pct}}%`;
      document.getElementById("kClosedCount").textContent = `${{p.total_closed}} ended trades`;
      document.getElementById("kMfe").textContent = fmtInr(p.avg_mfe_inr);
      document.getElementById("kMae").textContent = `Avg Max DD (MAE): ${{fmtInr(p.avg_mae_inr)}}`;

      drawPortfolioChart(p.portfolio_curve || []);

      const isWc = (p.config && p.config.mtm_mode === "WORST_CASE");
      const openBody = document.getElementById("openBody");
      const opens = p.open_positions || [];
      if (opens.length === 0) {{
        openBody.innerHTML = `<tr><td colspan="11" style="text-align:center; color:var(--muted);">No open paper positions.</td></tr>`;
      }} else {{
        openBody.innerHTML = opens.map(pos => {{
          const dLive = isWc ? pos.current_delta_bid : (pos.current_delta_mark || pos.current_delta_bid);
          const bLive = isWc ? pos.current_bybit_ask : (pos.current_bybit_mark || pos.current_bybit_ask);
          const hedgeTag = pos.hedge_strike ? `<br><span class="badge">Hedge $${{pos.hedge_strike}}</span>` : "";
          return `
            <tr>
              <td style="font-size:11.5px;">${{pos.opened_at}}</td>
              <td><strong>${{pos.asset}} $${{Number(pos.strike).toLocaleString()}} ${{pos.type}}</strong><br><span style="font-size:11px; color:var(--muted);">Exp: ${{pos.expiry}} (${{pos.mode}})</span>${{hedgeTag}}</td>
              <td>${{pos.qty}}</td>
              <td><strong>${{fmtInr(pos.traded_amount_inr)}}</strong><br><span style="font-size:11px; color:var(--muted);">${{fmtUsd(pos.traded_amount_usd)}}</span></td>
              <td>$${{pos.entry_buy_usd.toFixed(2)}} / $${{pos.entry_sell_usd.toFixed(2)}}</td>
              <td>$${{Number(dLive).toFixed(2)}} / $${{Number(bLive).toFixed(2)}}</td>
              <td>$${{Number(pos.entry_fees_usd || 0).toFixed(3)}}</td>
              <td style="font-size:11.5px;"><span style="color:var(--green)">${{fmtInr(pos.mfe_inr)}}</span><br><span style="color:var(--red)">${{fmtInr(pos.mae_inr)}}</span></td>
              <td style="color:${{clr(pos.unrealized_inr)}}"><strong>${{fmtInr(pos.unrealized_inr)}}</strong><br><span style="font-size:11px;">${{fmtUsd(pos.unrealized_usd)}}</span></td>
              <td style="color:${{clr(pos.roi_pct)}}"><strong>${{Number(pos.roi_pct || 0).toFixed(2)}}%</strong></td>
              <td style="display:flex; gap:5px; flex-wrap:wrap;">
                <button class="mini primary" onclick="openGraph('${{pos.id}}')">📈 Graph (${{pos.history_count || 1}})</button>
                <button class="mini danger" onclick="closeTrade('${{pos.id}}')">Close</button>
              </td>
            </tr>
          `;
        }}).join("");
      }}

      const closedBody = document.getElementById("closedBody");
      const closeds = p.closed_trades || [];
      if (closeds.length === 0) {{
        closedBody.innerHTML = `<tr><td colspan="12" style="text-align:center; color:var(--muted);">No ended trades yet.</td></tr>`;
      }} else {{
        closedBody.innerHTML = closeds.map(t => `
          <tr>
            <td style="font-size:11.5px;">${{t.opened_at}}</td>
            <td style="font-size:11.5px;">${{t.closed_at}}</td>
            <td style="font-size:11px;">${{t.reason}}</td>
            <td><strong>${{t.asset}} $${{Number(t.strike).toLocaleString()}} ${{t.type}}</strong><br><span style="font-size:11px; color:var(--muted);">Exp: ${{t.expiry}}</span></td>
            <td>${{t.qty}}</td>
            <td><strong>${{fmtInr(t.traded_amount_inr)}}</strong><br><span style="font-size:11px; color:var(--muted);">${{fmtUsd(t.traded_amount_usd)}}</span></td>
            <td style="font-size:11.5px;">$${{t.entry_buy_usd}}/$${{t.entry_sell_usd}} → $${{t.exit_delta_usd}}/$${{t.exit_shark_usd}}</td>
            <td>$${{Number(t.total_fees_usd || 0).toFixed(3)}}</td>
            <td style="font-size:11.5px;"><span style="color:var(--green)">${{fmtInr(t.mfe_inr)}}</span><br><span style="color:var(--red)">${{fmtInr(t.mae_inr)}}</span></td>
            <td style="color:${{clr(t.realized_inr)}}"><strong>${{fmtInr(t.realized_inr)}}</strong><br><span style="font-size:11px;">${{fmtUsd(t.realized_usd)}}</span></td>
            <td style="color:${{clr(t.roi_pct)}}"><strong>${{Number(t.roi_pct || 0).toFixed(2)}}%</strong></td>
            <td><button class="mini primary" onclick="openGraph('${{t.id}}')">📈 Graph (${{t.history_count || 1}})</button></td>
          </tr>
        `).join("");
      }}
    }}

    async function tickPaper() {{
      try {{
        const res = await fetch("/api/paper/tick");
        const data = await res.json();
        document.getElementById("lastUpdate").textContent = data.timestamp_ist || "—";
        renderPaper(data.paper);
      }} catch (e) {{}}
    }}

    async function saveConfig(extra = {{}}) {{
      const payload = Object.assign({{
        mtm_mode: document.getElementById("mtmMode").value,
        assets: document.getElementById("algoAssets").value,
        min_return_pct: parseFloat(document.getElementById("algoMinRet").value) || 50,
        max_open_trades: parseInt(document.getElementById("algoMaxOpen").value) || 5,
        liquidity_usage_pct: parseFloat(document.getElementById("algoLiqPct").value) || 50,
        max_alloc_pct: parseFloat(document.getElementById("algoMaxAlloc").value) || 25,
        min_qty: parseFloat(document.getElementById("algoMinQty").value) || 0.01,
        delta_rate: parseFloat(document.getElementById("algoDeltaRate").value) || 85,
        shark_rate: parseFloat(document.getElementById("algoSharkRate").value) || 102,
        delta_notional_pct: parseFloat(document.getElementById("algoDNot").value) || 0.010,
        delta_cap_pct: parseFloat(document.getElementById("algoDCap").value) || 3.5,
        shark_notional_pct: parseFloat(document.getElementById("algoSNot").value) || 0.012,
        shark_cap_pct: parseFloat(document.getElementById("algoSCap").value) || 12.5,
        gst_pct: parseFloat(document.getElementById("algoGst").value) || 18,
        hedge_enabled: document.getElementById("hedgeEnabled").value === "true",
        hedge_target_otm_pct: parseFloat(document.getElementById("hedgeOtmPct").value) || 10,
        hedge_max_cost_pct: parseFloat(document.getElementById("hedgeMaxCostPct").value) || 20,
      }}, extra);
      const res = await fetch("/api/paper/config", {{
        method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify(payload)
      }});
      const data = await res.json();
      applyConfigToInputs(data.config);
      renderPaper(data.paper);
    }}

    document.getElementById("toggleAlgo").addEventListener("click", () => {{
      const next = !(paperState && paperState.algo_enabled);
      saveConfig({{algo_enabled: next}});
    }});
    document.getElementById("saveCfg").addEventListener("click", () => saveConfig());
    document.getElementById("resetBtn").addEventListener("click", async () => {{
      const cap = parseFloat(document.getElementById("resetCap").value) || 100000;
      const res = await fetch("/api/paper/reset", {{
        method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{starting_capital_inr: cap}})
      }});
      const data = await res.json();
      renderPaper(data.paper);
    }});

    async function closeTrade(id) {{
      const res = await fetch(`/api/paper/close/${{id}}`, {{method: "POST"}});
      const data = await res.json();
      renderPaper(data.paper);
    }}

    function drawTradeChart() {{
      const t = currentTradeDetail;
      const svg = document.getElementById("tradeSvg");
      if (!t || !t.pnl_history || t.pnl_history.length === 0) {{
        svg.innerHTML = `<text x="450" y="135" text-anchor="middle" fill="#8b9bb4" font-size="13">No timeline points recorded yet.</text>`;
        return;
      }}
      const hist = t.pnl_history.filter(pt => pt && Number.isFinite(Number(pt.inr)));
      if (hist.length === 0) {{
        svg.innerHTML = `<text x="450" y="135" text-anchor="middle" fill="#8b9bb4" font-size="13">No valid points yet.</text>`;
        return;
      }}
      const mode = document.getElementById("modalViewMode").value;
      const W = 900, H = 270, L = 74, R = 24, T = 24, B = 32;
      const xOf = i => L + (hist.length === 1 ? (W - L - R) / 2 : (i / (hist.length - 1)) * (W - L - R));

      let html = "";
      if (mode === "PNL") {{
        const vals = hist.map(p => Number(p.inr) || 0);
        let minV = Math.min(...vals, 0), maxV = Math.max(...vals, 0);
        if (minV === maxV) {{ minV -= 50; maxV += 50; }}
        const pad = (maxV - minV) * 0.12;
        minV -= pad; maxV += pad;
        const yOf = v => T + ((maxV - v) / (maxV - minV)) * (H - T - B);
        const y0 = yOf(0);
        const pts = hist.map((p, i) => `${{xOf(i).toFixed(1)}},${{yOf(Number(p.inr) || 0).toFixed(1)}}`).join(" ");
        const lastVal = vals[vals.length - 1];
        const stroke = lastVal >= 0 ? "#22c55e" : "#ef4444";
        html += `<line x1="${{L}}" y1="${{y0}}" x2="${{W-R}}" y2="${{y0}}" stroke="#334155" stroke-dasharray="4 4"/>`;
        html += `<text x="${{L-6}}" y="${{T+8}}" text-anchor="end" fill="#8b9bb4" font-size="11">${{fmtInr(maxV)}}</text>`;
        html += `<text x="${{L-6}}" y="${{H-B}}" text-anchor="end" fill="#8b9bb4" font-size="11">${{fmtInr(minV)}}</text>`;
        if (hist.length === 1) {{
          html += `<circle cx="${{xOf(0)}}" cy="${{yOf(vals[0])}}" r="5" fill="${{stroke}}"/>`;
        }} else {{
          html += `<polyline fill="none" stroke="${{stroke}}" stroke-width="2.5" points="${{pts}}"/>`;
        }}
      }} else {{
        const dVals = hist.map(p => Number(p.d_px) || 0);
        const bVals = hist.map(p => Number(p.b_px) || 0);
        const all = dVals.concat(bVals);
        let minV = Math.min(...all), maxV = Math.max(...all);
        if (minV === maxV) {{ minV = Math.max(0, minV - 5); maxV += 5; }}
        const pad = (maxV - minV) * 0.12;
        minV = Math.max(0, minV - pad); maxV += pad;
        const yOf = v => T + ((maxV - v) / (maxV - minV)) * (H - T - B);
        const ptsD = hist.map((p, i) => `${{xOf(i).toFixed(1)}},${{yOf(Number(p.d_px) || 0).toFixed(1)}}`).join(" ");
        const ptsB = hist.map((p, i) => `${{xOf(i).toFixed(1)}},${{yOf(Number(p.b_px) || 0).toFixed(1)}}`).join(" ");
        html += `<text x="${{L-6}}" y="${{T+8}}" text-anchor="end" fill="#8b9bb4" font-size="11">$${{maxV.toFixed(2)}}</text>`;
        html += `<text x="${{L-6}}" y="${{H-B}}" text-anchor="end" fill="#8b9bb4" font-size="11">$${{minV.toFixed(2)}}</text>`;
        html += `<polyline fill="none" stroke="#38bdf8" stroke-width="2.3" points="${{ptsD}}"/>`;
        html += `<polyline fill="none" stroke="#f5b731" stroke-width="2.3" points="${{ptsB}}"/>`;
        html += `<text x="${{W-R}}" y="${{T+10}}" text-anchor="end" fill="#38bdf8" font-size="11">● Delta ($)</text>`;
        html += `<text x="${{W-R-85}}" y="${{T+10}}" text-anchor="end" fill="#f5b731" font-size="11">● Bybit/Shark ($)</text>`;
      }}

      const firstTs = (hist[0].ts || "").slice(11, 19) || hist[0].ts;
      const lastTs = (hist[hist.length - 1].ts || "").slice(11, 19) || hist[hist.length - 1].ts;
      html += `<line x1="${{xOf(0)}}" y1="${{T}}" x2="${{xOf(0)}}" y2="${{H-B}}" stroke="#f5b731" stroke-dasharray="3 3" opacity="0.7"/>`;
      html += `<text x="${{xOf(0)+4}}" y="${{T+12}}" fill="#f5b731" font-size="10.5">ENTRY ${{firstTs}}</text>`;
      html += `<text x="${{L}}" y="${{H-8}}" fill="#8b9bb4" font-size="11">${{hist[0].ts}}</text>`;
      html += `<text x="${{W-R}}" y="${{H-8}}" text-anchor="end" fill="#8b9bb4" font-size="11">${{hist[hist.length - 1].ts}}</text>`;
      svg.innerHTML = html;

      svg.onmousemove = (ev) => {{
        const rect = svg.getBoundingClientRect();
        const relX = ((ev.clientX - rect.left) / rect.width) * W;
        const frac = Math.max(0, Math.min(1, (relX - L) / (W - L - R)));
        const idx = Math.min(hist.length - 1, Math.max(0, Math.round(frac * (hist.length - 1))));
        const pt = hist[idx];
        const tip = document.getElementById("tradeTooltip");
        tip.style.display = "block";
        tip.style.left = Math.min(rect.width - 210, Math.max(10, ev.clientX - rect.left + 12)) + "px";
        tip.style.top = Math.max(8, ev.clientY - rect.top - 40) + "px";
        tip.innerHTML = `<strong>${{pt.ts}}</strong><br>P&L: ${{fmtInr(pt.inr)}} (${{fmtUsd(pt.usd)}})<br>Delta: $${{Number(pt.d_px).toFixed(2)}} | Bybit/Shark: $${{Number(pt.b_px).toFixed(2)}}<br>Spread: $${{(Number(pt.b_px) - Number(pt.d_px)).toFixed(2)}} | Spot: $${{Number(pt.spot).toLocaleString()}}`;
      }};
      svg.onmouseleave = () => {{ document.getElementById("tradeTooltip").style.display = "none"; }};
    }}

    async function openGraph(id) {{
      const res = await fetch(`/api/paper/trade/${{id}}`);
      const data = await res.json();
      if (!data.ok) return;
      currentTradeDetail = data.trade;
      const t = data.trade;
      document.getElementById("modalTitle").textContent = `${{t.asset}} $${{Number(t.strike).toLocaleString()}} ${{t.type}} (${{t.expiry}}) — ${{t.status}}`;
      document.getElementById("modalMeta").innerHTML =
        `Opened: <strong>${{t.opened_at}}</strong> | Qty: <strong>${{t.qty}}</strong> | Traded Amt: <strong>${{fmtInr(t.traded_amount_inr)}}</strong> (Buy ${{fmtInr(t.buy_cost_inr)}} + Margin ${{fmtInr(t.margin_locked_inr)}}${{t.hedge_strike ? ` + Hedge $${{t.hedge_strike}} (${{fmtInr(t.hedge_cost_inr)}})` : ""}}) | Points: <strong>${{(t.pnl_history || []).length}}</strong>`;
      document.getElementById("tradeNotes").value = t.notes || "";
      document.getElementById("graphModal").style.display = "flex";
      drawTradeChart();
    }}

    function closeGraphModal() {{ document.getElementById("graphModal").style.display = "none"; }}
    document.getElementById("modalViewMode").addEventListener("change", drawTradeChart);
    document.getElementById("saveNotesBtn").addEventListener("click", async () => {{
      if (!currentTradeDetail) return;
      await fetch(`/api/paper/trade/${{currentTradeDetail.id}}/notes`, {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{notes: document.getElementById("tradeNotes").value}})
      }});
      alert("Trade notes saved!");
    }});

    tickPaper();
    setInterval(tickPaper, 4000);
  </script>
</body>
</html>
"""

LIVE_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Live Algo & PIN Vault</title>
  <style>{SHARED_CSS}</style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:18px; flex-wrap:wrap;">
        <h1>Gold Detector v6 — Live Vault</h1>
        <div class="nav">
          <a href="/">1. Live Scanner</a>
          <a href="/paper">2. Paper Trading Algo</a>
          <a href="/live" class="active">3. Live Algo & Vault</a>
        </div>
      </div>
      <div class="status"><span id="vaultBadge">Checking vault...</span></div>
    </header>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">1. Security PIN Lock (AES/HMAC Encrypted Vault)</h3>
      <div class="controls">
        <div class="field"><label>PIN (min 4 chars)</label><input id="pinInput" type="password" placeholder="Enter PIN" style="width:160px;" /></div>
        <button id="setPinBtn" class="primary">Set / Change PIN</button>
        <button id="unlockPinBtn" class="toggle-on">Unlock Vault</button>
        <button id="lockPinBtn" class="danger">Lock Vault</button>
      </div>
    </div>

    <div class="card" id="keysCard">
      <h3 style="margin-top:0; font-size:15px;">2. Exchange API Keys (Delta India, Shark Exchange, CoinSwitch PRO)</h3>
      <div class="controls">
        <div class="field"><label>Delta API Key</label><input id="dKey" type="text" style="width:240px;" /></div>
        <div class="field"><label>Delta API Secret</label><input id="dSec" type="password" style="width:240px;" /></div>
        <div class="field"><label>Delta Base URL</label><input id="dUrl" type="text" value="https://api.india.delta.exchange" style="width:240px;" /></div>
      </div>
      <div class="controls">
        <div class="field"><label>Shark API Key</label><input id="sKey" type="text" style="width:240px;" /></div>
        <div class="field"><label>Shark API Secret</label><input id="sSec" type="password" style="width:240px;" /></div>
        <div class="field"><label>Shark Base URL</label><input id="sUrl" type="text" value="https://api.sharkexchange.in" style="width:240px;" /></div>
      </div>
      <div class="controls">
        <div class="field"><label>CoinSwitch API Key</label><input id="cKey" type="text" style="width:240px;" /></div>
        <div class="field"><label>CoinSwitch API Secret</label><input id="cSec" type="password" style="width:240px;" /></div>
      </div>
      <div class="controls">
        <button id="saveKeysBtn" class="primary">Save Encrypted Keys</button>
        <button id="testConnBtn" class="toggle-on">Test Connection & Balances</button>
      </div>
      <pre id="testOut" style="background:#0b0f17; padding:10px; border-radius:6px; font-size:12px; color:#86efac; overflow-x:auto;">Ready.</pre>
    </div>
  </div>

  <script>
    async function loadVault() {{
      const res = await fetch("/api/live/status");
      const data = await res.json();
      document.getElementById("vaultBadge").textContent = data.has_pin ? (data.unlocked ? "Vault: UNLOCKED" : "Vault: LOCKED") : "Vault: No PIN Set";
      document.getElementById("keysCard").style.opacity = data.unlocked ? "1" : "0.45";
      if (data.unlocked && data.masked) {{
        document.getElementById("dKey").value = data.masked.delta_api_key || "";
        document.getElementById("dSec").value = data.masked.delta_api_secret || "";
        document.getElementById("dUrl").value = data.masked.delta_base_url || "https://api.india.delta.exchange";
        document.getElementById("sKey").value = data.masked.shark_api_key || "";
        document.getElementById("sSec").value = data.masked.shark_api_secret || "";
        document.getElementById("sUrl").value = data.masked.shark_base_url || "https://api.sharkexchange.in";
        document.getElementById("cKey").value = data.masked.coinswitch_api_key || "";
        document.getElementById("cSec").value = data.masked.coinswitch_api_secret || "";
      }}
    }}
    document.getElementById("setPinBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/live/pin/set", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{pin: document.getElementById("pinInput").value}})}});
      const d = await res.json(); alert(d.ok ? "PIN set!" : d.message); loadVault();
    }});
    document.getElementById("unlockPinBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/live/pin/unlock", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{pin: document.getElementById("pinInput").value}})}});
      const d = await res.json(); alert(d.message); loadVault();
    }});
    document.getElementById("lockPinBtn").addEventListener("click", async () => {{
      await fetch("/api/live/pin/lock", {{method: "POST"}}); loadVault();
    }});
    document.getElementById("saveKeysBtn").addEventListener("click", async () => {{
      const payload = {{
        delta_api_key: document.getElementById("dKey").value,
        delta_api_secret: document.getElementById("dSec").value,
        delta_base_url: document.getElementById("dUrl").value,
        shark_api_key: document.getElementById("sKey").value,
        shark_api_secret: document.getElementById("sSec").value,
        shark_base_url: document.getElementById("sUrl").value,
        coinswitch_api_key: document.getElementById("cKey").value,
        coinswitch_api_secret: document.getElementById("cSec").value,
      }};
      const res = await fetch("/api/live/keys", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify(payload)}});
      const d = await res.json(); alert(d.ok ? "Keys saved!" : d.message); loadVault();
    }});
    document.getElementById("testConnBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/live/test", {{method: "POST"}});
      const d = await res.json();
      document.getElementById("testOut").textContent = JSON.stringify(d.results || d, null, 2);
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
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
