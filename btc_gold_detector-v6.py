"""
Gold Detector v6 — Live Scanner, 24/7 Paper Trading Algo & Live API Vault
Compares Delta Exchange India (5:30 PM IST expiry, ₹85/USD) vs. CoinSwitch / Shark / Bybit (1:30 PM IST expiry, ₹102/USDT)
for BTC, ETH, and Gold (XAUT) Call & Put options.

Pages:
    http://localhost:8000/       -> Live Arbitrage Scanner, Cloudflare Bybit Proxy Box & USD/INR Calculator
    http://localhost:8000/paper  -> 24/7 Paper Trading Algo, MTM Mode, Real Fees, Graphs & Ledger
    http://localhost:8000/live   -> PIN-Protected Live API Vault (Delta India, Shark, CoinSwitch PRO)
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
BYBIT_TICKERS_URL = "https://api.bybit.com/v5/market/tickers"

IST = timezone(timedelta(hours=5, minutes=30))
DATA_DIR = os.path.dirname(os.path.abspath(__file__))
LEDGER_PATH = os.path.join(DATA_DIR, "paper_ledger.json")
VAULT_PATH = os.path.join(DATA_DIR, "live_vault.json")
PROXY_CONFIG_PATH = os.path.join(DATA_DIR, "proxy_config.json")

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json", "User-Agent": "GoldDetector/6.0"})

MONTH_MAP = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

SUPPORTED_ASSETS = ("BTC", "ETH", "XAUT")
DELTA_RE = re.compile(r"^([CP])-(BTC|ETH|XAUT)-(\d+(?:\.\d+)?)-(\d{6})$")
BYBIT_RE = re.compile(r"^(BTC|ETH|XAUT)-(\d{1,2})([A-Z]{3})(\d{2})-(\d+(?:\.\d+)?)-([CP])(?:-(?:USDT|USDC))?$")


def now_ist_str() -> str:
    return datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")


def to_ist_str(ts_str: Optional[str]) -> str:
    if not ts_str:
        return now_ist_str()
    s = str(ts_str).strip()
    if s.endswith("IST"):
        return s
    if s.endswith("UTC"):
        try:
            dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)
            return dt.astimezone(IST).strftime("%Y-%m-%d %H:%M:%S IST")
        except ValueError:
            pass
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(IST).strftime("%Y-%m-%d %H:%M:%S IST")
    except ValueError:
        return s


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


class ProxyConfigStore:
    def __init__(self, path: str = PROXY_CONFIG_PATH) -> None:
        self.path = path
        self.lock = threading.Lock()
        self.bybit_proxy_url = os.environ.get("BYBIT_PROXY_URL", "").strip()
        self._load()

    def _load(self) -> None:
        if os.path.exists(self.path):
            try:
                with open(self.path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict) and data.get("bybit_proxy_url") is not None:
                    self.bybit_proxy_url = str(data.get("bybit_proxy_url") or "").strip()
            except Exception:
                pass

    def get_bybit_proxy(self) -> str:
        with self.lock:
            return self.bybit_proxy_url

    def set_bybit_proxy(self, url: str) -> str:
        clean = (url or "").strip().rstrip("/")
        with self.lock:
            self.bybit_proxy_url = clean
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"bybit_proxy_url": clean, "updated_at": now_ist_str()}, f, indent=2)
            os.replace(tmp, self.path)
            return clean


PROXY_STORE = ProxyConfigStore()


def resolve_bybit_tickers_url() -> Tuple[str, bool]:
    proxy = PROXY_STORE.get_bybit_proxy()
    if not proxy:
        return BYBIT_TICKERS_URL, False
    if "/v5/market/tickers" in proxy:
        return proxy, True
    return proxy.rstrip("/") + "/v5/market/tickers", True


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
        if mark <= 0 and bid > 0 and ask > 0:
            mark = (bid + ask) / 2.0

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
    target_url, using_proxy = resolve_bybit_tickers_url()
    params = {
        "category": "option",
        "baseCoin": base_coin,
    }
    resp = SESSION.get(target_url, params=params, timeout=timeout)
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
        if mark <= 0 and bid > 0 and ask > 0:
            mark = (bid + ask) / 2.0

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


def calc_exchange_fee_usd(
    qty: float,
    option_price_usd: float,
    spot_usd: float,
    notional_pct: float,
    cap_pct: float,
    apply_gst: bool = True,
) -> float:
    """Real exchange formula: min(notional_pct * spot, cap_pct * option_price) * qty * (1.18 if GST)."""
    if qty <= 0 or option_price_usd <= 0:
        return 0.0
    notional_fee = (notional_pct / 100.0) * max(spot_usd, 0.0)
    cap_fee = (cap_pct / 100.0) * option_price_usd
    per_unit = min(notional_fee, cap_fee) if notional_fee > 0 else cap_fee
    gst_mult = 1.18 if apply_gst else 1.0
    return round(per_unit * qty * gst_mult, 4)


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
    spot_usd: float = 0.0,
    delta_fee_pct: float = 0.010,
    delta_cap_pct: float = 3.5,
    shark_fee_pct: float = 0.012,
    shark_cap_pct: float = 12.5,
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
    unit_d_fee = calc_exchange_fee_usd(1.0, buy_price_usd, spot_usd, delta_fee_pct, delta_cap_pct, apply_gst)
    unit_capital_inr = ((buy_price_usd + unit_d_fee) * delta_rate) + max(sell_price_usd * shark_rate * 1.5, 1.0)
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
    spot_usd: float = 0.0,
    delta_fee_pct: float = 0.010,
    delta_cap_pct: float = 3.5,
    shark_fee_pct: float = 0.012,
    shark_cap_pct: float = 12.5,
    apply_gst: bool = True,
) -> Dict[str, float]:
    buy_gross_usd = buy_price_usd * qty
    sell_gross_usd = sell_price_usd * qty
    fee_delta_usd = calc_exchange_fee_usd(qty, buy_price_usd, spot_usd, delta_fee_pct, delta_cap_pct, apply_gst)
    fee_shark_usd = calc_exchange_fee_usd(qty, sell_price_usd, spot_usd, shark_fee_pct, shark_cap_pct, apply_gst)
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
    delta_fee_pct: float = 0.010,
    delta_cap_pct: float = 3.5,
    shark_fee_pct: float = 0.012,
    shark_cap_pct: float = 12.5,
    apply_gst: bool = True,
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

        # Skip contracts already past 1:30 PM IST (08:00 UTC) expiry
        try:
            exp_dt = datetime.strptime(expiry_iso, "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
            if now_utc >= exp_dt:
                continue
        except ValueError:
            pass

        d = delta_map[key]
        b = bybit_map[key]
        spot = safe_float(d.get("spot") or b.get("spot"))

        if direction in ("SELL_COINSWITCH_BUY_DELTA", "SELL_SHARK_BUY_DELTA"):
            buy_ex = "Delta"
            sell_ex = "CoinSwitch / Bybit"
            buy_price = d["ask"]
            delta_avail = d["ask_size"]
            sell_price = b["bid"]
            bybit_avail = b["bid_size"]
            worst_exit_buy_leg = d["bid"]
            worst_exit_sell_leg = b["ask"]
        else:
            buy_ex = "CoinSwitch / Bybit"
            sell_ex = "Delta"
            buy_price = b["ask"]
            bybit_avail = b["ask_size"]
            sell_price = d["bid"]
            delta_avail = d["bid_size"]
            worst_exit_buy_leg = b["bid"]
            worst_exit_sell_leg = d["ask"]

        if only_liquid and (buy_price <= 0 or sell_price <= 0 or delta_avail <= 0 or bybit_avail <= 0):
            continue
        if buy_price <= 0:
            continue

        spread_usd = sell_price - buy_price
        return_pct = (spread_usd / buy_price) * 100.0

        # Compute worst-case early-exit ROI % (if closed immediately at opposing Bid/Ask + entry/exit fees)
        bd1 = compute_trade_breakdown(
            1.0, buy_price, sell_price, delta_rate, shark_rate, spot,
            delta_fee_pct, delta_cap_pct, shark_fee_pct, shark_cap_pct, apply_gst,
        )
        margin_1 = max(sell_price * shark_rate * 1.5, 1.0)
        traded_1_inr = bd1["buy_total_inr"] + margin_1
        d_exit_fee_1 = calc_exchange_fee_usd(1.0, worst_exit_buy_leg, spot, delta_fee_pct, delta_cap_pct, apply_gst)
        s_exit_fee_1 = calc_exchange_fee_usd(1.0, worst_exit_sell_leg, spot, shark_fee_pct, shark_cap_pct, apply_gst)
        worst_pnl_1_inr = (
            ((worst_exit_buy_leg - d_exit_fee_1) * delta_rate - bd1["buy_total_inr"])
            + (bd1["sell_net_inr"] - (worst_exit_sell_leg + s_exit_fee_1) * shark_rate)
        )
        worst_roi_pct = (worst_pnl_1_inr / traded_1_inr * 100.0) if traded_1_inr > 0 else 0.0

        filter_metric = worst_roi_pct if roi_basis.upper() == "WORST" else return_pct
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
            spot_usd=spot,
            delta_fee_pct=delta_fee_pct,
            delta_cap_pct=delta_cap_pct,
            shark_fee_pct=shark_fee_pct,
            shark_cap_pct=shark_cap_pct,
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
            "worst_roi_pct": round(worst_roi_pct, 2),
            "net_profit_unit_usd": bd1["net_profit_usd"],
            "spot": round(spot, 2),
            **sizing,
        })

    sort_key = "worst_roi_pct" if roi_basis.upper() == "WORST" else "return_pct"
    rows.sort(key=lambda r: r[sort_key], reverse=True)
    return rows


class PaperTradingEngine:
    def __init__(self, ledger_path: str = LEDGER_PATH) -> None:
        self.ledger_path = ledger_path
        self.lock = threading.Lock()
        self.last_save_ts = 0.0
        self.config: Dict[str, Any] = self._default_config()
        self.starting_capital_inr = 100000.0
        self.delta_cash_inr = 50000.0
        self.shark_cash_inr = 50000.0
        self.algo_enabled = False
        self.open_positions: List[Dict[str, Any]] = []
        self.closed_trades: List[Dict[str, Any]] = []
        self._load_ledger()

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
            "delta_fee_pct": 0.010,
            "delta_cap_pct": 3.5,
            "shark_fee_pct": 0.012,
            "shark_cap_pct": 12.5,
            "apply_gst": True,
            "hedge_enabled": False,
            "hedge_otm_dist_pct": 10.0,
            "hedge_max_cost_pct": 20.0,
        }

    def _normalize_history(self, hist: Any) -> List[Dict[str, Any]]:
        if not isinstance(hist, list):
            return []
        cleaned: List[Dict[str, Any]] = []
        for pt in hist:
            if not isinstance(pt, dict):
                continue
            inr = safe_float(pt.get("inr"), None)
            usd = safe_float(pt.get("usd"), None)
            if inr is None or usd is None:
                continue
            d_p = safe_float(pt.get("d_price"), 0.0)
            b_p = safe_float(pt.get("b_price"), 0.0)
            sp = safe_float(pt.get("spot"), 0.0)
            cleaned.append({
                "t": to_ist_str(pt.get("t")),
                "inr": round(inr, 2),
                "usd": round(usd, 2),
                "d_price": round(d_p, 2),
                "b_price": round(b_p, 2),
                "spot": round(sp, 2),
            })
        return cleaned

    def _normalize_trade(self, item: Dict[str, Any]) -> Dict[str, Any]:
        item["opened_at"] = to_ist_str(item.get("opened_at"))
        if "closed_at" in item and item["closed_at"]:
            item["closed_at"] = to_ist_str(item["closed_at"])
        item["pnl_history"] = self._normalize_history(item.get("pnl_history"))
        buy_cost = safe_float(item.get("buy_cost_inr"), 0.0)
        margin_locked = safe_float(item.get("margin_locked_inr"), 0.0)
        hedge_cost = safe_float(item.get("hedge_cost_inr"), 0.0)
        traded_inr = safe_float(item.get("traded_amount_inr"), 0.0)
        if traded_inr <= 0:
            traded_inr = round(buy_cost + margin_locked + hedge_cost, 2)
        item["traded_amount_inr"] = round(traded_inr, 2)
        avg_rate = (safe_float(item.get("delta_rate"), 85.0) + safe_float(item.get("shark_rate"), 102.0)) / 2.0
        if safe_float(item.get("traded_amount_usd"), 0.0) <= 0 and avg_rate > 0:
            item["traded_amount_usd"] = round(traded_inr / avg_rate, 2)
        return item

    def _load_ledger(self) -> None:
        if not os.path.exists(self.ledger_path):
            return
        try:
            with open(self.ledger_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                return
            cfg = self._default_config()
            cfg.update(data.get("config") or {})
            self.config = cfg
            self.starting_capital_inr = safe_float(data.get("starting_capital_inr"), 100000.0)
            self.delta_cash_inr = safe_float(data.get("delta_cash_inr"), 50000.0)
            self.shark_cash_inr = safe_float(data.get("shark_cash_inr"), 50000.0)
            self.algo_enabled = bool(data.get("algo_enabled", False))
            self.open_positions = [self._normalize_trade(p) for p in (data.get("open_positions") or []) if isinstance(p, dict)]
            self.closed_trades = [self._normalize_trade(t) for t in (data.get("closed_trades") or []) if isinstance(t, dict)]
        except Exception:
            pass

    def _save_ledger_locked(self, force: bool = True) -> None:
        now = time.time()
        if not force and (now - self.last_save_ts) < 30.0:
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
        tmp = self.ledger_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f)
        os.replace(tmp, self.ledger_path)
        self.last_save_ts = now

    def reset(self, starting_capital_inr: float = 100000.0) -> None:
        with self.lock:
            self.starting_capital_inr = float(starting_capital_inr)
            self.delta_cash_inr = round(self.starting_capital_inr / 2.0, 2)
            self.shark_cash_inr = round(self.starting_capital_inr / 2.0, 2)
            self.open_positions = []
            self.closed_trades = []
            self._save_ledger_locked(force=True)

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            if "assets" in updates and updates["assets"] in ("ALL", "BTC", "ETH", "XAUT"):
                self.config["assets"] = updates["assets"]
            if "mtm_mode" in updates and str(updates["mtm_mode"]).upper() in ("MARK", "WORST"):
                self.config["mtm_mode"] = str(updates["mtm_mode"]).upper()
            if "apply_gst" in updates:
                self.config["apply_gst"] = bool(updates["apply_gst"])
            if "hedge_enabled" in updates:
                self.config["hedge_enabled"] = bool(updates["hedge_enabled"])

            num_keys = (
                "min_return_pct", "max_open_trades", "liquidity_usage_pct", "min_qty",
                "max_alloc_pct", "delta_rate", "shark_rate",
                "delta_fee_pct", "delta_cap_pct", "shark_fee_pct", "shark_cap_pct",
                "hedge_otm_dist_pct", "hedge_max_cost_pct",
            )
            for k in num_keys:
                if k in updates:
                    val = safe_float(updates[k], self.config[k])
                    self.config[k] = int(max(1, val)) if k == "max_open_trades" else max(0.0, val)

            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])

            # Immediately recalculate open positions for current MTM mode
            for pos in self.open_positions:
                u_inr, u_usd = self._compute_mtm(pos)
                pos["unrealized_inr"] = u_inr
                pos["unrealized_usd"] = u_usd
            self._save_ledger_locked(force=True)
            return dict(self.config)

    def _compute_mtm(self, pos: Dict[str, Any]) -> Tuple[float, float]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        mode = str(self.config.get("mtm_mode", "MARK")).upper()

        if mode == "WORST":
            d_val = safe_float(pos.get("current_delta_bid"), pos["entry_buy_usd"])
            b_val = safe_float(pos.get("current_bybit_ask"), pos["entry_sell_usd"])
        else:
            d_val = safe_float(pos.get("current_delta_mark"), safe_float(pos.get("current_delta_bid"), pos["entry_buy_usd"]))
            b_val = safe_float(pos.get("current_bybit_mark"), safe_float(pos.get("current_bybit_ask"), pos["entry_sell_usd"]))

        delta_mtm_inr = (d_val * qty * d_rate) - pos["buy_cost_inr"]
        shark_mtm_inr = pos["sell_credit_inr"] - (b_val * qty * s_rate)
        mtm_inr = delta_mtm_inr + shark_mtm_inr

        entry_fees = safe_float(pos.get("entry_fees_usd"), 0.0)
        mtm_usd = (
            (d_val - pos["entry_buy_usd"]) * qty
            + (pos["entry_sell_usd"] - b_val) * qty
            - entry_fees
        )
        return round(mtm_inr, 2), round(mtm_usd, 2)

    def _append_history_point(self, pos: Dict[str, Any], u_inr: float, u_usd: float, d_price: float, b_price: float, spot: float) -> None:
        hist = pos.setdefault("pnl_history", [])
        pt = {
            "t": now_ist_str(),
            "inr": round(u_inr, 2),
            "usd": round(u_usd, 2),
            "d_price": round(d_price, 2),
            "b_price": round(b_price, 2),
            "spot": round(spot, 2),
        }
        if len(hist) < 2000:
            hist.append(pt)
        else:
            # Keep entry + evenly sampled points + latest
            hist[1:-1] = hist[2:]
            hist[-1] = pt

        pos["mfe_inr"] = round(max(safe_float(pos.get("mfe_inr"), u_inr), u_inr), 2)
        pos["mfe_usd"] = round(max(safe_float(pos.get("mfe_usd"), u_usd), u_usd), 2)
        pos["mae_inr"] = round(min(safe_float(pos.get("mae_inr"), u_inr), u_inr), 2)
        pos["mae_usd"] = round(min(safe_float(pos.get("mae_usd"), u_usd), u_usd), 2)

    def _find_best_hedge(
        self,
        row: Dict[str, Any],
        bybit_map: Optional[Dict[Tuple[str, str, str, float], Dict[str, Any]]],
        qty: float,
    ) -> Optional[Dict[str, Any]]:
        if not self.config.get("hedge_enabled") or not bybit_map:
            return None
        asset = row["asset"]
        opt_code = "C" if row["type"] == "CALL" else "P"
        expiry = row["expiry"]
        short_strike = float(row["strike"])
        otm_pct = float(self.config.get("hedge_otm_dist_pct", 10.0)) / 100.0
        max_cost_pct = float(self.config.get("hedge_max_cost_pct", 20.0)) / 100.0
        spread_usd = max(0.0, float(row["sell_price"]) - float(row["buy_price"]))
        max_hedge_price = spread_usd * max_cost_pct
        target_strike = short_strike * (1.0 + otm_pct) if opt_code == "C" else short_strike * (1.0 - otm_pct)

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
            candidates.append((k_strike, ask, q.get("symbol", "")))

        if not candidates:
            return None
        within_budget = [c for c in candidates if c[1] <= max_hedge_price]
        pool = within_budget if within_budget else sorted(candidates, key=lambda c: c[1])[:3]
        best = min(pool, key=lambda c: abs(c[0] - target_strike))
        return {
            "hedge_strike": best[0],
            "hedge_ask_usd": round(best[1], 2),
            "hedge_symbol": best[2],
            "wing_width_usd": abs(best[0] - short_strike),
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
        d_fee_pct = float(self.config["delta_fee_pct"])
        d_cap_pct = float(self.config["delta_cap_pct"])
        s_fee_pct = float(self.config["shark_fee_pct"])
        s_cap_pct = float(self.config["shark_cap_pct"])
        apply_gst = bool(self.config["apply_gst"])
        spot = safe_float(row.get("spot"))

        buy_price = float(row["buy_price"])
        sell_price = float(row["sell_price"])
        bd = compute_trade_breakdown(
            qty, buy_price, sell_price, d_rate, s_rate, spot,
            d_fee_pct, d_cap_pct, s_fee_pct, s_cap_pct, apply_gst,
        )
        if source_mode == "AUTO" and bd["net_profit_usd"] <= 0:
            return None

        buy_cost_inr = bd["buy_total_inr"]
        sell_credit_inr = bd["sell_net_inr"]

        hedge_info = self._find_best_hedge(row, bybit_map, qty)
        hedge_cost_inr = 0.0
        if hedge_info:
            hedge_cost_inr = round(hedge_info["hedge_ask_usd"] * qty * s_rate, 2)
            wing_margin_inr = hedge_info["wing_width_usd"] * qty * s_rate
            margin_locked_inr = round(max(min(sell_price * qty * s_rate * 1.5, wing_margin_inr), 500.0), 2)
        else:
            margin_locked_inr = round(max(sell_price * qty * s_rate * 1.5, 500.0), 2)

        if buy_cost_inr > self.delta_cash_inr or (margin_locked_inr + hedge_cost_inr) > self.shark_cash_inr:
            return None

        self.delta_cash_inr = round(self.delta_cash_inr - buy_cost_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr - margin_locked_inr - hedge_cost_inr, 2)

        traded_inr = round(buy_cost_inr + margin_locked_inr + hedge_cost_inr, 2)
        traded_usd = round(traded_inr / ((d_rate + s_rate) / 2.0), 2)

        cur_d_bid = safe_float(row.get("delta_bid"), buy_price)
        cur_b_ask = safe_float(row.get("bybit_ask"), sell_price)
        cur_d_mark = safe_float(row.get("delta_mark"), buy_price)
        cur_b_mark = safe_float(row.get("bybit_mark"), sell_price)

        pos: Dict[str, Any] = {
            "id": str(uuid.uuid4())[:8],
            "opened_at": now_ist_str(),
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
            "expected_profit_usd": bd["net_profit_usd"],
            "expected_profit_inr": bd["net_profit_inr"],
            "fx_bonus_inr": bd["fx_bonus_inr"],
            "return_pct_entry": row["return_pct"],
            "liquidity_tier": row.get("liquidity_tier", "MODERATE"),
            "bottleneck_units": row.get("bottleneck_units", qty),
            "delta_rate": d_rate,
            "shark_rate": s_rate,
            "delta_fee_pct": d_fee_pct,
            "delta_cap_pct": d_cap_pct,
            "shark_fee_pct": s_fee_pct,
            "shark_cap_pct": s_cap_pct,
            "apply_gst": apply_gst,
            "entry_fees_usd": bd["total_fees_usd"],
            "entry_fees_inr": bd["total_fees_inr"],
            "buy_cost_inr": buy_cost_inr,
            "sell_credit_inr": sell_credit_inr,
            "margin_locked_inr": margin_locked_inr,
            "hedge_info": hedge_info,
            "hedge_cost_inr": hedge_cost_inr,
            "traded_amount_inr": traded_inr,
            "traded_amount_usd": traded_usd,
            "current_delta_bid": cur_d_bid,
            "current_bybit_ask": cur_b_ask,
            "current_delta_mark": cur_d_mark,
            "current_bybit_mark": cur_b_mark,
            "current_spot": spot,
            "unrealized_inr": 0.0,
            "unrealized_usd": 0.0,
            "mfe_inr": 0.0,
            "mfe_usd": 0.0,
            "mae_inr": 0.0,
            "mae_usd": 0.0,
            "note": "",
            "pnl_history": [],
        }
        u_inr, u_usd = self._compute_mtm(pos)
        pos["unrealized_inr"] = u_inr
        pos["unrealized_usd"] = u_usd
        d_disp = cur_d_mark if self.config.get("mtm_mode", "MARK") == "MARK" else cur_d_bid
        b_disp = cur_b_mark if self.config.get("mtm_mode", "MARK") == "MARK" else cur_b_ask
        self._append_history_point(pos, u_inr, u_usd, d_disp, b_disp, spot)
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

    def _close_position_locked(
        self,
        pos: Dict[str, Any],
        delta_exit_usd: float,
        shark_exit_usd: float,
        reason: str,
        spot_usd: float = 0.0,
    ) -> Dict[str, Any]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        d_fee_pct = safe_float(pos.get("delta_fee_pct"), 0.010)
        d_cap_pct = safe_float(pos.get("delta_cap_pct"), 3.5)
        s_fee_pct = safe_float(pos.get("shark_fee_pct"), 0.012)
        s_cap_pct = safe_float(pos.get("shark_cap_pct"), 12.5)
        apply_gst = bool(pos.get("apply_gst", True))

        # OTM expiry on short leg incurs $0 settlement fee
        delta_exit_fee_usd = calc_exchange_fee_usd(qty, delta_exit_usd, spot_usd, d_fee_pct, d_cap_pct, apply_gst) if delta_exit_usd > 0 else 0.0
        shark_exit_fee_usd = calc_exchange_fee_usd(qty, shark_exit_usd, spot_usd, s_fee_pct, s_cap_pct, apply_gst) if shark_exit_usd > 0 else 0.0

        delta_proceeds_inr = (delta_exit_usd * qty * d_rate) - (delta_exit_fee_usd * d_rate)
        shark_buyback_inr = (shark_exit_usd * qty * s_rate) + (shark_exit_fee_usd * s_rate)

        self.delta_cash_inr = round(self.delta_cash_inr + delta_proceeds_inr, 2)
        self.shark_cash_inr = round(
            self.shark_cash_inr + pos["margin_locked_inr"] + pos["sell_credit_inr"] - shark_buyback_inr, 2
        )

        hedge_cost_inr = safe_float(pos.get("hedge_cost_inr"), 0.0)
        realized_inr = round(
            (delta_proceeds_inr - pos["buy_cost_inr"]) + (pos["sell_credit_inr"] - shark_buyback_inr) - hedge_cost_inr, 2
        )
        total_fees_usd = round(safe_float(pos.get("entry_fees_usd"), 0.0) + delta_exit_fee_usd + shark_exit_fee_usd, 4)
        realized_usd = round(
            (delta_exit_usd - pos["entry_buy_usd"]) * qty
            + (pos["entry_sell_usd"] - shark_exit_usd) * qty
            - total_fees_usd,
            2,
        )

        self._append_history_point(pos, realized_inr, realized_usd, delta_exit_usd, shark_exit_usd, spot_usd)
        traded_inr = safe_float(pos.get("traded_amount_inr"), 0.0)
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
            "total_fees_usd": total_fees_usd,
            "buy_cost_inr": pos["buy_cost_inr"],
            "margin_locked_inr": pos["margin_locked_inr"],
            "traded_amount_inr": traded_inr,
            "traded_amount_usd": safe_float(pos.get("traded_amount_usd"), 0.0),
            "roi_pct": roi_pct,
            "realized_usd": realized_usd,
            "realized_inr": realized_inr,
            "mfe_inr": safe_float(pos.get("mfe_inr"), realized_inr),
            "mae_inr": safe_float(pos.get("mae_inr"), realized_inr),
            "note": pos.get("note", ""),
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
                        delta_exit_usd=safe_float(pos.get("current_delta_bid"), pos["entry_buy_usd"]),
                        shark_exit_usd=safe_float(pos.get("current_bybit_ask"), pos["entry_sell_usd"]),
                        reason="MANUAL_CLOSE",
                        spot_usd=safe_float(pos.get("current_spot"), 0.0),
                    )
            return None

    def get_trade_detail(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for pos in self.open_positions:
                if pos["id"] == trade_id:
                    return dict(pos)
            for tr in self.closed_trades:
                if tr["id"] == trade_id:
                    return dict(tr)
            return None

    def set_trade_note(self, trade_id: str, note: str) -> bool:
        with self.lock:
            for pos in self.open_positions:
                if pos["id"] == trade_id:
                    pos["note"] = note
                    self._save_ledger_locked(force=True)
                    return True
            for tr in self.closed_trades:
                if tr["id"] == trade_id:
                    tr["note"] = note
                    self._save_ledger_locked(force=True)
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

                cur_d_bid = d_quote["bid"] if d_quote and d_quote["bid"] > 0 else pos["current_delta_bid"]
                cur_b_ask = b_quote["ask"] if b_quote and b_quote["ask"] > 0 else pos["current_bybit_ask"]
                cur_d_mark = d_quote["mark"] if d_quote and d_quote["mark"] > 0 else pos.get("current_delta_mark", cur_d_bid)
                cur_b_mark = b_quote["mark"] if b_quote and b_quote["mark"] > 0 else pos.get("current_bybit_mark", cur_b_ask)
                spot = safe_float((b_quote or d_quote or {}).get("spot"), pos.get("current_spot", 0.0))

                pos["current_delta_bid"] = cur_d_bid
                pos["current_bybit_ask"] = cur_b_ask
                pos["current_delta_mark"] = cur_d_mark
                pos["current_bybit_mark"] = cur_b_mark
                pos["current_spot"] = spot

                expiry_dt = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                if now_utc >= expiry_dt:
                    intrinsic = 0.0
                    if spot > 0:
                        intrinsic = max(0.0, spot - pos["strike"]) if pos["type"] == "CALL" else max(0.0, pos["strike"] - spot)
                    self._close_position_locked(
                        pos,
                        delta_exit_usd=cur_d_bid,
                        shark_exit_usd=intrinsic,
                        reason="1:30PM_IST_EXPIRY (Both Legs Closed)",
                        spot_usd=spot,
                    )
                else:
                    u_inr, u_usd = self._compute_mtm(pos)
                    pos["unrealized_inr"] = u_inr
                    pos["unrealized_usd"] = u_usd
                    d_disp = cur_d_mark if self.config.get("mtm_mode", "MARK") == "MARK" else cur_d_bid
                    b_disp = cur_b_mark if self.config.get("mtm_mode", "MARK") == "MARK" else cur_b_ask
                    self._append_history_point(pos, u_inr, u_usd, d_disp, b_disp, spot)
                    remaining.append(pos)
            self.open_positions = remaining

            if not self.algo_enabled or len(self.open_positions) >= int(self.config["max_open_trades"]):
                self._save_ledger_locked(force=False)
                return

            open_keys = {(p["asset"], p["type"], p["expiry"], float(p["strike"])) for p in self.open_positions}
            locked_inr = sum(p["buy_cost_inr"] + p["margin_locked_inr"] + safe_float(p.get("hedge_cost_inr"), 0.0) for p in self.open_positions)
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
                roi_basis="VIDEO",
                liquidity_usage_pct=float(self.config["liquidity_usage_pct"]),
                min_qty=float(self.config["min_qty"]),
                max_trade_inr=max_trade_inr,
                delta_rate=float(self.config["delta_rate"]),
                shark_rate=float(self.config["shark_rate"]),
                delta_fee_pct=float(self.config["delta_fee_pct"]),
                delta_cap_pct=float(self.config["delta_cap_pct"]),
                shark_fee_pct=float(self.config["shark_fee_pct"]),
                shark_cap_pct=float(self.config["shark_cap_pct"]),
                apply_gst=bool(self.config["apply_gst"]),
            )

            for row in candidates:
                if len(self.open_positions) >= int(self.config["max_open_trades"]):
                    break
                r_key = (row["asset"], row["type"], row["expiry"], float(row["strike"]))
                if r_key in open_keys:
                    continue
                if row["suggested_qty"] >= float(self.config["min_qty"]):
                    opened = self._open_trade_locked(row, row["suggested_qty"], source_mode="AUTO", bybit_map=bybit_map)
                    if opened:
                        open_keys.add(r_key)
            self._save_ledger_locked(force=False)

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            d_rate = float(self.config["delta_rate"])
            s_rate = float(self.config["shark_rate"])
            locked_inr = sum(p["buy_cost_inr"] + p["margin_locked_inr"] + safe_float(p.get("hedge_cost_inr"), 0.0) for p in self.open_positions)
            unrealized_inr = sum(p["unrealized_inr"] for p in self.open_positions)
            unrealized_usd = sum(p["unrealized_usd"] for p in self.open_positions)
            realized_inr = sum(t["realized_inr"] for t in self.closed_trades)
            realized_usd = sum(t["realized_usd"] for t in self.closed_trades)
            equity_inr = self.delta_cash_inr + self.shark_cash_inr + locked_inr + unrealized_inr
            avg_rate = (d_rate + s_rate) / 2.0

            wins = sum(1 for t in self.closed_trades if t["realized_inr"] > 0)
            n_closed = len(self.closed_trades)
            win_rate = round((wins / n_closed) * 100.0, 1) if n_closed > 0 else 0.0
            avg_mfe = round(sum(safe_float(t.get("mfe_inr"), 0.0) for t in self.closed_trades) / n_closed, 2) if n_closed > 0 else 0.0
            avg_mae = round(sum(safe_float(t.get("mae_inr"), 0.0) for t in self.closed_trades) / n_closed, 2) if n_closed > 0 else 0.0

            open_light = []
            for p in self.open_positions:
                cp = {k: v for k, v in p.items() if k != "pnl_history"}
                cp["history_count"] = len(p.get("pnl_history") or [])
                traded = safe_float(p.get("traded_amount_inr"), 0.0)
                cp["roi_pct"] = round((p["unrealized_inr"] / traded) * 100.0, 2) if traded > 0 else 0.0
                open_light.append(cp)

            closed_light = []
            for t in self.closed_trades[:2000]:
                ct = {k: v for k, v in t.items() if k != "pnl_history"}
                ct["history_count"] = len(t.get("pnl_history") or [])
                traded = safe_float(t.get("traded_amount_inr"), 0.0)
                ct["roi_pct"] = safe_float(t.get("roi_pct"), round((t["realized_inr"] / traded) * 100.0, 2) if traded > 0 else 0.0)
                closed_light.append(ct)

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
                "avg_mfe_inr": avg_mfe,
                "avg_mae_inr": avg_mae,
                "closed_count": n_closed,
                "config": dict(self.config),
                "open_positions": open_light,
                "closed_trades": closed_light,
            }


PAPER_ENGINE = PaperTradingEngine()


class LiveTradingEngine:
    def __init__(self, vault_path: str = VAULT_PATH) -> None:
        self.vault_path = vault_path
        self.lock = threading.Lock()
        self.pin_hash = ""
        self.salt = ""
        self.encrypted_secrets = ""
        self.unlocked = False
        self.secrets_plain: Dict[str, str] = {}
        self.last_test: Dict[str, Any] = {}
        self._load_vault()

    def _load_vault(self) -> None:
        if not os.path.exists(self.vault_path):
            return
        try:
            with open(self.vault_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.pin_hash = data.get("pin_hash", "")
            self.salt = data.get("salt", "")
            self.encrypted_secrets = data.get("encrypted_secrets", "")
        except Exception:
            pass

    def _derive_key(self, pin: str, salt: str) -> bytes:
        return hashlib.pbkdf2_hmac("sha256", pin.encode("utf-8"), salt.encode("utf-8"), 100000)

    def _xor_stream(self, data: bytes, key: bytes, nonce: bytes) -> bytes:
        out = bytearray()
        counter = 0
        while len(out) < len(data):
            block = hmac.new(key, nonce + counter.to_bytes(4, "big"), hashlib.sha256).digest()
            out.extend(block)
            counter += 1
        return bytes(a ^ b for a, b in zip(data, out[:len(data)]))

    def _encrypt_secrets(self, secrets_dict: Dict[str, str], pin: str) -> str:
        key = self._derive_key(pin, self.salt)
        nonce = secrets.token_bytes(16)
        raw = json.dumps(secrets_dict).encode("utf-8")
        ct = self._xor_stream(raw, key, nonce)
        mac = hmac.new(key, nonce + ct, hashlib.sha256).digest()
        return base64.b64encode(nonce + mac + ct).decode("ascii")

    def _decrypt_secrets(self, blob: str, pin: str) -> Dict[str, str]:
        if not blob:
            return {}
        raw = base64.b64decode(blob.encode("ascii"))
        nonce, mac, ct = raw[:16], raw[16:48], raw[48:]
        key = self._derive_key(pin, self.salt)
        expected = hmac.new(key, nonce + ct, hashlib.sha256).digest()
        if not hmac.compare_digest(mac, expected):
            raise ValueError("Invalid PIN")
        pt = self._xor_stream(ct, key, nonce)
        return json.loads(pt.decode("utf-8"))

    def _save_vault_locked(self) -> None:
        tmp = self.vault_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({
                "pin_hash": self.pin_hash,
                "salt": self.salt,
                "encrypted_secrets": self.encrypted_secrets,
            }, f)
        os.replace(tmp, self.vault_path)

    def set_pin(self, pin: str) -> None:
        with self.lock:
            self.salt = secrets.token_hex(16)
            self.pin_hash = hashlib.pbkdf2_hmac("sha256", pin.encode("utf-8"), self.salt.encode("utf-8"), 100000).hex()
            self.unlocked = True
            self.encrypted_secrets = self._encrypt_secrets(self.secrets_plain, pin)
            self._save_vault_locked()

    def unlock(self, pin: str) -> bool:
        with self.lock:
            if not self.pin_hash:
                return False
            cand = hashlib.pbkdf2_hmac("sha256", pin.encode("utf-8"), self.salt.encode("utf-8"), 100000).hex()
            if not hmac.compare_digest(cand, self.pin_hash):
                return False
            self.secrets_plain = self._decrypt_secrets(self.encrypted_secrets, pin)
            self.unlocked = True
            return True

    def lock_vault(self) -> None:
        with self.lock:
            self.unlocked = False
            self.secrets_plain = {}

    def save_keys(self, pin: str, keys: Dict[str, str]) -> bool:
        with self.lock:
            if not self.pin_hash:
                return False
            cand = hashlib.pbkdf2_hmac("sha256", pin.encode("utf-8"), self.salt.encode("utf-8"), 100000).hex()
            if not hmac.compare_digest(cand, self.pin_hash):
                return False
            merged = dict(self.secrets_plain)
            for k, v in keys.items():
                if v is not None and str(v).strip() != "":
                    merged[k] = str(v).strip()
            self.secrets_plain = merged
            self.encrypted_secrets = self._encrypt_secrets(merged, pin)
            self.unlocked = True
            self._save_vault_locked()
            return True

    def status(self) -> Dict[str, Any]:
        with self.lock:
            masked = {}
            for k, v in self.secrets_plain.items():
                if len(v) > 6:
                    masked[k] = v[:3] + "..." + v[-3:]
                elif v:
                    masked[k] = "***"
            return {
                "pin_configured": bool(self.pin_hash),
                "unlocked": self.unlocked,
                "configured_keys": list(self.secrets_plain.keys()) if self.unlocked else [],
                "masked": masked if self.unlocked else {},
                "last_test": self.last_test,
            }

    def test_connections(self) -> Dict[str, Any]:
        with self.lock:
            if not self.unlocked:
                return {"ok": False, "error": "Vault is locked. Unlock with PIN first."}
            sec = dict(self.secrets_plain)
        results: Dict[str, Any] = {}

        # Delta Exchange India balance check
        d_key = sec.get("delta_api_key", "")
        d_sec = sec.get("delta_api_secret", "")
        d_proxy = sec.get("delta_proxy_url", "").rstrip("/")
        if d_key and d_sec:
            try:
                ts = str(int(time.time()))
                path = "/v2/wallet/balances"
                sig_payload = f"GET{ts}{path}"
                sig = hmac.new(d_sec.encode(), sig_payload.encode(), hashlib.sha256).hexdigest()
                base = d_proxy if d_proxy else "https://api.india.delta.exchange"
                r = SESSION.get(
                    base + path,
                    headers={"api-key": d_key, "timestamp": ts, "signature": sig},
                    timeout=6.0,
                )
                results["delta"] = {"status": r.status_code, "ok": r.status_code == 200, "body": r.text[:250]}
            except Exception as exc:
                results["delta"] = {"ok": False, "error": str(exc)}
        else:
            results["delta"] = {"ok": False, "error": "Delta keys not saved"}

        # Shark Exchange check
        s_key = sec.get("shark_api_key", "")
        if s_key:
            results["shark"] = {"ok": True, "note": "Key saved (ready for signed requests)"}
        else:
            results["shark"] = {"ok": False, "error": "Shark keys not saved"}

        with self.lock:
            self.last_test = results
        return {"ok": True, "results": results}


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
        fut_delta = pool.submit(fetch_delta_options, SUPPORTED_ASSETS)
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
        delta_fee_pct=float(cfg["delta_fee_pct"]),
        delta_cap_pct=float(cfg["delta_cap_pct"]),
        shark_fee_pct=float(cfg["shark_fee_pct"]),
        shark_cap_pct=float(cfg["shark_cap_pct"]),
        apply_gst=bool(cfg["apply_gst"]),
    )

    proxy_url, using_proxy = resolve_bybit_tickers_url()
    return {
        "timestamp_utc": now_ist_str(),
        "latency_ms": round((time.time() - started) * 1000),
        "delta_contracts": len(delta_map),
        "bybit_contracts": len(bybit_map),
        "matched_opportunities": len(rows),
        "using_bybit_proxy": using_proxy,
        "bybit_proxy_url": PROXY_STORE.get_bybit_proxy(),
        "errors": errors,
        "rows": rows,
        "paper": snap,
    }


def _background_paper_loop() -> None:
    while True:
        try:
            _run_market_fetch("ALL", 50.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True, "VIDEO")
        except Exception:
            pass
        time.sleep(10)


@app.on_event("startup")
def _start_bg() -> None:
    t = threading.Thread(target=_background_paper_loop, daemon=True)
    t.start()


@app.get("/api/proxy")
def get_proxy_config() -> JSONResponse:
    url = PROXY_STORE.get_bybit_proxy()
    return JSONResponse({"bybit_proxy_url": url, "using_proxy": bool(url)})


@app.post("/api/proxy")
def set_proxy_config(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    url = PROXY_STORE.set_bybit_proxy(str(payload.get("bybit_proxy_url") or ""))
    return JSONResponse({"ok": True, "bybit_proxy_url": url, "using_proxy": bool(url)})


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


@app.get("/api/paper/tick")
def paper_tick() -> JSONResponse:
    res = _run_market_fetch("ALL", 50.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True, "VIDEO")
    res.pop("rows", None)
    return JSONResponse(res)


@app.get("/api/paper/trade/{trade_id}")
def paper_trade_detail(trade_id: str) -> JSONResponse:
    detail = PAPER_ENGINE.get_trade_detail(trade_id)
    if not detail:
        return JSONResponse({"ok": False, "error": "Trade not found"}, status_code=404)
    return JSONResponse({"ok": True, "trade": detail})


@app.post("/api/paper/trade/{trade_id}/note")
def paper_trade_note(trade_id: str, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok = PAPER_ENGINE.set_trade_note(trade_id, str(payload.get("note") or ""))
    return JSONResponse({"ok": ok})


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
        "ID", "Opened At (IST)", "Closed At (IST)", "Reason", "Mode", "Asset", "Type", "Strike", "Expiry",
        "Qty", "Buy Cost (INR)", "Margin Locked (INR)", "Traded Amount (INR)", "Traded Amount ($)",
        "Entry Buy ($)", "Entry Sell ($)", "Exit Delta ($)", "Exit Shark ($)",
        "Total Fees ($)", "Realized ($)", "Realized (INR)", "ROI (%)", "MFE (INR)", "MAE (INR)", "Note",
    ])
    for t in snap["closed_trades"]:
        writer.writerow([
            t["id"], t["opened_at"], t["closed_at"], t["reason"], t["mode"], t["asset"], t["type"],
            t["strike"], t["expiry"], t["qty"], t.get("buy_cost_inr", 0), t.get("margin_locked_inr", 0),
            t.get("traded_amount_inr", 0), t.get("traded_amount_usd", 0),
            t["entry_buy_usd"], t["entry_sell_usd"], t["exit_delta_usd"], t["exit_shark_usd"],
            t.get("total_fees_usd", 0), t["realized_usd"], t["realized_inr"], t.get("roi_pct", 0),
            t.get("mfe_inr", 0), t.get("mae_inr", 0), t.get("note", ""),
        ])
    return PlainTextResponse(output.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=paper_trades.csv"})


@app.get("/api/live/status")
def live_status() -> JSONResponse:
    return JSONResponse(LIVE_ENGINE.status())


@app.post("/api/live/pin/set")
def live_set_pin(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    pin = str(payload.get("pin") or "").strip()
    if len(pin) < 4:
        return JSONResponse({"ok": False, "error": "PIN must be at least 4 characters"}, status_code=400)
    LIVE_ENGINE.set_pin(pin)
    return JSONResponse({"ok": True, "status": LIVE_ENGINE.status()})


@app.post("/api/live/pin/unlock")
def live_unlock_pin(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    pin = str(payload.get("pin") or "").strip()
    ok = LIVE_ENGINE.unlock(pin)
    return JSONResponse({"ok": ok, "status": LIVE_ENGINE.status()})


@app.post("/api/live/pin/lock")
def live_lock_pin() -> JSONResponse:
    LIVE_ENGINE.lock_vault()
    return JSONResponse({"ok": True, "status": LIVE_ENGINE.status()})


@app.post("/api/live/keys")
def live_save_keys(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    pin = str(payload.get("pin") or "").strip()
    ok = LIVE_ENGINE.save_keys(pin, payload.get("keys") or {})
    return JSONResponse({"ok": ok, "status": LIVE_ENGINE.status()})


@app.post("/api/live/test")
def live_test_connections() -> JSONResponse:
    return JSONResponse(LIVE_ENGINE.test_connections())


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
  .blue-box { background: rgba(59, 130, 246, 0.12); border: 1px solid var(--blue); border-radius: 10px; padding: 12px 15px; margin-bottom: 14px; display: flex; flex-wrap: wrap; gap: 10px; align-items: center; justify-content: space-between; }
  .blue-box-title { font-size: 13px; font-weight: 700; color: #93c5fd; }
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
    .grid {{ display: grid; grid-template-columns: 1fr 400px; gap: 16px; align-items: start; }}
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
        <span><span id="liveDot" class="dot"></span> <span id="statusText">Live (1s)</span></span>
        <span id="metaStats">Contracts: —</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div class="blue-box">
      <div>
        <div class="blue-box-title">Bybit Cloudflare Worker Proxy URL (Fixes 403/451 Server Block)</div>
        <div id="proxyStatusText" style="font-size:11.5px; color:var(--muted); margin-top:2px;">Checking proxy status...</div>
      </div>
      <div style="display:flex; gap:8px; flex-wrap:wrap; align-items:center; flex:1; max-width:650px; justify-content:flex-end;">
        <input id="bybitProxyInput" type="url" placeholder="Paste your Cloudflare Worker URL here" style="flex:1; min-width:260px;" />
        <button class="blue-btn" onclick="saveProxyUrl()">Save Proxy URL</button>
        <button class="mini" onclick="clearProxyUrl()">Clear</button>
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
              <option value="WORST">Worst-Case Early Exit ROI %</option>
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
                <th>Video Ret %</th><th>Worst ROI %</th><th>Liquidity (D / B)</th><th>Qty</th><th>Action</th>
              </tr>
            </thead>
            <tbody id="tableBody">
              <tr><td colspan="12" style="text-align:center; color:var(--muted);">Loading live market data...</td></tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <h3 style="margin-top:0; font-size:15px;">Step-by-Step USD & INR Calculator</h3>
        <div id="calcContract" style="font-size:12.5px; color:var(--gold); margin-bottom:10px;">Click any row to load prices</div>
        <div class="controls">
          <div class="field"><label>Qty</label><input id="calcQty" type="number" value="0.05" step="0.01" style="width:75px;" /></div>
          <div class="field"><label>Buy ($)</label><input id="calcBuy" type="number" value="100" step="0.5" style="width:80px;" /></div>
          <div class="field"><label>Sell ($)</label><input id="calcSell" type="number" value="160" step="0.5" style="width:80px;" /></div>
          <div class="field"><label>Delta ₹/$</label><input id="deltaRate" type="number" value="85" step="0.5" style="width:65px;" /></div>
          <div class="field"><label>Shark ₹/$</label><input id="sharkRate" type="number" value="102" step="0.5" style="width:65px;" /></div>
        </div>
        <table class="math-table">
          <thead><tr><th>Line Item</th><th>USD ($)</th><th>INR (₹)</th></tr></thead>
          <tbody id="calcBody"></tbody>
        </table>
      </div>
    </div>
  </div>
"""


SCANNER_HTML += """
  <script>
    let autoRefresh = true, timer = null, latestRows = [];

    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function tierClass(t) {{ return t === "GOOD" ? "tier-good" : (t === "MODERATE" ? "tier-mod" : "tier-thin"); }}

    async function loadProxyConfig() {{
      try {{
        const r = await fetch("/api/proxy");
        const d = await r.json();
        document.getElementById("bybitProxyInput").value = d.bybit_proxy_url || "";
        document.getElementById("proxyStatusText").innerHTML = d.using_proxy
          ? `<span style="color:var(--green);">Active Proxy: ${{d.bybit_proxy_url}}</span>`
          : `<span style="color:var(--gold);">Direct Mode (Paste your Cloudflare Worker URL if Bybit shows 403/451)</span>`;
      }} catch (e) {{}}
    }}

    async function saveProxyUrl() {{
      const url = document.getElementById("bybitProxyInput").value.trim();
      await fetch("/api/proxy", {{
        method: "POST", headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{bybit_proxy_url: url}})
      }});
      await loadProxyConfig();
      fetchScan();
    }}

    async function clearProxyUrl() {{
      document.getElementById("bybitProxyInput").value = "";
      await saveProxyUrl();
    }}

    function updateCalc() {{
      const qty = parseFloat(document.getElementById("calcQty").value) || 0;
      const buy = parseFloat(document.getElementById("calcBuy").value) || 0;
      const sell = parseFloat(document.getElementById("calcSell").value) || 0;
      const dRate = parseFloat(document.getElementById("deltaRate").value) || 85;
      const sRate = parseFloat(document.getElementById("sharkRate").value) || 102;
      const buyInr = buy * qty * dRate;
      const sellInr = sell * qty * sRate;
      const netUsd = (sell - buy) * qty;
      const netInr = sellInr - buyInr;
      document.getElementById("calcBody").innerHTML = `
        <tr><td>Buy Leg (Delta)</td><td>$${{(buy*qty).toFixed(2)}}</td><td>₹${{buyInr.toFixed(2)}}</td></tr>
        <tr><td>Sell Leg (Shark/CS)</td><td>$${{(sell*qty).toFixed(2)}}</td><td>₹${{sellInr.toFixed(2)}}</td></tr>
        <tr><td><strong>Gross Arbitrage</strong></td><td class="ret-high">$${{netUsd.toFixed(2)}}</td><td class="ret-high">₹${{netInr.toFixed(2)}}</td></tr>
      `;
    }}

    async function fetchScan() {{
      try {{
        const qs = new URLSearchParams({{
          asset: document.getElementById("assetFilter").value,
          roi_basis: document.getElementById("roiBasis").value,
          min_return: document.getElementById("minReturn").value || 0,
          option_type: document.getElementById("optionType").value,
          direction: document.getElementById("direction").value,
          only_liquid: document.getElementById("onlyLiquid").value,
        }});
        const res = await fetch("/api/scan?" + qs.toString());
        const data = await res.json();
        const errBox = document.getElementById("errorBanner");
        if (data.errors && data.errors.length) {{
          errBox.style.display = "block";
          errBox.textContent = data.errors.join(" | ");
        }} else {{
          errBox.style.display = "none";
        }}

        document.getElementById("metaStats").textContent =
          `Delta: ${{data.delta_contracts}} | Bybit: ${{data.bybit_contracts}} | Matches: ${{data.matched_opportunities}} (${{data.latency_ms}}ms)`;
        document.getElementById("lastUpdate").textContent = data.timestamp_utc;

        latestRows = data.rows || [];
        const tbody = document.getElementById("tableBody");
        if (latestRows.length === 0) {{
          tbody.innerHTML = `<tr><td colspan="12" style="text-align:center; color:var(--muted);">No opportunities matching Min Return.</td></tr>`;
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
            <td class="${{r.worst_roi_pct >= 0 ? 'ret-high' : 'ret-neg'}}">${{r.worst_roi_pct.toFixed(1)}}%</td>
            <td>${{r.delta_units}} / ${{r.bybit_units}} <span class="${{tierClass(r.liquidity_tier)}}">(${{r.liquidity_tier}})</span></td>
            <td><strong>${{r.suggested_qty}}</strong></td>
            <td><button class="mini primary" onclick="event.stopPropagation(); manualPaper(${{idx}})">Send to Paper</button></td>
          </tr>
        `).join("");
      }} catch (e) {{
        document.getElementById("errorBanner").style.display = "block";
        document.getElementById("errorBanner").textContent = "Scanner error: " + e.message;
      }}
    }}

    function selectRow(idx) {{
      const r = latestRows[idx];
      if (!r) return;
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
        method: "POST", headers: {{"Content-Type": "application/json"}},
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

    document.getElementById("toggleAuto").addEventListener("click", () => {{
      autoRefresh = !autoRefresh;
      const btn = document.getElementById("toggleAuto");
      if (autoRefresh) {{
        btn.textContent = "Auto-Refresh: ON"; btn.className = "toggle-on";
        timer = setInterval(fetchScan, 1000);
      }} else {{
        btn.textContent = "Auto-Refresh: OFF"; btn.className = "";
        clearInterval(timer);
      }}
    }});

    document.getElementById("refreshNow").addEventListener("click", fetchScan);
    ["assetFilter", "roiBasis", "minReturn", "optionType", "direction", "onlyLiquid"].forEach(id => {{
      document.getElementById(id).addEventListener("change", fetchScan);
    }});
    ["calcQty", "deltaRate", "sharkRate", "calcBuy", "calcSell"].forEach(id => {{
      document.getElementById(id).addEventListener("input", updateCalc);
    }});

    loadProxyConfig();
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
    .kpi-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(175px, 1fr)); gap: 10px; margin-bottom: 14px; }}
    .kpi {{ background: #0e1420; border: 1px solid var(--border); border-radius: 8px; padding: 10px 12px; }}
    .kpi-label {{ font-size: 11px; color: var(--muted); text-transform: uppercase; }}
    .kpi-val {{ font-size: 17px; font-weight: 700; margin-top: 3px; }}
    .kpi-sub {{ font-size: 11px; color: var(--muted); margin-top: 2px; }}
    .modal-bg {{ position: fixed; inset: 0; background: rgba(0,0,0,0.75); display: none; align-items: center; justify-content: center; z-index: 999; padding: 16px; }}
    .modal-box {{ background: var(--card); border: 1px solid var(--border); border-radius: 12px; max-width: 960px; width: 100%; max-height: 92vh; overflow-y: auto; padding: 18px; }}
    .chart-wrap {{ position: relative; background: #0b101b; border: 1px solid var(--border); border-radius: 8px; padding: 10px; }}
    .tooltip {{ position: absolute; background: rgba(11,15,23,0.96); border: 1px solid var(--gold); border-radius: 6px; padding: 7px 10px; font-size: 11.5px; pointer-events: none; display: none; z-index: 10; }}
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
        <span id="proxyBadge" style="color:var(--muted);">Proxy: —</span>
        <span id="lastTick">—</span>
      </div>
    </header>

    <div class="kpi-grid" id="kpiGrid"></div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Algo Rules, MTM Mode, Disaster Hedge & Real Exchange Fees</h3>
      <div class="controls">
        <div class="field"><label>Auto-Algo</label>
          <button id="algoToggleBtn" onclick="toggleAlgo()">OFF</button>
        </div>
        <div class="field"><label>Assets</label>
          <select id="cfgAssets">
            <option value="ALL">All (BTC + ETH + XAUT)</option>
            <option value="BTC">BTC</option>
            <option value="ETH">ETH</option>
            <option value="XAUT">XAUT</option>
          </select>
        </div>
        <div class="field"><label>Min Return (%)</label><input id="cfgMinRet" type="number" step="5" style="width:80px;" /></div>
        <div class="field"><label>Max Open</label><input id="cfgMaxOpen" type="number" step="1" style="width:70px;" /></div>
        <div class="field"><label>Max Alloc (%)</label><input id="cfgMaxAlloc" type="number" step="5" style="width:75px;" /></div>
        <div class="field"><label>Liq Usage (%)</label><input id="cfgLiqPct" type="number" step="5" style="width:75px;" /></div>
        <div class="field"><label>Live Unrealized P&L (MTM Mode)</label>
          <select id="cfgMtmMode">
            <option value="MARK">Exchange Mark Price (No Fake Spread Loss)</option>
            <option value="WORST">Worst-Case Liquidation (Bid / Ask)</option>
          </select>
        </div>
        <div class="field"><label>Delta ₹/$</label><input id="cfgDRate" type="number" step="0.5" style="width:65px;" /></div>
        <div class="field"><label>Shark ₹/$</label><input id="cfgSRate" type="number" step="0.5" style="width:65px;" /></div>
        <div class="field"><label>Delta Fee % / Cap %</label>
          <div style="display:flex; gap:4px;"><input id="cfgDFee" type="number" step="0.001" style="width:65px;" /><input id="cfgDCap" type="number" step="0.5" style="width:55px;" /></div>
        </div>
        <div class="field"><label>Shark Fee % / Cap %</label>
          <div style="display:flex; gap:4px;"><input id="cfgSFee" type="number" step="0.001" style="width:65px;" /><input id="cfgSCap" type="number" step="0.5" style="width:55px;" /></div>
        </div>
        <div class="field"><label>18% GST</label>
          <select id="cfgGst"><option value="true">Enabled</option><option value="false">Disabled</option></select>
        </div>
        <div class="field"><label>Disaster Hedge (Buy Far-OTM Wing)</label>
          <select id="cfgHedge">
            <option value="false">OFF (Standard Video Strategy)</option>
            <option value="true">ON (Buy Far-OTM Wing on Sell Exchange)</option>
          </select>
        </div>
        <div class="field"><label>Target OTM Dist (%)</label><input id="cfgHedgeDist" type="number" step="1" style="width:75px;" /></div>
        <div class="field"><label>Max Hedge Cost (% Spread)</label><input id="cfgHedgeCost" type="number" step="1" style="width:85px;" /></div>
        <button class="primary" onclick="saveConfig()">Apply Settings</button>
        <button class="mini" onclick="window.location='/api/paper/export'">Export CSV</button>
        <button class="danger mini" onclick="resetAccount()">Reset ₹1L</button>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Portfolio Cumulative P&L & Drawdown</h3>
      <div id="portfolioChart" class="chart-wrap" style="min-height:140px;"></div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Open Paper Positions</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Opened At (IST)</th><th>Contract</th><th>Qty</th><th>Traded Amt (₹ / $)</th>
              <th>Entry (D / CS)</th><th>Live (D / CS)</th><th>Unrealized P&L</th><th>ROI %</th><th>Actions</th>
            </tr>
          </thead>
          <tbody id="openBody"></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Ended Paper Trades History</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Opened At (IST)</th><th>Closed At (IST)</th><th>Reason</th><th>Contract</th>
              <th>Qty</th><th>Traded Amt (₹ / $)</th><th>Realized P&L</th><th>ROI %</th><th>MFE / MAE</th><th>Graph</th>
            </tr>
          </thead>
          <tbody id="closedBody"></tbody>
        </table>
      </div>
    </div>
  </div>

  <div id="graphModal" class="modal-bg" onclick="if(event.target===this) closeModal()">
    <div class="modal-box">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:10px;">
        <h3 id="modalTitle" style="margin:0; font-size:16px;">Trade Graph</h3>
        <button class="mini" onclick="closeModal()">Close ✕</button>
      </div>
      <div id="modalSummary" style="font-size:12.5px; color:var(--muted); margin-bottom:10px;"></div>
      <div style="display:flex; gap:8px; margin-bottom:10px;">
        <button id="btnModePnl" class="primary mini" onclick="setChartMode('PNL')">P&L Curve (₹ & $)</button>
        <button id="btnModePrice" class="mini" onclick="setChartMode('PRICE')">Option Prices (Delta vs Bybit/Shark $)</button>
      </div>
      <div class="chart-wrap">
        <svg id="tradeSvg" width="100%" viewBox="0 0 880 300" style="display:block;"></svg>
        <div id="chartTooltip" class="tooltip"></div>
      </div>
      <div style="margin-top:12px; display:flex; gap:8px; align-items:center;">
        <input id="tradeNoteInput" type="text" placeholder="Add strategy note for this trade..." style="flex:1;" />
        <button class="primary mini" onclick="saveTradeNote()">Save Note</button>
      </div>
    </div>
  </div>

  <script>
    let currentPaper = null, modalTrade = null, chartMode = "PNL";

    function fmtInr(v) {{ const n = Number(v || 0); return (n >= 0 ? "+" : "") + "₹" + n.toFixed(2); }}
    function fmtUsd(v) {{ const n = Number(v || 0); return (n >= 0 ? "+$" : "-$") + Math.abs(n).toFixed(2); }}

    async function tickPaper() {{
      try {{
        const res = await fetch("/api/paper/tick");
        const data = await res.json();
        document.getElementById("lastTick").textContent = data.timestamp_utc;
        document.getElementById("proxyBadge").innerHTML = data.using_bybit_proxy
          ? `<span style="color:var(--green);">Bybit Proxy: Active</span>`
          : `<span style="color:var(--gold);">Bybit: Direct</span>`;
        currentPaper = data.paper;
        renderPaper(currentPaper);
      }} catch (e) {{}}
    }}

    function renderPaper(p) {{
      if (!p) return;
      const c = p.config;
      if (document.activeElement.tagName !== "INPUT" && document.activeElement.tagName !== "SELECT") {{
        document.getElementById("cfgAssets").value = c.assets;
        document.getElementById("cfgMinRet").value = c.min_return_pct;
        document.getElementById("cfgMaxOpen").value = c.max_open_trades;
        document.getElementById("cfgMaxAlloc").value = c.max_alloc_pct;
        document.getElementById("cfgLiqPct").value = c.liquidity_usage_pct;
        document.getElementById("cfgMtmMode").value = c.mtm_mode || "MARK";
        document.getElementById("cfgDRate").value = c.delta_rate;
        document.getElementById("cfgSRate").value = c.shark_rate;
        document.getElementById("cfgDFee").value = c.delta_fee_pct;
        document.getElementById("cfgDCap").value = c.delta_cap_pct;
        document.getElementById("cfgSFee").value = c.shark_fee_pct;
        document.getElementById("cfgSCap").value = c.shark_cap_pct;
        document.getElementById("cfgGst").value = String(c.apply_gst);
        document.getElementById("cfgHedge").value = String(c.hedge_enabled);
        document.getElementById("cfgHedgeDist").value = c.hedge_otm_dist_pct;
        document.getElementById("cfgHedgeCost").value = c.hedge_max_cost_pct;
      }}
      const algoBtn = document.getElementById("algoToggleBtn");
      algoBtn.textContent = p.algo_enabled ? "ON (24/7)" : "OFF";
      algoBtn.className = p.algo_enabled ? "toggle-on" : "";

      document.getElementById("kpiGrid").innerHTML = `
        <div class="kpi"><div class="kpi-label">Total Equity</div><div class="kpi-val">₹${{p.equity_inr.toLocaleString()}}</div><div class="kpi-sub">$${{p.equity_usd.toFixed(2)}}</div></div>
        <div class="kpi"><div class="kpi-label">Realized P&L</div><div class="kpi-val ${{p.realized_pnl_inr>=0?'ret-high':'ret-neg'}}">${{fmtInr(p.realized_pnl_inr)}}</div><div class="kpi-sub">${{fmtUsd(p.realized_pnl_usd)}}</div></div>
        <div class="kpi"><div class="kpi-label">Unrealized P&L</div><div class="kpi-val ${{p.unrealized_pnl_inr>=0?'ret-high':'ret-neg'}}">${{fmtInr(p.unrealized_pnl_inr)}}</div><div class="kpi-sub">${{fmtUsd(p.unrealized_pnl_usd)}}</div></div>
        <div class="kpi"><div class="kpi-label">Win Rate (${{p.closed_count}})</div><div class="kpi-val">${{p.win_rate_pct}}%</div><div class="kpi-sub">Avg MFE: ₹${{p.avg_mfe_inr}} | MAE: ₹${{p.avg_mae_inr}}</div></div>
        <div class="kpi"><div class="kpi-label">Delta / Shark Cash</div><div class="kpi-val" style="font-size:14px;">₹${{p.delta_cash_inr.toLocaleString()}} / ₹${{p.shark_cash_inr.toLocaleString()}}</div></div>
      `;

      const openBody = document.getElementById("openBody");
      openBody.innerHTML = p.open_positions.length === 0
        ? `<tr><td colspan="9" style="text-align:center; color:var(--muted);">No open paper positions.</td></tr>`
        : p.open_positions.map(pos => `
          <tr>
            <td>${{pos.opened_at}}</td>
            <td><strong>${{pos.asset}}</strong> ${{pos.type}} $${{pos.strike}} (${{pos.expiry}})</td>
            <td>${{pos.qty}}</td>
            <td>₹${{Number(pos.traded_amount_inr||0).toFixed(2)}} / $${{Number(pos.traded_amount_usd||0).toFixed(2)}}</td>
            <td>$${{pos.entry_buy_usd}} / $${{pos.entry_sell_usd}}</td>
            <td>$${{(c.mtm_mode==='WORST'?pos.current_delta_bid:pos.current_delta_mark)||0}} / $${{(c.mtm_mode==='WORST'?pos.current_bybit_ask:pos.current_bybit_mark)||0}}</td>
            <td class="${{pos.unrealized_inr>=0?'ret-high':'ret-neg'}}">${{fmtInr(pos.unrealized_inr)}} (${{fmtUsd(pos.unrealized_usd)}})</td>
            <td class="${{pos.roi_pct>=0?'ret-high':'ret-neg'}}">${{Number(pos.roi_pct||0).toFixed(2)}}%</td>
            <td>
              <button class="mini" onclick="openGraph('${{pos.id}}')">📈 Graph (${{pos.history_count||0}})</button>
              <button class="danger mini" onclick="closeTrade('${{pos.id}}')">Close</button>
            </td>
          </tr>
        `).join("");

      const closedBody = document.getElementById("closedBody");
      closedBody.innerHTML = p.closed_trades.length === 0
        ? `<tr><td colspan="10" style="text-align:center; color:var(--muted);">No ended trades yet.</td></tr>`
        : p.closed_trades.map(tr => `
          <tr>
            <td>${{tr.opened_at}}</td>
            <td>${{tr.closed_at}}</td>
            <td>${{tr.reason}}</td>
            <td><strong>${{tr.asset}}</strong> ${{tr.type}} $${{tr.strike}} (${{tr.expiry}})</td>
            <td>${{tr.qty}}</td>
            <td>₹${{Number(tr.traded_amount_inr||0).toFixed(2)}} / $${{Number(tr.traded_amount_usd||0).toFixed(2)}}</td>
            <td class="${{tr.realized_inr>=0?'ret-high':'ret-neg'}}">${{fmtInr(tr.realized_inr)}} (${{fmtUsd(tr.realized_usd)}})</td>
            <td class="${{tr.roi_pct>=0?'ret-high':'ret-neg'}}">${{Number(tr.roi_pct||0).toFixed(2)}}%</td>
            <td><span class="ret-high">₹${{Number(tr.mfe_inr||0).toFixed(0)}}</span> / <span class="ret-neg">₹${{Number(tr.mae_inr||0).toFixed(0)}}</span></td>
            <td><button class="mini" onclick="openGraph('${{tr.id}}')">📈 Graph (${{tr.history_count||0}})</button></td>
          </tr>
        `).join("");

      renderPortfolioChart(p.closed_trades);
    }}

    function renderPortfolioChart(trades) {{
      const box = document.getElementById("portfolioChart");
      if (!trades || trades.length === 0) {{
        box.innerHTML = `<div style="color:var(--muted); font-size:12px; padding:20px; text-align:center;">No closed trades yet to plot cumulative P&L.</div>`;
        return;
      }}
      const rev = [...trades].reverse();
      let cum = 0;
      const pts = rev.map((t, i) => {{ cum += Number(t.realized_inr || 0); return {{x: i, y: cum}}; }});
      const minY = Math.min(0, ...pts.map(p => p.y));
      const maxY = Math.max(0, ...pts.map(p => p.y));
      const span = Math.max(1, maxY - minY);
      const W = 880, H = 130, pad = 20;
      const coords = pts.map((p, i) => {{
        const x = pad + (pts.length === 1 ? (W - 2*pad)/2 : (i / (pts.length - 1)) * (W - 2*pad));
        const y = H - pad - ((p.y - minY) / span) * (H - 2*pad);
        return `${{x.toFixed(1)}},${{y.toFixed(1)}}`;
      }}).join(" ");
      box.innerHTML = `<svg width="100%" viewBox="0 0 ${{W}} ${{H}}"><polyline fill="none" stroke="${{cum>=0?'#22c55e':'#ef4444'}}" stroke-width="2.5" points="${{coords}}" /></svg>`;
    }}

    async function saveConfig() {{
      const body = {{
        assets: document.getElementById("cfgAssets").value,
        min_return_pct: parseFloat(document.getElementById("cfgMinRet").value),
        max_open_trades: parseInt(document.getElementById("cfgMaxOpen").value),
        max_alloc_pct: parseFloat(document.getElementById("cfgMaxAlloc").value),
        liquidity_usage_pct: parseFloat(document.getElementById("cfgLiqPct").value),
        mtm_mode: document.getElementById("cfgMtmMode").value,
        delta_rate: parseFloat(document.getElementById("cfgDRate").value),
        shark_rate: parseFloat(document.getElementById("cfgSRate").value),
        delta_fee_pct: parseFloat(document.getElementById("cfgDFee").value),
        delta_cap_pct: parseFloat(document.getElementById("cfgDCap").value),
        shark_fee_pct: parseFloat(document.getElementById("cfgSFee").value),
        shark_cap_pct: parseFloat(document.getElementById("cfgSCap").value),
        apply_gst: document.getElementById("cfgGst").value === "true",
        hedge_enabled: document.getElementById("cfgHedge").value === "true",
        hedge_otm_dist_pct: parseFloat(document.getElementById("cfgHedgeDist").value),
        hedge_max_cost_pct: parseFloat(document.getElementById("cfgHedgeCost").value),
      }};
      const r = await fetch("/api/paper/config", {{method:"POST", headers:{{"Content-Type":"application/json"}}, body:JSON.stringify(body)}});
      const d = await r.json();
      renderPaper(d.paper);
    }}

    async function toggleAlgo() {{
      const next = !(currentPaper && currentPaper.algo_enabled);
      const r = await fetch("/api/paper/config", {{method:"POST", headers:{{"Content-Type":"application/json"}}, body:JSON.stringify({{algo_enabled: next}})}});
      const d = await r.json();
      renderPaper(d.paper);
    }}

    async function closeTrade(id) {{
      await fetch("/api/paper/close/" + id, {{method:"POST"}});
      tickPaper();
    }}

    async function resetAccount() {{
      if (!confirm("Reset paper account to ₹1,00,000?")) return;
      await fetch("/api/paper/reset", {{method:"POST", headers:{{"Content-Type":"application/json"}}, body:JSON.stringify({{starting_capital_inr: 100000}})}});
      tickPaper();
    }}

    async function openGraph(id) {{
      const r = await fetch("/api/paper/trade/" + id);
      const d = await r.json();
      if (!d.ok) return;
      modalTrade = d.trade;
      document.getElementById("modalTitle").textContent = `${{modalTrade.asset}} ${{modalTrade.type}} $${{modalTrade.strike}} (${{modalTrade.expiry}})`;
      document.getElementById("modalSummary").innerHTML = `Opened: <strong>${{modalTrade.opened_at}}</strong> | Traded Amt: <strong>₹${{Number(modalTrade.traded_amount_inr||0).toFixed(2)}}</strong> (Buy ₹${{Number(modalTrade.buy_cost_inr||0).toFixed(2)}} + Margin ₹${{Number(modalTrade.margin_locked_inr||0).toFixed(2)}}) | Points: <strong>${{(modalTrade.pnl_history||[]).length}}</strong>`;
      document.getElementById("tradeNoteInput").value = modalTrade.note || "";
      document.getElementById("graphModal").style.display = "flex";
      drawModalChart();
    }}

    function closeModal() {{ document.getElementById("graphModal").style.display = "none"; }}
    function setChartMode(m) {{
      chartMode = m;
      document.getElementById("btnModePnl").className = m === "PNL" ? "primary mini" : "mini";
      document.getElementById("btnModePrice").className = m === "PRICE" ? "primary mini" : "mini";
      drawModalChart();
    }}

    async function saveTradeNote() {{
      if (!modalTrade) return;
      await fetch(`/api/paper/trade/${{modalTrade.id}}/note`, {{
        method:"POST", headers:{{"Content-Type":"application/json"}},
        body:JSON.stringify({{note: document.getElementById("tradeNoteInput").value}})
      }});
      alert("Note saved!");
    }}

    function drawModalChart() {{
      const svg = document.getElementById("tradeSvg");
      const raw = (modalTrade && modalTrade.pnl_history) || [];
      const hist = raw.filter(p => p && Number.isFinite(Number(p.inr)));
      if (hist.length === 0) {{
        svg.innerHTML = `<text x="440" y="150" fill="#8b9bb4" text-anchor="middle">No timeline points yet — wait 10s for next tick.</text>`;
        return;
      }}
      const W = 880, H = 300, padL = 70, padR = 25, padT = 25, padB = 40;
      const plotW = W - padL - padR, plotH = H - padT - padB;
      const vals = chartMode === "PNL"
        ? hist.map(p => Number(p.inr))
        : hist.flatMap(p => [Number(p.d_price || 0), Number(p.b_price || 0)]);
      let minV = Math.min(...vals), maxV = Math.max(...vals);
      if (minV === maxV) {{ minV -= 10; maxV += 10; }}
      const span = maxV - minV;
      const xOf = i => padL + (hist.length === 1 ? plotW / 2 : (i / (hist.length - 1)) * plotW);
      const yOf = v => padT + plotH - ((v - minV) / span) * plotH;

      let out = `<line x1="${{padL}}" y1="${{padT}}" x2="${{padL}}" y2="${{padT+plotH}}" stroke="#232d40" />`;
      out += `<line x1="${{padL}}" y1="${{padT+plotH}}" x2="${{padL+plotW}}" y2="${{padT+plotH}}" stroke="#232d40" />`;
      out += `<text x="${{padL-6}}" y="${{padT+10}}" fill="#8b9bb4" font-size="11" text-anchor="end">${{chartMode==='PNL'?'₹':''}}${{maxV.toFixed(1)}}</text>`;
      out += `<text x="${{padL-6}}" y="${{padT+plotH}}" fill="#8b9bb4" font-size="11" text-anchor="end">${{chartMode==='PNL'?'₹':''}}${{minV.toFixed(1)}}</text>`;
      out += `<text x="${{padL}}" y="${{H-10}}" fill="#f5b731" font-size="11">ENTRY ${{String(hist[0].t||'').slice(11,19)}}</text>`;
      out += `<text x="${{padL+plotW}}" y="${{H-10}}" fill="#8b9bb4" font-size="11" text-anchor="end">${{String(hist[hist.length-1].t||'').slice(11,19)}}</text>`;

      if (chartMode === "PNL") {{
        const pts = hist.map((p, i) => `${{xOf(i).toFixed(1)}},${{yOf(Number(p.inr)).toFixed(1)}}`).join(" ");
        const last = Number(hist[hist.length - 1].inr);
        out += `<polyline fill="none" stroke="${{last>=0?'#22c55e':'#ef4444'}}" stroke-width="2.5" points="${{pts}}" />`;
      }} else {{
        const dPts = hist.map((p, i) => `${{xOf(i).toFixed(1)}},${{yOf(Number(p.d_price||0)).toFixed(1)}}`).join(" ");
        const bPts = hist.map((p, i) => `${{xOf(i).toFixed(1)}},${{yOf(Number(p.b_price||0)).toFixed(1)}}`).join(" ");
        out += `<polyline fill="none" stroke="#38bdf8" stroke-width="2.2" points="${{dPts}}" />`;
        out += `<polyline fill="none" stroke="#f5b731" stroke-width="2.2" points="${{bPts}}" />`;
      }}
      svg.innerHTML = out;
      svg.onmousemove = (ev) => {{
        const rect = svg.getBoundingClientRect();
        const relX = ((ev.clientX - rect.left) / rect.width) * W;
        const idx = Math.max(0, Math.min(hist.length - 1, Math.round(((relX - padL) / plotW) * (hist.length - 1))));
        const pt = hist[idx];
        const tip = document.getElementById("chartTooltip");
        tip.style.display = "block";
        tip.style.left = Math.min(rect.width - 210, Math.max(10, ev.clientX - rect.left + 12)) + "px";
        tip.style.top = "12px";
        tip.innerHTML = `<strong>${{pt.t}}</strong><br/>P&L: ${{fmtInr(pt.inr)}} (${{fmtUsd(pt.usd)}})<br/>Delta: $${{pt.d_price}} | Bybit/Shark: $${{pt.b_price}}<br/>Spot: $${{pt.spot}}`;
      }};
      svg.onmouseleave = () => {{ document.getElementById("chartTooltip").style.display = "none"; }};
    }}

    tickPaper();
    setInterval(tickPaper, 5000);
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
    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">PIN-Protected API Keys (Delta India, Shark Exchange, CoinSwitch PRO)</h3>
      <div id="vaultStatus" style="font-size:13px; color:var(--muted); margin-bottom:12px;">Loading vault status...</div>
      <div class="controls">
        <div class="field"><label>Vault PIN</label><input id="vaultPin" type="password" placeholder="4+ digits" style="width:140px;" /></div>
        <button class="primary" onclick="setPin()">Set New PIN</button>
        <button class="toggle-on" onclick="unlockVault()">Unlock</button>
        <button class="danger" onclick="lockVault()">Lock</button>
      </div>
      <div class="divider"></div>
      <div class="controls">
        <div class="field"><label>Delta API Key</label><input id="dKey" type="text" style="width:220px;" /></div>
        <div class="field"><label>Delta API Secret</label><input id="dSec" type="password" style="width:220px;" /></div>
        <div class="field"><label>Delta Proxy URL (Optional)</label><input id="dProxy" type="text" style="width:220px;" /></div>
        <div class="field"><label>Shark API Key</label><input id="sKey" type="text" style="width:220px;" /></div>
        <div class="field"><label>Shark API Secret</label><input id="sSec" type="password" style="width:220px;" /></div>
        <button class="primary" onclick="saveKeys()">Encrypt & Save Keys</button>
        <button class="blue-btn" onclick="testLive()">Test Connection & Balances</button>
      </div>
      <pre id="testOut" style="background:#0b101b; padding:10px; border-radius:6px; font-size:12px; color:#86efac;"></pre>
    </div>
  </div>
  <script>
    async function loadStatus() {{
      const r = await fetch("/api/live/status");
      const d = await r.json();
      document.getElementById("vaultStatus").innerHTML = d.pin_configured
        ? (d.unlocked ? `<span style="color:var(--green);">Unlocked</span> — Keys: ${{(d.configured_keys||[]).join(", ")||"none"}}` : `<span style="color:var(--gold);">Locked — Enter PIN to unlock</span>`)
        : `No PIN set yet. Enter a PIN and click "Set New PIN".`;
    }}
    async function setPin() {{
      await fetch("/api/live/pin/set", {{method:"POST", headers:{{"Content-Type":"application/json"}}, body:JSON.stringify({{pin:document.getElementById("vaultPin").value}})}});
      loadStatus();
    }}
    async function unlockVault() {{
      const r = await fetch("/api/live/pin/unlock", {{method:"POST", headers:{{"Content-Type":"application/json"}}, body:JSON.stringify({{pin:document.getElementById("vaultPin").value}})}});
      const d = await r.json();
      if (!d.ok) alert("Invalid PIN");
      loadStatus();
    }}
    async function lockVault() {{ await fetch("/api/live/pin/lock", {{method:"POST"}}); loadStatus(); }}
    async function saveKeys() {{
      const r = await fetch("/api/live/keys", {{
        method:"POST", headers:{{"Content-Type":"application/json"}},
        body:JSON.stringify({{
          pin: document.getElementById("vaultPin").value,
          keys: {{
            delta_api_key: document.getElementById("dKey").value,
            delta_api_secret: document.getElementById("dSec").value,
            delta_proxy_url: document.getElementById("dProxy").value,
            shark_api_key: document.getElementById("sKey").value,
            shark_api_secret: document.getElementById("sSec").value,
          }}
        }})
      }});
      const d = await r.json();
      if (!d.ok) alert("Invalid PIN");
      loadStatus();
    }}
    async function testLive() {{
      const r = await fetch("/api/live/test", {{method:"POST"}});
      document.getElementById("testOut").textContent = JSON.stringify(await r.json(), null, 2);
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
    uvicorn.run(app, host="0.0.0.0", port=8000)

