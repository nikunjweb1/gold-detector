"""
Gold Detector v6 — Separate Scanner & Paper Trading Pages + Verified USD & INR Math
Compares Delta Exchange India (5:30 PM IST expiry, ₹85/USD) vs. CoinSwitch / Shark / Bybit (1:30 PM IST expiry, ₹102/USDT)
for BTC, ETH, and Gold (XAUT) Call & Put options.

Pages:
    http://localhost:8000/       -> Live Arbitrage Scanner & Step-by-Step USD/INR Calculator
    http://localhost:8000/paper  -> Paper Trading Algo Engine & Portfolio Ledger

Requirements:
    pip install fastapi uvicorn requests

Run:
    python btc_gold_detector-v6.py
"""

from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime, timezone
from contextlib import asynccontextmanager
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

DELTA_TICKERS_URL = "https://api.india.delta.exchange/v2/tickers"
BYBIT_TICKERS_URL = "https://" + "api.bybit." + "com/v5/market/tickers"
BYBIT_TICKERS_URLS = [
    BYBIT_TICKERS_URL,
    "https://" + "api.bytick." + "com/v5/market/tickers",
    "https://" + "api.bybit." + "global/v5/market/tickers",
]
LEDGER_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_ledger.json")

SESSION = requests.Session()
SESSION.headers.update({
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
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
        return float(val)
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


BYBIT_CACHE_LOCK = threading.Lock()
BYBIT_COIN_CACHE: Dict[str, Dict[str, Any]] = {}
BYBIT_FRESH_TTL_SEC = 2.5
BYBIT_STALE_GRACE_SEC = 25.0


def fetch_bybit_options_for_coin(base_coin: str, timeout: float = 5.0) -> Dict[Tuple[str, str, str, float], Dict[str, Any]]:
    now = time.time()
    with BYBIT_CACHE_LOCK:
        cached = BYBIT_COIN_CACHE.get(base_coin)
        if cached and (now - cached["ts"]) < BYBIT_FRESH_TTL_SEC:
            return cached["data"]

    params = {
        "category": "option",
        "baseCoin": base_coin,
    }
    relay = ""
    if "PAPER_ENGINE" in globals():
        relay = str(PAPER_ENGINE.config.get("bybit_relay_url") or "").strip()
    candidate_urls: List[str] = []
    if relay:
        candidate_urls.append(relay)
    for u in BYBIT_TICKERS_URLS:
        if u not in candidate_urls:
            candidate_urls.append(u)

    last_err: Optional[Exception] = None
    payload = None
    for attempt in range(2):
        for bybit_url in candidate_urls:
            try:
                resp = SESSION.get(bybit_url, params=params, timeout=timeout)
                if resp.status_code in (403, 429, 451):
                    last_err = requests.HTTPError(f"{resp.status_code} Client Error for url: {resp.url}", response=resp)
                    continue
                resp.raise_for_status()
                payload = resp.json()
                break
            except requests.RequestException as exc:
                last_err = exc
                continue
        if payload is not None:
            break
        if attempt == 0:
            time.sleep(0.25)

    if payload is None:
        with BYBIT_CACHE_LOCK:
            cached = BYBIT_COIN_CACHE.get(base_coin)
            if cached and (time.time() - cached["ts"]) < BYBIT_STALE_GRACE_SEC:
                return cached["data"]
        raise last_err if last_err else RuntimeError(f"Bybit ({base_coin}) failed across all endpoints")

    if isinstance(payload, dict) and payload.get("retCode", 0) != 0:
        with BYBIT_CACHE_LOCK:
            cached = BYBIT_COIN_CACHE.get(base_coin)
            if cached and (time.time() - cached["ts"]) < BYBIT_STALE_GRACE_SEC:
                return cached["data"]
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

    if parsed:
        with BYBIT_CACHE_LOCK:
            BYBIT_COIN_CACHE[base_coin] = {"ts": time.time(), "data": parsed}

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
    fee_per_leg_usd: float = 1.5,
) -> Dict[str, Any]:
    """
    Zero-slippage dynamic position sizing:
    1. Convert Delta contracts to base asset units (BTC/1000, ETH & XAUT/100).
    2. Find bottleneck = min(delta_units, bybit_units).
    3. Take liquidity_usage_pct of bottleneck so limit orders fill cleanly.
    4. Cap by max_trade_inr (including entry fee + 1.5x short margin buffer).
    5. Floor cleanly to 0.01 increments.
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

    raw_qty = bottleneck * (max(1.0, min(100.0, liquidity_usage_pct)) / 100.0)
    unit_capital_inr = ((buy_price_usd + fee_per_leg_usd) * delta_rate) + max(sell_price_usd * shark_rate * 1.5, 1.0)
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
    fee_per_leg_usd: float = 1.5,
) -> Dict[str, float]:
    """
    Single source of truth for USD & INR arbitrage calculations:
    - Buy leg is on Delta at delta_rate (₹85/USD)
    - Sell leg is on CoinSwitch/Shark/Bybit at shark_rate (₹102/USDT)
    - Entry fees are paid on both legs in their respective currencies
    """
    buy_gross_usd = buy_price_usd * qty
    sell_gross_usd = sell_price_usd * qty
    fee_delta_usd = fee_per_leg_usd * qty
    fee_shark_usd = fee_per_leg_usd * qty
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
    liquidity_usage_pct: float = 50.0,
    min_qty: float = 0.01,
    max_trade_inr: float = 20000.0,
    delta_rate: float = 85.0,
    shark_rate: float = 102.0,
    fee_per_leg_usd: float = 1.5,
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
        else:
            buy_ex = "CoinSwitch / Bybit"
            sell_ex = "Delta"
            buy_price = b["ask"]
            bybit_avail = b["ask_size"]
            sell_price = d["bid"]
            delta_avail = d["bid_size"]

        if only_liquid and (buy_price <= 0 or sell_price <= 0 or delta_avail <= 0 or bybit_avail <= 0):
            continue
        if buy_price <= 0:
            continue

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
            liquidity_usage_pct=liquidity_usage_pct,
            min_qty=min_qty,
            max_trade_inr=max_trade_inr,
            delta_rate=delta_rate,
            shark_rate=shark_rate,
            fee_per_leg_usd=fee_per_leg_usd,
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
            "delta_ask_size": d["ask_size"],
            "bybit_bid": b["bid"],
            "bybit_ask": b["ask"],
            "bybit_bid_size": b["bid_size"],
            "buy_exchange": buy_ex,
            "sell_exchange": sell_ex,
            "buy_price": round(buy_price, 2),
            "sell_price": round(sell_price, 2),
            "spread_usd": round(spread_usd, 2),
            "return_pct": round(return_pct, 2),
            "spot": round(d["spot"] or b["spot"], 2),
            **sizing,
        })

    rows.sort(key=lambda r: r["return_pct"], reverse=True)
    return rows


def send_telegram_alert(bot_token: str, chat_id: str, text: str) -> Tuple[bool, str]:
    token = (bot_token or "").strip()
    cid = (chat_id or "").strip()
    if not token or not cid:
        return False, "Missing Telegram bot token or chat ID"
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": cid, "text": text, "parse_mode": "HTML"},
            timeout=5.0,
        )
        if resp.status_code == 200:
            return True, "Sent"
        return False, f"HTTP {resp.status_code}: {resp.text[:160]}"
    except Exception as exc:
        return False, str(exc)


class PaperTradingEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.last_bg_tick_utc: str = "—"
        self.bg_ticks_count: int = 0
        self.reset(starting_capital_inr=100000.0, save=False)
        self._load_from_disk()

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
            "fee_per_leg_usd": 1.5,
            "scan_interval_sec": 5.0,
            "tg_bot_token": "",
            "tg_chat_id": "",
            "bybit_relay_url": "",
        }

    def _save_to_disk_locked(self) -> None:
        state = {
            "algo_enabled": self.algo_enabled,
            "starting_capital_inr": self.starting_capital_inr,
            "delta_cash_inr": self.delta_cash_inr,
            "shark_cash_inr": self.shark_cash_inr,
            "config": self.config,
            "open_positions": self.open_positions,
            "closed_trades": self.closed_trades[:500],
        }
        tmp_path = LEDGER_PATH + ".tmp"
        try:
            with open(tmp_path, "w", encoding="utf-8") as fh:
                json.dump(state, fh, indent=2)
            os.replace(tmp_path, LEDGER_PATH)
        except Exception as exc:
            print(f"[WARN] Failed to save paper ledger: {exc}")

    def _load_from_disk(self) -> None:
        if not os.path.exists(LEDGER_PATH):
            return
        try:
            with open(LEDGER_PATH, "r", encoding="utf-8") as fh:
                state = json.load(fh)
            with self.lock:
                self.algo_enabled = bool(state.get("algo_enabled", False))
                self.starting_capital_inr = float(state.get("starting_capital_inr", 100000.0))
                self.delta_cash_inr = float(state.get("delta_cash_inr", 50000.0))
                self.shark_cash_inr = float(state.get("shark_cash_inr", 50000.0))
                cfg = self._default_config()
                cfg.update(state.get("config") or {})
                self.config = cfg
                self.open_positions = list(state.get("open_positions") or [])
                self.closed_trades = list(state.get("closed_trades") or [])
            print(f"[INFO] Loaded paper_ledger.json (algo_enabled={self.algo_enabled}, open={len(self.open_positions)}, closed={len(self.closed_trades)})")
        except Exception as exc:
            print(f"[WARN] Could not load paper_ledger.json: {exc}")

    def _notify_async(self, msg: str) -> None:
        token = str(self.config.get("tg_bot_token") or "").strip()
        cid = str(self.config.get("tg_chat_id") or "").strip()
        if token and cid:
            threading.Thread(target=send_telegram_alert, args=(token, cid, msg), daemon=True).start()

    def reset(self, starting_capital_inr: float = 100000.0, save: bool = True) -> None:
        with self.lock:
            half = round(starting_capital_inr / 2.0, 2)
            self.algo_enabled = False
            self.starting_capital_inr = starting_capital_inr
            self.delta_cash_inr = half
            self.shark_cash_inr = half
            prev_relay = str(getattr(self, "config", {}).get("bybit_relay_url", "")).strip()
            self.config = self._default_config()
            if prev_relay:
                self.config["bybit_relay_url"] = prev_relay
            self.open_positions = []
            self.closed_trades = []
            if save:
                self._save_to_disk_locked()

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "assets", "min_return_pct", "max_open_trades", "liquidity_usage_pct",
                "min_qty", "max_alloc_pct", "delta_rate", "shark_rate", "fee_per_leg_usd",
                "scan_interval_sec", "tg_bot_token", "tg_chat_id", "bybit_relay_url",
            ):
                if k in updates and updates[k] is not None:
                    if k == "assets":
                        self.config[k] = str(updates[k]).upper()
                    elif k == "max_open_trades":
                        self.config[k] = max(1, int(updates[k]))
                    elif k == "scan_interval_sec":
                        self.config[k] = max(2.0, min(60.0, float(updates[k])))
                    elif k in ("tg_bot_token", "tg_chat_id", "bybit_relay_url"):
                        self.config[k] = str(updates[k]).strip()
                    else:
                        self.config[k] = float(updates[k])
            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])
            self._save_to_disk_locked()
            return dict(self.config)

    def _compute_mtm(self, pos: Dict[str, Any], cur_d_bid: float, cur_b_ask: float) -> Tuple[float, float]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]

        delta_mtm_inr = (cur_d_bid * qty * d_rate) - pos["buy_cost_inr"]
        shark_mtm_inr = pos["sell_credit_inr"] - (cur_b_ask * qty * s_rate)
        mtm_inr = delta_mtm_inr + shark_mtm_inr

        mtm_usd = (
            (cur_d_bid - pos["entry_buy_usd"]) * qty
            + (pos["entry_sell_usd"] - cur_b_ask) * qty
            - (pos["fee_per_leg_usd"] * 2 * qty)
        )
        return round(mtm_inr, 2), round(mtm_usd, 2)

    def _open_trade_locked(self, row: Dict[str, Any], qty: float, source_mode: str = "AUTO") -> Optional[Dict[str, Any]]:
        if qty <= 0:
            return None
        d_rate = float(self.config["delta_rate"])
        s_rate = float(self.config["shark_rate"])
        fee_leg = float(self.config["fee_per_leg_usd"])

        buy_price = float(row["buy_price"])
        sell_price = float(row["sell_price"])
        breakdown = compute_trade_breakdown(qty, buy_price, sell_price, d_rate, s_rate, fee_leg)

        buy_cost_inr = breakdown["buy_total_inr"]
        sell_credit_inr = breakdown["sell_net_inr"]
        margin_locked_inr = round(max(sell_price * qty * s_rate * 1.5, 500.0), 2)

        if buy_cost_inr > self.delta_cash_inr or margin_locked_inr > self.shark_cash_inr:
            return None

        self.delta_cash_inr = round(self.delta_cash_inr - buy_cost_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr - margin_locked_inr, 2)

        cur_d_bid = float(row.get("delta_bid") or buy_price)
        cur_b_ask = float(row.get("bybit_ask") or sell_price)

        pos: Dict[str, Any] = {
            "id": str(uuid.uuid4())[:8],
            "opened_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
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
            "expected_profit_usd": breakdown["net_profit_usd"],
            "expected_profit_inr": breakdown["net_profit_inr"],
            "fx_bonus_inr": breakdown["fx_bonus_inr"],
            "return_pct_entry": row["return_pct"],
            "liquidity_tier": row.get("liquidity_tier", "MODERATE"),
            "bottleneck_units": row.get("bottleneck_units", qty),
            "delta_rate": d_rate,
            "shark_rate": s_rate,
            "fee_per_leg_usd": fee_leg,
            "entry_fees_usd": breakdown["total_fees_usd"],
            "entry_fees_inr": breakdown["total_fees_inr"],
            "buy_cost_inr": buy_cost_inr,
            "sell_credit_inr": sell_credit_inr,
            "margin_locked_inr": margin_locked_inr,
            "current_delta_bid": cur_d_bid,
            "current_bybit_ask": cur_b_ask,
            "unrealized_inr": 0.0,
            "unrealized_usd": 0.0,
        }
        u_inr, u_usd = self._compute_mtm(pos, cur_d_bid, cur_b_ask)
        pos["unrealized_inr"] = u_inr
        pos["unrealized_usd"] = u_usd
        self.open_positions.append(pos)
        return pos

    def open_manual_trade(self, row: Dict[str, Any], qty: Optional[float] = None) -> Tuple[Optional[Dict[str, Any]], str]:
        with self.lock:
            use_qty = float(qty) if (qty is not None and float(qty) > 0) else float(row.get("suggested_qty") or 0.0)
            if use_qty <= 0:
                return None, "Insufficient liquidity or capital for minimum trade size."
            pos = self._open_trade_locked(row, use_qty, source_mode="MANUAL")
            if pos is None:
                return None, "Insufficient virtual cash/margin on Delta or CoinSwitch/Shark."
            self._save_to_disk_locked()
            return pos, "OK"

    def _close_position_locked(self, pos: Dict[str, Any], delta_exit_usd: float, shark_exit_usd: float, reason: str, exit_fee_legs: int = 1) -> Dict[str, Any]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        fee_leg = pos["fee_per_leg_usd"]

        delta_exit_fee_usd = (fee_leg * qty) if (exit_fee_legs >= 1 and delta_exit_usd > 0) else 0.0
        shark_exit_fee_usd = (fee_leg * qty) if (exit_fee_legs >= 2 and shark_exit_usd > 0) else 0.0

        delta_exit_fee_inr = delta_exit_fee_usd * d_rate
        shark_exit_fee_inr = shark_exit_fee_usd * s_rate

        delta_proceeds_inr = (delta_exit_usd * qty * d_rate) - delta_exit_fee_inr
        shark_buyback_inr = (shark_exit_usd * qty * s_rate) + shark_exit_fee_inr

        self.delta_cash_inr = round(self.delta_cash_inr + delta_proceeds_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr + pos["margin_locked_inr"] + pos["sell_credit_inr"] - shark_buyback_inr, 2)

        realized_inr = round((delta_proceeds_inr - pos["buy_cost_inr"]) + (pos["sell_credit_inr"] - shark_buyback_inr), 2)
        total_fees_usd = pos["entry_fees_usd"] + delta_exit_fee_usd + shark_exit_fee_usd
        realized_usd = round(
            (delta_exit_usd - pos["entry_buy_usd"]) * qty
            + (pos["entry_sell_usd"] - shark_exit_usd) * qty
            - total_fees_usd,
            2,
        )

        closed = {
            "id": pos["id"],
            "opened_at": pos["opened_at"],
            "closed_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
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
            "realized_usd": realized_usd,
            "realized_inr": realized_inr,
        }
        self.closed_trades.insert(0, closed)
        return closed

    def close_trade_by_id(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for idx, pos in enumerate(self.open_positions):
                if pos["id"] == trade_id:
                    self.open_positions.pop(idx)
                    closed = self._close_position_locked(
                        pos,
                        delta_exit_usd=float(pos.get("current_delta_bid") or pos["entry_buy_usd"]),
                        shark_exit_usd=float(pos.get("current_bybit_ask") or pos["entry_sell_usd"]),
                        reason="MANUAL_CLOSE",
                        exit_fee_legs=2,
                    )
                    self._save_to_disk_locked()
                    return closed
            return None

    def process_tick(
        self,
        delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
        bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
    ) -> None:
        now_utc = datetime.now(timezone.utc)
        with self.lock:
            changed = False
            remaining: List[Dict[str, Any]] = []
            for pos in self.open_positions:
                opt_code = "C" if pos["type"] == "CALL" else "P"
                key = (pos["asset"], opt_code, pos["expiry"], float(pos["strike"]))
                d_quote = delta_map.get(key)
                b_quote = bybit_map.get(key)

                cur_d_bid = d_quote["bid"] if d_quote and d_quote["bid"] > 0 else pos["current_delta_bid"]
                cur_b_ask = b_quote["ask"] if b_quote and b_quote["ask"] > 0 else pos["current_bybit_ask"]
                pos["current_delta_bid"] = cur_d_bid
                pos["current_bybit_ask"] = cur_b_ask

                expiry_dt = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                if now_utc >= expiry_dt:
                    spot = (b_quote or d_quote or {}).get("spot") or 0.0
                    intrinsic = 0.0
                    if spot > 0:
                        if pos["type"] == "CALL":
                            intrinsic = max(0.0, spot - pos["strike"])
                        else:
                            intrinsic = max(0.0, pos["strike"] - spot)
                    closed = self._close_position_locked(
                        pos,
                        delta_exit_usd=cur_d_bid,
                        shark_exit_usd=intrinsic,
                        reason="1:30PM_IST_EXPIRY",
                        exit_fee_legs=1,
                    )
                    changed = True
                    self._notify_async(
                        f"🏁 <b>Paper Trade Expired</b>\n{closed['asset']} {closed['expiry']} ${closed['strike']} {closed['type']}\nQty: {closed['qty']} | Realized: ₹{closed['realized_inr']} (${closed['realized_usd']})"
                    )
                else:
                    u_inr, u_usd = self._compute_mtm(pos, cur_d_bid, cur_b_ask)
                    pos["unrealized_inr"] = u_inr
                    pos["unrealized_usd"] = u_usd
                    remaining.append(pos)
            self.open_positions = remaining

            if not self.algo_enabled:
                if changed:
                    self._save_to_disk_locked()
                return
            if len(self.open_positions) >= int(self.config["max_open_trades"]):
                if changed:
                    self._save_to_disk_locked()
                return

            open_keys = {(p["asset"], p["type"], p["expiry"], float(p["strike"])) for p in self.open_positions}
            total_cap = self.delta_cash_inr + self.shark_cash_inr + sum(
                p["buy_cost_inr"] + p["margin_locked_inr"] for p in self.open_positions
            )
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
                fee_per_leg_usd=float(self.config["fee_per_leg_usd"]),
            )

            for row in candidates:
                if len(self.open_positions) >= int(self.config["max_open_trades"]):
                    break
                r_key = (row["asset"], row["type"], row["expiry"], float(row["strike"]))
                if r_key in open_keys:
                    continue
                if row["suggested_qty"] >= float(self.config["min_qty"]):
                    opened = self._open_trade_locked(row, row["suggested_qty"], source_mode="AUTO")
                    if opened:
                        open_keys.add(r_key)
                        changed = True
                        self._notify_async(
                            f"⚡ <b>24/7 Paper Algo Opened</b>\n{opened['asset']} {opened['expiry']} ${opened['strike']} {opened['type']}\nQty: {opened['qty']} | Return: {opened['return_pct_entry']}%\nBuy Delta: ${opened['entry_buy_usd']} | Sell CS: ${opened['entry_sell_usd']}"
                        )
            if changed:
                self._save_to_disk_locked()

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
                "config": dict(self.config),
                "open_positions": list(self.open_positions),
                "closed_trades": list(self.closed_trades[:50]),
                "last_bg_tick_utc": self.last_bg_tick_utc,
                "bg_ticks_count": self.bg_ticks_count,
                "ledger_saved": os.path.exists(LEDGER_PATH),
            }


PAPER_ENGINE = PaperTradingEngine()
BG_STOP_EVENT = threading.Event()


def _background_algo_loop() -> None:
    while not BG_STOP_EVENT.is_set():
        interval = 5.0
        try:
            with PAPER_ENGINE.lock:
                should_run = PAPER_ENGINE.algo_enabled or len(PAPER_ENGINE.open_positions) > 0
                interval = float(PAPER_ENGINE.config.get("scan_interval_sec", 5.0))
            if should_run:
                _run_market_fetch("ALL", 50.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True)
                PAPER_ENGINE.last_bg_tick_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
                PAPER_ENGINE.bg_ticks_count += 1
        except Exception as exc:
            print(f"[WARN] Background algo tick error: {exc}")
        BG_STOP_EVENT.wait(timeout=max(2.0, min(60.0, interval)))


@asynccontextmanager
async def lifespan(_app: FastAPI):
    t = threading.Thread(target=_background_algo_loop, daemon=True)
    t.start()
    yield
    BG_STOP_EVENT.set()


app = FastAPI(title="Gold Detector v6 — 24/7 Scanner & Paper Algo", lifespan=lifespan)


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
        fee_per_leg_usd=float(cfg["fee_per_leg_usd"]),
    )

    return {
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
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
    only_liquid: bool = Query(default=True),
) -> JSONResponse:
    return JSONResponse(_run_market_fetch(asset.upper(), min_return, option_type, direction, only_liquid))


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


@app.post("/api/paper/reset")
def reset_paper_account(payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    cap = safe_float(payload.get("starting_capital_inr"), 100000.0)
    PAPER_ENGINE.reset(starting_capital_inr=max(1000.0, cap))
    return JSONResponse({"ok": True, "paper": PAPER_ENGINE.snapshot()})


@app.post("/api/paper/test_telegram")
def test_telegram_route(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok, msg = send_telegram_alert(
        str(payload.get("tg_bot_token") or ""),
        str(payload.get("tg_chat_id") or ""),
        "✅ <b>Gold Detector v6</b>: 24/7 Paper Algo Telegram alerts are connected!",
    )
    return JSONResponse({"ok": ok, "message": msg})


@app.post("/api/relay")
def save_relay_route(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    relay = str(payload.get("relay_url") or "").strip()
    PAPER_ENGINE.update_config({"bybit_relay_url": relay})
    with BYBIT_CACHE_LOCK:
        BYBIT_COIN_CACHE.clear()
    return JSONResponse({"ok": True, "relay_url": relay})


@app.get("/api/paper/export")
def export_paper_csv() -> PlainTextResponse:
    snap = PAPER_ENGINE.snapshot()
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["ID", "Opened At", "Closed At", "Reason", "Mode", "Asset", "Type", "Strike", "Expiry", "Qty", "Entry Buy ($)", "Entry Sell ($)", "Exit Delta ($)", "Exit Shark ($)", "Total Fees ($)", "Realized ($)", "Realized (INR)"])
    for t in snap["closed_trades"]:
        writer.writerow([
            t["id"], t["opened_at"], t["closed_at"], t["reason"], t["mode"], t["asset"], t["type"],
            t["strike"], t["expiry"], t["qty"], t["entry_buy_usd"], t["entry_sell_usd"],
            t["exit_delta_usd"], t["exit_shark_usd"], t.get("total_fees_usd", 0), t["realized_usd"], t["realized_inr"],
        ])
    return PlainTextResponse(output.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=paper_trades.csv"})


SHARED_CSS = """
  :root {
    --bg: #0b0f17; --card: #131a26; --border: #232d40; --text: #e6edf7;
    --muted: #8b9bb4; --gold: #f5b731; --green: #22c55e; --red: #ef4444; --blue: #3b82f6;
  }
  * { box-sizing: border-box; }
  body { margin: 0; padding: 18px; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); }
  .container { max-width: 1440px; margin: 0 auto; }
  header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px; margin-bottom: 16px; padding-bottom: 12px; border-bottom: 1px solid var(--border); }
  h1 { margin: 0; font-size: 20px; display: flex; align-items: center; gap: 10px; }
  .nav { display: flex; gap: 8px; }
  .nav a { text-decoration: none; color: var(--muted); border: 1px solid var(--border); background: #0e1420; padding: 7px 14px; border-radius: 7px; font-size: 13px; font-weight: 600; }
  .nav a.active { background: var(--gold); color: #111; border-color: var(--gold); }
  .status { font-size: 12.5px; color: var(--muted); display: flex; gap: 14px; align-items: center; }
  .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--green); display: inline-block; }
  .dot.paused { background: var(--muted); }
  .card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 15px; margin-bottom: 16px; }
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
        </div>
      </div>
      <div class="status">
        <span><span id="liveDot" class="dot"></span> <span id="statusText">Live (1s)</span></span>
        <span id="metaStats">Contracts: —</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>
    <div id="relayBox" style="display:none; background:rgba(59,130,246,0.12); border:1px solid #3b82f6; color:#bfdbfe; padding:12px; border-radius:8px; margin-bottom:12px; font-size:13px;">
      <strong>Bybit 403 Fix — Paste Your Cloudflare Worker Relay URL:</strong>
      <div style="display:flex; gap:8px; margin-top:8px; flex-wrap:wrap;">
        <input id="relayUrlInput" type="text" placeholder="https://your-worker.workers.dev/" style="flex:1; min-width:240px;" />
        <button id="saveRelayBtn" class="primary" type="button">Save & Retry</button>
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
          <button id="refreshNow" class="primary">Scan Now</button>
        </div>

        <div style="overflow-x: auto;">
          <table>
            <thead>
              <tr>
                <th>Asset</th><th>Type</th><th>Strike</th><th>Expiry</th>
                <th>Buy ($)</th><th>Sell ($)</th><th>Spread ($)</th><th>Return</th>
                <th>Book (D / B)</th><th>Algo Size</th><th>Action</th>
              </tr>
            </thead>
            <tbody id="tableBody">
              <tr><td colspan="11" style="text-align:center; color: var(--muted);">Loading live option chains...</td></tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <h3 style="margin-top:0; font-size:16px;">Step-by-Step Math ($ USD & ₹ INR)</h3>
        <div class="field" style="margin-bottom:10px;">
          <label>Selected Contract</label>
          <div id="calcContract" style="font-size:13px; color:var(--gold); font-weight:600;">Click any row in the table</div>
        </div>
        <div class="controls" style="margin-bottom:8px;">
          <div class="field" style="flex:1;"><label id="calcQtyLabel">Quantity (BTC)</label><input id="calcQty" type="number" value="0.50" step="0.01" min="0.01" /></div>
          <div class="field" style="flex:1;"><label>Fee ($ / unit / leg)</label><input id="calcFee" type="number" value="1.5" step="0.5" min="0" /></div>
        </div>
        <div class="controls" style="margin-bottom:8px;">
          <div class="field" style="flex:1;"><label>Delta Rate (₹/USD)</label><input id="deltaRate" type="number" value="85" step="0.5" /></div>
          <div class="field" style="flex:1;"><label>Shark / CoinSwitch (₹)</label><input id="sharkRate" type="number" value="102" step="0.5" /></div>
        </div>
        <div class="controls" style="margin-bottom:8px;">
          <div class="field" style="flex:1;"><label>Buy Price ($)</label><input id="calcBuy" type="number" value="35" step="0.5" /></div>
          <div class="field" style="flex:1;"><label>Sell Price ($)</label><input id="calcSell" type="number" value="70" step="0.5" /></div>
        </div>

        <div style="display:flex; justify-content:space-between; font-size:12.5px; background:#0e1420; padding:8px 10px; border-radius:6px; border:1px solid var(--border); margin-bottom:8px;">
          <span>Delta Lots: <strong id="outDeltaLots">500</strong></span>
          <span>CoinSwitch Lots: <strong id="outCsLots">50</strong></span>
        </div>

        <table class="math-table">
          <thead>
            <tr><th>Step</th><th>Dollar ($)</th><th>INR (₹)</th></tr>
          </thead>
          <tbody>
            <tr>
              <td><strong>1. Buy on Delta</strong><span class="formula-hint" id="hintBuy">0.50 × $35 × ₹85</span></td>
              <td id="mBuyUsd">-$17.50</td>
              <td id="mBuyInr">-₹1,488</td>
            </tr>
            <tr>
              <td><strong>2. Sell on CoinSwitch/Shark</strong><span class="formula-hint" id="hintSell">0.50 × $70 × ₹102</span></td>
              <td id="mSellUsd">+$35.00</td>
              <td id="mSellInr">+₹3,570</td>
            </tr>
            <tr>
              <td><strong>3. Entry Fees (Both Legs)</strong><span class="formula-hint" id="hintFees">Delta ₹85 + CS ₹102</span></td>
              <td id="mFeeUsd" style="color:var(--red);">-$1.50</td>
              <td id="mFeeInr" style="color:var(--red);">-₹140</td>
            </tr>
            <tr>
              <td><strong>4. Pure Price Spread</strong><span class="formula-hint">(Sell − Buy) × Qty</span></td>
              <td id="mSpreadUsd">+$17.50</td>
              <td id="mSpreadInr">+₹1,488</td>
            </tr>
            <tr>
              <td><strong>5. FX Bonus (₹102 vs ₹85)</strong><span class="formula-hint">Extra ₹17/USD on sell leg</span></td>
              <td>—</td>
              <td id="mFxBonus" style="color:var(--gold);">+₹582</td>
            </tr>
            <tr style="font-size:14px; background:rgba(34,197,94,0.08);">
              <td><strong>NET PROFIT (After Fees)</strong><span class="formula-hint">Step 2 − Step 1 − Step 3</span></td>
              <td id="mNetUsd" style="color:var(--green); font-weight:700;">+$16.00</td>
              <td id="mNetInr" style="color:var(--green); font-weight:700;">+₹1,942</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>

  <script>
    let autoRefresh = true;
    let timer = null;
    let selectedAsset = "BTC";
    let latestRows = [];

    function deltaMultiplierFor(a) {{ return a === "BTC" ? 1000 : 100; }}
    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function tierClass(t) {{ return t === "GOOD" ? "tier-good" : (t === "MODERATE" ? "tier-mod" : "tier-thin"); }}
    function fmtSignedUsd(v) {{ return (v >= 0 ? "+$" : "-$") + Math.abs(v).toFixed(2); }}
    function fmtSignedInr(v) {{ return (v >= 0 ? "+₹" : "-₹") + Math.abs(Math.round(v)).toLocaleString(); }}

    function updateCalc() {{
      const qty = parseFloat(document.getElementById("calcQty").value) || 0;
      const fee = parseFloat(document.getElementById("calcFee").value) || 0;
      const dRate = parseFloat(document.getElementById("deltaRate").value) || 85;
      const sRate = parseFloat(document.getElementById("sharkRate").value) || 102;
      const buy = parseFloat(document.getElementById("calcBuy").value) || 0;
      const sell = parseFloat(document.getElementById("calcSell").value) || 0;

      const deltaLots = Math.round(qty * deltaMultiplierFor(selectedAsset));
      const csLots = Math.round(deltaLots / 10);

      const buyUsd = buy * qty;
      const sellUsd = sell * qty;
      const feeDeltaUsd = fee * qty;
      const feeSharkUsd = fee * qty;
      const totalFeeUsd = feeDeltaUsd + feeSharkUsd;
      const spreadUsd = sellUsd - buyUsd;
      const netUsd = spreadUsd - totalFeeUsd;

      const buyInr = buyUsd * dRate;
      const sellInr = sellUsd * sRate;
      const totalFeeInr = (feeDeltaUsd * dRate) + (feeSharkUsd * sRate);
      const spreadAtBaseInr = spreadUsd * dRate;
      const fxBonusInr = (sellUsd - feeSharkUsd) * (sRate - dRate);
      const netInr = (sellInr - feeSharkUsd * sRate) - (buyInr + feeDeltaUsd * dRate);

      document.getElementById("calcQtyLabel").textContent = "Quantity (" + selectedAsset + ")";
      document.getElementById("outDeltaLots").textContent = deltaLots.toLocaleString();
      document.getElementById("outCsLots").textContent = csLots.toLocaleString();

      document.getElementById("hintBuy").textContent = `${{qty}} × $${{buy}} × ₹${{dRate}}`;
      document.getElementById("hintSell").textContent = `${{qty}} × $${{sell}} × ₹${{sRate}}`;
      document.getElementById("hintFees").textContent = `$${{feeDeltaUsd.toFixed(2)}}×₹${{dRate}} + $${{feeSharkUsd.toFixed(2)}}×₹${{sRate}}`;

      document.getElementById("mBuyUsd").textContent = "-$" + buyUsd.toFixed(2);
      document.getElementById("mBuyInr").textContent = "-₹" + Math.round(buyInr).toLocaleString();
      document.getElementById("mSellUsd").textContent = "+$" + sellUsd.toFixed(2);
      document.getElementById("mSellInr").textContent = "+₹" + Math.round(sellInr).toLocaleString();
      document.getElementById("mFeeUsd").textContent = "-$" + totalFeeUsd.toFixed(2);
      document.getElementById("mFeeInr").textContent = "-₹" + Math.round(totalFeeInr).toLocaleString();
      document.getElementById("mSpreadUsd").textContent = fmtSignedUsd(spreadUsd);
      document.getElementById("mSpreadInr").textContent = fmtSignedInr(spreadAtBaseInr);
      document.getElementById("mFxBonus").textContent = fmtSignedInr(fxBonusInr);

      const netUsdEl = document.getElementById("mNetUsd");
      const netInrEl = document.getElementById("mNetInr");
      netUsdEl.textContent = fmtSignedUsd(netUsd);
      netInrEl.textContent = fmtSignedInr(netInr);
      netUsdEl.style.color = netUsd >= 0 ? "var(--green)" : "var(--red)";
      netInrEl.style.color = netInr >= 0 ? "var(--green)" : "var(--red)";
    }}

    async function fetchScan() {{
      const asset = document.getElementById("assetFilter").value;
      const minReturn = document.getElementById("minReturn").value || 0;
      const optionType = document.getElementById("optionType").value;
      const direction = document.getElementById("direction").value;
      const onlyLiquid = document.getElementById("onlyLiquid").value;

      try {{
        const res = await fetch(`/api/scan?asset=${{encodeURIComponent(asset)}}&min_return=${{encodeURIComponent(minReturn)}}&option_type=${{optionType}}&direction=${{direction}}&only_liquid=${{onlyLiquid}}`);
        const data = await res.json();

        const errBanner = document.getElementById("errorBanner");
        if (data.errors && data.errors.length > 0) {{
          errBanner.style.display = "block";
          errBanner.textContent = data.errors.join(" | ");
          const joined = data.errors.join(" ");
          if (joined.includes("403") || joined.includes("451")) {{
            document.getElementById("relayBox").style.display = "block";
          }}
        }} else {{
          errBanner.style.display = "none";
          document.getElementById("relayBox").style.display = "none";
        }}

        document.getElementById("metaStats").textContent =
          `Delta: ${{data.delta_contracts}} | Bybit: ${{data.bybit_contracts}} | Matches: ${{data.matched_opportunities}} (${{data.latency_ms}}ms)`;
        document.getElementById("lastUpdate").textContent = data.timestamp_utc;

        latestRows = data.rows || [];
        const tbody = document.getElementById("tableBody");
        if (latestRows.length === 0) {{
          tbody.innerHTML = `<tr><td colspan="11" style="text-align:center; color: var(--muted);">No opportunities matching Min Return ≥ ${{minReturn}}%. Lower Min Return to 0% to inspect live spreads.</td></tr>`;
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
    ["assetFilter", "minReturn", "optionType", "direction", "onlyLiquid"].forEach(id => {{
      document.getElementById(id).addEventListener("change", fetchScan);
    }});
    ["calcQty", "calcFee", "deltaRate", "sharkRate", "calcBuy", "calcSell"].forEach(id => {{
      document.getElementById(id).addEventListener("input", updateCalc);
    }});

    updateCalc();
    document.getElementById("saveRelayBtn").addEventListener("click", async () => {{
      const relay_url = document.getElementById("relayUrlInput").value.trim();
      if (!relay_url) return;
      await fetch("/api/relay", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{relay_url}})
      }});
      fetchScan();
    }});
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
        </div>
      </div>
      <div class="status">
        <span><span class="dot"></span> 24/7 Server Loop: <strong id="bgLoopStatus" style="color:var(--green);">ACTIVE</strong></span>
        <span id="ledgerBadge">Ledger: Ready</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>

    <div class="card">
      <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:12px;">
        <h3 style="margin:0; font-size:16px;">Paper Trading Algo Controls <span style="font-size:12px; color:var(--muted); font-weight:400;">(Shows both ₹ INR & $ USD)</span></h3>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button id="toggleAlgoBtn">Start Paper Algo: OFF</button>
          <button id="saveAlgoBtn" class="primary">Apply Settings</button>
          <button id="exportCsvBtn">Export CSV</button>
          <button id="resetPaperBtn" class="danger">Reset ₹1,00,000</button>
        </div>
      </div>

      <div class="kpi-grid">
        <div class="kpi">
          <div class="kpi-label">Total Equity</div>
          <div class="kpi-val" id="kpiEquityInr">₹1,00,000</div>
          <div class="kpi-sub" id="kpiEquityUsd">~$1,069.52</div>
        </div>
        <div class="kpi">
          <div class="kpi-label">Delta / CoinSwitch Cash</div>
          <div class="kpi-val" id="kpiCashInr" style="font-size:14px;">₹50,000 / ₹50,000</div>
          <div class="kpi-sub" id="kpiCashUsd">$588.24 / $490.20</div>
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

      <div class="controls" style="margin-bottom:0;">
        <div class="field"><label>Algo Assets</label>
          <select id="algoAssets">
            <option value="ALL">All (BTC + ETH + Gold)</option>
            <option value="BTC">BTC Only</option>
            <option value="ETH">ETH Only</option>
            <option value="XAUT">Gold (XAUT) Only</option>
          </select>
        </div>
        <div class="field"><label>Min Return (%)</label><input id="algoMinReturn" type="number" value="50" step="5" style="width:90px;" /></div>
        <div class="field"><label>Book Usage (%)</label><input id="algoLiqPct" type="number" value="50" step="5" min="5" max="100" style="width:90px;" /></div>
        <div class="field"><label>Max Cap / Trade (%)</label><input id="algoMaxAlloc" type="number" value="20" step="5" min="5" max="100" style="width:95px;" /></div>
        <div class="field"><label>Max Open Trades</label><input id="algoMaxTrades" type="number" value="3" min="1" max="20" style="width:80px;" /></div>
        <div class="field"><label>Min Lot Size</label><input id="algoMinQty" type="number" value="0.01" step="0.01" min="0.01" style="width:80px;" /></div>
        <div class="field"><label>Delta (₹/USD)</label><input id="algoDeltaRate" type="number" value="85" step="0.5" style="width:80px;" /></div>
        <div class="field"><label>Shark/CS (₹)</label><input id="algoSharkRate" type="number" value="102" step="0.5" style="width:80px;" /></div>
        <div class="field"><label>Fee ($/leg)</label><input id="algoFee" type="number" value="1.5" step="0.5" min="0" style="width:80px;" /></div>
        <div class="field"><label>24/7 Scan (sec)</label><input id="algoInterval" type="number" value="5" step="1" min="2" max="60" style="width:95px;" /></div>
        <div class="field"><label>Telegram Bot Token (Optional)</label><input id="algoTgToken" type="password" placeholder="123456:ABC..." style="width:170px;" /></div>
        <div class="field"><label>Telegram Chat ID</label><input id="algoTgChat" type="text" placeholder="e.g. 987654321" style="width:125px;" /></div>
        <div class="field"><label>&nbsp;</label><button id="testTgBtn" type="button">Test Telegram</button></div>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Open Paper Positions (USD & INR Breakdown)</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Asset</th><th>Contract</th><th>Qty (D / CS Lots)</th>
              <th>Buy Cost (Delta)</th><th>Sell Credit (CS/Shark)</th><th>Margin Locked</th>
              <th>Live (D Bid / B Ask)</th><th>Unrealized P&L ($ | ₹)</th><th>Action</th>
            </tr>
          </thead>
          <tbody id="openBody"><tr><td colspan="9" style="color:var(--muted); text-align:center;">No open paper positions.</td></tr></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Closed Paper Trades Ledger (USD & INR)</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Closed At</th><th>Asset</th><th>Contract</th><th>Qty</th><th>Reason</th>
              <th>Entry (Buy / Sell)</th><th>Exit (Delta / Shark)</th><th>Fees ($)</th><th>Realized P&L ($ | ₹)</th>
            </tr>
          </thead>
          <tbody id="closedBody"><tr><td colspan="9" style="color:var(--muted); text-align:center;">No closed paper trades yet.</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <script>
    let algoEnabled = false;
    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function fmtUsd(v) {{ return (v >= 0 ? "+$" : "-$") + Math.abs(v).toFixed(2); }}
    function fmtInr(v) {{ return (v >= 0 ? "+₹" : "-₹") + Math.abs(Math.round(v)).toLocaleString(); }}

    function renderPaper(p) {{
      if (!p) return;
      algoEnabled = !!p.algo_enabled;
      const btn = document.getElementById("toggleAlgoBtn");
      btn.textContent = algoEnabled ? "Start Paper Algo: ON" : "Start Paper Algo: OFF";
      btn.className = algoEnabled ? "toggle-on" : "";
      document.getElementById("ledgerBadge").textContent = p.ledger_saved ? "Ledger: Saved on Disk" : "Ledger: Memory";
      if (p.config && !window._cfgInitialized) {{
        window._cfgInitialized = true;
        document.getElementById("algoAssets").value = p.config.assets || "ALL";
        document.getElementById("algoMinReturn").value = p.config.min_return_pct ?? 50;
        document.getElementById("algoLiqPct").value = p.config.liquidity_usage_pct ?? 50;
        document.getElementById("algoMaxAlloc").value = p.config.max_alloc_pct ?? 20;
        document.getElementById("algoMaxTrades").value = p.config.max_open_trades ?? 3;
        document.getElementById("algoMinQty").value = p.config.min_qty ?? 0.01;
        document.getElementById("algoDeltaRate").value = p.config.delta_rate ?? 85;
        document.getElementById("algoSharkRate").value = p.config.shark_rate ?? 102;
        document.getElementById("algoFee").value = p.config.fee_per_leg_usd ?? 1.5;
        document.getElementById("algoInterval").value = p.config.scan_interval_sec ?? 5;
        document.getElementById("algoTgToken").value = p.config.tg_bot_token || "";
        document.getElementById("algoTgChat").value = p.config.tg_chat_id || "";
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

      const openBody = document.getElementById("openBody");
      if (!p.open_positions || p.open_positions.length === 0) {{
        openBody.innerHTML = '<tr><td colspan="9" style="color:var(--muted); text-align:center;">No open paper positions. Turn on Paper Algo or send a trade from the Live Scanner page.</td></tr>';
      }} else {{
        openBody.innerHTML = p.open_positions.map(pos => `
          <tr>
            <td class="${{assetClass(pos.asset)}}">${{pos.asset}}</td>
            <td>${{pos.expiry}} $${{pos.strike}} ${{pos.type}}</td>
            <td>${{pos.qty}} (${{pos.delta_lots}} / ${{pos.cs_lots}})</td>
            <td>$${{pos.entry_buy_usd}} <span style="color:var(--muted);">(₹${{Math.round(pos.buy_cost_inr).toLocaleString()}})</span></td>
            <td>$${{pos.entry_sell_usd}} <span style="color:var(--muted);">(₹${{Math.round(pos.sell_credit_inr).toLocaleString()}})</span></td>
            <td>₹${{Math.round(pos.margin_locked_inr).toLocaleString()}}</td>
            <td>$${{Number(pos.current_delta_bid).toFixed(2)}} / $${{Number(pos.current_bybit_ask).toFixed(2)}}</td>
            <td style="color:${{pos.unrealized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">
              ${{fmtUsd(pos.unrealized_usd)}} | ${{fmtInr(pos.unrealized_inr)}}
            </td>
            <td><button class="mini danger" onclick="closePaper('${{pos.id}}')">Close</button></td>
          </tr>
        `).join("");
      }}

      const closedBody = document.getElementById("closedBody");
      if (!p.closed_trades || p.closed_trades.length === 0) {{
        closedBody.innerHTML = '<tr><td colspan="9" style="color:var(--muted); text-align:center;">No closed paper trades yet.</td></tr>';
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
            <td style="color:${{t.realized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">
              ${{fmtUsd(t.realized_usd)}} | ${{fmtInr(t.realized_inr)}}
            </td>
          </tr>
        `).join("");
      }}
    }}

    async function tickPaper() {{
      try {{
        const res = await fetch("/api/paper/tick");
        const data = await res.json();
        document.getElementById("lastUpdate").textContent = data.timestamp_utc;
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
      }}
    }}

    async function closePaper(id) {{
      const res = await fetch("/api/paper/close/" + encodeURIComponent(id), {{method: "POST"}});
      const data = await res.json();
      renderPaper(data.paper);
    }}

    async function pushAlgoConfig(toggleState) {{
      const payload = {{
        algo_enabled: toggleState !== undefined ? toggleState : algoEnabled,
        assets: document.getElementById("algoAssets").value,
        min_return_pct: parseFloat(document.getElementById("algoMinReturn").value) || 50,
        liquidity_usage_pct: parseFloat(document.getElementById("algoLiqPct").value) || 50,
        max_alloc_pct: parseFloat(document.getElementById("algoMaxAlloc").value) || 20,
        max_open_trades: parseInt(document.getElementById("algoMaxTrades").value) || 3,
        min_qty: parseFloat(document.getElementById("algoMinQty").value) || 0.01,
        delta_rate: parseFloat(document.getElementById("algoDeltaRate").value) || 85,
        shark_rate: parseFloat(document.getElementById("algoSharkRate").value) || 102,
        fee_per_leg_usd: parseFloat(document.getElementById("algoFee").value) || 1.5,
        scan_interval_sec: parseFloat(document.getElementById("algoInterval").value) || 5,
        tg_bot_token: document.getElementById("algoTgToken").value.trim(),
        tg_chat_id: document.getElementById("algoTgChat").value.trim(),
      }};
      const res = await fetch("/api/paper/config", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify(payload)
      }});
      const data = await res.json();
      renderPaper(data.paper);
    }}

    document.getElementById("testTgBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/paper/test_telegram", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{
          tg_bot_token: document.getElementById("algoTgToken").value.trim(),
          tg_chat_id: document.getElementById("algoTgChat").value.trim(),
        }})
      }});
      const data = await res.json();
      alert(data.ok ? "Telegram test sent!" : ("Telegram error: " + data.message));
    }});
    document.getElementById("toggleAlgoBtn").addEventListener("click", () => pushAlgoConfig(!algoEnabled));
    document.getElementById("saveAlgoBtn").addEventListener("click", () => pushAlgoConfig(algoEnabled));
    document.getElementById("exportCsvBtn").addEventListener("click", () => {{ window.location.href = "/api/paper/export"; }});
    document.getElementById("resetPaperBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/paper/reset", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{starting_capital_inr: 100000}})}});
      const data = await res.json();
      renderPaper(data.paper);
    }});

    tickPaper();
    setInterval(tickPaper, 1000);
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


if __name__ == "__main__":
    print("Starting Gold Detector v6 (Scanner: http://localhost:8000 | Paper Algo: http://localhost:8000/paper) ...")
    uvicorn.run(app, host="0.0.0.0", port=8000)
