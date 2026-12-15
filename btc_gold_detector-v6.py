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

import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
import csv
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import io
import math
import re
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
import uuid

from fastapi import Body, Cookie, FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
import requests
import uvicorn

IST_TZ = timezone(timedelta(hours=5, minutes=30))
DELTA_TICKERS_URL = "https://api.india.delta.exchange/v2/tickers"
BYBIT_TICKERS_URL = "https://blue-frog-fe85.nikunjweb1.workers.dev/"
BYBIT_TICKERS_URLS = [
    BYBIT_TICKERS_URL,
    "https://api.bybit.com/v5/market/tickers",
]

BASE_DIR = Path.home()
LEDGER_PATH = BASE_DIR / "paper_ledger.json"
VAULT_PATH = BASE_DIR / "live_vault.json"

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json"})


def now_ist() -> datetime:
    return datetime.now(IST_TZ)


def now_ist_str() -> str:
    return now_ist().strftime("%Y-%m-%d %H:%M:%S IST")


def now_ist_short() -> str:
    return now_ist().strftime("%H:%M:%S")


def _atomic_write_json(path: Path, data: Any) -> None:
    tmp = path.with_suffix(".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp, path)


_BYBIT_CACHE_LOCK = threading.Lock()
_BYBIT_COIN_CACHE: Dict[str, Dict[str, Any]] = {}
_CUSTOM_BYBIT_RELAY = BYBIT_TICKERS_URL


def get_bybit_relay() -> str:
    return _CUSTOM_BYBIT_RELAY


def set_bybit_relay(url: str) -> None:
    global _CUSTOM_BYBIT_RELAY
    _CUSTOM_BYBIT_RELAY = (url or "").strip() or BYBIT_TICKERS_URL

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


def fetch_bybit_options_for_coin(base_coin: str, timeout: float = 5.0) -> Dict[Tuple[str, str, str, float], Dict[str, Any]]:
    now = time.time()
    with _BYBIT_CACHE_LOCK:
        cached = _BYBIT_COIN_CACHE.get(base_coin)
        if cached and (now - cached["ts"]) < 2.5:
            return dict(cached["data"])

    params = {"category": "option", "baseCoin": base_coin}
    relay = get_bybit_relay()
    candidate_urls = []
    for u in ([relay] if relay else []) + BYBIT_TICKERS_URLS:
        if u and u not in candidate_urls:
            candidate_urls.append(u)

    last_exc: Optional[Exception] = None
    payload: Any = None
    for url in candidate_urls:
        try:
            resp = SESSION.get(url, params=params, timeout=timeout)
            if resp.status_code in (403, 429, 451, 502, 503):
                last_exc = RuntimeError(f"HTTP {resp.status_code} from {url}")
                continue
            resp.raise_for_status()
            payload = resp.json()
            if isinstance(payload, dict) and payload.get("retCode", 0) != 0:
                last_exc = RuntimeError(f"Bybit ({base_coin}) retCode={payload.get('retCode')} retMsg={payload.get('retMsg')}")
                payload = None
                continue
            break
        except Exception as exc:
            last_exc = exc
            payload = None

    if payload is None:
        with _BYBIT_CACHE_LOCK:
            cached = _BYBIT_COIN_CACHE.get(base_coin)
            if cached and (now - cached["ts"]) < 25.0:
                return dict(cached["data"])
        raise RuntimeError(str(last_exc or f"Bybit ({base_coin}) failed"))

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

    with _BYBIT_CACHE_LOCK:
        _BYBIT_COIN_CACHE[base_coin] = {"ts": time.time(), "data": dict(parsed)}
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


def _append_trade_history_point(
    hist: List[Dict[str, Any]],
    ts_str: str,
    t_short: str,
    epoch: float,
    pnl_inr: float,
    pnl_usd: float,
    delta_price: float,
    bybit_price: float,
    spot: float,
    force: bool = False,
) -> bool:
    pt = {
        "ts": ts_str,
        "t": t_short,
        "epoch": round(epoch, 2),
        "pnl_inr": round(pnl_inr, 2),
        "pnl_usd": round(pnl_usd, 2),
        "delta_price": round(delta_price, 4),
        "bybit_price": round(bybit_price, 4),
        "spot": round(spot, 2),
    }
    if force or not hist:
        hist.append(pt)
        added = True
    else:
        last = hist[-1]
        dt = epoch - float(last.get("epoch") or 0.0)
        dpnl = abs(pnl_inr - float(last.get("pnl_inr") or 0.0))
        dd = abs(delta_price - float(last.get("delta_price") or 0.0))
        db = abs(bybit_price - float(last.get("bybit_price") or 0.0))
        if dt >= 10.0 or dpnl >= 25.0 or dd >= 0.5 or db >= 0.5:
            hist.append(pt)
            added = True
        else:
            added = False

    if added and len(hist) > 2000:
        # Preserve entry (0), MFE, MAE, and latest points while thinning oldest half
        max_idx = max(range(len(hist)), key=lambda i: hist[i]["pnl_inr"])
        min_idx = min(range(len(hist)), key=lambda i: hist[i]["pnl_inr"])
        keep_special = {0, max_idx, min_idx, len(hist) - 1}
        half = len(hist) // 2
        compacted = [
            hist[i] for i in range(half)
            if (i % 2 == 0) or (i in keep_special)
        ] + hist[half:]
        hist[:] = compacted
    return added


class PaperTradingEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.last_disk_save_epoch = 0.0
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
            "telegram_bot_token": "",
            "telegram_chat_id": "",
        }

    def _load_from_disk(self) -> None:
        if not LEDGER_PATH.exists():
            return
        try:
            data = json.loads(LEDGER_PATH.read_text(encoding="utf-8"))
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
                if data.get("bybit_relay"):
                    set_bybit_relay(str(data["bybit_relay"]))
                for p in self.open_positions:
                    p.setdefault("pnl_history", [])
                    p.setdefault("notes", "")
                    p.setdefault("max_profit_inr", p.get("unrealized_inr", 0.0))
                    p.setdefault("max_profit_usd", p.get("unrealized_usd", 0.0))
                    p.setdefault("max_profit_at", p.get("opened_at", ""))
                    p.setdefault("max_dd_inr", p.get("unrealized_inr", 0.0))
                    p.setdefault("max_dd_usd", p.get("unrealized_usd", 0.0))
                    p.setdefault("max_dd_at", p.get("opened_at", ""))
                for t in self.closed_trades:
                    t.setdefault("pnl_history", [])
                    t.setdefault("notes", "")
        except Exception:
            pass

    def _save_to_disk_locked(self) -> None:
        try:
            payload = {
                "saved_at": now_ist_str(),
                "algo_enabled": self.algo_enabled,
                "starting_capital_inr": self.starting_capital_inr,
                "delta_cash_inr": self.delta_cash_inr,
                "shark_cash_inr": self.shark_cash_inr,
                "config": self.config,
                "bybit_relay": get_bybit_relay(),
                "open_positions": self.open_positions,
                "closed_trades": self.closed_trades[:2000],
            }
            _atomic_write_json(LEDGER_PATH, payload)
            self.last_disk_save_epoch = time.time()
        except Exception:
            pass

    def save_relay(self, url: str) -> None:
        set_bybit_relay(url)
        with self.lock:
            self._save_to_disk_locked()

    def _send_telegram(self, msg: str) -> Tuple[bool, str]:
        token = str(self.config.get("telegram_bot_token") or "").strip()
        chat_id = str(self.config.get("telegram_chat_id") or "").strip()
        if not token or not chat_id:
            return False, "Telegram token/chat_id not configured"
        try:
            r = requests.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                json={"chat_id": chat_id, "text": msg, "parse_mode": "HTML"},
                timeout=5.0,
            )
            if r.status_code == 200:
                return True, "Sent"
            return False, f"HTTP {r.status_code}: {r.text[:120]}"
        except Exception as exc:
            return False, str(exc)

    def reset(self, starting_capital_inr: float = 100000.0, save: bool = True) -> None:
        with self.lock:
            half = round(starting_capital_inr / 2.0, 2)
            self.algo_enabled = False
            self.starting_capital_inr = starting_capital_inr
            self.delta_cash_inr = half
            self.shark_cash_inr = half
            self.config = self._default_config()
            self.open_positions = []
            self.closed_trades = []
            if save:
                self._save_to_disk_locked()

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "assets", "min_return_pct", "max_open_trades", "liquidity_usage_pct",
                "min_qty", "max_alloc_pct", "delta_rate", "shark_rate", "fee_per_leg_usd",
                "scan_interval_sec", "telegram_bot_token", "telegram_chat_id",
            ):
                if k in updates and updates[k] is not None:
                    if k == "assets":
                        self.config[k] = str(updates[k]).upper()
                    elif k == "max_open_trades":
                        self.config[k] = max(1, int(updates[k]))
                    elif k == "scan_interval_sec":
                        self.config[k] = max(2.0, min(60.0, float(updates[k])))
                    elif k in ("telegram_bot_token", "telegram_chat_id"):
                        self.config[k] = str(updates[k]).strip()
                    else:
                        self.config[k] = float(updates[k])
            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])
            self._save_to_disk_locked()
            return dict(self.config)

    def update_trade_note(self, trade_id: str, note: str) -> bool:
        with self.lock:
            for p in self.open_positions:
                if p["id"] == trade_id:
                    p["notes"] = note
                    self._save_to_disk_locked()
                    return True
            for t in self.closed_trades:
                if t["id"] == trade_id:
                    t["notes"] = note
                    self._save_to_disk_locked()
                    return True
            return False

    def get_trade_detail(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for p in self.open_positions:
                if p["id"] == trade_id:
                    return dict(p)
            for t in self.closed_trades:
                if t["id"] == trade_id:
                    return dict(t)
            return None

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
        entry_spot = float(row.get("spot") or 0.0)
        opened_at = now_ist_str()
        opened_short = now_ist_short()
        opened_epoch = time.time()

        pos: Dict[str, Any] = {
            "id": str(uuid.uuid4())[:8],
            "opened_at": opened_at,
            "opened_epoch": opened_epoch,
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
            "entry_spot": round(entry_spot, 2),
            "current_spot": round(entry_spot, 2),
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
            "max_profit_inr": 0.0,
            "max_profit_usd": 0.0,
            "max_profit_at": opened_at,
            "max_dd_inr": 0.0,
            "max_dd_usd": 0.0,
            "max_dd_at": opened_at,
            "notes": "",
            "pnl_history": [],
        }
        u_inr, u_usd = self._compute_mtm(pos, cur_d_bid, cur_b_ask)
        pos["unrealized_inr"] = u_inr
        pos["unrealized_usd"] = u_usd
        pos["max_profit_inr"] = u_inr
        pos["max_profit_usd"] = u_usd
        pos["max_dd_inr"] = min(0.0, u_inr)
        pos["max_dd_usd"] = min(0.0, u_usd)

        _append_trade_history_point(
            pos["pnl_history"], opened_at, opened_short, opened_epoch,
            u_inr, u_usd, buy_price, sell_price, entry_spot, force=True,
        )
        self.open_positions.append(pos)
        self._save_to_disk_locked()

        tg_msg = (
            f"<b>[PAPER {source_mode} OPEN]</b> {pos['asset']} {pos['expiry']} ${pos['strike']} {pos['type']}\n"
            f"Time: {opened_at}\n"
            f"Qty: {qty} | Buy Delta: ${buy_price} | Sell CS/Shark: ${sell_price}\n"
            f"Expected Net: +₹{round(breakdown['net_profit_inr'])} (+${breakdown['net_profit_usd']})"
        )
        threading.Thread(target=self._send_telegram, args=(tg_msg,), daemon=True).start()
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
        exit_spot: float = 0.0,
    ) -> Dict[str, Any]:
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

        closed_at = now_ist_str()
        closed_short = now_ist_short()
        closed_epoch = time.time()
        opened_epoch = safe_float(pos.get("opened_epoch"), closed_epoch)
        dur_sec = max(0, int(round(closed_epoch - opened_epoch)))

        hist = list(pos.get("pnl_history") or [])
        _append_trade_history_point(
            hist, closed_at, closed_short, closed_epoch,
            realized_inr, realized_usd, delta_exit_usd, shark_exit_usd,
            exit_spot or safe_float(pos.get("current_spot")), force=True,
        )

        max_p_inr = max(safe_float(pos.get("max_profit_inr")), realized_inr)
        max_p_usd = max(safe_float(pos.get("max_profit_usd")), realized_usd)
        max_d_inr = min(safe_float(pos.get("max_dd_inr")), realized_inr)
        max_d_usd = min(safe_float(pos.get("max_dd_usd")), realized_usd)

        closed = {
            "id": pos["id"],
            "opened_at": pos["opened_at"],
            "opened_epoch": opened_epoch,
            "closed_at": closed_at,
            "closed_epoch": closed_epoch,
            "duration_sec": dur_sec,
            "reason": reason,
            "mode": pos["mode"],
            "asset": pos["asset"],
            "type": pos["type"],
            "strike": pos["strike"],
            "expiry": pos["expiry"],
            "qty": qty,
            "entry_buy_usd": pos["entry_buy_usd"],
            "entry_sell_usd": pos["entry_sell_usd"],
            "entry_spot": pos.get("entry_spot", 0.0),
            "exit_delta_usd": round(delta_exit_usd, 2),
            "exit_shark_usd": round(shark_exit_usd, 2),
            "exit_spot": round(exit_spot or safe_float(pos.get("current_spot")), 2),
            "total_fees_usd": round(total_fees_usd, 2),
            "realized_usd": realized_usd,
            "realized_inr": realized_inr,
            "max_profit_inr": round(max_p_inr, 2),
            "max_profit_usd": round(max_p_usd, 2),
            "max_profit_at": pos.get("max_profit_at", pos["opened_at"]),
            "max_dd_inr": round(max_d_inr, 2),
            "max_dd_usd": round(max_d_usd, 2),
            "max_dd_at": pos.get("max_dd_at", pos["opened_at"]),
            "notes": pos.get("notes", ""),
            "pnl_history": hist,
        }
        self.closed_trades.insert(0, closed)
        if len(self.closed_trades) > 2000:
            self.closed_trades = self.closed_trades[:2000]
        self._save_to_disk_locked()

        tg_msg = (
            f"<b>[PAPER CLOSE - {reason}]</b> {pos['asset']} {pos['expiry']} ${pos['strike']} {pos['type']}\n"
            f"Opened: {pos['opened_at']} | Closed: {closed_at}\n"
            f"Realized P&L: {'+' if realized_inr >= 0 else ''}₹{round(realized_inr)} ({'+' if realized_usd >= 0 else ''}${realized_usd})"
        )
        threading.Thread(target=self._send_telegram, args=(tg_msg,), daemon=True).start()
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
                        exit_spot=safe_float(pos.get("current_spot")),
                    )
            return None

    def process_tick(
        self,
        delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
        bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
    ) -> None:
        now_utc = datetime.now(timezone.utc)
        now_ep = time.time()
        ts_str = now_ist_str()
        t_short = now_ist_short()
        dirty = False

        with self.lock:
            remaining: List[Dict[str, Any]] = []
            for pos in self.open_positions:
                opt_code = "C" if pos["type"] == "CALL" else "P"
                key = (pos["asset"], opt_code, pos["expiry"], float(pos["strike"]))
                d_quote = delta_map.get(key)
                b_quote = bybit_map.get(key)

                cur_d_bid = d_quote["bid"] if d_quote and d_quote["bid"] > 0 else pos["current_delta_bid"]
                cur_b_ask = b_quote["ask"] if b_quote and b_quote["ask"] > 0 else pos["current_bybit_ask"]
                cur_spot = (b_quote or d_quote or {}).get("spot") or pos.get("current_spot") or 0.0
                pos["current_delta_bid"] = cur_d_bid
                pos["current_bybit_ask"] = cur_b_ask
                pos["current_spot"] = round(safe_float(cur_spot), 2)

                expiry_dt = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                if now_utc >= expiry_dt:
                    intrinsic = 0.0
                    if cur_spot > 0:
                        if pos["type"] == "CALL":
                            intrinsic = max(0.0, cur_spot - pos["strike"])
                        else:
                            intrinsic = max(0.0, pos["strike"] - cur_spot)
                    self._close_position_locked(
                        pos,
                        delta_exit_usd=cur_d_bid,
                        shark_exit_usd=intrinsic,
                        reason="1:30PM_IST_EXPIRY",
                        exit_fee_legs=1,
                        exit_spot=cur_spot,
                    )
                    dirty = True
                else:
                    u_inr, u_usd = self._compute_mtm(pos, cur_d_bid, cur_b_ask)
                    pos["unrealized_inr"] = u_inr
                    pos["unrealized_usd"] = u_usd
                    if u_inr > safe_float(pos.get("max_profit_inr"), -1e12):
                        pos["max_profit_inr"] = u_inr
                        pos["max_profit_usd"] = u_usd
                        pos["max_profit_at"] = ts_str
                    if u_inr < safe_float(pos.get("max_dd_inr"), 1e12):
                        pos["max_dd_inr"] = u_inr
                        pos["max_dd_usd"] = u_usd
                        pos["max_dd_at"] = ts_str
                    hist = pos.setdefault("pnl_history", [])
                    if _append_trade_history_point(
                        hist, ts_str, t_short, now_ep, u_inr, u_usd, cur_d_bid, cur_b_ask, cur_spot
                    ):
                        dirty = True
                    remaining.append(pos)
            self.open_positions = remaining

            if self.algo_enabled and len(self.open_positions) < int(self.config["max_open_trades"]):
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
                            dirty = True

            if dirty or (self.open_positions and (now_ep - self.last_disk_save_epoch) >= 30.0):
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

            # Portfolio Analytics & Equity/Drawdown Curve across ALL closed trades (chronological)
            chron = list(reversed(self.closed_trades))
            cum_inr = 0.0
            cum_usd = 0.0
            peak_inr = 0.0
            max_dd_inr = 0.0
            max_dd_pct = 0.0
            wins = 0
            gross_win_inr = 0.0
            gross_loss_inr = 0.0
            best_inr = 0.0
            worst_inr = 0.0
            mfe_sum = 0.0
            mae_sum = 0.0
            equity_curve: List[Dict[str, Any]] = []

            for idx, t in enumerate(chron, start=1):
                r_inr = safe_float(t.get("realized_inr"))
                r_usd = safe_float(t.get("realized_usd"))
                cum_inr = round(cum_inr + r_inr, 2)
                cum_usd = round(cum_usd + r_usd, 2)
                if cum_inr > peak_inr:
                    peak_inr = cum_inr
                dd_inr = round(cum_inr - peak_inr, 2)
                base_eq = self.starting_capital_inr + peak_inr
                dd_pct = round((dd_inr / base_eq) * 100.0, 2) if base_eq > 0 else 0.0
                if dd_inr < max_dd_inr:
                    max_dd_inr = dd_inr
                if dd_pct < max_dd_pct:
                    max_dd_pct = dd_pct
                if r_inr > 0:
                    wins += 1
                    gross_win_inr += r_inr
                elif r_inr < 0:
                    gross_loss_inr += abs(r_inr)
                if idx == 1 or r_inr > best_inr:
                    best_inr = r_inr
                if idx == 1 or r_inr < worst_inr:
                    worst_inr = r_inr
                mfe_sum += safe_float(t.get("max_profit_inr"))
                mae_sum += safe_float(t.get("max_dd_inr"))

                equity_curve.append({
                    "idx": idx,
                    "id": t["id"],
                    "asset": t["asset"],
                    "contract": f"{t['expiry']} ${t['strike']} {t['type']}",
                    "opened_at": t.get("opened_at", ""),
                    "closed_at": t.get("closed_at", ""),
                    "trade_pnl_inr": round(r_inr, 2),
                    "trade_pnl_usd": round(r_usd, 2),
                    "cum_pnl_inr": cum_inr,
                    "cum_pnl_usd": cum_usd,
                    "dd_inr": dd_inr,
                    "dd_pct": dd_pct,
                })

            total_closed = len(chron)
            win_rate = round((wins / total_closed) * 100.0, 1) if total_closed > 0 else 0.0
            profit_factor = round(gross_win_inr / gross_loss_inr, 2) if gross_loss_inr > 0 else (99.9 if gross_win_inr > 0 else 0.0)

            open_summary = []
            for p in self.open_positions:
                pc = {k: v for k, v in p.items() if k != "pnl_history"}
                pc["history_points"] = len(p.get("pnl_history") or [])
                open_summary.append(pc)

            closed_summary = []
            for t in self.closed_trades[:500]:
                tc = {k: v for k, v in t.items() if k != "pnl_history"}
                tc["history_points"] = len(t.get("pnl_history") or [])
                closed_summary.append(tc)

            cfg_safe = dict(self.config)
            if cfg_safe.get("telegram_bot_token"):
                tok = str(cfg_safe["telegram_bot_token"])
                cfg_safe["telegram_bot_token_masked"] = ("****" + tok[-6:]) if len(tok) > 6 else "****"
            else:
                cfg_safe["telegram_bot_token_masked"] = ""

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
                "analytics": {
                    "total_closed": total_closed,
                    "wins": wins,
                    "losses": total_closed - wins,
                    "win_rate_pct": win_rate,
                    "profit_factor": profit_factor,
                    "max_dd_inr": round(max_dd_inr, 2),
                    "max_dd_pct": max_dd_pct,
                    "best_trade_inr": round(best_inr, 2),
                    "worst_trade_inr": round(worst_inr, 2),
                    "avg_mfe_inr": round(mfe_sum / total_closed, 2) if total_closed else 0.0,
                    "avg_mae_inr": round(mae_sum / total_closed, 2) if total_closed else 0.0,
                },
                "equity_curve": equity_curve,
                "config": cfg_safe,
                "open_positions": open_summary,
                "closed_trades": closed_summary,
                "ledger_saved": LEDGER_PATH.exists(),
            }


def _xor_keystream_crypt(data: bytes, key: bytes, nonce: bytes) -> bytes:
    out = bytearray()
    counter = 0
    while len(out) < len(data):
        block = hmac.new(key, nonce + counter.to_bytes(4, "big"), hashlib.sha256).digest()
        out.extend(block)
        counter += 1
    return bytes(a ^ b for a, b in zip(data, out[:len(data)]))


class LiveVaultEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.master_key = self._load_or_create_master_key()
        self.session_secret = secrets.token_hex(32)
        self.pin_salt = ""
        self.pin_hash = ""
        self.secrets_plain: Dict[str, str] = {
            "delta_api_key": "",
            "delta_api_secret": "",
            "shark_api_key": "",
            "shark_api_secret": "",
            "coinswitch_api_key": "",
            "coinswitch_api_secret": "",
        }
        self.config: Dict[str, Any] = {
            "live_enabled": False,
            "exec_mode": "DRY_RUN",
            "sell_venue": "SHARK",
            "delta_testnet": False,
            "shark_base_url": "https://api.sharkexchange.in",
            "coinswitch_base_url": "https://coinswitch.co",
            "assets": "ALL",
            "min_return_pct": 50.0,
            "max_trade_usd": 200.0,
            "max_open_trades": 2,
            "daily_loss_limit_usd": 50.0,
            "cooldown_sec": 30,
            "kill_switch": False,
        }
        self.live_logs: List[Dict[str, Any]] = []
        self.last_order_epoch = 0.0
        self._load_vault()

    def _load_or_create_master_key(self) -> bytes:
        key_path = BASE_DIR / "gold_detector_master.key"
        if key_path.exists():
            raw = key_path.read_text(encoding="utf-8").strip()
            if len(raw) >= 32:
                return hashlib.sha256(raw.encode("utf-8")).digest()
        raw = secrets.token_hex(32)
        key_path.write_text(raw, encoding="utf-8")
        try:
            os.chmod(key_path, 0o600)
        except OSError:
            pass
        return hashlib.sha256(raw.encode("utf-8")).digest()

    def _encrypt_secrets(self, obj: Dict[str, str]) -> str:
        raw = json.dumps(obj).encode("utf-8")
        nonce = secrets.token_bytes(16)
        ct = _xor_keystream_crypt(raw, self.master_key, nonce)
        mac = hmac.new(self.master_key, nonce + ct, hashlib.sha256).digest()
        return base64.b64encode(nonce + mac + ct).decode("ascii")

    def _decrypt_secrets(self, token: str) -> Dict[str, str]:
        blob = base64.b64decode(token.encode("ascii"))
        nonce, mac, ct = blob[:16], blob[16:48], blob[48:]
        expected = hmac.new(self.master_key, nonce + ct, hashlib.sha256).digest()
        if not hmac.compare_digest(mac, expected):
            raise ValueError("Vault integrity check failed")
        pt = _xor_keystream_crypt(ct, self.master_key, nonce)
        return json.loads(pt.decode("utf-8"))

    def _load_vault(self) -> None:
        if not VAULT_PATH.exists():
            return
        try:
            data = json.loads(VAULT_PATH.read_text(encoding="utf-8"))
            with self.lock:
                self.pin_salt = str(data.get("pin_salt") or "")
                self.pin_hash = str(data.get("pin_hash") or "")
                if data.get("config"):
                    self.config.update(data["config"])
                if data.get("encrypted_secrets"):
                    dec = self._decrypt_secrets(data["encrypted_secrets"])
                    self.secrets_plain.update(dec)
                self.live_logs = list(data.get("live_logs") or [])[:200]
        except Exception:
            pass

    def _save_vault_locked(self) -> None:
        payload = {
            "saved_at": now_ist_str(),
            "pin_salt": self.pin_salt,
            "pin_hash": self.pin_hash,
            "config": self.config,
            "encrypted_secrets": self._encrypt_secrets(self.secrets_plain),
            "live_logs": self.live_logs[:200],
        }
        _atomic_write_json(VAULT_PATH, payload)
        try:
            os.chmod(VAULT_PATH, 0o600)
        except OSError:
            pass

    def has_pin(self) -> bool:
        return bool(self.pin_hash and self.pin_salt)

    def set_pin(self, pin: str) -> None:
        pin = pin.strip()
        if len(pin) < 4:
            raise ValueError("PIN must be at least 4 characters.")
        salt = secrets.token_hex(16)
        dk = hashlib.pbkdf2_hmac("sha256", pin.encode("utf-8"), salt.encode("utf-8"), 100_000).hex()
        with self.lock:
            self.pin_salt = salt
            self.pin_hash = dk
            self._save_vault_locked()

    def verify_pin(self, pin: str) -> bool:
        if not self.has_pin():
            return True
        dk = hashlib.pbkdf2_hmac("sha256", pin.strip().encode("utf-8"), self.pin_salt.encode("utf-8"), 100_000).hex()
        return hmac.compare_digest(dk, self.pin_hash)

    def make_session_cookie(self) -> str:
        exp = str(int(time.time()) + 86400)
        sig = hmac.new(self.session_secret.encode("utf-8"), exp.encode("utf-8"), hashlib.sha256).hexdigest()
        return f"{exp}.{sig}"

    def is_authorized(self, cookie_val: Optional[str]) -> bool:
        if not self.has_pin():
            return True
        if not cookie_val or "." not in cookie_val:
            return False
        exp_s, sig = cookie_val.split(".", 1)
        try:
            if int(exp_s) < int(time.time()):
                return False
        except ValueError:
            return False
        expected = hmac.new(self.session_secret.encode("utf-8"), exp_s.encode("utf-8"), hashlib.sha256).hexdigest()
        return hmac.compare_digest(sig, expected)

    def save_keys(self, updates: Dict[str, Any]) -> None:
        with self.lock:
            for k in (
                "delta_api_key", "delta_api_secret",
                "shark_api_key", "shark_api_secret",
                "coinswitch_api_key", "coinswitch_api_secret",
            ):
                val = updates.get(k)
                if val is not None and str(val).strip() != "":
                    self.secrets_plain[k] = str(val).strip()
            for ck in ("delta_testnet", "shark_base_url", "coinswitch_base_url"):
                if ck in updates and updates[ck] is not None:
                    self.config[ck] = bool(updates[ck]) if ck == "delta_testnet" else str(updates[ck]).strip()
            self._save_vault_locked()

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "live_enabled", "exec_mode", "sell_venue", "delta_testnet",
                "assets", "min_return_pct", "max_trade_usd", "max_open_trades",
                "daily_loss_limit_usd", "cooldown_sec", "kill_switch",
            ):
                if k in updates and updates[k] is not None:
                    if k in ("live_enabled", "delta_testnet", "kill_switch"):
                        self.config[k] = bool(updates[k])
                    elif k in ("exec_mode", "sell_venue", "assets"):
                        self.config[k] = str(updates[k]).upper()
                    elif k in ("max_open_trades", "cooldown_sec"):
                        self.config[k] = max(1, int(updates[k]))
                    else:
                        self.config[k] = float(updates[k])
            if self.config.get("kill_switch"):
                self.config["live_enabled"] = False
            self._save_vault_locked()
            return dict(self.config)

    def trigger_kill_switch(self) -> Dict[str, Any]:
        with self.lock:
            self.config["kill_switch"] = True
            self.config["live_enabled"] = False
            self.live_logs.insert(0, {
                "ts": now_ist_str(),
                "level": "KILL",
                "msg": "EMERGENCY KILL SWITCH ACTIVATED — Live Algo halted.",
            })
            self._save_vault_locked()
            return self.snapshot()

    def test_delta_connection(self) -> Dict[str, Any]:
        with self.lock:
            api_key = self.secrets_plain.get("delta_api_key", "")
            api_sec = self.secrets_plain.get("delta_api_secret", "")
            testnet = bool(self.config.get("delta_testnet", False))
        if not api_key or not api_sec:
            return {"ok": False, "error": "Delta API Key / Secret not saved yet."}
        base = "https://cdn-ind.testnet.deltaex.org" if testnet else "https://api.india.delta.exchange"
        path = "/v2/wallet/balances"
        ts = str(int(time.time()))
        sig_payload = f"GET{ts}{path}"
        sig = hmac.new(api_sec.encode("utf-8"), sig_payload.encode("utf-8"), hashlib.sha256).hexdigest()
        try:
            r = requests.get(
                base + path,
                headers={"api-key": api_key, "timestamp": ts, "signature": sig, "Accept": "application/json"},
                timeout=6.0,
            )
            data = r.json() if r.content else {}
            if r.status_code == 200 and data.get("success", True):
                balances = data.get("result") or []
                summary = [f"{b.get('asset_symbol')}: {b.get('available_balance')}" for b in balances if safe_float(b.get("balance")) > 0]
                return {"ok": True, "balances": summary or ["Connected (0 non-zero balances)"]}
            return {"ok": False, "error": f"HTTP {r.status_code}: {data}"}
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def test_connections(self) -> Dict[str, Any]:
        delta_res = self.test_delta_connection()
        with self.lock:
            shark_ok = bool(self.secrets_plain.get("shark_api_key") and self.secrets_plain.get("shark_api_secret"))
            cs_ok = bool(self.secrets_plain.get("coinswitch_api_key") and self.secrets_plain.get("coinswitch_api_secret"))
        return {
            "delta": delta_res,
            "shark": {"ok": shark_ok, "status": "Keys saved & encrypted on server" if shark_ok else "Not configured"},
            "coinswitch": {"ok": cs_ok, "status": "Keys saved & encrypted on server" if cs_ok else "Not configured"},
        }

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            def _mask(s: str) -> str:
                if not s:
                    return ""
                return ("****" + s[-4:]) if len(s) > 4 else "****"

            return {
                "has_pin": self.has_pin(),
                "config": dict(self.config),
                "keys_status": {
                    "delta_key_set": bool(self.secrets_plain.get("delta_api_key")),
                    "delta_key_masked": _mask(self.secrets_plain.get("delta_api_key", "")),
                    "shark_key_set": bool(self.secrets_plain.get("shark_api_key")),
                    "shark_key_masked": _mask(self.secrets_plain.get("shark_api_key", "")),
                    "coinswitch_key_set": bool(self.secrets_plain.get("coinswitch_api_key")),
                    "coinswitch_key_masked": _mask(self.secrets_plain.get("coinswitch_api_key", "")),
                },
                "live_logs": list(self.live_logs[:100]),
            }


PAPER_ENGINE = PaperTradingEngine()
LIVE_ENGINE = LiveVaultEngine()

_BG_STOP = threading.Event()
_BG_THREAD: Optional[threading.Thread] = None
_LAST_SCAN_LOCK = threading.Lock()
_LAST_SCAN_STATUS: Dict[str, Any] = {"last_bg_tick": "Starting...", "last_bg_errors": []}


def _background_worker() -> None:
    while not _BG_STOP.is_set():
        interval = 5.0
        try:
            with PAPER_ENGINE.lock:
                interval = float(PAPER_ENGINE.config.get("scan_interval_sec", 5.0))
            if PAPER_ENGINE.algo_enabled or PAPER_ENGINE.open_positions:
                res = _run_market_fetch("ALL", 50.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True)
                with _LAST_SCAN_LOCK:
                    _LAST_SCAN_STATUS["last_bg_tick"] = now_ist_str()
                    _LAST_SCAN_STATUS["last_bg_errors"] = res.get("errors", [])
        except Exception as exc:
            with _LAST_SCAN_LOCK:
                _LAST_SCAN_STATUS["last_bg_errors"] = [str(exc)]
        _BG_STOP.wait(max(2.0, min(60.0, interval)))


@asynccontextmanager
async def lifespan(app_instance: FastAPI):
    global _BG_THREAD
    _BG_STOP.clear()
    _BG_THREAD = threading.Thread(target=_background_worker, daemon=True)
    _BG_THREAD.start()
    yield
    _BG_STOP.set()


app = FastAPI(title="Gold Detector v6 — Scanner, 24/7 Paper Algo & Live Vault", lifespan=lifespan)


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

    with _LAST_SCAN_LOCK:
        bg_tick = _LAST_SCAN_STATUS.get("last_bg_tick", "Active")

    return {
        "timestamp_utc": now_ist_str(),
        "bg_tick": bg_tick,
        "latency_ms": round((time.time() - started) * 1000),
        "delta_contracts": len(delta_map),
        "bybit_contracts": len(bybit_map),
        "matched_opportunities": len(rows),
        "errors": errors,
        "rows": rows,
        "paper": snap,
    }


def _require_live_auth(gd_session: Optional[str]) -> None:
    if not LIVE_ENGINE.is_authorized(gd_session):
        raise HTTPException(status_code=401, detail="Admin PIN required. Please unlock the Live Vault.")


@app.get("/api/scan")
def scan_market(
    asset: str = Query(default="ALL"),
    min_return: float = Query(default=50.0),
    option_type: str = Query(default="ALL"),
    direction: str = Query(default="SELL_COINSWITCH_BUY_DELTA"),
    only_liquid: bool = Query(default=True),
) -> JSONResponse:
    return JSONResponse(_run_market_fetch(asset.upper(), min_return, option_type, direction, only_liquid))


@app.post("/api/settings/bybit-relay")
def save_bybit_relay(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    url = str(payload.get("url") or "").strip()
    PAPER_ENGINE.save_relay(url)
    return JSONResponse({"ok": True, "relay": get_bybit_relay()})


@app.get("/api/paper/tick")
def paper_tick() -> JSONResponse:
    res = _run_market_fetch("ALL", 50.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True)
    res.pop("rows", None)
    return JSONResponse(res)


@app.get("/api/paper/trade/{trade_id}")
def get_paper_trade_detail(trade_id: str) -> JSONResponse:
    item = PAPER_ENGINE.get_trade_detail(trade_id)
    if not item:
        raise HTTPException(status_code=404, detail="Trade not found")
    return JSONResponse({"ok": True, "trade": item})


@app.post("/api/paper/trade/{trade_id}/note")
def save_paper_trade_note(trade_id: str, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    note = str(payload.get("note") or "")
    ok = PAPER_ENGINE.update_trade_note(trade_id, note)
    if not ok:
        raise HTTPException(status_code=404, detail="Trade not found")
    return JSONResponse({"ok": True, "paper": PAPER_ENGINE.snapshot()})


@app.post("/api/paper/config")
def update_paper_config(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    cfg = PAPER_ENGINE.update_config(payload)
    return JSONResponse({"ok": True, "config": cfg, "paper": PAPER_ENGINE.snapshot()})


@app.post("/api/paper/test-telegram")
def test_telegram() -> JSONResponse:
    ok, msg = PAPER_ENGINE._send_telegram(f"<b>[Gold Detector v6]</b> Telegram alerts connected! ({now_ist_str()})")
    return JSONResponse({"ok": ok, "message": msg})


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
    with PAPER_ENGINE.lock:
        trades = list(PAPER_ENGINE.closed_trades)
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "ID", "Opened At", "Closed At", "Duration (s)", "Reason", "Mode", "Asset", "Type",
        "Strike", "Expiry", "Qty", "Entry Buy ($)", "Entry Sell ($)", "Entry Spot ($)",
        "Exit Delta ($)", "Exit Shark ($)", "Exit Spot ($)", "Total Fees ($)",
        "Realized ($)", "Realized (INR)", "Max Profit (INR)", "Max DD (INR)", "Notes",
    ])
    for t in trades:
        writer.writerow([
            t["id"], t.get("opened_at", ""), t.get("closed_at", ""), t.get("duration_sec", 0),
            t["reason"], t["mode"], t["asset"], t["type"],
            t["strike"], t["expiry"], t["qty"], t["entry_buy_usd"], t["entry_sell_usd"],
            t.get("entry_spot", 0), t["exit_delta_usd"], t["exit_shark_usd"], t.get("exit_spot", 0),
            t.get("total_fees_usd", 0), t["realized_usd"], t["realized_inr"],
            t.get("max_profit_inr", 0), t.get("max_dd_inr", 0), t.get("notes", ""),
        ])
    return PlainTextResponse(output.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=paper_trades.csv"})


@app.get("/api/live/status")
def live_status(gd_session: Optional[str] = Cookie(default=None)) -> JSONResponse:
    auth = LIVE_ENGINE.is_authorized(gd_session)
    if not auth:
        return JSONResponse({"ok": True, "locked": True, "has_pin": LIVE_ENGINE.has_pin()})
    return JSONResponse({"ok": True, "locked": False, "live": LIVE_ENGINE.snapshot()})


@app.post("/api/live/pin/set")
def live_set_pin(payload: Dict[str, Any] = Body(...), gd_session: Optional[str] = Cookie(default=None)) -> JSONResponse:
    if LIVE_ENGINE.has_pin() and not LIVE_ENGINE.is_authorized(gd_session):
        raise HTTPException(status_code=401, detail="Unlock with current PIN first.")
    pin = str(payload.get("pin") or "")
    try:
        LIVE_ENGINE.set_pin(pin)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    resp = JSONResponse({"ok": True, "live": LIVE_ENGINE.snapshot()})
    resp.set_cookie("gd_session", LIVE_ENGINE.make_session_cookie(), httponly=True, samesite="lax", max_age=86400)
    return resp


@app.post("/api/live/pin/unlock")
def live_unlock_pin(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    pin = str(payload.get("pin") or "")
    if not LIVE_ENGINE.verify_pin(pin):
        raise HTTPException(status_code=401, detail="Incorrect Admin PIN.")
    resp = JSONResponse({"ok": True, "live": LIVE_ENGINE.snapshot()})
    resp.set_cookie("gd_session", LIVE_ENGINE.make_session_cookie(), httponly=True, samesite="lax", max_age=86400)
    return resp


@app.post("/api/live/keys")
def live_save_keys(payload: Dict[str, Any] = Body(...), gd_session: Optional[str] = Cookie(default=None)) -> JSONResponse:
    _require_live_auth(gd_session)
    LIVE_ENGINE.save_keys(payload)
    return JSONResponse({"ok": True, "live": LIVE_ENGINE.snapshot()})


@app.post("/api/live/config")
def live_save_config(payload: Dict[str, Any] = Body(...), gd_session: Optional[str] = Cookie(default=None)) -> JSONResponse:
    _require_live_auth(gd_session)
    LIVE_ENGINE.update_config(payload)
    return JSONResponse({"ok": True, "live": LIVE_ENGINE.snapshot()})


@app.post("/api/live/test")
def live_test_keys(gd_session: Optional[str] = Cookie(default=None)) -> JSONResponse:
    _require_live_auth(gd_session)
    return JSONResponse({"ok": True, "results": LIVE_ENGINE.test_connections()})


@app.post("/api/live/kill")
def live_kill(gd_session: Optional[str] = Cookie(default=None)) -> JSONResponse:
    _require_live_auth(gd_session)
    return JSONResponse({"ok": True, "live": LIVE_ENGINE.trigger_kill_switch()})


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
          <a href="/live">3. Live Algo &amp; Vault</a>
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
        }} else {{
          errBanner.style.display = "none";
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
  <title>Gold Detector v6 — 24/7 Paper Algo &amp; Analytics</title>
  <style>{SHARED_CSS}
    .kpi-grid {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; margin-bottom: 12px; }}
    .kpi-grid-2 {{ display: grid; grid-template-columns: repeat(5, 1fr); gap: 10px; margin-bottom: 12px; }}
    @media (max-width: 900px) {{ .kpi-grid, .kpi-grid-2 {{ grid-template-columns: repeat(2, 1fr); }} }}
    .kpi {{ background: #0e1420; border: 1px solid var(--border); border-radius: 8px; padding: 11px; }}
    .kpi-label {{ font-size: 11px; color: var(--muted); text-transform: uppercase; }}
    .kpi-val {{ font-size: 16px; font-weight: 700; margin-top: 4px; }}
    .kpi-sub {{ font-size: 11.5px; color: var(--muted); margin-top: 2px; }}
    .badge {{ display: inline-block; padding: 3px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; border: 1px solid var(--border); background: #0e1420; }}
    .badge.ok {{ border-color: var(--green); color: var(--green); background: rgba(34,197,94,0.12); }}
    .chart-wrap {{ position: relative; background: #0e1420; border: 1px solid var(--border); border-radius: 8px; padding: 10px; }}
    canvas {{ display: block; width: 100%; cursor: crosshair; }}
    .hover-bar {{ font-size: 12px; color: var(--text); background: #131a26; border: 1px solid var(--border); border-radius: 6px; padding: 7px 10px; margin-top: 8px; min-height: 32px; display: flex; flex-wrap: wrap; gap: 14px; align-items: center; }}
    .modal-bg {{ display: none; position: fixed; inset: 0; background: rgba(0,0,0,0.78); z-index: 999; align-items: center; justify-content: center; padding: 16px; }}
    .modal-bg.open {{ display: flex; }}
    .modal {{ background: var(--card); border: 1px solid var(--border); border-radius: 12px; max-width: 920px; width: 100%; max-height: 92vh; overflow-y: auto; padding: 18px; }}
    .tab-btn {{ padding: 5px 11px; font-size: 12px; border-radius: 6px; border: 1px solid var(--border); background: #0e1420; color: var(--muted); }}
    .tab-btn.active {{ background: var(--gold); color: #111; border-color: var(--gold); }}
    textarea {{ width: 100%; background: #0e1420; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 8px; font-family: inherit; font-size: 13px; resize: vertical; }}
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
          <a href="/live">3. Live Algo &amp; Vault</a>
        </div>
      </div>
      <div class="status">
        <span class="badge ok">24/7 Server Loop: ACTIVE</span>
        <span class="badge" id="ledgerBadge">Ledger: Checking...</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>
    <div id="toastBanner" class="toast"></div>

    <div class="card">
      <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:12px;">
        <h3 style="margin:0; font-size:16px;">24/7 Paper Trading Algo Controls <span style="font-size:12px; color:var(--muted); font-weight:400;">(IST Timestamps • Full Disk Persistence)</span></h3>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button id="toggleAlgoBtn">Start Paper Algo: OFF</button>
          <button id="saveAlgoBtn" class="primary">Apply Settings</button>
          <button id="testTgBtn">Test Telegram</button>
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
          <div class="kpi-label">Unrealized P&amp;L</div>
          <div class="kpi-val" id="kpiUnInr">₹0</div>
          <div class="kpi-sub" id="kpiUnUsd">$0.00</div>
        </div>
        <div class="kpi">
          <div class="kpi-label">Realized P&amp;L</div>
          <div class="kpi-val" id="kpiReInr">₹0</div>
          <div class="kpi-sub" id="kpiReUsd">$0.00</div>
        </div>
      </div>

      <div class="kpi-grid-2">
        <div class="kpi"><div class="kpi-label">Win Rate</div><div class="kpi-val" id="kpiWinRate">0%</div><div class="kpi-sub" id="kpiWinCount">0W / 0L</div></div>
        <div class="kpi"><div class="kpi-label">Profit Factor</div><div class="kpi-val" id="kpiPF">0.00</div><div class="kpi-sub">Gross Win / Loss</div></div>
        <div class="kpi"><div class="kpi-label">Max Drawdown</div><div class="kpi-val" id="kpiMaxDd" style="color:var(--red);">₹0</div><div class="kpi-sub" id="kpiMaxDdPct">0.00%</div></div>
        <div class="kpi"><div class="kpi-label">Best / Worst Trade</div><div class="kpi-val" id="kpiBestWorst" style="font-size:13px;">₹0 / ₹0</div><div class="kpi-sub">Single Trade</div></div>
        <div class="kpi"><div class="kpi-label">Avg Max Profit / DD</div><div class="kpi-val" id="kpiMfeMae" style="font-size:13px;">₹0 / ₹0</div><div class="kpi-sub">MFE / MAE</div></div>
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
        <div class="field"><label>Min Return (%)</label><input id="algoMinReturn" type="number" value="50" step="5" style="width:85px;" /></div>
        <div class="field"><label>Book Usage (%)</label><input id="algoLiqPct" type="number" value="50" step="5" min="5" max="100" style="width:85px;" /></div>
        <div class="field"><label>Max Cap / Trade (%)</label><input id="algoMaxAlloc" type="number" value="20" step="5" min="5" max="100" style="width:90px;" /></div>
        <div class="field"><label>Max Open</label><input id="algoMaxTrades" type="number" value="3" min="1" max="20" style="width:70px;" /></div>
        <div class="field"><label>Min Lot</label><input id="algoMinQty" type="number" value="0.01" step="0.01" min="0.01" style="width:75px;" /></div>
        <div class="field"><label>Delta (₹)</label><input id="algoDeltaRate" type="number" value="85" step="0.5" style="width:70px;" /></div>
        <div class="field"><label>Shark (₹)</label><input id="algoSharkRate" type="number" value="102" step="0.5" style="width:70px;" /></div>
        <div class="field"><label>Fee ($/leg)</label><input id="algoFee" type="number" value="1.5" step="0.5" min="0" style="width:75px;" /></div>
        <div class="field"><label>24/7 Scan (s)</label><input id="algoScanSec" type="number" value="5" step="1" min="2" max="60" style="width:75px;" /></div>
        <div class="field"><label>Telegram Bot Token</label><input id="algoTgToken" type="password" placeholder="Optional" style="width:140px;" /></div>
        <div class="field"><label>Telegram Chat ID</label><input id="algoTgChat" type="text" placeholder="Optional" style="width:110px;" /></div>
      </div>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px; margin-bottom:10px;">
        <h3 style="margin:0; font-size:15px;">Portfolio Cumulative P&amp;L &amp; Drawdown (DD) Graph</h3>
        <span style="font-size:12px; color:var(--muted);">Green/Gold = Cumulative Realized P&amp;L (₹) • Red = Drawdown from Peak (₹)</span>
      </div>
      <div class="chart-wrap">
        <canvas id="portfolioCanvas" height="210"></canvas>
        <div class="hover-bar" id="portfolioHover">Hover or tap anywhere on the portfolio graph to inspect Trade #, Date/Time, Cumulative P&amp;L, and Drawdown.</div>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Open Paper Positions (Entry Date/Time, Live Prices &amp; Full Graph)</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Opened At (IST)</th><th>Asset</th><th>Contract</th><th>Qty</th>
              <th>Entry (Delta / CS)</th><th>Live (D Bid / B Ask)</th><th>MFE / MAE (₹)</th>
              <th>Unrealized P&amp;L ($ | ₹)</th><th>Actions</th>
            </tr>
          </thead>
          <tbody id="openBody"><tr><td colspan="9" style="color:var(--muted); text-align:center;">No open paper positions.</td></tr></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:10px;">
        <h3 style="margin:0; font-size:15px;">Ended Paper Trades History (All Stored Trades)</h3>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <select id="histAssetFilter">
            <option value="ALL">All Assets</option>
            <option value="BTC">BTC</option>
            <option value="ETH">ETH</option>
            <option value="XAUT">XAUT</option>
          </select>
          <select id="histOutcomeFilter">
            <option value="ALL">All Outcomes</option>
            <option value="WIN">Wins Only</option>
            <option value="LOSS">Losses Only</option>
          </select>
        </div>
      </div>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Opened At (IST)</th><th>Closed At (IST)</th><th>Asset</th><th>Contract</th><th>Qty</th><th>Reason</th>
              <th>Entry (D / CS)</th><th>Exit (D / CS)</th><th>Max Profit / DD</th><th>Realized ($ | ₹)</th><th>Graph &amp; Notes</th>
            </tr>
          </thead>
          <tbody id="closedBody"><tr><td colspan="11" style="color:var(--muted); text-align:center;">No ended paper trades yet.</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- Interactive Trade Graph & Notes Modal -->
  <div class="modal-bg" id="tradeModalBg">
    <div class="modal">
      <div style="display:flex; justify-content:space-between; align-items:center; gap:10px; margin-bottom:10px;">
        <div>
          <h3 id="modalTitle" style="margin:0; font-size:16px;">Trade Graph &amp; Notes</h3>
          <div id="modalSub" style="font-size:12px; color:var(--muted); margin-top:3px;">—</div>
        </div>
        <button onclick="closeTradeModal()" class="danger mini">✕ Close</button>
      </div>

      <div style="display:flex; gap:8px; flex-wrap:wrap; margin-bottom:10px; align-items:center;">
        <button id="modePnlBtn" class="tab-btn active" onclick="setModalChartMode('pnl')">P&amp;L Curve (₹ &amp; $)</button>
        <button id="modePriceBtn" class="tab-btn" onclick="setModalChartMode('prices')">Option Prices (Delta vs Bybit/Shark $)</button>
        <span id="modalPointsBadge" class="badge" style="margin-left:auto;">0 points stored</span>
      </div>

      <div class="chart-wrap">
        <canvas id="tradeCanvas" height="250"></canvas>
        <div class="hover-bar" id="tradeHover">Hover or tap on the graph to see the exact Time, P&amp;L, Delta Price, Bybit/Shark Price, and Spot Price.</div>
      </div>

      <div id="modalStatsStrip" style="display:grid; grid-template-columns:repeat(4,1fr); gap:8px; margin:10px 0; font-size:12px;"></div>

      <div style="margin-top:10px;">
        <label style="font-size:12px; color:var(--muted); display:block; margin-bottom:5px;">Trade Strategy Notes (Saved to Server Disk):</label>
        <textarea id="modalNoteInput" rows="3" placeholder="e.g., Entered 14h before expiry with 75% spread; Delta held value well..."></textarea>
        <div style="display:flex; justify-content:flex-end; gap:8px; margin-top:8px;">
          <button class="primary" onclick="saveModalNote()">Save Note</button>
        </div>
      </div>
    </div>
  </div>

  <script>
    let algoEnabled = false;
    let lastPaper = null;
    let configSyncedOnce = false;
    let portfolioCurve = [];
    let currentModalTrade = null;
    let modalChartMode = "pnl";

    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function fmtUsd(v) {{ return (v >= 0 ? "+$" : "-$") + Math.abs(v).toFixed(2); }}
    function fmtInr(v) {{ return (v >= 0 ? "+₹" : "-₹") + Math.abs(Math.round(v)).toLocaleString(); }}
    function showToast(msg) {{
      const el = document.getElementById("toastBanner");
      el.textContent = msg;
      el.style.display = "block";
      setTimeout(() => {{ el.style.display = "none"; }}, 3500);
    }}

    function drawPortfolioChart(hoverIdx = null) {{
      const canvas = document.getElementById("portfolioCanvas");
      const dpr = window.devicePixelRatio || 1;
      const w = canvas.parentElement.clientWidth - 20;
      const h = 210;
      canvas.width = w * dpr;
      canvas.height = h * dpr;
      canvas.style.width = w + "px";
      canvas.style.height = h + "px";
      const ctx = canvas.getContext("2d");
      ctx.scale(dpr, dpr);
      ctx.clearRect(0, 0, w, h);

      if (!portfolioCurve || portfolioCurve.length === 0) {{
        ctx.fillStyle = "#8b9bb4";
        ctx.font = "13px sans-serif";
        ctx.textAlign = "center";
        ctx.fillText("No ended trades yet — portfolio P&L & Drawdown curve will appear after your first closed trade.", w / 2, h / 2);
        return;
      }}

      const padL = 56, padR = 16, padT = 16, padB = 26;
      const pw = w - padL - padR, ph = h - padT - padB;
      const vals = [];
      portfolioCurve.forEach(pt => {{ vals.push(pt.cum_pnl_inr, pt.dd_inr, 0); }});
      let minV = Math.min(...vals), maxV = Math.max(...vals);
      if (minV === maxV) {{ minV -= 100; maxV += 100; }}
      const xOf = (i) => portfolioCurve.length === 1 ? padL + pw / 2 : padL + (i / (portfolioCurve.length - 1)) * pw;
      const yOf = (v) => padT + ((maxV - v) / (maxV - minV)) * ph;

      // Grid & zero line
      ctx.strokeStyle = "#232d40";
      ctx.lineWidth = 1;
      ctx.setLineDash([4, 4]);
      const y0 = yOf(0);
      ctx.beginPath(); ctx.moveTo(padL, y0); ctx.lineTo(w - padR, y0); ctx.stroke();
      ctx.setLineDash([]);

      ctx.fillStyle = "#8b9bb4";
      ctx.font = "11px sans-serif";
      ctx.textAlign = "right";
      ctx.fillText("₹" + Math.round(maxV).toLocaleString(), padL - 6, padT + 10);
      ctx.fillText("₹0", padL - 6, y0 + 4);
      ctx.fillText("₹" + Math.round(minV).toLocaleString(), padL - 6, h - padB);

      // Drawdown bars/line (red)
      ctx.strokeStyle = "#ef4444";
      ctx.lineWidth = 1.6;
      ctx.beginPath();
      portfolioCurve.forEach((pt, i) => {{
        const x = xOf(i), y = yOf(pt.dd_inr);
        if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
      }});
      ctx.stroke();

      // Cumulative P&L line (green)
      ctx.strokeStyle = "#22c55e";
      ctx.lineWidth = 2.4;
      ctx.beginPath();
      portfolioCurve.forEach((pt, i) => {{
        const x = xOf(i), y = yOf(pt.cum_pnl_inr);
        if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
      }});
      ctx.stroke();

      // Points & X-axis labels
      portfolioCurve.forEach((pt, i) => {{
        const x = xOf(i), y = yOf(pt.cum_pnl_inr);
        ctx.fillStyle = pt.trade_pnl_inr >= 0 ? "#22c55e" : "#ef4444";
        ctx.beginPath(); ctx.arc(x, y, hoverIdx === i ? 5 : 3, 0, Math.PI * 2); ctx.fill();
      }});

      ctx.fillStyle = "#8b9bb4";
      ctx.textAlign = "left";
      ctx.fillText("#1 " + (portfolioCurve[0].closed_at || "").slice(5, 16), padL, h - 6);
      if (portfolioCurve.length > 1) {{
        ctx.textAlign = "right";
        const last = portfolioCurve[portfolioCurve.length - 1];
        ctx.fillText("#" + last.idx + " " + (last.closed_at || "").slice(5, 16), w - padR, h - 6);
      }}

      if (hoverIdx !== null && portfolioCurve[hoverIdx]) {{
        const pt = portfolioCurve[hoverIdx];
        const hx = xOf(hoverIdx);
        ctx.strokeStyle = "rgba(245,183,49,0.7)";
        ctx.lineWidth = 1;
        ctx.beginPath(); ctx.moveTo(hx, padT); ctx.lineTo(hx, h - padB); ctx.stroke();
        document.getElementById("portfolioHover").innerHTML =
          `<b>#${{pt.idx}} (${{pt.asset}} ${{pt.contract}})</b>` +
          `<span>Closed: <b>${{pt.closed_at}}</b></span>` +
          `<span>Trade P&amp;L: <b style="color:${{pt.trade_pnl_inr >= 0 ? 'var(--green)' : 'var(--red)'}}">${{fmtInr(pt.trade_pnl_inr)}} (${{fmtUsd(pt.trade_pnl_usd)}})</b></span>` +
          `<span>Cum P&amp;L: <b>${{fmtInr(pt.cum_pnl_inr)}}</b></span>` +
          `<span>Drawdown: <b style="color:var(--red)">${{fmtInr(pt.dd_inr)}} (${{pt.dd_pct}}%)</b></span>`;
      }}
    }}

    function setupPortfolioHover() {{
      const canvas = document.getElementById("portfolioCanvas");
      const handle = (clientX) => {{
        if (!portfolioCurve.length) return;
        const rect = canvas.getBoundingClientRect();
        const padL = 56, padR = 16, pw = rect.width - padL - padR;
        const rel = Math.max(0, Math.min(1, (clientX - rect.left - padL) / Math.max(1, pw)));
        const idx = portfolioCurve.length === 1 ? 0 : Math.round(rel * (portfolioCurve.length - 1));
        drawPortfolioChart(idx);
      }};
      canvas.addEventListener("mousemove", e => handle(e.clientX));
      canvas.addEventListener("touchmove", e => {{ if (e.touches[0]) handle(e.touches[0].clientX); }}, {{passive: true}});
      canvas.addEventListener("mouseleave", () => drawPortfolioChart(null));
    }}

    function drawTradeChart(hoverIdx = null) {{
      const canvas = document.getElementById("tradeCanvas");
      const dpr = window.devicePixelRatio || 1;
      const w = canvas.parentElement.clientWidth - 20;
      const h = 250;
      canvas.width = w * dpr;
      canvas.height = h * dpr;
      canvas.style.width = w + "px";
      canvas.style.height = h + "px";
      const ctx = canvas.getContext("2d");
      ctx.scale(dpr, dpr);
      ctx.clearRect(0, 0, w, h);

      const hist = (currentModalTrade && currentModalTrade.pnl_history) || [];
      if (hist.length === 0) {{
        ctx.fillStyle = "#8b9bb4";
        ctx.font = "13px sans-serif";
        ctx.textAlign = "center";
        ctx.fillText("No price/P&L history points recorded for this trade yet.", w / 2, h / 2);
        return;
      }}

      const padL = 58, padR = 16, padT = 18, padB = 30;
      const pw = w - padL - padR, ph = h - padT - padB;
      const xOf = (i) => hist.length === 1 ? padL + pw / 2 : padL + (i / (hist.length - 1)) * pw;

      if (modalChartMode === "pnl") {{
        const vals = hist.map(p => p.pnl_inr).concat([0]);
        let minV = Math.min(...vals), maxV = Math.max(...vals);
        if (minV === maxV) {{ minV -= 50; maxV += 50; }}
        const yOf = (v) => padT + ((maxV - v) / (maxV - minV)) * ph;

        ctx.strokeStyle = "#232d40";
        ctx.setLineDash([4, 4]);
        const y0 = yOf(0);
        ctx.beginPath(); ctx.moveTo(padL, y0); ctx.lineTo(w - padR, y0); ctx.stroke();
        ctx.setLineDash([]);

        ctx.fillStyle = "#8b9bb4";
        ctx.font = "11px sans-serif";
        ctx.textAlign = "right";
        ctx.fillText("₹" + Math.round(maxV).toLocaleString(), padL - 6, padT + 10);
        ctx.fillText("₹0", padL - 6, y0 + 4);
        ctx.fillText("₹" + Math.round(minV).toLocaleString(), padL - 6, h - padB);

        ctx.strokeStyle = "#f5b731";
        ctx.lineWidth = 2.2;
        ctx.beginPath();
        hist.forEach((p, i) => {{
          const x = xOf(i), y = yOf(p.pnl_inr);
          if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
        }});
        ctx.stroke();

        // Entry dot
        ctx.fillStyle = "#3b82f6";
        ctx.beginPath(); ctx.arc(xOf(0), yOf(hist[0].pnl_inr), 5, 0, Math.PI * 2); ctx.fill();
        ctx.fillStyle = "#93c5fd";
        ctx.font = "10px sans-serif";
        ctx.textAlign = "left";
        ctx.fillText("ENTRY " + (hist[0].t || ""), xOf(0) + 6, Math.max(padT + 10, yOf(hist[0].pnl_inr) - 6));

        if (hoverIdx !== null && hist[hoverIdx]) {{
          const pt = hist[hoverIdx];
          const hx = xOf(hoverIdx), hy = yOf(pt.pnl_inr);
          ctx.strokeStyle = "rgba(255,255,255,0.35)";
          ctx.beginPath(); ctx.moveTo(hx, padT); ctx.lineTo(hx, h - padB); ctx.stroke();
          ctx.fillStyle = "#f5b731";
          ctx.beginPath(); ctx.arc(hx, hy, 5, 0, Math.PI * 2); ctx.fill();
        }}
      }} else {{
        const vals = [];
        hist.forEach(p => {{ vals.push(p.delta_price, p.bybit_price); }});
        let minV = Math.min(...vals), maxV = Math.max(...vals);
        if (minV === maxV) {{ minV = Math.max(0, minV - 1); maxV += 1; }}
        const yOf = (v) => padT + ((maxV - v) / (maxV - minV)) * ph;

        ctx.fillStyle = "#8b9bb4";
        ctx.font = "11px sans-serif";
        ctx.textAlign = "right";
        ctx.fillText("$" + maxV.toFixed(2), padL - 6, padT + 10);
        ctx.fillText("$" + ((maxV + minV) / 2).toFixed(2), padL - 6, padT + ph / 2);
        ctx.fillText("$" + minV.toFixed(2), padL - 6, h - padB);

        // Delta Price (Blue)
        ctx.strokeStyle = "#38bdf8";
        ctx.lineWidth = 2.2;
        ctx.beginPath();
        hist.forEach((p, i) => {{
          const x = xOf(i), y = yOf(p.delta_price);
          if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
        }});
        ctx.stroke();

        // Bybit/Shark Price (Gold)
        ctx.strokeStyle = "#f5b731";
        ctx.lineWidth = 2.2;
        ctx.beginPath();
        hist.forEach((p, i) => {{
          const x = xOf(i), y = yOf(p.bybit_price);
          if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
        }});
        ctx.stroke();

        ctx.fillStyle = "#38bdf8"; ctx.font = "11px sans-serif"; ctx.textAlign = "left";
        ctx.fillText("■ Delta Price ($)", padL + 6, padT + 12);
        ctx.fillStyle = "#f5b731";
        ctx.fillText("■ Bybit/Shark Price ($)", padL + 115, padT + 12);

        if (hoverIdx !== null && hist[hoverIdx]) {{
          const pt = hist[hoverIdx];
          const hx = xOf(hoverIdx);
          ctx.strokeStyle = "rgba(255,255,255,0.35)";
          ctx.beginPath(); ctx.moveTo(hx, padT); ctx.lineTo(hx, h - padB); ctx.stroke();
        }}
      }}

      // X-axis Time Labels (Entry -> Mid -> Latest)
      ctx.fillStyle = "#8b9bb4";
      ctx.font = "11px sans-serif";
      ctx.textAlign = "left";
      ctx.fillText(hist[0].t || hist[0].ts, padL, h - 8);
      if (hist.length > 2) {{
        const mid = hist[Math.floor(hist.length / 2)];
        ctx.textAlign = "center";
        ctx.fillText(mid.t || mid.ts, padL + pw / 2, h - 8);
      }}
      if (hist.length > 1) {{
        const last = hist[hist.length - 1];
        ctx.textAlign = "right";
        ctx.fillText(last.t || last.ts, w - padR, h - 8);
      }}

      if (hoverIdx !== null && hist[hoverIdx]) {{
        const pt = hist[hoverIdx];
        const spread = (Number(pt.bybit_price) - Number(pt.delta_price)).toFixed(2);
        document.getElementById("tradeHover").innerHTML =
          `<span>Time: <b>${{pt.ts}}</b></span>` +
          `<span>P&amp;L: <b style="color:${{pt.pnl_inr >= 0 ? 'var(--green)' : 'var(--red)'}}">${{fmtInr(pt.pnl_inr)}} (${{fmtUsd(pt.pnl_usd)}})</b></span>` +
          `<span>Delta Price: <b style="color:#38bdf8">$${{Number(pt.delta_price).toFixed(2)}}</b></span>` +
          `<span>Bybit/Shark Price: <b style="color:var(--gold)">$${{Number(pt.bybit_price).toFixed(2)}}</b></span>` +
          `<span>Spread: <b>$${{spread}}</b></span>` +
          `<span>Spot: <b>$${{Number(pt.spot || 0).toLocaleString()}}</b></span>`;
      }}
    }}

    function setupTradeHover() {{
      const canvas = document.getElementById("tradeCanvas");
      const handle = (clientX) => {{
        const hist = (currentModalTrade && currentModalTrade.pnl_history) || [];
        if (!hist.length) return;
        const rect = canvas.getBoundingClientRect();
        const padL = 58, padR = 16, pw = rect.width - padL - padR;
        const rel = Math.max(0, Math.min(1, (clientX - rect.left - padL) / Math.max(1, pw)));
        const idx = hist.length === 1 ? 0 : Math.round(rel * (hist.length - 1));
        drawTradeChart(idx);
      }};
      canvas.addEventListener("mousemove", e => handle(e.clientX));
      canvas.addEventListener("touchmove", e => {{ if (e.touches[0]) handle(e.touches[0].clientX); }}, {{passive: true}});
    }}

    function setModalChartMode(mode) {{
      modalChartMode = mode;
      document.getElementById("modePnlBtn").className = "tab-btn" + (mode === "pnl" ? " active" : "");
      document.getElementById("modePriceBtn").className = "tab-btn" + (mode === "prices" ? " active" : "");
      drawTradeChart(null);
    }}

    async function openTradeModal(tradeId) {{
      const res = await fetch("/api/paper/trade/" + encodeURIComponent(tradeId));
      const data = await res.json();
      if (!data.ok || !data.trade) return;
      const t = data.trade;
      currentModalTrade = t;
      document.getElementById("modalTitle").textContent = `${{t.asset}} ${{t.expiry}} $${{t.strike}} ${{t.type}} (Qty: ${{t.qty}})`;
      document.getElementById("modalSub").textContent =
        `Opened: ${{t.opened_at}}${{t.closed_at ? "  |  Closed: " + t.closed_at + " (" + t.reason + ")" : "  |  Status: OPEN"}}`;
      document.getElementById("modalPointsBadge").textContent = `${{(t.pnl_history || []).length}} points stored`;
      document.getElementById("modalNoteInput").value = t.notes || "";

      const mfe = t.max_profit_inr || 0;
      const mae = t.max_dd_inr || 0;
      document.getElementById("modalStatsStrip").innerHTML = `
        <div class="kpi"><div class="kpi-label">Entry Prices (D / CS)</div><div class="kpi-val" style="font-size:13px;">$${{t.entry_buy_usd}} / $${{t.entry_sell_usd}}</div><div class="kpi-sub">Spot: $${{Number(t.entry_spot || 0).toLocaleString()}}</div></div>
        <div class="kpi"><div class="kpi-label">Max Profit (MFE)</div><div class="kpi-val" style="font-size:13px; color:var(--green);">${{fmtInr(mfe)}}</div><div class="kpi-sub">${{t.max_profit_at || t.opened_at}}</div></div>
        <div class="kpi"><div class="kpi-label">Max Drawdown (MAE)</div><div class="kpi-val" style="font-size:13px; color:var(--red);">${{fmtInr(mae)}}</div><div class="kpi-sub">${{t.max_dd_at || t.opened_at}}</div></div>
        <div class="kpi"><div class="kpi-label">${{t.closed_at ? "Final Realized" : "Current Unrealized"}}</div><div class="kpi-val" style="font-size:13px; color:${{(t.closed_at ? t.realized_inr : t.unrealized_inr) >= 0 ? 'var(--green)' : 'var(--red)'}};">${{fmtInr(t.closed_at ? t.realized_inr : t.unrealized_inr)}}</div><div class="kpi-sub">${{fmtUsd(t.closed_at ? t.realized_usd : t.unrealized_usd)}}</div></div>
      `;

      document.getElementById("tradeModalBg").classList.add("open");
      setTimeout(() => drawTradeChart(null), 50);
    }}

    function closeTradeModal() {{
      document.getElementById("tradeModalBg").classList.remove("open");
      currentModalTrade = null;
    }}

    async function saveModalNote() {{
      if (!currentModalTrade) return;
      const note = document.getElementById("modalNoteInput").value;
      const res = await fetch("/api/paper/trade/" + encodeURIComponent(currentModalTrade.id) + "/note", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{note}})
      }});
      const data = await res.json();
      if (data.ok) {{
        showToast("Trade note saved to server disk.");
        renderPaper(data.paper);
      }}
    }}

    function renderClosedTable() {{
      if (!lastPaper) return;
      const af = document.getElementById("histAssetFilter").value;
      const of = document.getElementById("histOutcomeFilter").value;
      let list = lastPaper.closed_trades || [];
      if (af !== "ALL") list = list.filter(t => t.asset === af);
      if (of === "WIN") list = list.filter(t => t.realized_inr > 0);
      if (of === "LOSS") list = list.filter(t => t.realized_inr < 0);

      const closedBody = document.getElementById("closedBody");
      if (list.length === 0) {{
        closedBody.innerHTML = '<tr><td colspan="11" style="color:var(--muted); text-align:center;">No matching ended trades.</td></tr>';
        return;
      }}
      closedBody.innerHTML = list.map(t => `
        <tr>
          <td style="font-size:11.5px;">${{t.opened_at || "—"}}</td>
          <td style="font-size:11.5px;">${{t.closed_at}}</td>
          <td class="${{assetClass(t.asset)}}">${{t.asset}}</td>
          <td>${{t.expiry}} $${{t.strike}} ${{t.type}}</td>
          <td>${{t.qty}}</td>
          <td>${{t.reason}}</td>
          <td>$${{t.entry_buy_usd}} / $${{t.entry_sell_usd}}</td>
          <td>$${{t.exit_delta_usd}} / $${{t.exit_shark_usd}}</td>
          <td style="font-size:11.5px;"><span style="color:var(--green)">${{fmtInr(t.max_profit_inr || 0)}}</span> / <span style="color:var(--red)">${{fmtInr(t.max_dd_inr || 0)}}</span></td>
          <td style="color:${{t.realized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">${{fmtUsd(t.realized_usd)}} | ${{fmtInr(t.realized_inr)}}</td>
          <td><button class="mini" onclick="openTradeModal('${{t.id}}')">📈 Graph (${{t.history_points || 0}})${{t.notes ? " 📝" : ""}}</button></td>
        </tr>
      `).join("");
    }}

    function renderPaper(p) {{
      if (!p) return;
      lastPaper = p;
      algoEnabled = !!p.algo_enabled;
      const btn = document.getElementById("toggleAlgoBtn");
      btn.textContent = algoEnabled ? "Start Paper Algo: ON" : "Start Paper Algo: OFF";
      btn.className = algoEnabled ? "toggle-on" : "";

      const lb = document.getElementById("ledgerBadge");
      lb.textContent = p.ledger_saved ? "Ledger: Saved on Disk" : "Ledger: Memory";
      if (p.ledger_saved) lb.className = "badge ok";

      if (!configSyncedOnce && p.config) {{
        configSyncedOnce = true;
        document.getElementById("algoAssets").value = p.config.assets || "ALL";
        document.getElementById("algoMinReturn").value = p.config.min_return_pct ?? 50;
        document.getElementById("algoLiqPct").value = p.config.liquidity_usage_pct ?? 50;
        document.getElementById("algoMaxAlloc").value = p.config.max_alloc_pct ?? 20;
        document.getElementById("algoMaxTrades").value = p.config.max_open_trades ?? 3;
        document.getElementById("algoMinQty").value = p.config.min_qty ?? 0.01;
        document.getElementById("algoDeltaRate").value = p.config.delta_rate ?? 85;
        document.getElementById("algoSharkRate").value = p.config.shark_rate ?? 102;
        document.getElementById("algoFee").value = p.config.fee_per_leg_usd ?? 1.5;
        document.getElementById("algoScanSec").value = p.config.scan_interval_sec ?? 5;
        document.getElementById("algoTgChat").value = p.config.telegram_chat_id || "";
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

      const a = p.analytics || {{}};
      document.getElementById("kpiWinRate").textContent = (a.win_rate_pct || 0) + "%";
      document.getElementById("kpiWinCount").textContent = `${{a.wins || 0}}W / ${{a.losses || 0}}L (${{a.total_closed || 0}} total)`;
      document.getElementById("kpiPF").textContent = Number(a.profit_factor || 0).toFixed(2);
      document.getElementById("kpiMaxDd").textContent = fmtInr(a.max_dd_inr || 0);
      document.getElementById("kpiMaxDdPct").textContent = (a.max_dd_pct || 0) + "%";
      document.getElementById("kpiBestWorst").textContent = `${{fmtInr(a.best_trade_inr || 0)}} / ${{fmtInr(a.worst_trade_inr || 0)}}`;
      document.getElementById("kpiMfeMae").textContent = `${{fmtInr(a.avg_mfe_inr || 0)}} / ${{fmtInr(a.avg_mae_inr || 0)}}`;

      portfolioCurve = p.equity_curve || [];
      drawPortfolioChart(null);

      const openBody = document.getElementById("openBody");
      if (!p.open_positions || p.open_positions.length === 0) {{
        openBody.innerHTML = '<tr><td colspan="9" style="color:var(--muted); text-align:center;">No open paper positions.</td></tr>';
      }} else {{
        openBody.innerHTML = p.open_positions.map(pos => `
          <tr>
            <td style="font-size:11.5px;">${{pos.opened_at}}</td>
            <td class="${{assetClass(pos.asset)}}">${{pos.asset}}</td>
            <td>${{pos.expiry}} $${{pos.strike}} ${{pos.type}}</td>
            <td>${{pos.qty}}</td>
            <td>$${{pos.entry_buy_usd}} / $${{pos.entry_sell_usd}}</td>
            <td>$${{Number(pos.current_delta_bid).toFixed(2)}} / $${{Number(pos.current_bybit_ask).toFixed(2)}}</td>
            <td style="font-size:11.5px;"><span style="color:var(--green)">${{fmtInr(pos.max_profit_inr || 0)}}</span> / <span style="color:var(--red)">${{fmtInr(pos.max_dd_inr || 0)}}</span></td>
            <td style="color:${{pos.unrealized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">${{fmtUsd(pos.unrealized_usd)}} | ${{fmtInr(pos.unrealized_inr)}}</td>
            <td style="display:flex; gap:5px;">
              <button class="mini" onclick="openTradeModal('${{pos.id}}')">📈 Graph (${{pos.history_points || 0}})</button>
              <button class="mini danger" onclick="closePaper('${{pos.id}}')">Close</button>
            </td>
          </tr>
        `).join("");
      }}
      renderClosedTable();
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
        scan_interval_sec: parseFloat(document.getElementById("algoScanSec").value) || 5,
        telegram_chat_id: document.getElementById("algoTgChat").value.trim(),
      }};
      const tok = document.getElementById("algoTgToken").value.trim();
      if (tok) payload.telegram_bot_token = tok;
      const res = await fetch("/api/paper/config", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify(payload)
      }});
      const data = await res.json();
      renderPaper(data.paper);
      showToast("Settings saved to server disk.");
    }}

    document.getElementById("toggleAlgoBtn").addEventListener("click", () => pushAlgoConfig(!algoEnabled));
    document.getElementById("saveAlgoBtn").addEventListener("click", () => pushAlgoConfig(algoEnabled));
    document.getElementById("testTgBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/paper/test-telegram", {{method: "POST"}});
      const data = await res.json();
      showToast(data.ok ? "Telegram test sent!" : ("Telegram error: " + data.message));
    }});
    document.getElementById("exportCsvBtn").addEventListener("click", () => {{ window.location.href = "/api/paper/export"; }});
    document.getElementById("resetPaperBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/paper/reset", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{starting_capital_inr: 100000}})}});
      const data = await res.json();
      renderPaper(data.paper);
    }});
    document.getElementById("histAssetFilter").addEventListener("change", renderClosedTable);
    document.getElementById("histOutcomeFilter").addEventListener("change", renderClosedTable);

    setupPortfolioHover();
    setupTradeHover();
    tickPaper();
    setInterval(tickPaper, 2000);
  </script>
</body>
</html>
"""

LIVE_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Live Algo &amp; Secure API Vault</title>
  <style>{SHARED_CSS}
    .vault-grid {{ display: grid; grid-template-columns: repeat(3, 1fr); gap: 14px; }}
    @media (max-width: 980px) {{ .vault-grid {{ grid-template-columns: 1fr; }} }}
    .badge {{ display: inline-block; padding: 3px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; border: 1px solid var(--border); background: #0e1420; }}
    .badge.ok {{ border-color: var(--green); color: var(--green); background: rgba(34,197,94,0.12); }}
    .badge.warn {{ border-color: var(--gold); color: var(--gold); }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:18px; flex-wrap:wrap;">
        <h1>Gold Detector v6</h1>
        <div class="nav">
          <a href="/">1. Live Scanner</a>
          <a href="/paper">2. Paper Trading Algo</a>
          <a href="/live" class="active">3. Live Algo &amp; Vault</a>
        </div>
      </div>
      <div class="status">
        <span class="badge ok">Encrypted Vault (0600)</span>
        <span id="pinBadge" class="badge warn">PIN Check...</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>
    <div id="toastBanner" class="toast"></div>

    <div id="lockCard" class="card" style="display:none; max-width:460px; margin:40px auto;">
      <h3 style="margin-top:0;">🔒 Unlock Live API Vault</h3>
      <p style="font-size:13px; color:var(--muted);">Enter your Admin PIN to access encrypted Delta India, Shark, and CoinSwitch PRO keys.</p>
      <div style="display:flex; gap:8px;">
        <input id="unlockPinInput" type="password" placeholder="Enter Admin PIN" style="flex:1;" />
        <button class="primary" onclick="unlockVault()">Unlock</button>
      </div>
    </div>

    <div id="liveMain" style="display:none;">
      <div class="card">
        <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px;">
          <div>
            <h3 style="margin:0; font-size:15px;">🔐 Website Security &amp; Admin PIN</h3>
            <div style="font-size:12px; color:var(--muted); margin-top:3px;">API secrets are encrypted at rest on your Oracle server and never sent back to any browser.</div>
          </div>
          <div style="display:flex; gap:8px; align-items:center;">
            <input id="newPinInput" type="password" placeholder="New PIN (min 4 chars)" style="width:170px;" />
            <button onclick="setAdminPin()">Set / Update PIN</button>
          </div>
        </div>
      </div>

      <div class="vault-grid">
        <div class="card">
          <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:10px;">
            <h3 style="margin:0; font-size:15px;">1. Delta Exchange India</h3>
            <span id="deltaStatus" class="badge">Not Set</span>
          </div>
          <div class="field" style="margin-bottom:8px;"><label>API Key</label><input id="deltaKey" type="password" placeholder="Paste Delta API Key" /></div>
          <div class="field" style="margin-bottom:8px;"><label>API Secret</label><input id="deltaSecret" type="password" placeholder="Paste Delta API Secret" /></div>
          <div class="field"><label>Environment</label>
            <select id="deltaTestnet">
              <option value="false">Mainnet (india.delta.exchange)</option>
              <option value="true">Testnet (testnet.deltaex.org)</option>
            </select>
          </div>
        </div>

        <div class="card">
          <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:10px;">
            <h3 style="margin:0; font-size:15px;">2. Shark Exchange</h3>
            <span id="sharkStatus" class="badge">Not Set</span>
          </div>
          <div class="field" style="margin-bottom:8px;"><label>API Key</label><input id="sharkKey" type="password" placeholder="Paste Shark API Key" /></div>
          <div class="field" style="margin-bottom:8px;"><label>API Secret</label><input id="sharkSecret" type="password" placeholder="Paste Shark API Secret" /></div>
          <div class="field"><label>Base URL</label><input id="sharkBaseUrl" type="text" value="https://api.sharkexchange.in" /></div>
        </div>

        <div class="card">
          <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:10px;">
            <h3 style="margin:0; font-size:15px;">3. CoinSwitch PRO</h3>
            <span id="csStatus" class="badge">Not Set</span>
          </div>
          <div class="field" style="margin-bottom:8px;"><label>API Key</label><input id="csKey" type="password" placeholder="Paste CoinSwitch API Key" /></div>
          <div class="field" style="margin-bottom:8px;"><label>API Secret</label><input id="csSecret" type="password" placeholder="Paste CoinSwitch Secret" /></div>
          <div class="field"><label>Base URL</label><input id="csBaseUrl" type="text" value="https://coinswitch.co" /></div>
        </div>
      </div>

      <div style="display:flex; gap:10px; flex-wrap:wrap; margin-bottom:16px;">
        <button class="primary" onclick="saveVaultKeys()">Save Encrypted API Keys</button>
        <button onclick="testVaultConnections()">Test Connection &amp; Balances</button>
      </div>
      <div id="testResultsBox" class="card" style="display:none; font-size:13px;"></div>

      <div class="card">
        <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:12px;">
          <h3 style="margin:0; font-size:15px;">Live Execution &amp; Risk Controls</h3>
          <div style="display:flex; gap:8px; flex-wrap:wrap;">
            <button id="liveToggleBtn" onclick="toggleLiveAlgo()">Live Algo: OFF</button>
            <button class="primary" onclick="saveLiveConfig()">Save Risk Settings</button>
            <button class="danger" onclick="triggerKillSwitch()">🛑 EMERGENCY KILL SWITCH</button>
          </div>
        </div>
        <div class="controls" style="margin-bottom:0;">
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
          <div class="field"><label>Assets</label>
            <select id="liveAssets">
              <option value="ALL">All (BTC + ETH + XAUT)</option>
              <option value="BTC">BTC Only</option>
              <option value="ETH">ETH Only</option>
              <option value="XAUT">XAUT Only</option>
            </select>
          </div>
          <div class="field"><label>Min Return (%)</label><input id="liveMinRet" type="number" value="50" style="width:90px;" /></div>
          <div class="field"><label>Max Trade ($)</label><input id="liveMaxUsd" type="number" value="200" style="width:95px;" /></div>
          <div class="field"><label>Max Open</label><input id="liveMaxOpen" type="number" value="2" style="width:75px;" /></div>
          <div class="field"><label>Daily Loss Limit ($)</label><input id="liveDailyLoss" type="number" value="50" style="width:110px;" /></div>
          <div class="field"><label>Cooldown (s)</label><input id="liveCooldown" type="number" value="30" style="width:85px;" /></div>
        </div>
      </div>

      <div class="card">
        <h3 style="margin-top:0; font-size:15px;">Live Vault &amp; Execution Log</h3>
        <table>
          <thead><tr><th>Time (IST)</th><th>Level</th><th>Message</th></tr></thead>
          <tbody id="liveLogBody"><tr><td colspan="3" style="color:var(--muted); text-align:center;">No live events logged yet.</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <script>
    let liveEnabled = false;
    function showToast(msg) {{
      const el = document.getElementById("toastBanner");
      el.textContent = msg; el.style.display = "block";
      setTimeout(() => {{ el.style.display = "none"; }}, 3500);
    }}
    function showErr(msg) {{
      const el = document.getElementById("errorBanner");
      el.textContent = msg; el.style.display = "block";
    }}

    function renderLive(l) {{
      if (!l) return;
      document.getElementById("lockCard").style.display = "none";
      document.getElementById("liveMain").style.display = "block";
      const pb = document.getElementById("pinBadge");
      pb.textContent = l.has_pin ? "PIN Protected 🔒" : "No PIN Set (Recommended)";
      pb.className = l.has_pin ? "badge ok" : "badge warn";

      const ks = l.keys_status || {{}};
      document.getElementById("deltaStatus").textContent = ks.delta_key_set ? ("Saved " + ks.delta_key_masked) : "Not Set";
      document.getElementById("deltaStatus").className = ks.delta_key_set ? "badge ok" : "badge";
      document.getElementById("sharkStatus").textContent = ks.shark_key_set ? ("Saved " + ks.shark_key_masked) : "Not Set";
      document.getElementById("sharkStatus").className = ks.shark_key_set ? "badge ok" : "badge";
      document.getElementById("csStatus").textContent = ks.coinswitch_key_set ? ("Saved " + ks.coinswitch_key_masked) : "Not Set";
      document.getElementById("csStatus").className = ks.coinswitch_key_set ? "badge ok" : "badge";

      const c = l.config || {{}};
      liveEnabled = !!c.live_enabled;
      const btn = document.getElementById("liveToggleBtn");
      btn.textContent = liveEnabled ? "Live Algo: ON" : "Live Algo: OFF";
      btn.className = liveEnabled ? "toggle-on" : "";

      document.getElementById("deltaTestnet").value = c.delta_testnet ? "true" : "false";
      document.getElementById("sharkBaseUrl").value = c.shark_base_url || "https://api.sharkexchange.in";
      document.getElementById("csBaseUrl").value = c.coinswitch_base_url || "https://coinswitch.co";
      document.getElementById("liveExecMode").value = c.exec_mode || "DRY_RUN";
      document.getElementById("liveSellVenue").value = c.sell_venue || "SHARK";
      document.getElementById("liveAssets").value = c.assets || "ALL";
      document.getElementById("liveMinRet").value = c.min_return_pct ?? 50;
      document.getElementById("liveMaxUsd").value = c.max_trade_usd ?? 200;
      document.getElementById("liveMaxOpen").value = c.max_open_trades ?? 2;
      document.getElementById("liveDailyLoss").value = c.daily_loss_limit_usd ?? 50;
      document.getElementById("liveCooldown").value = c.cooldown_sec ?? 30;

      const logs = l.live_logs || [];
      const lb = document.getElementById("liveLogBody");
      lb.innerHTML = logs.length ? logs.map(x => `<tr><td>${{x.ts}}</td><td>${{x.level}}</td><td>${{x.msg}}</td></tr>`).join("")
        : '<tr><td colspan="3" style="color:var(--muted); text-align:center;">No live events logged yet.</td></tr>';
    }}

    async function loadLive() {{
      const res = await fetch("/api/live/status");
      const data = await res.json();
      if (data.locked) {{
        document.getElementById("lockCard").style.display = "block";
        document.getElementById("liveMain").style.display = "none";
        document.getElementById("pinBadge").textContent = "Locked 🔒";
      }} else {{
        renderLive(data.live);
      }}
    }}

    async function unlockVault() {{
      const pin = document.getElementById("unlockPinInput").value;
      const res = await fetch("/api/live/pin/unlock", {{
        method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{pin}})
      }});
      if (!res.ok) {{ showErr("Incorrect Admin PIN."); return; }}
      document.getElementById("errorBanner").style.display = "none";
      const data = await res.json();
      renderLive(data.live);
    }}

    async function setAdminPin() {{
      const pin = document.getElementById("newPinInput").value;
      const res = await fetch("/api/live/pin/set", {{
        method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{pin}})
      }});
      const data = await res.json();
      if (!res.ok) {{ showErr(data.detail || "Failed to set PIN"); return; }}
      document.getElementById("newPinInput").value = "";
      renderLive(data.live);
      showToast("Admin PIN saved! Vault is now PIN-protected.");
    }}

    async function saveVaultKeys() {{
      const payload = {{
        delta_api_key: document.getElementById("deltaKey").value,
        delta_api_secret: document.getElementById("deltaSecret").value,
        delta_testnet: document.getElementById("deltaTestnet").value === "true",
        shark_api_key: document.getElementById("sharkKey").value,
        shark_api_secret: document.getElementById("sharkSecret").value,
        shark_base_url: document.getElementById("sharkBaseUrl").value,
        coinswitch_api_key: document.getElementById("csKey").value,
        coinswitch_api_secret: document.getElementById("csSecret").value,
        coinswitch_base_url: document.getElementById("csBaseUrl").value,
      }};
      const res = await fetch("/api/live/keys", {{
        method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify(payload)
      }});
      const data = await res.json();
      ["deltaKey","deltaSecret","sharkKey","sharkSecret","csKey","csSecret"].forEach(id => document.getElementById(id).value = "");
      renderLive(data.live);
      showToast("API keys encrypted & saved on server.");
    }}

    async function testVaultConnections() {{
      const box = document.getElementById("testResultsBox");
      box.style.display = "block";
      box.textContent = "Testing connections...";
      const res = await fetch("/api/live/test", {{method: "POST"}});
      const data = await res.json();
      const r = data.results || {{}};
      box.innerHTML = `
        <b>Connection Test Results:</b><br/>
        • <b>Delta India:</b> ${{r.delta?.ok ? "✅ " + (r.delta.balances || []).join(", ") : "❌ " + (r.delta?.error || "Failed")}}<br/>
        • <b>Shark Exchange:</b> ${{r.shark?.ok ? "✅ " + r.shark.status : "⚠️ " + r.shark?.status}}<br/>
        • <b>CoinSwitch PRO:</b> ${{r.coinswitch?.ok ? "✅ " + r.coinswitch.status : "⚠️ " + r.coinswitch?.status}}
      `;
    }}

    async function saveLiveConfig(toggle) {{
      const payload = {{
        live_enabled: toggle !== undefined ? toggle : liveEnabled,
        exec_mode: document.getElementById("liveExecMode").value,
        sell_venue: document.getElementById("liveSellVenue").value,
        assets: document.getElementById("liveAssets").value,
        min_return_pct: parseFloat(document.getElementById("liveMinRet").value) || 50,
        max_trade_usd: parseFloat(document.getElementById("liveMaxUsd").value) || 200,
        max_open_trades: parseInt(document.getElementById("liveMaxOpen").value) || 2,
        daily_loss_limit_usd: parseFloat(document.getElementById("liveDailyLoss").value) || 50,
        cooldown_sec: parseInt(document.getElementById("liveCooldown").value) || 30,
        kill_switch: false,
      }};
      const res = await fetch("/api/live/config", {{
        method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify(payload)
      }});
      const data = await res.json();
      renderLive(data.live);
      showToast("Live settings saved.");
    }}

    function toggleLiveAlgo() {{ saveLiveConfig(!liveEnabled); }}

    async function triggerKillSwitch() {{
      const res = await fetch("/api/live/kill", {{method: "POST"}});
      const data = await res.json();
      renderLive(data.live);
      showErr("EMERGENCY KILL SWITCH ACTIVATED — Live Algo halted.");
    }}

    loadLive();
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
    print("Starting Gold Detector v6 (Scanner: / | Paper Algo: /paper | Live Vault: /live) ...")
    uvicorn.run(app, host="0.0.0.0", port=8000)
