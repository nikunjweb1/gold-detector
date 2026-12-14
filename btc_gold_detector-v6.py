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
import csv
from datetime import datetime, timezone
import hashlib
import hmac
import io
import json
import math
import os
import pathlib
import re
import secrets
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
import uuid

from fastapi import Body, FastAPI, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
import requests
import uvicorn

app = FastAPI(title="Gold Detector v6 — Scanner & Paper Algo")

DELTA_TICKERS_URL = "https://api.india.delta.exchange/v2/tickers"
DELTA_API_MAINNET = "https://api.india.delta.exchange"
DELTA_API_TESTNET = "https://cdn-ind.testnet.deltaex.org"
BYBIT_TICKERS_URL = "https://blue-frog-fe85." + "nikunjweb1.workers.dev/"
BYBIT_TICKERS_URLS = [
    BYBIT_TICKERS_URL,
    "https://api.bybit." + "com/v5/market/tickers",
    "https://api.bytick." + "com/v5/market/tickers",
    "https://api.bybit." + "global/v5/market/tickers",
]

DATA_DIR = pathlib.Path(os.path.expanduser("~"))
PAPER_LEDGER_PATH = DATA_DIR / "paper_ledger.json"
LIVE_LEDGER_PATH = DATA_DIR / "live_ledger.json"
VAULT_PATH = DATA_DIR / "live_vault.json"
KEY_FILE_PATH = DATA_DIR / ".gold_detector.key"

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json"})

BYBIT_CACHE_LOCK = threading.Lock()
BYBIT_COIN_CACHE: Dict[str, Dict[str, Any]] = {}
BYBIT_CACHE_TTL_SEC = 2.5
BYBIT_STALE_GRACE_SEC = 25.0


def _atomic_write_json(path: pathlib.Path, data: Dict[str, Any], chmod_mode: Optional[int] = None) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
    if chmod_mode is not None:
        try:
            os.chmod(tmp, chmod_mode)
        except OSError:
            pass
    os.replace(tmp, path)
    if chmod_mode is not None:
        try:
            os.chmod(path, chmod_mode)
        except OSError:
            pass


def _load_key_bytes() -> bytes:
    if KEY_FILE_PATH.exists():
        raw = KEY_FILE_PATH.read_text(encoding="utf-8").strip()
        try:
            key = base64.urlsafe_b64decode(raw.encode("ascii"))
            if len(key) >= 32:
                return key[:32]
        except Exception:
            pass
    key = secrets.token_bytes(32)
    KEY_FILE_PATH.write_text(base64.urlsafe_b64encode(key).decode("ascii"), encoding="utf-8")
    try:
        os.chmod(KEY_FILE_PATH, 0o600)
    except OSError:
        pass
    return key


SERVER_KEY = _load_key_bytes()


def _seal_text(plaintext: str) -> str:
    if not plaintext:
        return ""
    nonce = secrets.token_bytes(16)
    pt = plaintext.encode("utf-8")
    stream = bytearray()
    c = 0
    while len(stream) < len(pt):
        stream.extend(hmac.new(SERVER_KEY, nonce + c.to_bytes(4, "big"), hashlib.sha256).digest())
        c += 1
    ct = bytes(a ^ b for a, b in zip(pt, stream[: len(pt)]))
    tag = hmac.new(SERVER_KEY, nonce + ct, hashlib.sha256).digest()
    return base64.urlsafe_b64encode(nonce + tag + ct).decode("ascii")


def _unseal_text(token: str) -> str:
    if not token:
        return ""
    try:
        raw = base64.urlsafe_b64decode(token.encode("ascii"))
        if len(raw) < 48:
            return ""
        nonce, tag, ct = raw[:16], raw[16:48], raw[48:]
        if not hmac.compare_digest(tag, hmac.new(SERVER_KEY, nonce + ct, hashlib.sha256).digest()):
            return ""
        stream = bytearray()
        c = 0
        while len(stream) < len(ct):
            stream.extend(hmac.new(SERVER_KEY, nonce + c.to_bytes(4, "big"), hashlib.sha256).digest())
            c += 1
        return bytes(a ^ b for a, b in zip(ct, stream[: len(ct)])).decode("utf-8")
    except Exception:
        return ""


def _hash_pin(pin: str, salt: Optional[str] = None) -> str:
    s = salt or secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", pin.encode("utf-8"), s.encode("utf-8"), 120_000)
    return f"{s}${base64.urlsafe_b64encode(dk).decode('ascii')}"


def _verify_pin(pin: str, stored: str) -> bool:
    if not stored or "$" not in stored:
        return False
    s, _ = stored.split("$", 1)
    return hmac.compare_digest(_hash_pin(pin, s), stored)


def _make_session_token() -> str:
    exp = int(time.time()) + 86400 * 7
    payload = f"admin:{exp}"
    sig = hmac.new(SERVER_KEY, payload.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"{payload}:{sig}"


def _verify_session_token(token: Optional[str]) -> bool:
    if not token or token.count(":") != 2:
        return False
    u, exp_s, sig = token.split(":", 2)
    try:
        if int(exp_s) < int(time.time()):
            return False
    except ValueError:
        return False
    return hmac.compare_digest(sig, hmac.new(SERVER_KEY, f"{u}:{exp_s}".encode("utf-8"), hashlib.sha256).hexdigest())



class SecretVault:
    """Encrypted local vault for Delta India, CoinSwitch PRO, and Shark API keys + Admin PIN."""
    def __init__(self, path: pathlib.Path = VAULT_PATH) -> None:
        self.path = path
        self.lock = threading.Lock()
        self.data: Dict[str, Any] = {
            "pin_hash": "",
            "delta_api_key": "",
            "delta_api_secret": "",
            "delta_testnet": False,
            "coinswitch_api_key": "",
            "coinswitch_api_secret": "",
            "coinswitch_base_url": "https://coinswitch.co/trade/api/v2",
            "shark_api_key": "",
            "shark_api_secret": "",
            "shark_base_url": "",
            "telegram_bot_token": "",
            "telegram_chat_id": "",
        }
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                for k in self.data:
                    if k in raw:
                        self.data[k] = raw[k]
        except Exception:
            pass

    def _save(self) -> None:
        _atomic_write_json(self.path, self.data, chmod_mode=0o600)

    def has_pin(self) -> bool:
        with self.lock:
            return bool(self.data.get("pin_hash"))

    def set_pin(self, new_pin: str) -> None:
        with self.lock:
            self.data["pin_hash"] = _hash_pin(new_pin) if new_pin else ""
            self._save()

    def check_pin(self, pin: str) -> bool:
        with self.lock:
            h = self.data.get("pin_hash", "")
            if not h:
                return True
            return _verify_pin(pin, h)

    def is_authorized(self, request: Request) -> bool:
        if not self.has_pin():
            return True
        tok = request.cookies.get("gd_session")
        return _verify_session_token(tok)

    def update_keys(self, updates: Dict[str, Any]) -> None:
        with self.lock:
            secret_fields = (
                "delta_api_key", "delta_api_secret",
                "coinswitch_api_key", "coinswitch_api_secret",
                "shark_api_key", "shark_api_secret",
                "telegram_bot_token",
            )
            for f in secret_fields:
                val = updates.get(f)
                if isinstance(val, str) and val.strip():
                    self.data[f] = _seal_text(val.strip())
            for f in ("coinswitch_base_url", "shark_base_url", "telegram_chat_id"):
                if f in updates and updates[f] is not None:
                    self.data[f] = str(updates[f]).strip()
            if "delta_testnet" in updates:
                self.data["delta_testnet"] = bool(updates["delta_testnet"])
            self._save()

    def get_plain(self, field: str) -> str:
        with self.lock:
            val = self.data.get(field, "")
            if field in (
                "delta_api_key", "delta_api_secret",
                "coinswitch_api_key", "coinswitch_api_secret",
                "shark_api_key", "shark_api_secret",
                "telegram_bot_token",
            ):
                return _unseal_text(str(val))
            return str(val or "")

    def masked_status(self) -> Dict[str, Any]:
        def mask(v: str) -> str:
            if not v:
                return ""
            return ("*" * max(4, len(v) - 4)) + v[-4:]
        d_k = self.get_plain("delta_api_key")
        d_s = self.get_plain("delta_api_secret")
        c_k = self.get_plain("coinswitch_api_key")
        c_s = self.get_plain("coinswitch_api_secret")
        s_k = self.get_plain("shark_api_key")
        s_s = self.get_plain("shark_api_secret")
        tg_t = self.get_plain("telegram_bot_token")
        return {
            "pin_enabled": self.has_pin(),
            "delta_configured": bool(d_k and d_s),
            "delta_key_masked": mask(d_k),
            "delta_testnet": bool(self.data.get("delta_testnet", False)),
            "coinswitch_configured": bool(c_k and c_s),
            "coinswitch_key_masked": mask(c_k),
            "coinswitch_base_url": self.data.get("coinswitch_base_url", ""),
            "shark_configured": bool(s_k and s_s),
            "shark_key_masked": mask(s_k),
            "shark_base_url": self.data.get("shark_base_url", ""),
            "telegram_configured": bool(tg_t and self.data.get("telegram_chat_id")),
            "telegram_chat_id": self.data.get("telegram_chat_id", ""),
        }


VAULT = SecretVault()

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
    with BYBIT_CACHE_LOCK:
        cached = BYBIT_COIN_CACHE.get(base_coin)
        if cached and (now - cached["ts"]) < BYBIT_CACHE_TTL_SEC:
            return cached["data"]

    params = {
        "category": "option",
        "baseCoin": base_coin,
    }
    relay_url = PAPER_ENGINE.get_relay_url() if "PAPER_ENGINE" in globals() else ""
    candidates = ([relay_url] if relay_url else []) + BYBIT_TICKERS_URLS
    seen_u = set()
    urls = []
    for u in candidates:
        if u and u not in seen_u:
            seen_u.add(u)
            urls.append(u)

    last_exc: Optional[Exception] = None
    payload = None
    for url in urls:
        try:
            resp = SESSION.get(url, params=params, timeout=timeout)
            resp.raise_for_status()
            payload = resp.json()
            if isinstance(payload, dict) and payload.get("retCode", 0) != 0:
                raise RuntimeError(f"Bybit ({base_coin}) retCode={payload.get('retCode')} retMsg={payload.get('retMsg')}")
            break
        except Exception as exc:
            last_exc = exc
            payload = None

    if payload is None:
        with BYBIT_CACHE_LOCK:
            cached = BYBIT_COIN_CACHE.get(base_coin)
            if cached and (now - cached["ts"]) < BYBIT_STALE_GRACE_SEC:
                return cached["data"]
        raise last_exc or RuntimeError(f"Bybit ({base_coin}) fetch failed")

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


def _send_telegram_message(text: str) -> Tuple[bool, str]:
    token = VAULT.get_plain("telegram_bot_token")
    chat_id = VAULT.get_plain("telegram_chat_id")
    if not token or not chat_id:
        return False, "Telegram token or chat_id not configured."
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"},
            timeout=5.0,
        )
        if r.status_code == 200:
            return True, "OK"
        return False, f"HTTP {r.status_code}: {r.text[:120]}"
    except Exception as exc:
        return False, str(exc)


def _append_pnl_point(pos: Dict[str, Any], u_inr: float, u_usd: float, force: bool = False) -> None:
    hist = pos.setdefault("pnl_history", [])
    now_ts = int(time.time())
    now_lbl = datetime.now(timezone.utc).strftime("%H:%M:%S")
    if not hist:
        hist.append({"ts": now_ts, "t": now_lbl, "inr": round(u_inr, 2), "usd": round(u_usd, 2)})
    else:
        last = hist[-1]
        if force or (now_ts - last["ts"]) >= 12 or abs(u_inr - last["inr"]) >= 15.0:
            hist.append({"ts": now_ts, "t": now_lbl, "inr": round(u_inr, 2), "usd": round(u_usd, 2)})
            if len(hist) > 120:
                hist[:] = [hist[0]] + hist[1:-30:2] + hist[-30:]

    peak_inr = max(float(pos.get("max_profit_inr", 0.0)), u_inr)
    peak_usd = max(float(pos.get("max_profit_usd", 0.0)), u_usd)
    pos["max_profit_inr"] = round(peak_inr, 2)
    pos["max_profit_usd"] = round(peak_usd, 2)

    cur_dd_inr = min(min(0.0, u_inr), u_inr - peak_inr)
    cur_dd_usd = min(min(0.0, u_usd), u_usd - peak_usd)
    pos["max_drawdown_inr"] = round(min(float(pos.get("max_drawdown_inr", 0.0)), cur_dd_inr), 2)
    pos["max_drawdown_usd"] = round(min(float(pos.get("max_drawdown_usd", 0.0)), cur_dd_usd), 2)


def compute_portfolio_analytics(
    closed_trades: List[Dict[str, Any]],
    open_positions: List[Dict[str, Any]],
    starting_capital_inr: float,
) -> Dict[str, Any]:
    ordered = list(reversed(closed_trades))
    cum_inr = 0.0
    cum_usd = 0.0
    peak_equity_inr = starting_capital_inr
    max_dd_inr = 0.0
    max_dd_pct = 0.0

    equity_curve: List[Dict[str, Any]] = [{
        "idx": 0,
        "t": "Start",
        "equity_inr": round(starting_capital_inr, 2),
        "cum_pnl_inr": 0.0,
        "cum_pnl_usd": 0.0,
        "dd_inr": 0.0,
    }]

    wins: List[float] = []
    losses: List[float] = []
    mfe_list: List[float] = []
    mae_list: List[float] = []
    by_asset: Dict[str, Dict[str, Any]] = {}

    for i, t in enumerate(ordered, 1):
        r_inr = float(t.get("realized_inr", 0.0))
        r_usd = float(t.get("realized_usd", 0.0))
        cum_inr += r_inr
        cum_usd += r_usd
        eq = starting_capital_inr + cum_inr
        if eq > peak_equity_inr:
            peak_equity_inr = eq
        dd = eq - peak_equity_inr
        if dd < max_dd_inr:
            max_dd_inr = dd
        dd_pct = (dd / peak_equity_inr * 100.0) if peak_equity_inr > 0 else 0.0
        if dd_pct < max_dd_pct:
            max_dd_pct = dd_pct

        equity_curve.append({
            "idx": i,
            "t": str(t.get("closed_at", ""))[:16],
            "label": f"{t.get('asset')} ${t.get('strike')} {t.get('type')}",
            "equity_inr": round(eq, 2),
            "cum_pnl_inr": round(cum_inr, 2),
            "cum_pnl_usd": round(cum_usd, 2),
            "dd_inr": round(dd, 2),
        })

        if r_inr >= 0:
            wins.append(r_inr)
        else:
            losses.append(r_inr)

        mfe_list.append(float(t.get("max_profit_inr", max(0.0, r_inr))))
        mae_list.append(float(t.get("max_drawdown_inr", min(0.0, r_inr))))

        a = str(t.get("asset", "UNK"))
        slot = by_asset.setdefault(a, {"trades": 0, "wins": 0, "pnl_inr": 0.0})
        slot["trades"] += 1
        if r_inr >= 0:
            slot["wins"] += 1
        slot["pnl_inr"] = round(slot["pnl_inr"] + r_inr, 2)

    total = len(ordered)
    win_rate = (len(wins) / total * 100.0) if total > 0 else 0.0
    gross_profit = sum(wins)
    gross_loss = abs(sum(losses))
    profit_factor = round(gross_profit / gross_loss, 2) if gross_loss > 0 else (99.9 if gross_profit > 0 else 0.0)
    best_trade = max([float(t.get("realized_inr", 0.0)) for t in ordered], default=0.0)
    worst_trade = min([float(t.get("realized_inr", 0.0)) for t in ordered], default=0.0)
    avg_trade = (cum_inr / total) if total > 0 else 0.0
    avg_mfe = (sum(mfe_list) / len(mfe_list)) if mfe_list else 0.0
    avg_mae = (sum(mae_list) / len(mae_list)) if mae_list else 0.0
    current_dd_inr = equity_curve[-1]["dd_inr"] if equity_curve else 0.0

    return {
        "total_trades": total,
        "wins": len(wins),
        "losses": len(losses),
        "win_rate_pct": round(win_rate, 1),
        "profit_factor": profit_factor,
        "max_drawdown_inr": round(max_dd_inr, 2),
        "max_drawdown_pct": round(max_dd_pct, 2),
        "current_drawdown_inr": round(current_dd_inr, 2),
        "best_trade_inr": round(best_trade, 2),
        "worst_trade_inr": round(worst_trade, 2),
        "avg_trade_inr": round(avg_trade, 2),
        "avg_mfe_inr": round(avg_mfe, 2),
        "avg_mae_inr": round(avg_mae, 2),
        "by_asset": by_asset,
        "equity_curve": equity_curve[-150:],
    }


class PaperTradingEngine:
    def __init__(self, ledger_path: pathlib.Path = PAPER_LEDGER_PATH) -> None:
        self.lock = threading.Lock()
        self.ledger_path = ledger_path
        self.relay_url = BYBIT_TICKERS_URL
        self.reset(starting_capital_inr=100000.0, save=False)
        self._load_from_disk()

    def get_relay_url(self) -> str:
        with self.lock:
            return self.relay_url or BYBIT_TICKERS_URL

    def set_relay_url(self, url: str) -> None:
        with self.lock:
            self.relay_url = url.strip()
            self._save_locked()

    def _save_locked(self) -> None:
        payload = {
            "relay_url": self.relay_url,
            "algo_enabled": self.algo_enabled,
            "starting_capital_inr": self.starting_capital_inr,
            "delta_cash_inr": self.delta_cash_inr,
            "shark_cash_inr": self.shark_cash_inr,
            "config": self.config,
            "open_positions": self.open_positions,
            "closed_trades": self.closed_trades[:1000],
        }
        try:
            _atomic_write_json(self.ledger_path, payload)
        except Exception:
            pass

    def _load_from_disk(self) -> None:
        if not self.ledger_path.exists():
            return
        try:
            data = json.loads(self.ledger_path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                return
            with self.lock:
                if data.get("relay_url"):
                    self.relay_url = str(data["relay_url"])
                self.algo_enabled = bool(data.get("algo_enabled", False))
                self.starting_capital_inr = float(data.get("starting_capital_inr", 100000.0))
                self.delta_cash_inr = float(data.get("delta_cash_inr", 50000.0))
                self.shark_cash_inr = float(data.get("shark_cash_inr", 50000.0))
                if isinstance(data.get("config"), dict):
                    self.config.update(data["config"])
                if isinstance(data.get("open_positions"), list):
                    self.open_positions = data["open_positions"]
                if isinstance(data.get("closed_trades"), list):
                    self.closed_trades = data["closed_trades"]
        except Exception:
            pass

    def reset(self, starting_capital_inr: float = 100000.0, save: bool = True) -> None:
        with self.lock:
            half = round(starting_capital_inr / 2.0, 2)
            self.algo_enabled = False
            self.starting_capital_inr = starting_capital_inr
            self.delta_cash_inr = half
            self.shark_cash_inr = half
            self.config: Dict[str, Any] = {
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
            }
            self.open_positions: List[Dict[str, Any]] = []
            self.closed_trades: List[Dict[str, Any]] = []
            if save:
                self._save_locked()

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "assets", "min_return_pct", "max_open_trades", "liquidity_usage_pct",
                "min_qty", "max_alloc_pct", "delta_rate", "shark_rate", "fee_per_leg_usd",
                "scan_interval_sec",
            ):
                if k in updates and updates[k] is not None:
                    if k == "assets":
                        self.config[k] = str(updates[k]).upper()
                    elif k == "max_open_trades":
                        self.config[k] = max(1, int(updates[k]))
                    elif k == "scan_interval_sec":
                        self.config[k] = max(2.0, min(60.0, float(updates[k])))
                    else:
                        self.config[k] = float(updates[k])
            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])
            self._save_locked()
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
            "opened_ts": int(time.time()),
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
            "entry_spot": float(row.get("spot") or 0.0),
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
            "max_drawdown_inr": 0.0,
            "max_drawdown_usd": 0.0,
            "pnl_history": [],
            "note": "",
        }
        u_inr, u_usd = self._compute_mtm(pos, cur_d_bid, cur_b_ask)
        pos["unrealized_inr"] = u_inr
        pos["unrealized_usd"] = u_usd
        _append_pnl_point(pos, u_inr, u_usd)
        self.open_positions.append(pos)
        self._save_locked()
        if source_mode == "AUTO":
            _send_telegram_message(
                f"<b>[PAPER OPEN]</b> {pos['asset']} {pos['expiry']} ${pos['strike']} {pos['type']}\n"
                f"Qty: {qty} | Buy ${buy_price} / Sell ${sell_price} | Exp: ₹{breakdown['net_profit_inr']:.0f}"
            )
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

    def _close_position_locked(self, pos: Dict[str, Any], delta_exit_usd: float, shark_exit_usd: float, reason: str, exit_fee_legs: int = 1) -> Dict[str, Any]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        fee_leg = pos["fee_per_leg_usd"]

        delta_exit_fee_usd = (fee_leg * qty) if (exit_fee_legs >= 1 and delta_exit_usd > 0) else 0.0
        shark_exit_fee_usd = (fee_leg * qty) if (exit_fee_legs >= 2 and shark_exit_usd > 0) else 0.0

        delta_proceeds_inr = (delta_exit_usd * qty * d_rate) - (delta_exit_fee_usd * d_rate)
        shark_buyback_inr = (shark_exit_usd * qty * s_rate) + (shark_exit_fee_usd * s_rate)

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

        _append_pnl_point(pos, realized_inr, realized_usd, force=True)
        dur_sec = max(0, int(time.time()) - int(pos.get("opened_ts", int(time.time()))))
        dur_str = f"{dur_sec // 3600}h {(dur_sec % 3600) // 60}m" if dur_sec >= 60 else f"{dur_sec}s"

        closed = {
            "id": pos["id"],
            "opened_at": pos["opened_at"],
            "closed_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
            "duration": dur_str,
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
            "fx_bonus_inr": pos.get("fx_bonus_inr", 0.0),
            "return_pct_entry": pos.get("return_pct_entry", 0.0),
            "liquidity_tier": pos.get("liquidity_tier", "MODERATE"),
            "realized_usd": realized_usd,
            "realized_inr": realized_inr,
            "max_profit_inr": round(max(float(pos.get("max_profit_inr", 0.0)), realized_inr), 2),
            "max_profit_usd": round(max(float(pos.get("max_profit_usd", 0.0)), realized_usd), 2),
            "max_drawdown_inr": round(min(float(pos.get("max_drawdown_inr", 0.0)), realized_inr), 2),
            "max_drawdown_usd": round(min(float(pos.get("max_drawdown_usd", 0.0)), realized_usd), 2),
            "pnl_history": pos.get("pnl_history", []),
            "note": pos.get("note", ""),
        }
        self.closed_trades.insert(0, closed)
        self.closed_trades = self.closed_trades[:1000]
        self._save_locked()
        _send_telegram_message(
            f"<b>[PAPER CLOSE - {reason}]</b> {closed['asset']} ${closed['strike']} {closed['type']}\n"
            f"Realized: ₹{realized_inr:+.0f} (${realized_usd:+.2f}) | Peak: ₹{closed['max_profit_inr']:.0f}"
        )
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
                    )
            return None

    def update_note(self, trade_id: str, note: str) -> bool:
        with self.lock:
            for pos in self.open_positions:
                if pos["id"] == trade_id:
                    pos["note"] = note[:500]
                    self._save_locked()
                    return True
            for t in self.closed_trades:
                if t["id"] == trade_id:
                    t["note"] = note[:500]
                    self._save_locked()
                    return True
            return False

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
                        intrinsic = max(0.0, spot - pos["strike"]) if pos["type"] == "CALL" else max(0.0, pos["strike"] - spot)
                    self._close_position_locked(
                        pos,
                        delta_exit_usd=cur_d_bid,
                        shark_exit_usd=intrinsic,
                        reason="1:30PM_IST_EXPIRY",
                        exit_fee_legs=1,
                    )
                    changed = True
                else:
                    u_inr, u_usd = self._compute_mtm(pos, cur_d_bid, cur_b_ask)
                    pos["unrealized_inr"] = u_inr
                    pos["unrealized_usd"] = u_usd
                    _append_pnl_point(pos, u_inr, u_usd)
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
                        if self._open_trade_locked(row, row["suggested_qty"], source_mode="AUTO"):
                            open_keys.add(r_key)
                            changed = True
            if changed:
                self._save_locked()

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
            analytics = compute_portfolio_analytics(self.closed_trades, self.open_positions, self.starting_capital_inr)

            return {
                "algo_enabled": self.algo_enabled,
                "relay_url": self.relay_url,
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
                "closed_trades": list(self.closed_trades[:200]),
                "analytics": analytics,
            }


PAPER_ENGINE = PaperTradingEngine()


class LiveTradingEngine:
    def __init__(self, ledger_path: pathlib.Path = LIVE_LEDGER_PATH) -> None:
        self.lock = threading.Lock()
        self.ledger_path = ledger_path
        self.algo_enabled = False
        self.halt_switch = False
        self.daily_pnl_usd = 0.0
        self.last_trade_ts = 0.0
        self.config: Dict[str, Any] = {
            "mode": "DRY_RUN",
            "sell_venue": "COINSWITCH",
            "assets": "ALL",
            "min_return_pct": 60.0,
            "max_trade_usd": 100.0,
            "max_open_trades": 2,
            "daily_loss_limit_usd": 50.0,
            "cooldown_sec": 30.0,
            "liquidity_usage_pct": 40.0,
            "min_qty": 0.01,
            "delta_rate": 85.0,
            "shark_rate": 102.0,
            "fee_per_leg_usd": 1.5,
        }
        self.open_positions: List[Dict[str, Any]] = []
        self.closed_trades: List[Dict[str, Any]] = []
        self.audit_log: List[Dict[str, Any]] = []
        self._load_from_disk()

    def _save_locked(self) -> None:
        payload = {
            "algo_enabled": self.algo_enabled,
            "halt_switch": self.halt_switch,
            "daily_pnl_usd": self.daily_pnl_usd,
            "config": self.config,
            "open_positions": self.open_positions,
            "closed_trades": self.closed_trades[:1000],
            "audit_log": self.audit_log[:200],
        }
        try:
            _atomic_write_json(self.ledger_path, payload)
        except Exception:
            pass

    def _load_from_disk(self) -> None:
        if not self.ledger_path.exists():
            return
        try:
            data = json.loads(self.ledger_path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                with self.lock:
                    self.algo_enabled = bool(data.get("algo_enabled", False))
                    self.halt_switch = bool(data.get("halt_switch", False))
                    self.daily_pnl_usd = float(data.get("daily_pnl_usd", 0.0))
                    if isinstance(data.get("config"), dict):
                        self.config.update(data["config"])
                    if isinstance(data.get("open_positions"), list):
                        self.open_positions = data["open_positions"]
                    if isinstance(data.get("closed_trades"), list):
                        self.closed_trades = data["closed_trades"]
                    if isinstance(data.get("audit_log"), list):
                        self.audit_log = data["audit_log"]
        except Exception:
            pass

    def _log_locked(self, level: str, msg: str) -> None:
        self.audit_log.insert(0, {
            "ts": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
            "level": level,
            "msg": msg,
        })
        self.audit_log = self.audit_log[:200]

    def _delta_signed_request(self, method: str, path: str, body: Optional[Dict[str, Any]] = None) -> Tuple[bool, Any]:
        api_key = VAULT.get_plain("delta_api_key")
        api_secret = VAULT.get_plain("delta_api_secret")
        if not api_key or not api_secret:
            return False, "Delta API Key/Secret not configured"
        base = DELTA_API_TESTNET if VAULT.masked_status()["delta_testnet"] else DELTA_API_MAINNET
        ts = str(int(time.time()))
        payload_str = json.dumps(body, separators=(",", ":")) if body else ""
        sig_data = method.upper() + ts + path + payload_str
        signature = hmac.new(api_secret.encode("utf-8"), sig_data.encode("utf-8"), hashlib.sha256).hexdigest()
        headers = {
            "api-key": api_key,
            "timestamp": ts,
            "signature": signature,
            "Content-Type": "application/json",
            "User-Agent": "gold-detector-v6",
        }
        try:
            r = requests.request(method.upper(), base + path, headers=headers, data=payload_str or None, timeout=6.0)
            if r.status_code in (200, 201):
                return True, r.json()
            return False, f"HTTP {r.status_code}: {r.text[:160]}"
        except Exception as exc:
            return False, str(exc)

    def test_connections(self) -> Dict[str, Any]:
        st = VAULT.masked_status()
        res: Dict[str, Any] = {
            "delta": {"ok": False, "detail": "Not configured"},
            "coinswitch": {"ok": False, "detail": "Not configured"},
            "shark": {"ok": False, "detail": "Not configured"},
        }
        if st["delta_configured"]:
            ok, data = self._delta_signed_request("GET", "/v2/wallet/balances")
            if ok and isinstance(data, dict):
                bals = [f"{b.get('asset_symbol')}: {b.get('available_balance')}" for b in (data.get("result") or [])[:4]]
                res["delta"] = {"ok": True, "detail": ", ".join(bals) or "Connected (0 balance)"}
            else:
                res["delta"] = {"ok": False, "detail": str(data)}
        if st["coinswitch_configured"]:
            res["coinswitch"] = {"ok": True, "detail": "Encrypted in vault (CoinSwitch PRO ready)"}
        if st["shark_configured"]:
            res["shark"] = {"ok": True, "detail": "Encrypted in vault (Shark ready)"}
        with self.lock:
            self._log_locked("INFO", f"Connection test: Delta={res['delta']['ok']}, CS={res['coinswitch']['ok']}, Shark={res['shark']['ok']}")
            self._save_locked()
        return res

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "mode", "sell_venue", "assets", "min_return_pct", "max_trade_usd",
                "max_open_trades", "daily_loss_limit_usd", "cooldown_sec",
                "liquidity_usage_pct", "min_qty", "delta_rate", "shark_rate", "fee_per_leg_usd",
            ):
                if k in updates and updates[k] is not None:
                    if k in ("mode", "sell_venue", "assets"):
                        self.config[k] = str(updates[k]).upper()
                    elif k == "max_open_trades":
                        self.config[k] = max(1, int(updates[k]))
                    else:
                        self.config[k] = float(updates[k])
            if "algo_enabled" in updates:
                if self.halt_switch and updates["algo_enabled"]:
                    self._log_locked("WARN", "Cannot start Live Algo while Emergency Halt is active.")
                else:
                    self.algo_enabled = bool(updates["algo_enabled"])
            self._save_locked()
            return dict(self.config)

    def trigger_halt(self) -> Dict[str, Any]:
        with self.lock:
            self.algo_enabled = False
            self.halt_switch = True
            self._log_locked("ALERT", "EMERGENCY HALT ACTIVATED — Live Algo stopped.")
            self._save_locked()
        _send_telegram_message("<b>[EMERGENCY HALT]</b> Live Algo stopped on server.")
        return self.snapshot()

    def reset_halt(self) -> Dict[str, Any]:
        with self.lock:
            self.halt_switch = False
            self._log_locked("INFO", "Emergency Halt cleared.")
            self._save_locked()
            return self.snapshot()

    def process_tick(self, delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]], bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]]) -> None:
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

                qty = pos["qty"]
                u_inr = round(((cur_d_bid * qty * pos["delta_rate"]) - pos["buy_cost_inr"]) + (pos["sell_credit_inr"] - (cur_b_ask * qty * pos["shark_rate"])), 2)
                u_usd = round((cur_d_bid - pos["entry_buy_usd"]) * qty + (pos["entry_sell_usd"] - cur_b_ask) * qty - (pos["fee_per_leg_usd"] * 2 * qty), 2)
                pos["unrealized_inr"] = u_inr
                pos["unrealized_usd"] = u_usd
                _append_pnl_point(pos, u_inr, u_usd)

                expiry_dt = datetime.strptime(pos["expiry"], "%Y-%m-%d").replace(hour=8, minute=0, tzinfo=timezone.utc)
                if now_utc >= expiry_dt:
                    spot = (b_quote or d_quote or {}).get("spot") or 0.0
                    intrinsic = max(0.0, spot - pos["strike"]) if (spot > 0 and pos["type"] == "CALL") else (max(0.0, pos["strike"] - spot) if spot > 0 else 0.0)
                    r_inr = round(((cur_d_bid * qty * pos["delta_rate"]) - pos["buy_cost_inr"]) + (pos["sell_credit_inr"] - (intrinsic * qty * pos["shark_rate"])), 2)
                    r_usd = round((cur_d_bid - pos["entry_buy_usd"]) * qty + (pos["entry_sell_usd"] - intrinsic) * qty - pos["entry_fees_usd"], 2)
                    _append_pnl_point(pos, r_inr, r_usd, force=True)
                    self.daily_pnl_usd = round(self.daily_pnl_usd + r_usd, 2)
                    self.closed_trades.insert(0, {
                        "id": pos["id"],
                        "opened_at": pos["opened_at"],
                        "closed_at": now_utc.strftime("%Y-%m-%d %H:%M:%S UTC"),
                        "duration": "Expiry",
                        "reason": "1:30PM_IST_EXPIRY",
                        "mode": pos["mode"],
                        "asset": pos["asset"],
                        "type": pos["type"],
                        "strike": pos["strike"],
                        "expiry": pos["expiry"],
                        "qty": qty,
                        "entry_buy_usd": pos["entry_buy_usd"],
                        "entry_sell_usd": pos["entry_sell_usd"],
                        "exit_delta_usd": round(cur_d_bid, 2),
                        "exit_shark_usd": round(intrinsic, 2),
                        "realized_usd": r_usd,
                        "realized_inr": r_inr,
                        "max_profit_inr": pos["max_profit_inr"],
                        "max_profit_usd": pos["max_profit_usd"],
                        "max_drawdown_inr": pos["max_drawdown_inr"],
                        "max_drawdown_usd": pos["max_drawdown_usd"],
                        "pnl_history": pos.get("pnl_history", []),
                        "note": pos.get("note", ""),
                    })
                    changed = True
                else:
                    remaining.append(pos)
            self.open_positions = remaining

            if self.algo_enabled and not self.halt_switch:
                if self.daily_pnl_usd <= -abs(float(self.config["daily_loss_limit_usd"])):
                    self.algo_enabled = False
                    self._log_locked("ALERT", f"Daily loss limit reached (${self.daily_pnl_usd:.2f}). Algo paused.")
                    changed = True
                elif (time.time() - self.last_trade_ts) >= float(self.config["cooldown_sec"]) and len(self.open_positions) < int(self.config["max_open_trades"]):
                    d_rate = float(self.config["delta_rate"])
                    s_rate = float(self.config["shark_rate"])
                    max_trade_inr = float(self.config["max_trade_usd"]) * d_rate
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
                        delta_rate=d_rate,
                        shark_rate=s_rate,
                        fee_per_leg_usd=float(self.config["fee_per_leg_usd"]),
                    )
                    open_keys = {(p["asset"], p["type"], p["expiry"], float(p["strike"])) for p in self.open_positions}
                    for row in candidates:
                        r_key = (row["asset"], row["type"], row["expiry"], float(row["strike"]))
                        if r_key in open_keys or row["suggested_qty"] < float(self.config["min_qty"]):
                            continue
                        mode = str(self.config["mode"])
                        venue = str(self.config["sell_venue"])
                        qty = float(row["suggested_qty"])
                        bd = compute_trade_breakdown(qty, row["buy_price"], row["sell_price"], d_rate, s_rate, float(self.config["fee_per_leg_usd"]))
                        pos = {
                            "id": str(uuid.uuid4())[:8],
                            "opened_at": now_utc.strftime("%Y-%m-%d %H:%M:%S UTC"),
                            "opened_ts": int(time.time()),
                            "mode": f"{mode} ({venue})",
                            "asset": row["asset"],
                            "type": row["type"],
                            "strike": row["strike"],
                            "expiry": row["expiry"],
                            "qty": qty,
                            "entry_buy_usd": row["buy_price"],
                            "entry_sell_usd": row["sell_price"],
                            "delta_rate": d_rate,
                            "shark_rate": s_rate,
                            "fee_per_leg_usd": float(self.config["fee_per_leg_usd"]),
                            "entry_fees_usd": bd["total_fees_usd"],
                            "buy_cost_inr": bd["buy_total_inr"],
                            "sell_credit_inr": bd["sell_net_inr"],
                            "current_delta_bid": row["delta_bid"],
                            "current_bybit_ask": row["bybit_ask"],
                            "unrealized_inr": 0.0,
                            "unrealized_usd": 0.0,
                            "max_profit_inr": 0.0,
                            "max_profit_usd": 0.0,
                            "max_drawdown_inr": 0.0,
                            "max_drawdown_usd": 0.0,
                            "pnl_history": [],
                            "note": "",
                        }
                        _append_pnl_point(pos, 0.0, 0.0)
                        self.open_positions.append(pos)
                        self.last_trade_ts = time.time()
                        self._log_locked("TRADE", f"[{mode}] Buy Delta {row['delta_symbol']} @ ${row['buy_price']} | Sell {venue} @ ${row['sell_price']} | Qty {qty}")
                        changed = True
                        break
            if changed:
                self._save_locked()

    def close_trade_by_id(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for idx, pos in enumerate(self.open_positions):
                if pos["id"] == trade_id:
                    self.open_positions.pop(idx)
                    qty = pos["qty"]
                    cur_d = float(pos.get("current_delta_bid") or pos["entry_buy_usd"])
                    cur_s = float(pos.get("current_bybit_ask") or pos["entry_sell_usd"])
                    r_inr = round(((cur_d * qty * pos["delta_rate"]) - pos["buy_cost_inr"]) + (pos["sell_credit_inr"] - (cur_s * qty * pos["shark_rate"])), 2)
                    r_usd = round((cur_d - pos["entry_buy_usd"]) * qty + (pos["entry_sell_usd"] - cur_s) * qty - pos["entry_fees_usd"], 2)
                    _append_pnl_point(pos, r_inr, r_usd, force=True)
                    closed = {
                        "id": pos["id"],
                        "opened_at": pos["opened_at"],
                        "closed_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
                        "duration": "Manual",
                        "reason": "MANUAL_CLOSE",
                        "mode": pos["mode"],
                        "asset": pos["asset"],
                        "type": pos["type"],
                        "strike": pos["strike"],
                        "expiry": pos["expiry"],
                        "qty": qty,
                        "entry_buy_usd": pos["entry_buy_usd"],
                        "entry_sell_usd": pos["entry_sell_usd"],
                        "exit_delta_usd": round(cur_d, 2),
                        "exit_shark_usd": round(cur_s, 2),
                        "realized_usd": r_usd,
                        "realized_inr": r_inr,
                        "max_profit_inr": pos["max_profit_inr"],
                        "max_profit_usd": pos["max_profit_usd"],
                        "max_drawdown_inr": pos["max_drawdown_inr"],
                        "max_drawdown_usd": pos["max_drawdown_usd"],
                        "pnl_history": pos.get("pnl_history", []),
                        "note": pos.get("note", ""),
                    }
                    self.closed_trades.insert(0, closed)
                    self._save_locked()
                    return closed
            return None

    def update_note(self, trade_id: str, note: str) -> bool:
        with self.lock:
            for pos in self.open_positions:
                if pos["id"] == trade_id:
                    pos["note"] = note[:500]
                    self._save_locked()
                    return True
            for t in self.closed_trades:
                if t["id"] == trade_id:
                    t["note"] = note[:500]
                    self._save_locked()
                    return True
            return False

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            analytics = compute_portfolio_analytics(self.closed_trades, self.open_positions, 0.0)
            return {
                "algo_enabled": self.algo_enabled,
                "halt_switch": self.halt_switch,
                "daily_pnl_usd": round(self.daily_pnl_usd, 2),
                "config": dict(self.config),
                "open_positions": list(self.open_positions),
                "closed_trades": list(self.closed_trades[:200]),
                "audit_log": list(self.audit_log[:40]),
                "analytics": analytics,
                "vault": VAULT.masked_status(),
            }


LIVE_ENGINE = LiveTradingEngine()


def _run_market_fetch(asset_upper: str, min_return: float, option_type: str, direction: str, only_liquid: bool) -> Dict[str, Any]:
    started = time.time()
    errors: List[str] = []
    delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}
    bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}

    fetch_assets = SUPPORTED_ASSETS if (
        asset_upper == "ALL" or PAPER_ENGINE.algo_enabled or PAPER_ENGINE.open_positions or LIVE_ENGINE.algo_enabled or LIVE_ENGINE.open_positions
    ) else (asset_upper,)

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
    LIVE_ENGINE.process_tick(delta_map, bybit_map)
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
        "live": LIVE_ENGINE.snapshot(),
    }


def _background_algo_loop() -> None:
    while True:
        try:
            should_run = PAPER_ENGINE.algo_enabled or bool(PAPER_ENGINE.open_positions) or LIVE_ENGINE.algo_enabled or bool(LIVE_ENGINE.open_positions)
            if should_run:
                _run_market_fetch("ALL", 50.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True)
            interval = float(PAPER_ENGINE.config.get("scan_interval_sec", 5.0))
            time.sleep(max(2.0, min(60.0, interval)))
        except Exception:
            time.sleep(5.0)


@app.on_event("startup")
def _start_bg_thread() -> None:
    t = threading.Thread(target=_background_algo_loop, daemon=True, name="algo-24x7-loop")
    t.start()


@app.get("/api/scan")
def scan_market(
    asset: str = Query(default="ALL"),
    min_return: float = Query(default=50.0),
    option_type: str = Query(default="ALL"),
    direction: str = Query(default="SELL_COINSWITCH_BUY_DELTA"),
    only_liquid: bool = Query(default=True),
) -> JSONResponse:
    return JSONResponse(_run_market_fetch(asset.upper(), min_return, option_type, direction, only_liquid))


@app.post("/api/relay")
def save_relay_url(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    url = str(payload.get("url", "")).strip()
    if not url.startswith("http"):
        return JSONResponse({"ok": False, "error": "URL must start with http:// or https://"}, status_code=400)
    PAPER_ENGINE.set_relay_url(url)
    return JSONResponse({"ok": True, "relay_url": url})


@app.get("/api/paper/tick")
def paper_tick() -> JSONResponse:
    res = _run_market_fetch("ALL", 50.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True)
    res.pop("rows", None)
    return JSONResponse(res)


@app.post("/api/paper/config")
def update_paper_config(request: Request, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    if not VAULT.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Locked: Enter Admin PIN on /live first."}, status_code=401)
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
def save_paper_note(trade_id: str, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    ok = PAPER_ENGINE.update_note(trade_id, str(payload.get("note", "")))
    return JSONResponse({"ok": ok, "paper": PAPER_ENGINE.snapshot()})


@app.post("/api/paper/reset")
def reset_paper_account(request: Request, payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    if not VAULT.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Locked: Enter Admin PIN on /live first."}, status_code=401)
    cap = safe_float(payload.get("starting_capital_inr"), 100000.0)
    PAPER_ENGINE.reset(starting_capital_inr=max(1000.0, cap))
    return JSONResponse({"ok": True, "paper": PAPER_ENGINE.snapshot()})


@app.get("/api/paper/export")
def export_paper_csv() -> PlainTextResponse:
    snap = PAPER_ENGINE.snapshot()
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["ID", "Opened At", "Closed At", "Duration", "Reason", "Mode", "Asset", "Type", "Strike", "Expiry", "Qty", "Entry Buy ($)", "Entry Sell ($)", "Exit Delta ($)", "Exit Shark ($)", "Total Fees ($)", "Realized ($)", "Realized (INR)", "Max Profit (INR)", "Max DD (INR)", "Note"])
    for t in snap["closed_trades"]:
        writer.writerow([
            t["id"], t["opened_at"], t["closed_at"], t.get("duration", ""), t["reason"], t["mode"], t["asset"], t["type"],
            t["strike"], t["expiry"], t["qty"], t["entry_buy_usd"], t["entry_sell_usd"],
            t["exit_delta_usd"], t["exit_shark_usd"], t.get("total_fees_usd", 0), t["realized_usd"], t["realized_inr"],
            t.get("max_profit_inr", 0), t.get("max_drawdown_inr", 0), t.get("note", ""),
        ])
    return PlainTextResponse(output.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=paper_trades.csv"})


@app.get("/api/live/status")
def live_status(request: Request) -> JSONResponse:
    return JSONResponse({
        "authorized": VAULT.is_authorized(request),
        "pin_enabled": VAULT.has_pin(),
        "live": LIVE_ENGINE.snapshot(),
    })


@app.post("/api/live/auth/unlock")
def live_unlock(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    pin = str(payload.get("pin", ""))
    if not VAULT.check_pin(pin):
        return JSONResponse({"ok": False, "error": "Invalid Admin PIN."}, status_code=401)
    resp = JSONResponse({"ok": True, "authorized": True})
    resp.set_cookie("gd_session", _make_session_token(), httponly=True, samesite="lax", max_age=86400 * 7)
    return resp


@app.post("/api/live/auth/set_pin")
def live_set_pin(request: Request, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    if not VAULT.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Unlock with current PIN first."}, status_code=401)
    new_pin = str(payload.get("pin", "")).strip()
    VAULT.set_pin(new_pin)
    resp = JSONResponse({"ok": True, "pin_enabled": VAULT.has_pin()})
    if new_pin:
        resp.set_cookie("gd_session", _make_session_token(), httponly=True, samesite="lax", max_age=86400 * 7)
    return resp


@app.post("/api/live/keys")
def live_save_keys(request: Request, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    if not VAULT.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Locked: Unlock with Admin PIN first."}, status_code=401)
    VAULT.update_keys(payload)
    return JSONResponse({"ok": True, "vault": VAULT.masked_status()})


@app.post("/api/live/test")
def live_test_keys(request: Request) -> JSONResponse:
    if not VAULT.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Locked: Unlock with Admin PIN first."}, status_code=401)
    return JSONResponse({"ok": True, "results": LIVE_ENGINE.test_connections(), "live": LIVE_ENGINE.snapshot()})


@app.post("/api/live/config")
def live_update_config(request: Request, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    if not VAULT.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Locked: Unlock with Admin PIN first."}, status_code=401)
    cfg = LIVE_ENGINE.update_config(payload)
    return JSONResponse({"ok": True, "config": cfg, "live": LIVE_ENGINE.snapshot()})


@app.post("/api/live/halt")
def live_halt(request: Request) -> JSONResponse:
    if not VAULT.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Locked: Unlock with Admin PIN first."}, status_code=401)
    return JSONResponse({"ok": True, "live": LIVE_ENGINE.trigger_halt()})


@app.post("/api/live/unhalt")
def live_unhalt(request: Request) -> JSONResponse:
    if not VAULT.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Locked: Unlock with Admin PIN first."}, status_code=401)
    return JSONResponse({"ok": True, "live": LIVE_ENGINE.reset_halt()})


@app.post("/api/live/close/{trade_id}")
def close_live_trade(request: Request, trade_id: str) -> JSONResponse:
    if not VAULT.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Locked"}, status_code=401)
    closed = LIVE_ENGINE.close_trade_by_id(trade_id)
    return JSONResponse({"ok": closed is not None, "closed": closed, "live": LIVE_ENGINE.snapshot()})


@app.post("/api/live/note/{trade_id}")
def save_live_note(request: Request, trade_id: str, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    if not VAULT.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Locked"}, status_code=401)
    ok = LIVE_ENGINE.update_note(trade_id, str(payload.get("note", "")))
    return JSONResponse({"ok": ok, "live": LIVE_ENGINE.snapshot()})


@app.post("/api/telegram/test")
def test_telegram(request: Request) -> JSONResponse:
    if not VAULT.is_authorized(request):
        return JSONResponse({"ok": False, "error": "Locked"}, status_code=401)
    ok, msg = _send_telegram_message("<b>Gold Detector v6</b>: Telegram alerts connected!")
    return JSONResponse({"ok": ok, "message": msg})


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
          <a href="/paper">2. Paper Algo & Analytics</a>
          <a href="/live">3. Live Algo & API Vault</a>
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

SHARED_CHART_JS = """
    function buildLineSvg(points, valKey, colorPos, colorNeg, labelPrefix) {
      if (!points || points.length === 0) {
        return '<div style="color:var(--muted); font-size:12px; padding:24px; text-align:center;">No data points recorded yet.</div>';
      }
      const vals = points.map(p => Number(p[valKey] || 0));
      let minV = Math.min(0, ...vals);
      let maxV = Math.max(0, ...vals);
      if (maxV === minV) { maxV += 1; minV -= 1; }
      const W = 640, H = 180, padL = 56, padR = 14, padT = 14, padB = 26;
      const plotW = W - padL - padR, plotH = H - padT - padB;
      const toX = (i) => padL + (points.length === 1 ? plotW / 2 : (i / (points.length - 1)) * plotW);
      const toY = (v) => padT + ((maxV - v) / (maxV - minV)) * plotH;
      const zeroY = toY(0);
      const pts = points.map((p, i) => `${toX(i).toFixed(1)},${toY(Number(p[valKey] || 0)).toFixed(1)}`).join(" ");
      const lastVal = vals[vals.length - 1];
      const stroke = lastVal >= 0 ? colorPos : colorNeg;
      const areaPts = `${toX(0).toFixed(1)},${zeroY.toFixed(1)} ` + pts + ` ${toX(points.length - 1).toFixed(1)},${zeroY.toFixed(1)}`;
      return `
        <svg viewBox="0 0 ${W} ${H}" style="width:100%; height:180px; background:#0b101b; border:1px solid var(--border); border-radius:8px;">
          <line x1="${padL}" y1="${zeroY.toFixed(1)}" x2="${W - padR}" y2="${zeroY.toFixed(1)}" stroke="#334155" stroke-dasharray="4,4" />
          <text x="6" y="${padT + 10}" fill="#8b9bb4" font-size="10">${labelPrefix}${Math.round(maxV).toLocaleString()}</text>
          <text x="6" y="${zeroY.toFixed(1)}" fill="#8b9bb4" font-size="10">${labelPrefix}0</text>
          <text x="6" y="${H - padB}" fill="#8b9bb4" font-size="10">${labelPrefix}${Math.round(minV).toLocaleString()}</text>
          <polygon points="${areaPts}" fill="${stroke}" fill-opacity="0.14" />
          <polyline fill="none" stroke="${stroke}" stroke-width="2.2" points="${pts}" />
          ${points.map((p, i) => `<circle cx="${toX(i).toFixed(1)}" cy="${toY(Number(p[valKey] || 0)).toFixed(1)}" r="2.6" fill="${stroke}"><title>${p.t || ""}: ${labelPrefix}${Number(p[valKey] || 0).toFixed(2)}</title></circle>`).join("")}
        </svg>`;
    }
"""

PAPER_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Paper Algo & Analytics</title>
  <style>{SHARED_CSS}
    .kpi-grid {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; margin-bottom: 14px; }}
    .kpi-grid-6 {{ display: grid; grid-template-columns: repeat(6, 1fr); gap: 8px; margin-bottom: 14px; }}
    @media (max-width: 900px) {{ .kpi-grid, .kpi-grid-6 {{ grid-template-columns: repeat(2, 1fr); }} }}
    .kpi {{ background: #0e1420; border: 1px solid var(--border); border-radius: 8px; padding: 11px; }}
    .kpi-label {{ font-size: 11px; color: var(--muted); text-transform: uppercase; }}
    .kpi-val {{ font-size: 16px; font-weight: 700; margin-top: 4px; }}
    .kpi-sub {{ font-size: 11.5px; color: var(--muted); margin-top: 2px; }}
    .chart-grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 12px; margin-bottom: 14px; }}
    @media (max-width: 900px) {{ .chart-grid {{ grid-template-columns: 1fr; }} }}
    .modal-bg {{ position: fixed; inset: 0; background: rgba(0,0,0,0.75); display: none; align-items: center; justify-content: center; z-index: 999; padding: 16px; }}
    .modal {{ background: var(--card); border: 1px solid var(--border); border-radius: 12px; max-width: 760px; width: 100%; padding: 18px; max-height: 92vh; overflow-y: auto; }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:18px; flex-wrap:wrap;">
        <h1>Gold Detector v6</h1>
        <div class="nav">
          <a href="/">1. Live Scanner</a>
          <a href="/paper" class="active">2. Paper Algo & Analytics</a>
          <a href="/live">3. Live Algo & API Vault</a>
        </div>
      </div>
      <div class="status">
        <span><span class="dot"></span> 24/7 Server Loop + Ledger</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>

    <div class="card">
      <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:12px;">
        <h3 style="margin:0; font-size:16px;">24/7 Paper Algo Controls</h3>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button id="toggleAlgoBtn">Start Paper Algo: OFF</button>
          <button id="saveAlgoBtn" class="primary">Apply Settings</button>
          <button id="exportCsvBtn">Export CSV</button>
          <button id="resetPaperBtn" class="danger">Reset ₹1,00,000</button>
        </div>
      </div>

      <div class="kpi-grid">
        <div class="kpi"><div class="kpi-label">Total Equity</div><div class="kpi-val" id="kpiEquityInr">₹1,00,000</div><div class="kpi-sub" id="kpiEquityUsd">~$1,069.52</div></div>
        <div class="kpi"><div class="kpi-label">Delta / CoinSwitch Cash</div><div class="kpi-val" id="kpiCashInr" style="font-size:14px;">₹50,000 / ₹50,000</div><div class="kpi-sub" id="kpiCashUsd">$588.24 / $490.20</div></div>
        <div class="kpi"><div class="kpi-label">Unrealized P&L</div><div class="kpi-val" id="kpiUnInr">₹0</div><div class="kpi-sub" id="kpiUnUsd">$0.00</div></div>
        <div class="kpi"><div class="kpi-label">Realized P&L</div><div class="kpi-val" id="kpiReInr">₹0</div><div class="kpi-sub" id="kpiReUsd">$0.00</div></div>
      </div>

      <div class="controls" style="margin-bottom:0;">
        <div class="field"><label>Algo Assets</label>
          <select id="algoAssets"><option value="ALL">All (BTC + ETH + Gold)</option><option value="BTC">BTC Only</option><option value="ETH">ETH Only</option><option value="XAUT">Gold (XAUT) Only</option></select>
        </div>
        <div class="field"><label>Min Return (%)</label><input id="algoMinReturn" type="number" value="50" step="5" style="width:80px;" /></div>
        <div class="field"><label>Book Usage (%)</label><input id="algoLiqPct" type="number" value="50" step="5" min="5" max="100" style="width:80px;" /></div>
        <div class="field"><label>Max Cap/Trade (%)</label><input id="algoMaxAlloc" type="number" value="20" step="5" min="5" max="100" style="width:85px;" /></div>
        <div class="field"><label>Max Trades</label><input id="algoMaxTrades" type="number" value="3" min="1" max="20" style="width:70px;" /></div>
        <div class="field"><label>Min Lot</label><input id="algoMinQty" type="number" value="0.01" step="0.01" min="0.01" style="width:75px;" /></div>
        <div class="field"><label>Delta ₹/$</label><input id="algoDeltaRate" type="number" value="85" step="0.5" style="width:70px;" /></div>
        <div class="field"><label>Shark/CS ₹</label><input id="algoSharkRate" type="number" value="102" step="0.5" style="width:70px;" /></div>
        <div class="field"><label>Fee ($/leg)</label><input id="algoFee" type="number" value="1.5" step="0.5" min="0" style="width:70px;" /></div>
        <div class="field"><label>Scan (sec)</label><input id="algoScanSec" type="number" value="5" min="2" max="60" style="width:70px;" /></div>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Portfolio P&L Graph, Drawdown (DD) & Strategy Stats</h3>
      <div class="kpi-grid-6">
        <div class="kpi"><div class="kpi-label">Win Rate</div><div class="kpi-val" id="anWinRate">0%</div><div class="kpi-sub" id="anWinLoss">0W / 0L</div></div>
        <div class="kpi"><div class="kpi-label">Profit Factor</div><div class="kpi-val" id="anPF">0.00</div><div class="kpi-sub" id="anAvg">Avg: ₹0</div></div>
        <div class="kpi"><div class="kpi-label">Max Drawdown</div><div class="kpi-val" id="anMaxDD" style="color:var(--red);">₹0</div><div class="kpi-sub" id="anMaxDDPct">0.0%</div></div>
        <div class="kpi"><div class="kpi-label">Best Trade</div><div class="kpi-val" id="anBest" style="color:var(--green);">₹0</div><div class="kpi-sub" id="anWorst">Worst: ₹0</div></div>
        <div class="kpi"><div class="kpi-label">Avg Max Profit (MFE)</div><div class="kpi-val" id="anMFE" style="color:var(--green);">₹0</div><div class="kpi-sub">Peak Unrealized</div></div>
        <div class="kpi"><div class="kpi-label">Avg Max DD (MAE)</div><div class="kpi-val" id="anMAE" style="color:var(--red);">₹0</div><div class="kpi-sub">Worst Dip</div></div>
      </div>
      <div class="chart-grid">
        <div>
          <div style="font-size:12px; color:var(--muted); margin-bottom:6px;">Cumulative Realized P&L Curve (₹ INR)</div>
          <div id="equityChart"></div>
        </div>
        <div>
          <div style="font-size:12px; color:var(--muted); margin-bottom:6px;">Portfolio Drawdown Curve (₹ INR)</div>
          <div id="ddChart"></div>
        </div>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Open Paper Positions (Click Chart for Live Per-Trade P&L & DD)</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Asset</th><th>Contract</th><th>Qty</th><th>Entry (Buy/Sell)</th><th>Live (D Bid/B Ask)</th>
              <th>Max Profit (MFE)</th><th>Max DD (MAE)</th><th>Unrealized ($ | ₹)</th><th>Actions</th>
            </tr>
          </thead>
          <tbody id="openBody"><tr><td colspan="9" style="color:var(--muted); text-align:center;">No open paper positions.</td></tr></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:10px;">
        <h3 style="margin:0; font-size:15px;">Ended Trade History (Full Ledger + Per-Trade P&L Graph, DD & Notes)</h3>
        <div style="display:flex; gap:8px;">
          <select id="histAssetFilter"><option value="ALL">All Assets</option><option value="BTC">BTC</option><option value="ETH">ETH</option><option value="XAUT">XAUT</option></select>
          <select id="histResFilter"><option value="ALL">All Results</option><option value="WIN">Wins Only</option><option value="LOSS">Losses Only</option></select>
        </div>
      </div>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Closed At</th><th>Asset</th><th>Contract</th><th>Qty</th><th>Reason</th>
              <th>Entry / Exit</th><th>Max Profit</th><th>Max DD</th><th>Realized ($ | ₹)</th><th>Note & Graph</th>
            </tr>
          </thead>
          <tbody id="closedBody"><tr><td colspan="10" style="color:var(--muted); text-align:center;">No ended trades yet.</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <div id="tradeModal" class="modal-bg">
    <div class="modal">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:10px;">
        <h3 id="modalTitle" style="margin:0; font-size:16px;">Trade P&L Graph & Notes</h3>
        <button onclick="closeModal()">Close</button>
      </div>
      <div id="modalStats" class="kpi-grid" style="margin-bottom:12px;"></div>
      <div style="font-size:12px; color:var(--muted); margin-bottom:6px;">Individual Trade P&L Timeline (₹ INR)</div>
      <div id="modalChart" style="margin-bottom:12px;"></div>
      <div class="field">
        <label>Trade Strategy Note (Saved to Server History)</label>
        <textarea id="modalNote" rows="3" style="width:100%; background:#0e1420; color:var(--text); border:1px solid var(--border); border-radius:6px; padding:8px;"></textarea>
      </div>
      <div style="display:flex; justify-content:flex-end; gap:8px; margin-top:10px;">
        <button class="primary" onclick="saveTradeNote()">Save Note</button>
      </div>
    </div>
  </div>

  <script>
    {SHARED_CHART_JS}
    let algoEnabled = false;
    let lastPaper = null;
    let activeTradeId = null;
    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function fmtUsd(v) {{ return (v >= 0 ? "+$" : "-$") + Math.abs(v).toFixed(2); }}
    function fmtInr(v) {{ return (v >= 0 ? "+₹" : "-₹") + Math.abs(Math.round(v)).toLocaleString(); }}

    function openTradeModal(id) {{
      if (!lastPaper) return;
      const t = [...(lastPaper.open_positions || []), ...(lastPaper.closed_trades || [])].find(x => x.id === id);
      if (!t) return;
      activeTradeId = id;
      document.getElementById("modalTitle").textContent = `${{t.asset}} ${{t.expiry}} $${{t.strike}} ${{t.type}} (${{t.mode}})`;
      const finalInr = t.realized_inr !== undefined ? t.realized_inr : t.unrealized_inr;
      document.getElementById("modalStats").innerHTML = `
        <div class="kpi"><div class="kpi-label">P&L</div><div class="kpi-val" style="color:${{finalInr>=0?'var(--green)':'var(--red)'}}">${{fmtInr(finalInr)}}</div></div>
        <div class="kpi"><div class="kpi-label">Max Profit (MFE)</div><div class="kpi-val" style="color:var(--green)">${{fmtInr(t.max_profit_inr || 0)}}</div></div>
        <div class="kpi"><div class="kpi-label">Max Drawdown (MAE)</div><div class="kpi-val" style="color:var(--red)">${{fmtInr(t.max_drawdown_inr || 0)}}</div></div>
        <div class="kpi"><div class="kpi-label">Qty / Entry</div><div class="kpi-val" style="font-size:13px">${{t.qty}} ($${{t.entry_buy_usd}} / $${{t.entry_sell_usd}})</div></div>
      `;
      document.getElementById("modalChart").innerHTML = buildLineSvg(t.pnl_history || [], "inr", "#22c55e", "#ef4444", "₹");
      document.getElementById("modalNote").value = t.note || "";
      document.getElementById("tradeModal").style.display = "flex";
    }}
    function closeModal() {{ document.getElementById("tradeModal").style.display = "none"; }}
    async function saveTradeNote() {{
      if (!activeTradeId) return;
      const note = document.getElementById("modalNote").value;
      const res = await fetch("/api/paper/note/" + encodeURIComponent(activeTradeId), {{
        method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{note}})
      }});
      const data = await res.json();
      if (data.ok) {{ renderPaper(data.paper); closeModal(); }}
    }}

    function renderPaper(p) {{
      if (!p) return;
      lastPaper = p;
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

      const an = p.analytics || {{}};
      document.getElementById("anWinRate").textContent = (an.win_rate_pct || 0) + "%";
      document.getElementById("anWinLoss").textContent = `${{an.wins || 0}}W / ${{an.losses || 0}}L (${{an.total_trades || 0}})`;
      document.getElementById("anPF").textContent = an.profit_factor || "0.00";
      document.getElementById("anAvg").textContent = "Avg: " + fmtInr(an.avg_trade_inr || 0);
      document.getElementById("anMaxDD").textContent = fmtInr(an.max_drawdown_inr || 0);
      document.getElementById("anMaxDDPct").textContent = (an.max_drawdown_pct || 0) + "%";
      document.getElementById("anBest").textContent = fmtInr(an.best_trade_inr || 0);
      document.getElementById("anWorst").textContent = "Worst: " + fmtInr(an.worst_trade_inr || 0);
      document.getElementById("anMFE").textContent = fmtInr(an.avg_mfe_inr || 0);
      document.getElementById("anMAE").textContent = fmtInr(an.avg_mae_inr || 0);

      document.getElementById("equityChart").innerHTML = buildLineSvg(an.equity_curve || [], "cum_pnl_inr", "#22c55e", "#ef4444", "₹");
      document.getElementById("ddChart").innerHTML = buildLineSvg(an.equity_curve || [], "dd_inr", "#38bdf8", "#ef4444", "₹");

      const openBody = document.getElementById("openBody");
      if (!p.open_positions || p.open_positions.length === 0) {{
        openBody.innerHTML = '<tr><td colspan="9" style="color:var(--muted); text-align:center;">No open paper positions.</td></tr>';
      }} else {{
        openBody.innerHTML = p.open_positions.map(pos => `
          <tr>
            <td class="${{assetClass(pos.asset)}}">${{pos.asset}}</td>
            <td>${{pos.expiry}} $${{pos.strike}} ${{pos.type}}</td>
            <td>${{pos.qty}}</td>
            <td>$${{pos.entry_buy_usd}} / $${{pos.entry_sell_usd}}</td>
            <td>$${{Number(pos.current_delta_bid).toFixed(2)}} / $${{Number(pos.current_bybit_ask).toFixed(2)}}</td>
            <td style="color:var(--green)">${{fmtInr(pos.max_profit_inr || 0)}}</td>
            <td style="color:var(--red)">${{fmtInr(pos.max_drawdown_inr || 0)}}</td>
            <td style="color:${{pos.unrealized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">${{fmtUsd(pos.unrealized_usd)}} | ${{fmtInr(pos.unrealized_inr)}}</td>
            <td style="display:flex; gap:5px;">
              <button class="mini" onclick="openTradeModal('${{pos.id}}')">Chart</button>
              <button class="mini danger" onclick="closePaper('${{pos.id}}')">Close</button>
            </td>
          </tr>`).join("");
      }}

      const af = document.getElementById("histAssetFilter").value;
      const rf = document.getElementById("histResFilter").value;
      const filtered = (p.closed_trades || []).filter(t => {{
        if (af !== "ALL" && t.asset !== af) return false;
        if (rf === "WIN" && t.realized_inr < 0) return false;
        if (rf === "LOSS" && t.realized_inr >= 0) return false;
        return true;
      }});
      const closedBody = document.getElementById("closedBody");
      if (filtered.length === 0) {{
        closedBody.innerHTML = '<tr><td colspan="10" style="color:var(--muted); text-align:center;">No ended trades match filter.</td></tr>';
      }} else {{
        closedBody.innerHTML = filtered.map(t => `
          <tr>
            <td>${{t.closed_at}}</td>
            <td class="${{assetClass(t.asset)}}">${{t.asset}}</td>
            <td>${{t.expiry}} $${{t.strike}} ${{t.type}}</td>
            <td>${{t.qty}}</td>
            <td>${{t.reason}}</td>
            <td>$${{t.entry_buy_usd}}/$${{t.entry_sell_usd}} → $${{t.exit_delta_usd}}/$${{t.exit_shark_usd}}</td>
            <td style="color:var(--green)">${{fmtInr(t.max_profit_inr || 0)}}</td>
            <td style="color:var(--red)">${{fmtInr(t.max_drawdown_inr || 0)}}</td>
            <td style="color:${{t.realized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">${{fmtUsd(t.realized_usd)}} | ${{fmtInr(t.realized_inr)}}</td>
            <td><button class="mini" onclick="openTradeModal('${{t.id}}')">📈 Graph${{t.note ? " 📝" : ""}}</button></td>
          </tr>`).join("");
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
        scan_interval_sec: parseFloat(document.getElementById("algoScanSec").value) || 5,
      }};
      const res = await fetch("/api/paper/config", {{
        method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify(payload)
      }});
      const data = await res.json();
      if (!res.ok) {{ alert(data.error || "Locked: Unlock with Admin PIN on /live first."); return; }}
      renderPaper(data.paper);
    }}

    document.getElementById("toggleAlgoBtn").addEventListener("click", () => pushAlgoConfig(!algoEnabled));
    document.getElementById("saveAlgoBtn").addEventListener("click", () => pushAlgoConfig(algoEnabled));
    document.getElementById("exportCsvBtn").addEventListener("click", () => {{ window.location.href = "/api/paper/export"; }});
    document.getElementById("histAssetFilter").addEventListener("change", () => renderPaper(lastPaper));
    document.getElementById("histResFilter").addEventListener("change", () => renderPaper(lastPaper));
    document.getElementById("resetPaperBtn").addEventListener("click", async () => {{
      const res = await fetch("/api/paper/reset", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{starting_capital_inr: 100000}})}});
      const data = await res.json();
      if (!res.ok) {{ alert(data.error || "Locked"); return; }}
      renderPaper(data.paper);
    }});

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
  <title>Gold Detector v6 — Live Algo & Encrypted API Vault</title>
  <style>{SHARED_CSS}
    .grid-2 {{ display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }}
    .kpi-grid {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; margin-bottom: 14px; }}
    @media (max-width: 900px) {{ .grid-2, .kpi-grid {{ grid-template-columns: 1fr; }} }}
    .kpi {{ background: #0e1420; border: 1px solid var(--border); border-radius: 8px; padding: 11px; }}
    .kpi-label {{ font-size: 11px; color: var(--muted); text-transform: uppercase; }}
    .kpi-val {{ font-size: 16px; font-weight: 700; margin-top: 4px; }}
    .badge {{ display:inline-block; padding:2px 7px; border-radius:4px; font-size:11px; font-weight:700; }}
    .badge-ok {{ background: rgba(34,197,94,0.18); color: var(--green); }}
    .badge-no {{ background: rgba(139,155,180,0.18); color: var(--muted); }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:18px; flex-wrap:wrap;">
        <h1>Gold Detector v6</h1>
        <div class="nav">
          <a href="/">1. Live Scanner</a>
          <a href="/paper">2. Paper Algo & Analytics</a>
          <a href="/live" class="active">3. Live Algo & API Vault</a>
        </div>
      </div>
      <div class="status">
        <span id="vaultLockBadge">🔒 Checking Vault...</span>
      </div>
    </header>

    <div id="toastBanner" class="toast"></div>
    <div id="errorBanner" class="error-banner"></div>

    <div id="lockCard" class="card" style="display:none; border-color:var(--gold);">
      <h3 style="margin-top:0;">🔐 Vault Locked — Enter Admin PIN</h3>
      <p style="font-size:13px; color:var(--muted);">Your API keys and live trading controls are protected by your Admin PIN.</p>
      <div class="controls">
        <div class="field"><label>Admin PIN</label><input id="unlockPinInput" type="password" placeholder="Enter PIN" /></div>
        <button class="primary" onclick="unlockVault()">Unlock Vault</button>
      </div>
    </div>

    <div id="mainLiveContent">
      <div class="card" style="border-color:rgba(59,130,246,0.4);">
        <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:10px;">
          <div>
            <h3 style="margin:0; font-size:16px;">🔐 Encrypted Server API Vault (Delta India + CoinSwitch + Shark)</h3>
            <div style="font-size:12px; color:var(--muted); margin-top:3px;">
              Bybit is used <b>only for market data</b>. Trades execute on <b>Delta Exchange India</b> (Buy) + <b>CoinSwitch / Shark</b> (Sell).
              Keys are encrypted on your Oracle server (<code>0600</code>) and <b>never sent back to any browser</b>. Always disable Withdrawal permissions.
            </div>
          </div>
          <div style="display:flex; gap:8px;">
            <input id="newPinInput" type="password" placeholder="Set/Change Admin PIN" style="width:165px;" />
            <button onclick="setAdminPin()">Save PIN</button>
          </div>
        </div>

        <div class="grid-2">
          <div class="kpi">
            <div style="display:flex; justify-content:space-between; margin-bottom:8px;">
              <b>1. Delta Exchange India (Buy Leg)</b>
              <span id="deltaStatusBadge" class="badge badge-no">Not Set</span>
            </div>
            <div class="controls" style="margin-bottom:6px;">
              <div class="field" style="flex:1;"><label>Delta API Key</label><input id="deltaKey" type="password" autocomplete="new-password" placeholder="Paste Delta API Key" /></div>
              <div class="field" style="flex:1;"><label>Delta API Secret</label><input id="deltaSecret" type="password" autocomplete="new-password" placeholder="Paste Delta Secret" /></div>
            </div>
            <label style="font-size:12px; color:var(--muted);"><input id="deltaTestnet" type="checkbox" /> Use Delta Testnet</label>
          </div>

          <div class="kpi">
            <div style="display:flex; justify-content:space-between; margin-bottom:8px;">
              <b>2. CoinSwitch PRO (Sell Leg)</b>
              <span id="csStatusBadge" class="badge badge-no">Not Set</span>
            </div>
            <div class="controls" style="margin-bottom:6px;">
              <div class="field" style="flex:1;"><label>CoinSwitch API Key</label><input id="csKey" type="password" autocomplete="new-password" placeholder="Paste CoinSwitch Key" /></div>
              <div class="field" style="flex:1;"><label>CoinSwitch Secret</label><input id="csSecret" type="password" autocomplete="new-password" placeholder="Paste CoinSwitch Secret" /></div>
            </div>
            <div class="field"><label>CoinSwitch API Base URL</label><input id="csBaseUrl" type="text" placeholder="https://coinswitch.co/trade/api/v2" /></div>
          </div>

          <div class="kpi">
            <div style="display:flex; justify-content:space-between; margin-bottom:8px;">
              <b>3. Shark Exchange (Sell Leg)</b>
              <span id="sharkStatusBadge" class="badge badge-no">Not Set</span>
            </div>
            <div class="controls" style="margin-bottom:6px;">
              <div class="field" style="flex:1;"><label>Shark API Key</label><input id="sharkKey" type="password" autocomplete="new-password" placeholder="Paste Shark API Key" /></div>
              <div class="field" style="flex:1;"><label>Shark API Secret</label><input id="sharkSecret" type="password" autocomplete="new-password" placeholder="Paste Shark Secret" /></div>
            </div>
            <div class="field"><label>Shark API Base URL (optional)</label><input id="sharkBaseUrl" type="text" placeholder="https://api..." /></div>
          </div>

          <div class="kpi">
            <div style="display:flex; justify-content:space-between; margin-bottom:8px;">
              <b>4. Telegram Trade Alerts (Optional)</b>
              <span id="tgStatusBadge" class="badge badge-no">Not Set</span>
            </div>
            <div class="controls" style="margin-bottom:6px;">
              <div class="field" style="flex:1;"><label>Bot Token</label><input id="tgToken" type="password" autocomplete="new-password" placeholder="123456:ABC..." /></div>
              <div class="field" style="flex:1;"><label>Chat ID</label><input id="tgChatId" type="text" placeholder="Your Chat ID" /></div>
            </div>
            <button class="mini" onclick="testTelegram()">Test Telegram Alert</button>
          </div>
        </div>

        <div style="display:flex; gap:10px; margin-top:12px; flex-wrap:wrap;">
          <button class="primary" onclick="saveAllKeys()">🔒 Save & Encrypt Keys on Server</button>
          <button onclick="testConnections()">Test Connection & Balances</button>
        </div>
        <div id="connTestOutput" style="font-size:12.5px; color:var(--muted); margin-top:8px;"></div>
      </div>

      <div class="card">
        <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:12px;">
          <h3 style="margin:0; font-size:16px;">Live Execution Controls & Safety Guardrails</h3>
          <div style="display:flex; gap:8px; flex-wrap:wrap;">
            <button id="liveToggleBtn" onclick="toggleLiveAlgo()">Live Algo: OFF</button>
            <button class="primary" onclick="saveLiveConfig()">Apply Live Rules</button>
            <button id="haltBtn" class="danger" onclick="triggerHalt()">🛑 EMERGENCY HALT</button>
            <button id="unhaltBtn" style="display:none;" onclick="resetHalt()">Reset Halt</button>
          </div>
        </div>

        <div class="controls">
          <div class="field"><label>Execution Mode</label>
            <select id="liveMode">
              <option value="DRY_RUN">DRY_RUN (Safe Simulation)</option>
              <option value="SEMI_AUTO">SEMI_AUTO (Delta + Alert)</option>
              <option value="LIVE">LIVE (Real Money)</option>
            </select>
          </div>
          <div class="field"><label>Sell Leg Venue</label>
            <select id="liveVenue">
              <option value="COINSWITCH">CoinSwitch</option>
              <option value="SHARK">Shark</option>
            </select>
          </div>
          <div class="field"><label>Assets</label>
            <select id="liveAssets"><option value="ALL">All</option><option value="BTC">BTC</option><option value="ETH">ETH</option><option value="XAUT">XAUT</option></select>
          </div>
          <div class="field"><label>Min Return (%)</label><input id="liveMinRet" type="number" value="60" style="width:80px;" /></div>
          <div class="field"><label>Max Trade ($)</label><input id="liveMaxUsd" type="number" value="100" style="width:85px;" /></div>
          <div class="field"><label>Max Open</label><input id="liveMaxOpen" type="number" value="2" style="width:70px;" /></div>
          <div class="field"><label>Daily Loss Limit ($)</label><input id="liveDailyLoss" type="number" value="50" style="width:95px;" /></div>
          <div class="field"><label>Cooldown (s)</label><input id="liveCooldown" type="number" value="30" style="width:75px;" /></div>
        </div>

        <div class="kpi-grid">
          <div class="kpi"><div class="kpi-label">Daily P&L</div><div class="kpi-val" id="liveDailyPnl">$0.00</div></div>
          <div class="kpi"><div class="kpi-label">Open Live Trades</div><div class="kpi-val" id="liveOpenCount">0</div></div>
          <div class="kpi"><div class="kpi-label">Win Rate / Max DD</div><div class="kpi-val" id="liveWinDD">0% / ₹0</div></div>
          <div class="kpi"><div class="kpi-label">Safety Status</div><div class="kpi-val" id="liveHaltState">ARMED (OK)</div></div>
        </div>

        <h4 style="margin:8px 0; font-size:13px; color:var(--muted);">Live Execution & Security Audit Log</h4>
        <div id="auditLog" style="background:#0b101b; border:1px solid var(--border); border-radius:8px; padding:10px; font-family:monospace; font-size:12px; max-height:170px; overflow-y:auto;"></div>
      </div>

      <div class="card">
        <h3 style="margin-top:0; font-size:15px;">Live Open & Ended Trades (P&L, Max Profit, Max DD)</h3>
        <div class="grid-2">
          <div><div style="font-size:12px; color:var(--muted); margin-bottom:4px;">Live Cumulative P&L (₹)</div><div id="liveEqChart"></div></div>
          <div><div style="font-size:12px; color:var(--muted); margin-bottom:4px;">Live Drawdown (₹)</div><div id="liveDdChart"></div></div>
        </div>
      </div>
    </div>
  </div>

  <script>
    {SHARED_CHART_JS}
    let liveAlgoOn = false;

    function showToast(msg) {{
      const el = document.getElementById("toastBanner");
      el.textContent = msg; el.style.display = "block";
      setTimeout(() => el.style.display = "none", 4000);
    }}
    function showErr(msg) {{
      const el = document.getElementById("errorBanner");
      el.textContent = msg; el.style.display = msg ? "block" : "none";
    }}

    async function loadStatus() {{
      const res = await fetch("/api/live/status");
      const data = await res.json();
      const lockBadge = document.getElementById("vaultLockBadge");
      if (!data.authorized) {{
        lockBadge.textContent = "🔒 Vault Locked";
        document.getElementById("lockCard").style.display = "block";
        document.getElementById("mainLiveContent").style.display = "none";
        return;
      }}
      document.getElementById("lockCard").style.display = "none";
      document.getElementById("mainLiveContent").style.display = "block";
      lockBadge.textContent = data.pin_enabled ? "🔓 Unlocked (PIN Protected)" : "⚠️ Unlocked (Set an Admin PIN below)";

      const l = data.live || {{}};
      const v = l.vault || {{}};
      const setB = (id, ok, txt) => {{
        const el = document.getElementById(id);
        el.className = "badge " + (ok ? "badge-ok" : "badge-no");
        el.textContent = ok ? txt : "Not Set";
      }};
      setB("deltaStatusBadge", v.delta_configured, "Encrypted (" + v.delta_key_masked + ")");
      setB("csStatusBadge", v.coinswitch_configured, "Encrypted (" + v.coinswitch_key_masked + ")");
      setB("sharkStatusBadge", v.shark_configured, "Encrypted (" + v.shark_key_masked + ")");
      setB("tgStatusBadge", v.telegram_configured, "Configured");
      document.getElementById("deltaTestnet").checked = !!v.delta_testnet;
      if (v.coinswitch_base_url) document.getElementById("csBaseUrl").value = v.coinswitch_base_url;
      if (v.shark_base_url) document.getElementById("sharkBaseUrl").value = v.shark_base_url;
      if (v.telegram_chat_id) document.getElementById("tgChatId").value = v.telegram_chat_id;

      liveAlgoOn = !!l.algo_enabled;
      const btn = document.getElementById("liveToggleBtn");
      btn.textContent = liveAlgoOn ? "Live Algo: ON" : "Live Algo: OFF";
      btn.className = liveAlgoOn ? "toggle-on" : "";
      document.getElementById("unhaltBtn").style.display = l.halt_switch ? "inline-block" : "none";
      document.getElementById("liveHaltState").textContent = l.halt_switch ? "HALTED!" : "ARMED (OK)";
      document.getElementById("liveHaltState").style.color = l.halt_switch ? "var(--red)" : "var(--green)";
      document.getElementById("liveDailyPnl").textContent = "$" + Number(l.daily_pnl_usd || 0).toFixed(2);
      document.getElementById("liveOpenCount").textContent = (l.open_positions || []).length;
      const an = l.analytics || {{}};
      document.getElementById("liveWinDD").textContent = `${{an.win_rate_pct || 0}}% / ₹${{Math.round(an.max_drawdown_inr || 0)}}`;
      document.getElementById("auditLog").innerHTML = (l.audit_log || []).map(x => `<div>[${{x.ts}}] <b>${{x.level}}</b>: ${{x.msg}}</div>`).join("") || "No events yet.";
      document.getElementById("liveEqChart").innerHTML = buildLineSvg(an.equity_curve || [], "cum_pnl_inr", "#22c55e", "#ef4444", "₹");
      document.getElementById("liveDdChart").innerHTML = buildLineSvg(an.equity_curve || [], "dd_inr", "#38bdf8", "#ef4444", "₹");
    }}

    async function unlockVault() {{
      const pin = document.getElementById("unlockPinInput").value;
      const res = await fetch("/api/live/auth/unlock", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{pin}})}});
      if (res.ok) {{ showErr(""); loadStatus(); }} else {{ showErr("Invalid Admin PIN"); }}
    }}
    async function setAdminPin() {{
      const pin = document.getElementById("newPinInput").value;
      const res = await fetch("/api/live/auth/set_pin", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{pin}})}});
      if (res.ok) {{ document.getElementById("newPinInput").value = ""; showToast(pin ? "Admin PIN saved!" : "Admin PIN cleared."); loadStatus(); }}
    }}
    async function saveAllKeys() {{
      const payload = {{
        delta_api_key: document.getElementById("deltaKey").value,
        delta_api_secret: document.getElementById("deltaSecret").value,
        delta_testnet: document.getElementById("deltaTestnet").checked,
        coinswitch_api_key: document.getElementById("csKey").value,
        coinswitch_api_secret: document.getElementById("csSecret").value,
        coinswitch_base_url: document.getElementById("csBaseUrl").value,
        shark_api_key: document.getElementById("sharkKey").value,
        shark_api_secret: document.getElementById("sharkSecret").value,
        shark_base_url: document.getElementById("sharkBaseUrl").value,
        telegram_bot_token: document.getElementById("tgToken").value,
        telegram_chat_id: document.getElementById("tgChatId").value,
      }};
      const res = await fetch("/api/live/keys", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify(payload)}});
      if (res.ok) {{
        ["deltaKey","deltaSecret","csKey","csSecret","sharkKey","sharkSecret","tgToken"].forEach(id => document.getElementById(id).value = "");
        showToast("Keys encrypted & saved securely on server!");
        loadStatus();
      }}
    }}
    async function testConnections() {{
      const res = await fetch("/api/live/test", {{method: "POST"}});
      const data = await res.json();
      const r = data.results || {{}};
      document.getElementById("connTestOutput").innerHTML =
        `Delta: <b>${{r.delta?.ok ? "OK" : "ERR"}}</b> (${{r.delta?.detail}}) | CoinSwitch: <b>${{r.coinswitch?.detail}}</b> | Shark: <b>${{r.shark?.detail}}</b>`;
      loadStatus();
    }}
    async function testTelegram() {{
      const res = await fetch("/api/telegram/test", {{method: "POST"}});
      const data = await res.json();
      if (data.ok) showToast("Telegram message sent!"); else showErr("Telegram error: " + data.message);
    }}
    async function saveLiveConfig(toggle) {{
      const payload = {{
        algo_enabled: toggle !== undefined ? toggle : liveAlgoOn,
        mode: document.getElementById("liveMode").value,
        sell_venue: document.getElementById("liveVenue").value,
        assets: document.getElementById("liveAssets").value,
        min_return_pct: parseFloat(document.getElementById("liveMinRet").value) || 60,
        max_trade_usd: parseFloat(document.getElementById("liveMaxUsd").value) || 100,
        max_open_trades: parseInt(document.getElementById("liveMaxOpen").value) || 2,
        daily_loss_limit_usd: parseFloat(document.getElementById("liveDailyLoss").value) || 50,
        cooldown_sec: parseFloat(document.getElementById("liveCooldown").value) || 30,
      }};
      const res = await fetch("/api/live/config", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify(payload)}});
      if (res.ok) {{ showToast("Live rules updated."); loadStatus(); }}
    }}
    function toggleLiveAlgo() {{ saveLiveConfig(!liveAlgoOn); }}
    async function triggerHalt() {{ await fetch("/api/live/halt", {{method: "POST"}}); showErr("EMERGENCY HALT ACTIVATED!"); loadStatus(); }}
    async function resetHalt() {{ await fetch("/api/live/unhalt", {{method: "POST"}}); showErr(""); loadStatus(); }}

    loadStatus();
    setInterval(loadStatus, 3000);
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
    print("Starting Gold Detector v6 (Scanner: http://localhost:8000 | Paper: /paper | Live Vault: /live) ...")
    uvicorn.run(app, host="0.0.0.0", port=8000)
