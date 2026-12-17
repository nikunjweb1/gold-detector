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
import io
import json
import os
import math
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

DELTA_TICKERS_URL = "https://api.india.delta.exchange/v2/tickers"
BYBIT_TICKERS_URL = "https://api.bybit.com/v5/market/tickers"

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json"})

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
    params = {
        "category": "option",
        "baseCoin": base_coin,
    }
    resp = SESSION.get(BYBIT_TICKERS_URL, params=params, timeout=timeout)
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


class PaperTradingEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.reset(starting_capital_inr=100000.0)

    def reset(self, starting_capital_inr: float = 100000.0) -> None:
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
            }
            self.open_positions: List[Dict[str, Any]] = []
            self.closed_trades: List[Dict[str, Any]] = []

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "assets", "min_return_pct", "max_open_trades", "liquidity_usage_pct",
                "min_qty", "max_alloc_pct", "delta_rate", "shark_rate", "fee_per_leg_usd",
            ):
                if k in updates and updates[k] is not None:
                    if k == "assets":
                        self.config[k] = str(updates[k]).upper()
                    elif k == "max_open_trades":
                        self.config[k] = max(1, int(updates[k]))
                    else:
                        self.config[k] = float(updates[k])
            if "algo_enabled" in updates:
                self.config_algo = bool(updates["algo_enabled"])
                self.algo_enabled = self.config_algo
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
                    return self._close_position_locked(
                        pos,
                        delta_exit_usd=float(pos.get("current_delta_bid") or pos["entry_buy_usd"]),
                        shark_exit_usd=float(pos.get("current_bybit_ask") or pos["entry_sell_usd"]),
                        reason="MANUAL_CLOSE",
                        exit_fee_legs=2,
                    )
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
                    self._close_position_locked(
                        pos,
                        delta_exit_usd=cur_d_bid,
                        shark_exit_usd=intrinsic,
                        reason="1:30PM_IST_EXPIRY",
                        exit_fee_legs=1,
                    )
                else:
                    u_inr, u_usd = self._compute_mtm(pos, cur_d_bid, cur_b_ask)
                    pos["unrealized_inr"] = u_inr
                    pos["unrealized_usd"] = u_usd
                    remaining.append(pos)
            self.open_positions = remaining

            if not self.algo_enabled:
                return
            if len(self.open_positions) >= int(self.config["max_open_trades"]):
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
            }


PAPER_ENGINE = PaperTradingEngine()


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
          <a href="/funding">3. Funding Arbitrage</a>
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
          <a href="/funding">3. Funding Arbitrage</a>
        </div>
      </div>
      <div class="status">
        <span><span class="dot"></span> Live Algo Tick (1s)</span>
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



# Funding Rate Arbitrage Module (Delta Exchange India + Bybit Perpetuals)
# Appended cleanly into btc_gold_detector-v6.py

FUNDING_LEDGER_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "funding_ledger.json")
BYBIT_PROXY_ENV = os.environ.get("BYBIT_PROXY_URL", "").strip()
DELTA_PRODUCTS_URL = "https://api.india.delta.exchange/v2/products"
BYBIT_INSTRUMENTS_URL = "https://api.bybit.com/v5/market/instruments-info"

DELTA_MAKER_FEE_PCT = 0.02 * 1.18   # 0.0236% (incl. 18% GST)
DELTA_TAKER_FEE_PCT = 0.05 * 1.18   # 0.0590% (incl. 18% GST)
BYBIT_MAKER_FEE_PCT = 0.02          # 0.0200%
BYBIT_TAKER_FEE_PCT = 0.055         # 0.0550%

DEFAULT_FUNDING_STRATEGIES = {
    "sniper": {
        "id": "sniper",
        "name": "Sniper (Quick Exit)",
        "enabled": False,
        "description": "Enters 5s-300s before funding settlement on extreme spreads (>= 0.50% / 8h) and auto-exits immediately after funding is credited.",
        "risk_note": "High leverage (e.g. 20x) amplifies ROI but carries liquidation risk on sudden 4-5% wicks and T+0s exit slippage.",
        "min_spread_pct": 0.50,
        "leverage": 5.0,
        "max_open_trades": 2,
        "alloc_pct": 15.0,
        "min_volume_usd": 2000000.0,
        "fee_mode": "TAKER",
        "entry_window_sec": 180,
        "min_basis_pct": -0.25,
        "flip_exit_pct": -0.05,
        "exit_after_settlement": True,
    },
    "carry": {
        "id": "carry",
        "name": "Long-Term Carry",
        "enabled": True,
        "description": "Captures steady positive funding spreads (>= 0.03% / 8h) across multiple settlements using moderate leverage to minimize fees and stress.",
        "risk_note": "Pays entry/exit fees only once; auto-exits if spread flips negative below exit threshold.",
        "min_spread_pct": 0.03,
        "leverage": 3.0,
        "max_open_trades": 4,
        "alloc_pct": 20.0,
        "min_volume_usd": 5000000.0,
        "fee_mode": "MAKER",
        "entry_window_sec": 28800,
        "min_basis_pct": -0.15,
        "flip_exit_pct": -0.01,
        "exit_after_settlement": False,
    },
    "basis": {
        "id": "basis",
        "name": "Basis-Adjusted Entry",
        "enabled": False,
        "description": "Requires both positive funding spread AND favorable entry price basis (Short Bid > Long Ask) so Day-0 price edge helps pay off trading fees.",
        "risk_note": "Fewer entries, but higher net profit reliability because entry price spread offsets fees.",
        "min_spread_pct": 0.02,
        "leverage": 4.0,
        "max_open_trades": 3,
        "alloc_pct": 20.0,
        "min_volume_usd": 3000000.0,
        "fee_mode": "MAKER",
        "entry_window_sec": 28800,
        "min_basis_pct": 0.05,
        "flip_exit_pct": -0.02,
        "exit_after_settlement": False,
    },
    "velocity": {
        "id": "velocity",
        "name": "1h / 4h Compound",
        "enabled": False,
        "description": "Targets fast-settling 1h or 4h perpetual contracts on Delta/Bybit where funding compounds 6x-24x per day.",
        "risk_note": "Faster compounding and quicker fee breakeven, but funding rates can revert faster on 1h coins.",
        "min_spread_pct": 0.05,
        "leverage": 4.0,
        "max_open_trades": 3,
        "alloc_pct": 15.0,
        "min_volume_usd": 2000000.0,
        "fee_mode": "TAKER",
        "entry_window_sec": 3600,
        "min_basis_pct": -0.20,
        "flip_exit_pct": -0.02,
        "exit_after_settlement": False,
    },
}

_FUNDING_SPECS_CACHE: Dict[str, Any] = {"ts": 0.0, "delta": {}, "bybit": {}}
_FUNDING_SPECS_LOCK = threading.Lock()
_FUNDING_SCAN_CACHE: Dict[str, Any] = {"ts": 0.0, "rows": [], "errors": [], "delta_count": 0, "bybit_count": 0, "latency_ms": 0.0}
_FUNDING_TOP_CACHE: Dict[str, Any] = {"ts": 0.0, "rows": [], "top_n": 10, "latency_ms": 0.0}
_FUNDING_CACHE_LOCK = threading.Lock()


def _normalize_perp_base(symbol: str) -> Tuple[str, float]:
    s = str(symbol or "").strip().upper()
    for suffix in ("USDT", "USDC", "USD"):
        if s.endswith(suffix):
            s = s[: -len(suffix)]
            break
    mult = 1.0
    for prefix, factor in (("1000000", 1000000.0), ("10000", 10000.0), ("1000", 1000.0), ("100", 100.0)):
        if s.startswith(prefix) and len(s) > len(prefix):
            s = s[len(prefix):]
            mult = factor
            break
    if s.startswith("K") and len(s) > 3 and s[1:] in ("PEPE", "SHIB", "BONK", "FLOKI", "LUNC", "NEIRO"):
        s = s[1:]
        mult = 1000.0
    return s, mult


def _next_settlement_epoch(interval_hours: int, now_ts: Optional[float] = None) -> float:
    now = now_ts if now_ts is not None else time.time()
    step = max(1, int(interval_hours)) * 3600
    return float(((int(now) // step) + 1) * step)


def _format_ist(epoch_ts: float) -> str:
    ist_dt = datetime.fromtimestamp(epoch_ts + 19800, tz=timezone.utc)
    return ist_dt.strftime("%Y-%m-%d %H:%M:%S IST")


def _format_ist_hms(epoch_ts: float) -> str:
    ist_dt = datetime.fromtimestamp(epoch_ts + 19800, tz=timezone.utc)
    return ist_dt.strftime("%H:%M:%S")


def _bybit_get(url: str, params: Dict[str, Any], timeout: float = 6.0) -> requests.Response:
    if BYBIT_PROXY_ENV:
        return SESSION.get(BYBIT_PROXY_ENV, params={"url": url, **params}, timeout=timeout)
    return SESSION.get(url, params=params, timeout=timeout)


def _fetch_funding_specs(force: bool = False) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Dict[str, Any]]]:
    now = time.time()
    with _FUNDING_SPECS_LOCK:
        if not force and (now - _FUNDING_SPECS_CACHE["ts"]) < 900.0 and _FUNDING_SPECS_CACHE["delta"]:
            return _FUNDING_SPECS_CACHE["delta"], _FUNDING_SPECS_CACHE["bybit"]

    delta_specs: Dict[str, Dict[str, Any]] = {}
    bybit_specs: Dict[str, Dict[str, Any]] = {}

    def _get_delta_products() -> None:
        try:
            r = SESSION.get(DELTA_PRODUCTS_URL, params={"contract_types": "perpetual_futures"}, timeout=6.0)
            r.raise_for_status()
            for item in r.json().get("result", []) or []:
                sym = str(item.get("symbol", "")).upper()
                if not sym:
                    continue
                cfg = item.get("product_specs") or {}
                interval_sec = safe_float(cfg.get("funding_interval") or item.get("funding_interval"), 28800.0)
                interval_hr = max(1, int(round(interval_sec / 3600.0))) if interval_sec > 60 else max(1, int(round(interval_sec)))
                delta_specs[sym] = {
                    "contract_value": safe_float(item.get("contract_value"), 1.0) or 1.0,
                    "interval_hr": interval_hr if interval_hr in (1, 2, 4, 8) else 8,
                }
        except Exception:
            pass

    def _get_bybit_instruments() -> None:
        try:
            r = _bybit_get(BYBIT_INSTRUMENTS_URL, {"category": "linear", "limit": 1000}, timeout=6.0)
            r.raise_for_status()
            for item in (r.json().get("result") or {}).get("list", []) or []:
                sym = str(item.get("symbol", "")).upper()
                if not sym.endswith("USDT"):
                    continue
                interval_min = safe_float(item.get("fundingInterval"), 480.0)
                interval_hr = max(1, int(round(interval_min / 60.0)))
                lot_filter = item.get("lotSizeFilter") or {}
                bybit_specs[sym] = {
                    "interval_hr": interval_hr if interval_hr in (1, 2, 4, 8) else 8,
                    "min_qty": safe_float(lot_filter.get("minOrderQty"), 0.001),
                    "qty_step": safe_float(lot_filter.get("qtyStep"), 0.001),
                }
        except Exception:
            pass

    with ThreadPoolExecutor(max_workers=2) as pool:
        pool.submit(_get_delta_products)
        pool.submit(_get_bybit_instruments)

    if delta_specs or bybit_specs:
        with _FUNDING_SPECS_LOCK:
            _FUNDING_SPECS_CACHE["ts"] = time.time()
            if delta_specs:
                _FUNDING_SPECS_CACHE["delta"] = delta_specs
            if bybit_specs:
                _FUNDING_SPECS_CACHE["bybit"] = bybit_specs
            return _FUNDING_SPECS_CACHE["delta"], _FUNDING_SPECS_CACHE["bybit"]
    return delta_specs, bybit_specs


def fetch_funding_opportunities(force: bool = False, cache_ttl: float = 5.0) -> Dict[str, Any]:
    now = time.time()
    with _FUNDING_CACHE_LOCK:
        if not force and (now - _FUNDING_SCAN_CACHE["ts"]) < cache_ttl and _FUNDING_SCAN_CACHE["rows"]:
            return {
                "rows": _FUNDING_SCAN_CACHE["rows"],
                "errors": _FUNDING_SCAN_CACHE["errors"],
                "delta_count": _FUNDING_SCAN_CACHE["delta_count"],
                "bybit_count": _FUNDING_SCAN_CACHE["bybit_count"],
                "latency_ms": _FUNDING_SCAN_CACHE["latency_ms"],
                "cached": True,
                "ts": _FUNDING_SCAN_CACHE["ts"],
            }

    t0 = time.time()
    delta_specs, bybit_specs = _fetch_funding_specs()
    delta_map: Dict[str, Dict[str, Any]] = {}
    bybit_map: Dict[str, Dict[str, Any]] = {}
    errors: List[str] = []

    def _pull_delta() -> None:
        try:
            r = SESSION.get(DELTA_TICKERS_URL, params={"contract_types": "perpetual_futures"}, timeout=6.0)
            r.raise_for_status()
            for item in r.json().get("result", []) or []:
                sym = str(item.get("symbol", "")).upper()
                if not sym.endswith("USD"):
                    continue
                base, mult = _normalize_perp_base(sym)
                quotes = item.get("quotes") or {}
                bid = safe_float(quotes.get("best_bid"))
                ask = safe_float(quotes.get("best_ask"))
                mark = safe_float(item.get("mark_price") or item.get("spot_price"))
                if mark <= 0:
                    mark = (bid + ask) / 2.0 if (bid > 0 and ask > 0) else max(bid, ask)
                if mark <= 0:
                    continue
                raw_fr_pct = safe_float(item.get("funding_rate"))  # Delta funding_rate is in % (e.g. 0.01 = 0.01%)
                spec = delta_specs.get(sym, {})
                interval_hr = int(spec.get("interval_hr", 8))
                vol = safe_float(item.get("turnover_usd") or item.get("volume"))
                delta_map[base] = {
                    "symbol": sym,
                    "base": base,
                    "mult": mult,
                    "bid": (bid if bid > 0 else mark) / mult,
                    "ask": (ask if ask > 0 else mark) / mult,
                    "mark": mark / mult,
                    "raw_fr_pct": raw_fr_pct,
                    "fr_8h_pct": raw_fr_pct * (8.0 / interval_hr),
                    "interval_hr": interval_hr,
                    "next_ts": _next_settlement_epoch(interval_hr, now),
                    "vol_usd": vol,
                }
        except Exception as e:
            errors.append(f"Delta Perp error: {e}")

    def _pull_bybit() -> None:
        try:
            r = _bybit_get(BYBIT_TICKERS_URL, {"category": "linear"}, timeout=6.0)
            r.raise_for_status()
            for item in (r.json().get("result") or {}).get("list", []) or []:
                sym = str(item.get("symbol", "")).upper()
                if not sym.endswith("USDT"):
                    continue
                base, mult = _normalize_perp_base(sym)
                bid = safe_float(item.get("bid1Price"))
                ask = safe_float(item.get("ask1Price"))
                mark = safe_float(item.get("markPrice") or item.get("lastPrice"))
                if mark <= 0:
                    mark = (bid + ask) / 2.0 if (bid > 0 and ask > 0) else max(bid, ask)
                if mark <= 0:
                    continue
                raw_fr_pct = safe_float(item.get("fundingRate")) * 100.0  # Bybit returns decimal (0.0001 -> 0.01%)
                spec = bybit_specs.get(sym, {})
                interval_hr = int(item.get("fundingIntervalHour") or spec.get("interval_hr", 8))
                if interval_hr <= 0:
                    interval_hr = 8
                next_ms = safe_float(item.get("nextFundingTime"), 0.0)
                next_ts = (next_ms / 1000.0) if next_ms > 1e12 else _next_settlement_epoch(interval_hr, now)
                vol = safe_float(item.get("turnover24h"))
                bybit_map[base] = {
                    "symbol": sym,
                    "base": base,
                    "mult": mult,
                    "bid": (bid if bid > 0 else mark) / mult,
                    "ask": (ask if ask > 0 else mark) / mult,
                    "mark": mark / mult,
                    "raw_fr_pct": raw_fr_pct,
                    "fr_8h_pct": raw_fr_pct * (8.0 / interval_hr),
                    "interval_hr": interval_hr,
                    "next_ts": next_ts,
                    "vol_usd": vol,
                }
        except Exception as e:
            errors.append(f"Bybit Perp error: {e}")

    with ThreadPoolExecutor(max_workers=2) as pool:
        pool.submit(_pull_delta)
        pool.submit(_pull_bybit)

    rows: List[Dict[str, Any]] = []
    for base, d in delta_map.items():
        b = bybit_map.get(base)
        if not b:
            continue
        # Guard against mismatched scaling (e.g. 1000x mismatch)
        if d["mark"] <= 0 or b["mark"] <= 0:
            continue
        ratio = d["mark"] / b["mark"]
        if ratio < 0.5 or ratio > 2.0:
            continue

        diff_bybit_minus_delta = b["fr_8h_pct"] - d["fr_8h_pct"]
        if diff_bybit_minus_delta >= 0:
            direction = "LONG_DELTA_SHORT_BYBIT"
            long_ex, short_ex = "DELTA", "BYBIT"
            long_info, short_info = d, b
            net_8h_spread_pct = diff_bybit_minus_delta
        else:
            direction = "LONG_BYBIT_SHORT_DELTA"
            long_ex, short_ex = "BYBIT", "DELTA"
            long_info, short_info = b, d
            net_8h_spread_pct = -diff_bybit_minus_delta

        entry_basis_pct = ((short_info["bid"] - long_info["ask"]) / long_info["ask"] * 100.0) if long_info["ask"] > 0 else 0.0
        apr_pct = net_8h_spread_pct * 3.0 * 365.0
        taker_rt_fee_pct = (DELTA_TAKER_FEE_PCT + BYBIT_TAKER_FEE_PCT) * 2.0  # 0.2280%
        maker_rt_fee_pct = (DELTA_MAKER_FEE_PCT + BYBIT_MAKER_FEE_PCT) * 2.0  # 0.0872%
        breakeven_hr_taker = ((taker_rt_fee_pct / net_8h_spread_pct) * 8.0) if net_8h_spread_pct > 1e-6 else 9999.0
        breakeven_hr_maker = ((maker_rt_fee_pct / net_8h_spread_pct) * 8.0) if net_8h_spread_pct > 1e-6 else 9999.0
        next_settle_ts = min(d["next_ts"], b["next_ts"])
        sec_to_settle = max(0, int(round(next_settle_ts - now)))
        min_vol_usd = min(d["vol_usd"], b["vol_usd"])

        rows.append({
            "coin": base,
            "direction": direction,
            "long_ex": long_ex,
            "short_ex": short_ex,
            "delta_symbol": d["symbol"],
            "bybit_symbol": b["symbol"],
            "delta_raw_fr_pct": round(d["raw_fr_pct"], 5),
            "delta_8h_pct": round(d["fr_8h_pct"], 5),
            "delta_interval_hr": d["interval_hr"],
            "delta_bid": round(d["bid"], 6),
            "delta_ask": round(d["ask"], 6),
            "delta_mark": round(d["mark"], 6),
            "delta_vol_usd": round(d["vol_usd"], 2),
            "bybit_raw_fr_pct": round(b["raw_fr_pct"], 5),
            "bybit_8h_pct": round(b["fr_8h_pct"], 5),
            "bybit_interval_hr": b["interval_hr"],
            "bybit_bid": round(b["bid"], 6),
            "bybit_ask": round(b["ask"], 6),
            "bybit_mark": round(b["mark"], 6),
            "bybit_vol_usd": round(b["vol_usd"], 2),
            "long_ask": round(long_info["ask"], 6),
            "short_bid": round(short_info["bid"], 6),
            "long_interval_hr": long_info["interval_hr"],
            "short_interval_hr": short_info["interval_hr"],
            "net_8h_spread_pct": round(net_8h_spread_pct, 5),
            "apr_pct": round(apr_pct, 2),
            "entry_basis_pct": round(entry_basis_pct, 4),
            "taker_rt_fee_pct": round(taker_rt_fee_pct, 4),
            "maker_rt_fee_pct": round(maker_rt_fee_pct, 4),
            "breakeven_hr_taker": round(breakeven_hr_taker, 1),
            "breakeven_hr_maker": round(breakeven_hr_maker, 1),
            "next_settle_ts": next_settle_ts,
            "sec_to_settle": sec_to_settle,
            "min_vol_usd": round(min_vol_usd, 2),
        })

    rows.sort(key=lambda x: x["net_8h_spread_pct"], reverse=True)
    latency_ms = round((time.time() - t0) * 1000.0, 1)
    with _FUNDING_CACHE_LOCK:
        _FUNDING_SCAN_CACHE.update({
            "ts": time.time(),
            "rows": rows,
            "errors": errors,
            "delta_count": len(delta_map),
            "bybit_count": len(bybit_map),
            "latency_ms": latency_ms,
        })
    return {
        "rows": rows,
        "errors": errors,
        "delta_count": len(delta_map),
        "bybit_count": len(bybit_map),
        "latency_ms": latency_ms,
        "cached": False,
        "ts": time.time(),
    }


def fetch_funding_top_tick(top_n: int = 10) -> Dict[str, Any]:
    top_n = 50 if top_n >= 50 else (20 if top_n >= 20 else 10)
    now = time.time()
    with _FUNDING_CACHE_LOCK:
        if (now - _FUNDING_TOP_CACHE["ts"]) < 0.9 and _FUNDING_TOP_CACHE["top_n"] == top_n and _FUNDING_TOP_CACHE["rows"]:
            return {
                "rows": _FUNDING_TOP_CACHE["rows"],
                "top_n": top_n,
                "latency_ms": _FUNDING_TOP_CACHE["latency_ms"],
                "cached": True,
            }
    res = fetch_funding_opportunities(force=True, cache_ttl=0.9)
    top_rows = res["rows"][:top_n]
    with _FUNDING_CACHE_LOCK:
        _FUNDING_TOP_CACHE.update({
            "ts": time.time(),
            "rows": top_rows,
            "top_n": top_n,
            "latency_ms": res["latency_ms"],
        })
    return {
        "rows": top_rows,
        "top_n": top_n,
        "latency_ms": res["latency_ms"],
        "cached": False,
        "errors": res["errors"],
    }


class FundingPaperEngine:
    def __init__(self, starting_capital_inr: float = 1000000.0) -> None:
        self.lock = threading.Lock()
        self.last_disk_save_ts = 0.0
        self.reset(starting_capital_inr=starting_capital_inr, persist=False)
        self._load_from_disk()

    def reset(self, starting_capital_inr: float = 1000000.0, persist: bool = True) -> None:
        with self.lock:
            self.starting_capital_inr = float(starting_capital_inr)
            self.delta_cash_inr = round(starting_capital_inr * 0.5, 2)
            self.bybit_cash_inr = round(starting_capital_inr * 0.5, 2)
            self.total_deposited_inr = float(starting_capital_inr)
            self.algo_enabled = False
            self.delta_rate = 85.0
            self.bybit_rate = 102.0
            self.strategies: Dict[str, Dict[str, Any]] = json.loads(json.dumps(DEFAULT_FUNDING_STRATEGIES))
            self.open_positions: List[Dict[str, Any]] = []
            self.closed_trades: List[Dict[str, Any]] = []
            self.equity_history: List[Dict[str, Any]] = []
            self.last_scan_ts = 0.0
            if persist:
                self._save_to_disk_locked(force=True)

    def _save_to_disk_locked(self, force: bool = False) -> None:
        now = time.time()
        if not force and (now - self.last_disk_save_ts) < 300.0:
            return
        payload = {
            "starting_capital_inr": self.starting_capital_inr,
            "delta_cash_inr": self.delta_cash_inr,
            "bybit_cash_inr": self.bybit_cash_inr,
            "total_deposited_inr": self.total_deposited_inr,
            "algo_enabled": self.algo_enabled,
            "delta_rate": self.delta_rate,
            "bybit_rate": self.bybit_rate,
            "strategies": self.strategies,
            "open_positions": self.open_positions,
            "closed_trades": self.closed_trades[-300:],
            "equity_history": self.equity_history[-500:],
        }
        try:
            tmp = FUNDING_LEDGER_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(payload, f)
            os.replace(tmp, FUNDING_LEDGER_FILE)
            self.last_disk_save_ts = now
        except Exception:
            pass

    def _load_from_disk(self) -> None:
        if not os.path.exists(FUNDING_LEDGER_FILE):
            return
        try:
            with open(FUNDING_LEDGER_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            with self.lock:
                self.starting_capital_inr = safe_float(data.get("starting_capital_inr"), 1000000.0)
                self.delta_cash_inr = safe_float(data.get("delta_cash_inr"), 500000.0)
                self.bybit_cash_inr = safe_float(data.get("bybit_cash_inr"), 500000.0)
                self.total_deposited_inr = safe_float(data.get("total_deposited_inr"), self.starting_capital_inr)
                self.algo_enabled = bool(data.get("algo_enabled", False))
                self.delta_rate = safe_float(data.get("delta_rate"), 85.0) or 85.0
                self.bybit_rate = safe_float(data.get("bybit_rate"), 102.0) or 102.0
                saved_strats = data.get("strategies") or {}
                for k, defaults in DEFAULT_FUNDING_STRATEGIES.items():
                    merged = dict(defaults)
                    if isinstance(saved_strats.get(k), dict):
                        merged.update(saved_strats[k])
                    self.strategies[k] = merged
                self.open_positions = list(data.get("open_positions") or [])
                self.closed_trades = list(data.get("closed_trades") or [])
                self.equity_history = list(data.get("equity_history") or [])
        except Exception:
            pass

    def deposit(self, amount_inr: float, target: str = "SPLIT_50_50") -> Dict[str, Any]:
        amt = safe_float(amount_inr, 0.0)
        if amt <= 0:
            return {"ok": False, "error": "Deposit amount must be positive"}
        t = str(target or "SPLIT_50_50").upper()
        with self.lock:
            if t == "DELTA":
                self.delta_cash_inr = round(self.delta_cash_inr + amt, 2)
            elif t == "BYBIT":
                self.bybit_cash_inr = round(self.bybit_cash_inr + amt, 2)
            else:
                self.delta_cash_inr = round(self.delta_cash_inr + amt * 0.5, 2)
                self.bybit_cash_inr = round(self.bybit_cash_inr + amt * 0.5, 2)
            self.total_deposited_inr = round(self.total_deposited_inr + amt, 2)
            self._save_to_disk_locked(force=True)
            return {"ok": True, "paper": self.snapshot_locked()}

    def update_config(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            if "algo_enabled" in payload:
                self.algo_enabled = bool(payload["algo_enabled"])
            if "delta_rate" in payload:
                self.delta_rate = max(50.0, safe_float(payload["delta_rate"], 85.0))
            if "bybit_rate" in payload:
                self.bybit_rate = max(50.0, safe_float(payload["bybit_rate"], 102.0))
            strats_in = payload.get("strategies")
            if isinstance(strats_in, dict):
                for sid, cfg in strats_in.items():
                    if sid in self.strategies and isinstance(cfg, dict):
                        s = self.strategies[sid]
                        if "enabled" in cfg:
                            s["enabled"] = bool(cfg["enabled"])
                        if "min_spread_pct" in cfg:
                            s["min_spread_pct"] = max(0.0, safe_float(cfg["min_spread_pct"], s["min_spread_pct"]))
                        if "leverage" in cfg:
                            s["leverage"] = min(20.0, max(1.0, safe_float(cfg["leverage"], s["leverage"])))
                        if "max_open_trades" in cfg:
                            s["max_open_trades"] = min(15, max(1, int(safe_float(cfg["max_open_trades"], s["max_open_trades"]))))
                        if "alloc_pct" in cfg:
                            s["alloc_pct"] = min(80.0, max(2.0, safe_float(cfg["alloc_pct"], s["alloc_pct"])))
                        if "min_volume_usd" in cfg:
                            s["min_volume_usd"] = max(0.0, safe_float(cfg["min_volume_usd"], s["min_volume_usd"]))
                        if "fee_mode" in cfg and str(cfg["fee_mode"]).upper() in ("TAKER", "MAKER"):
                            s["fee_mode"] = str(cfg["fee_mode"]).upper()
                        if "entry_window_sec" in cfg:
                            s["entry_window_sec"] = max(5, int(safe_float(cfg["entry_window_sec"], s["entry_window_sec"])))
                        if "min_basis_pct" in cfg:
                            s["min_basis_pct"] = safe_float(cfg["min_basis_pct"], s["min_basis_pct"])
                        if "flip_exit_pct" in cfg:
                            s["flip_exit_pct"] = safe_float(cfg["flip_exit_pct"], s["flip_exit_pct"])
                        if "exit_after_settlement" in cfg:
                            s["exit_after_settlement"] = bool(cfg["exit_after_settlement"])
            self._save_to_disk_locked(force=True)
            return {"ok": True, "paper": self.snapshot_locked()}

    def _fee_pct_for_ex(self, ex: str, fee_mode: str) -> float:
        is_maker = str(fee_mode).upper() == "MAKER"
        if ex == "DELTA":
            return DELTA_MAKER_FEE_PCT if is_maker else DELTA_TAKER_FEE_PCT
        return BYBIT_MAKER_FEE_PCT if is_maker else BYBIT_TAKER_FEE_PCT

    def _open_position_locked(
        self,
        opp: Dict[str, Any],
        strategy_id: str,
        strategy_name: str,
        leverage: float,
        alloc_pct: float,
        fee_mode: str,
        flip_exit_pct: float,
        exit_after_settlement: bool,
        custom_margin_inr: Optional[float] = None,
    ) -> Dict[str, Any]:
        coin = opp["coin"]
        for p in self.open_positions:
            if p["coin"] == coin:
                return {"ok": False, "error": f"{coin} already has an open position"}

        delta_usd_avail = self.delta_cash_inr / self.delta_rate
        bybit_usd_avail = self.bybit_cash_inr / self.bybit_rate
        if custom_margin_inr is not None and custom_margin_inr > 0:
            margin_per_leg_inr = min(custom_margin_inr * 0.5, self.delta_cash_inr * 0.9, self.bybit_cash_inr * 0.9)
            margin_per_leg_usd = min(margin_per_leg_inr / self.delta_rate, margin_per_leg_inr / self.bybit_rate)
        else:
            min_avail_usd = min(delta_usd_avail, bybit_usd_avail)
            margin_per_leg_usd = min_avail_usd * (alloc_pct / 100.0)

        if margin_per_leg_usd < 10.0:
            return {"ok": False, "error": "Insufficient Delta/Bybit balance (need at least ~$10 margin per exchange)"}

        notional_usd = margin_per_leg_usd * leverage
        long_ask = opp["long_ask"]
        short_bid = opp["short_bid"]
        if long_ask <= 0 or short_bid <= 0:
            return {"ok": False, "error": "Invalid live bid/ask price"}

        qty = notional_usd / long_ask
        long_ex = opp["long_ex"]
        short_ex = opp["short_ex"]
        long_rate = self.delta_rate if long_ex == "DELTA" else self.bybit_rate
        short_rate = self.delta_rate if short_ex == "DELTA" else self.bybit_rate

        entry_fee_long_usd = notional_usd * (self._fee_pct_for_ex(long_ex, fee_mode) / 100.0)
        entry_fee_short_usd = notional_usd * (self._fee_pct_for_ex(short_ex, fee_mode) / 100.0)
        total_entry_fee_usd = entry_fee_long_usd + entry_fee_short_usd
        entry_fee_inr = entry_fee_long_usd * long_rate + entry_fee_short_usd * short_rate

        delta_margin_inr = (margin_per_leg_usd + (entry_fee_long_usd if long_ex == "DELTA" else entry_fee_short_usd)) * self.delta_rate
        bybit_margin_inr = (margin_per_leg_usd + (entry_fee_long_usd if long_ex == "BYBIT" else entry_fee_short_usd)) * self.bybit_rate

        if delta_margin_inr > self.delta_cash_inr or bybit_margin_inr > self.bybit_cash_inr:
            return {"ok": False, "error": "Insufficient cash for margin + entry fees"}

        self.delta_cash_inr = round(self.delta_cash_inr - delta_margin_inr, 2)
        self.bybit_cash_inr = round(self.bybit_cash_inr - bybit_margin_inr, 2)

        now = time.time()
        pos_id = f"F-{coin}-{uuid.uuid4().hex[:6].upper()}"
        pos = {
            "id": pos_id,
            "coin": coin,
            "strategy_id": strategy_id,
            "strategy_name": strategy_name,
            "direction": opp["direction"],
            "long_ex": long_ex,
            "short_ex": short_ex,
            "leverage": round(leverage, 1),
            "fee_mode": fee_mode,
            "qty": round(qty, 6),
            "notional_usd": round(notional_usd, 2),
            "margin_per_leg_usd": round(margin_per_leg_usd, 2),
            "delta_margin_inr": round(margin_per_leg_usd * self.delta_rate, 2),
            "bybit_margin_inr": round(margin_per_leg_usd * self.bybit_rate, 2),
            "total_margin_inr": round(margin_per_leg_usd * (self.delta_rate + self.bybit_rate), 2),
            "entry_long_ask": long_ask,
            "entry_short_bid": short_bid,
            "entry_basis_pct": opp["entry_basis_pct"],
            "entry_spread_8h_pct": opp["net_8h_spread_pct"],
            "current_long_bid": long_ask,
            "current_short_ask": short_bid,
            "current_8h_spread_pct": opp["net_8h_spread_pct"],
            "long_interval_hr": opp["long_interval_hr"],
            "short_interval_hr": opp["short_interval_hr"],
            "next_long_settle_ts": _next_settlement_epoch(opp["long_interval_hr"], now),
            "next_short_settle_ts": _next_settlement_epoch(opp["short_interval_hr"], now),
            "settlements_count": 0,
            "funding_collected_usd": 0.0,
            "funding_collected_inr": 0.0,
            "basis_pnl_usd": 0.0,
            "basis_pnl_inr": 0.0,
            "fees_paid_usd": round(total_entry_fee_usd, 4),
            "fees_paid_inr": round(entry_fee_inr, 2),
            "net_pnl_usd": round(-total_entry_fee_usd, 4),
            "net_pnl_inr": round(-entry_fee_inr, 2),
            "roi_pct": round((-entry_fee_inr / (margin_per_leg_usd * (self.delta_rate + self.bybit_rate))) * 100.0, 2),
            "flip_exit_pct": flip_exit_pct,
            "exit_after_settlement": exit_after_settlement,
            "opened_at_ts": now,
            "opened_at_ist": _format_ist(now),
            "last_history_ts": now,
            "history": [{
                "t": _format_ist_hms(now),
                "ts": round(now, 1),
                "net_inr": round(-entry_fee_inr, 2),
                "net_usd": round(-total_entry_fee_usd, 2),
                "funding_inr": 0.0,
                "basis_inr": 0.0,
                "long_price": long_ask,
                "short_price": short_bid,
                "spread_8h": opp["net_8h_spread_pct"],
            }],
        }
        self.open_positions.append(pos)
        self._save_to_disk_locked(force=True)
        return {"ok": True, "position": pos, "paper": self.snapshot_locked()}

    def open_manual(self, payload: Dict[str, Any], rows: List[Dict[str, Any]]) -> Dict[str, Any]:
        coin = str(payload.get("coin", "")).upper()
        opp = next((r for r in rows if r["coin"] == coin), None)
        if not opp:
            return {"ok": False, "error": f"Coin {coin} not found in live scanner"}
        lev = min(20.0, max(1.0, safe_float(payload.get("leverage"), 3.0)))
        margin_inr = safe_float(payload.get("margin_inr"), 50000.0)
        fee_mode = str(payload.get("fee_mode", "MAKER")).upper()
        strat_name = str(payload.get("strategy_name") or "Manual Trade")
        with self.lock:
            return self._open_position_locked(
                opp=opp,
                strategy_id="manual",
                strategy_name=strat_name,
                leverage=lev,
                alloc_pct=15.0,
                fee_mode=fee_mode,
                flip_exit_pct=-0.02,
                exit_after_settlement=False,
                custom_margin_inr=margin_inr,
            )

    def _close_position_locked(self, pos: Dict[str, Any], reason: str, now: float) -> Dict[str, Any]:
        long_ex = pos["long_ex"]
        short_ex = pos["short_ex"]
        fee_mode = pos.get("fee_mode", "TAKER")
        long_rate = self.delta_rate if long_ex == "DELTA" else self.bybit_rate
        short_rate = self.delta_rate if short_ex == "DELTA" else self.bybit_rate

        exit_fee_long_usd = pos["notional_usd"] * (self._fee_pct_for_ex(long_ex, fee_mode) / 100.0)
        exit_fee_short_usd = pos["notional_usd"] * (self._fee_pct_for_ex(short_ex, fee_mode) / 100.0)
        exit_fee_usd = exit_fee_long_usd + exit_fee_short_usd
        exit_fee_inr = exit_fee_long_usd * long_rate + exit_fee_short_usd * short_rate

        pos["fees_paid_usd"] = round(pos["fees_paid_usd"] + exit_fee_usd, 4)
        pos["fees_paid_inr"] = round(pos["fees_paid_inr"] + exit_fee_inr, 2)

        # Compute final net P&L per exchange leg to return exact cash
        long_basis_usd = (pos["current_long_bid"] - pos["entry_long_ask"]) * pos["qty"]
        short_basis_usd = (pos["entry_short_bid"] - pos["current_short_ask"]) * pos["qty"]
        # Attribute funding & basis cleanly back to each exchange wallet
        delta_pnl_inr = 0.0
        bybit_pnl_inr = 0.0
        if long_ex == "DELTA":
            delta_pnl_inr += (long_basis_usd - exit_fee_long_usd) * self.delta_rate
            bybit_pnl_inr += (short_basis_usd - exit_fee_short_usd) * self.bybit_rate
        else:
            bybit_pnl_inr += (long_basis_usd - exit_fee_long_usd) * self.bybit_rate
            delta_pnl_inr += (short_basis_usd - exit_fee_short_usd) * self.delta_rate

        half_funding_inr = pos["funding_collected_inr"] * 0.5
        self.delta_cash_inr = round(max(0.0, self.delta_cash_inr + pos["delta_margin_inr"] + delta_pnl_inr + half_funding_inr), 2)
        self.bybit_cash_inr = round(max(0.0, self.bybit_cash_inr + pos["bybit_margin_inr"] + bybit_pnl_inr + half_funding_inr), 2)

        final_net_usd = round(pos["funding_collected_usd"] + pos["basis_pnl_usd"] - pos["fees_paid_usd"], 4)
        final_net_inr = round(pos["funding_collected_inr"] + pos["basis_pnl_inr"] - pos["fees_paid_inr"], 2)
        roi_pct = round((final_net_inr / pos["total_margin_inr"]) * 100.0, 2) if pos["total_margin_inr"] > 0 else 0.0

        closed = {
            "id": pos["id"],
            "coin": pos["coin"],
            "strategy_id": pos["strategy_id"],
            "strategy_name": pos["strategy_name"],
            "direction": pos["direction"],
            "leverage": pos["leverage"],
            "notional_usd": pos["notional_usd"],
            "total_margin_inr": pos["total_margin_inr"],
            "settlements_count": pos["settlements_count"],
            "funding_collected_usd": round(pos["funding_collected_usd"], 4),
            "funding_collected_inr": round(pos["funding_collected_inr"], 2),
            "basis_pnl_inr": round(pos["basis_pnl_inr"], 2),
            "fees_paid_inr": round(pos["fees_paid_inr"], 2),
            "net_pnl_usd": final_net_usd,
            "net_pnl_inr": final_net_inr,
            "roi_pct": roi_pct,
            "reason": reason,
            "opened_at_ist": pos["opened_at_ist"],
            "closed_at_ist": _format_ist(now),
            "closed_at_ts": now,
            "history": pos["history"][-400:] + [{
                "t": _format_ist_hms(now),
                "ts": round(now, 1),
                "net_inr": final_net_inr,
                "net_usd": round(final_net_usd, 2),
                "funding_inr": round(pos["funding_collected_inr"], 2),
                "basis_inr": round(pos["basis_pnl_inr"], 2),
                "long_price": pos["current_long_bid"],
                "short_price": pos["current_short_ask"],
                "spread_8h": pos["current_8h_spread_pct"],
            }],
        }
        self.open_positions = [p for p in self.open_positions if p["id"] != pos["id"]]
        self.closed_trades.insert(0, closed)
        self._save_to_disk_locked(force=True)
        return closed

    def close_trade(self, trade_id: str) -> Dict[str, Any]:
        with self.lock:
            pos = next((p for p in self.open_positions if p["id"] == trade_id), None)
            if not pos:
                return {"ok": False, "error": "Trade not found"}
            self._close_position_locked(pos, "MANUAL_CLOSE", time.time())
            return {"ok": True, "paper": self.snapshot_locked()}

    def process_tick(self, rows: List[Dict[str, Any]]) -> None:
        now = time.time()
        row_map = {r["coin"]: r for r in rows}
        with self.lock:
            # 1. Update open positions, process settlements, check exits
            to_close: List[Tuple[Dict[str, Any], str]] = []
            for pos in self.open_positions:
                r = row_map.get(pos["coin"])
                if r:
                    long_ex = pos["long_ex"]
                    short_ex = pos["short_ex"]
                    long_bid = r["delta_bid"] if long_ex == "DELTA" else r["bybit_bid"]
                    short_ask = r["delta_ask"] if short_ex == "DELTA" else r["bybit_ask"]
                    long_rate_raw = (r["delta_raw_fr_pct"] if long_ex == "DELTA" else r["bybit_raw_fr_pct"]) / 100.0
                    short_rate_raw = (r["delta_raw_fr_pct"] if short_ex == "DELTA" else r["bybit_raw_fr_pct"]) / 100.0
                    long_fr_8h = r["delta_8h_pct"] if long_ex == "DELTA" else r["bybit_8h_pct"]
                    short_fr_8h = r["delta_8h_pct"] if short_ex == "DELTA" else r["bybit_8h_pct"]
                    cur_spread_8h = short_fr_8h - long_fr_8h

                    pos["current_long_bid"] = long_bid
                    pos["current_short_ask"] = short_ask
                    pos["current_8h_spread_pct"] = round(cur_spread_8h, 5)

                    long_inr_fx = self.delta_rate if long_ex == "DELTA" else self.bybit_rate
                    short_inr_fx = self.delta_rate if short_ex == "DELTA" else self.bybit_rate

                    # Check Long leg funding settlement
                    settled_now = False
                    if now >= pos["next_long_settle_ts"]:
                        # Long pays if rate > 0, receives if rate < 0
                        pnl_usd = -pos["notional_usd"] * long_rate_raw
                        pos["funding_collected_usd"] = round(pos["funding_collected_usd"] + pnl_usd, 4)
                        pos["funding_collected_inr"] = round(pos["funding_collected_inr"] + pnl_usd * long_inr_fx, 2)
                        pos["next_long_settle_ts"] = _next_settlement_epoch(pos["long_interval_hr"], now)
                        pos["settlements_count"] += 1
                        settled_now = True

                    if now >= pos["next_short_settle_ts"]:
                        # Short receives if rate > 0, pays if rate < 0
                        pnl_usd = pos["notional_usd"] * short_rate_raw
                        pos["funding_collected_usd"] = round(pos["funding_collected_usd"] + pnl_usd, 4)
                        pos["funding_collected_inr"] = round(pos["funding_collected_inr"] + pnl_usd * short_inr_fx, 2)
                        pos["next_short_settle_ts"] = _next_settlement_epoch(pos["short_interval_hr"], now)
                        pos["settlements_count"] += 1
                        settled_now = True

                    long_basis_usd = (long_bid - pos["entry_long_ask"]) * pos["qty"]
                    short_basis_usd = (pos["entry_short_bid"] - short_ask) * pos["qty"]
                    pos["basis_pnl_usd"] = round(long_basis_usd + short_basis_usd, 4)
                    pos["basis_pnl_inr"] = round(long_basis_usd * long_inr_fx + short_basis_usd * short_inr_fx, 2)
                    pos["net_pnl_usd"] = round(pos["funding_collected_usd"] + pos["basis_pnl_usd"] - pos["fees_paid_usd"], 4)
                    pos["net_pnl_inr"] = round(pos["funding_collected_inr"] + pos["basis_pnl_inr"] - pos["fees_paid_inr"], 2)
                    pos["roi_pct"] = round((pos["net_pnl_inr"] / pos["total_margin_inr"]) * 100.0, 2) if pos["total_margin_inr"] > 0 else 0.0

                    if (now - pos.get("last_history_ts", 0.0)) >= 300.0 or settled_now:
                        pos["last_history_ts"] = now
                        pos["history"].append({
                            "t": _format_ist_hms(now),
                            "ts": round(now, 1),
                            "net_inr": pos["net_pnl_inr"],
                            "net_usd": round(pos["net_pnl_usd"], 2),
                            "funding_inr": pos["funding_collected_inr"],
                            "basis_inr": pos["basis_pnl_inr"],
                            "long_price": long_bid,
                            "short_price": short_ask,
                            "spread_8h": pos["current_8h_spread_pct"],
                        })
                        if len(pos["history"]) > 400:
                            pos["history"] = pos["history"][-400:]

                    # Auto-exits
                    if pos.get("exit_after_settlement") and pos["settlements_count"] >= 1:
                        to_close.append((pos, "SNIPER_SETTLED_EXIT"))
                    elif cur_spread_8h <= pos.get("flip_exit_pct", -0.02):
                        to_close.append((pos, "SPREAD_FLIP_EXIT"))
                    elif (long_basis_usd * long_inr_fx) < -(pos["total_margin_inr"] * 0.375) or (short_basis_usd * short_inr_fx) < -(pos["total_margin_inr"] * 0.375):
                        to_close.append((pos, "LIQUIDATION_GUARD_EXIT"))

            for pos, reason in to_close:
                self._close_position_locked(pos, reason, now)

            # 2. Run enabled Algo Strategies
            if self.algo_enabled and rows:
                for sid in ("sniper", "velocity", "basis", "carry"):
                    strat = self.strategies.get(sid)
                    if not strat or not strat.get("enabled"):
                        continue
                    active_for_strat = sum(1 for p in self.open_positions if p["strategy_id"] == sid)
                    if active_for_strat >= int(strat["max_open_trades"]):
                        continue
                    for opp in rows:
                        if active_for_strat >= int(strat["max_open_trades"]):
                            break
                        if any(p["coin"] == opp["coin"] for p in self.open_positions):
                            continue
                        if opp["net_8h_spread_pct"] < strat["min_spread_pct"]:
                            continue
                        if opp["min_vol_usd"] < strat["min_volume_usd"]:
                            continue
                        if opp["entry_basis_pct"] < strat["min_basis_pct"]:
                            continue
                        if sid == "sniper" and opp["sec_to_settle"] > strat["entry_window_sec"]:
                            continue
                        if sid == "velocity" and min(opp["long_interval_hr"], opp["short_interval_hr"]) > 4:
                            continue
                        res = self._open_position_locked(
                            opp=opp,
                            strategy_id=sid,
                            strategy_name=strat["name"],
                            leverage=strat["leverage"],
                            alloc_pct=strat["alloc_pct"],
                            fee_mode=strat["fee_mode"],
                            flip_exit_pct=strat["flip_exit_pct"],
                            exit_after_settlement=strat["exit_after_settlement"],
                        )
                        if res.get("ok"):
                            active_for_strat += 1

            # 3. Record 5-minute portfolio equity snapshot
            snap = self.snapshot_locked(include_history=False)
            last_eq_ts = self.equity_history[-1]["ts"] if self.equity_history else 0.0
            if (now - last_eq_ts) >= 300.0 or not self.equity_history:
                self.equity_history.append({
                    "t": _format_ist_hms(now),
                    "ts": round(now, 1),
                    "equity_inr": snap["equity_inr"],
                    "funding_inr": snap["total_funding_inr"],
                    "net_pnl_inr": snap["total_net_pnl_inr"],
                })
                if len(self.equity_history) > 500:
                    self.equity_history = self.equity_history[-500:]
            self._save_to_disk_locked(force=False)

    def get_trade_history(self, trade_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            for p in self.open_positions:
                if p["id"] == trade_id:
                    return {"id": p["id"], "coin": p["coin"], "strategy_name": p["strategy_name"], "history": p["history"]}
            for t in self.closed_trades:
                if t["id"] == trade_id:
                    return {"id": t["id"], "coin": t["coin"], "strategy_name": t["strategy_name"], "history": t.get("history", [])}
        return None

    def snapshot_locked(self, include_history: bool = True) -> Dict[str, Any]:
        locked_margin_inr = sum(p["total_margin_inr"] for p in self.open_positions)
        unrealized_inr = sum(p["net_pnl_inr"] for p in self.open_positions)
        unrealized_funding_inr = sum(p["funding_collected_inr"] for p in self.open_positions)
        realized_inr = sum(t["net_pnl_inr"] for t in self.closed_trades)
        realized_funding_inr = sum(t["funding_collected_inr"] for t in self.closed_trades)
        equity_inr = round(self.delta_cash_inr + self.bybit_cash_inr + locked_margin_inr + unrealized_inr, 2)

        # Per-strategy performance breakdown
        strat_stats: Dict[str, Dict[str, Any]] = {}
        for sid, s in self.strategies.items():
            strat_stats[sid] = {
                "id": sid,
                "name": s["name"],
                "enabled": s["enabled"],
                "open_count": 0,
                "closed_count": 0,
                "wins": 0,
                "funding_inr": 0.0,
                "fees_inr": 0.0,
                "net_pnl_inr": 0.0,
            }
        strat_stats["manual"] = {
            "id": "manual", "name": "Manual Trade", "enabled": True,
            "open_count": 0, "closed_count": 0, "wins": 0, "funding_inr": 0.0, "fees_inr": 0.0, "net_pnl_inr": 0.0,
        }
        for p in self.open_positions:
            st = strat_stats.get(p["strategy_id"], strat_stats["manual"])
            st["open_count"] += 1
            st["funding_inr"] = round(st["funding_inr"] + p["funding_collected_inr"], 2)
            st["fees_inr"] = round(st["fees_inr"] + p["fees_paid_inr"], 2)
            st["net_pnl_inr"] = round(st["net_pnl_inr"] + p["net_pnl_inr"], 2)
        for t in self.closed_trades:
            st = strat_stats.get(t["strategy_id"], strat_stats["manual"])
            st["closed_count"] += 1
            if t["net_pnl_inr"] > 0:
                st["wins"] += 1
            st["funding_inr"] = round(st["funding_inr"] + t["funding_collected_inr"], 2)
            st["fees_inr"] = round(st["fees_inr"] + t["fees_paid_inr"], 2)
            st["net_pnl_inr"] = round(st["net_pnl_inr"] + t["net_pnl_inr"], 2)

        open_summary = [{k: v for k, v in p.items() if k != "history"} for p in self.open_positions]
        closed_summary = [{k: v for k, v in t.items() if k != "history"} for t in self.closed_trades[:100]]
        return {
            "algo_enabled": self.algo_enabled,
            "starting_capital_inr": self.starting_capital_inr,
            "total_deposited_inr": self.total_deposited_inr,
            "delta_cash_inr": self.delta_cash_inr,
            "bybit_cash_inr": self.bybit_cash_inr,
            "delta_cash_usd": round(self.delta_cash_inr / self.delta_rate, 2),
            "bybit_cash_usd": round(self.bybit_cash_inr / self.bybit_rate, 2),
            "locked_margin_inr": round(locked_margin_inr, 2),
            "equity_inr": equity_inr,
            "unrealized_pnl_inr": round(unrealized_inr, 2),
            "realized_pnl_inr": round(realized_inr, 2),
            "total_net_pnl_inr": round(unrealized_inr + realized_inr, 2),
            "total_funding_inr": round(unrealized_funding_inr + realized_funding_inr, 2),
            "delta_rate": self.delta_rate,
            "bybit_rate": self.bybit_rate,
            "strategies": self.strategies,
            "strategy_stats": list(strat_stats.values()),
            "open_positions": open_summary,
            "closed_trades": closed_summary,
            "equity_history": self.equity_history if include_history else [],
        }


FUNDING_ENGINE = FundingPaperEngine(starting_capital_inr=1000000.0)


@app.get("/api/funding/scan")
def api_funding_scan(
    min_spread: float = Query(default=0.0),
    min_vol: float = Query(default=0.0),
    interval_filter: str = Query(default="ALL"),
    scan_sec: float = Query(default=5.0),
    force: bool = Query(default=False),
) -> JSONResponse:
    ttl = 10.0 if scan_sec >= 10.0 else 5.0
    res = fetch_funding_opportunities(force=force, cache_ttl=ttl)
    FUNDING_ENGINE.process_tick(res["rows"])
    filtered = []
    for r in res["rows"]:
        if r["net_8h_spread_pct"] < min_spread:
            continue
        if r["min_vol_usd"] < min_vol:
            continue
        if interval_filter == "FAST" and min(r["long_interval_hr"], r["short_interval_hr"]) > 4:
            continue
        if interval_filter == "8H" and (r["long_interval_hr"] != 8 or r["short_interval_hr"] != 8):
            continue
        filtered.append(r)
    with FUNDING_ENGINE.lock:
        paper_snap = FUNDING_ENGINE.snapshot_locked()
    return JSONResponse({
        "timestamp_ist": _format_ist(time.time()),
        "delta_count": res["delta_count"],
        "bybit_count": res["bybit_count"],
        "matched_count": len(res["rows"]),
        "latency_ms": res["latency_ms"],
        "cached": res["cached"],
        "errors": res["errors"],
        "rows": filtered,
        "paper": paper_snap,
    })


@app.get("/api/funding/top-tick")
def api_funding_top_tick(top_n: int = Query(default=10)) -> JSONResponse:
    res = fetch_funding_top_tick(top_n=top_n)
    FUNDING_ENGINE.process_tick(res["rows"])
    with FUNDING_ENGINE.lock:
        paper_snap = FUNDING_ENGINE.snapshot_locked()
    return JSONResponse({
        "timestamp_ist": _format_ist(time.time()),
        "top_n": res["top_n"],
        "latency_ms": res["latency_ms"],
        "cached": res["cached"],
        "rows": res["rows"],
        "paper": paper_snap,
    })


@app.post("/api/funding/config")
def api_funding_config(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    return JSONResponse(FUNDING_ENGINE.update_config(payload))


@app.post("/api/funding/deposit")
def api_funding_deposit(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    return JSONResponse(FUNDING_ENGINE.deposit(payload.get("amount_inr", 0), payload.get("target", "SPLIT_50_50")))


@app.post("/api/funding/manual")
def api_funding_manual(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    res = fetch_funding_opportunities(force=False, cache_ttl=5.0)
    return JSONResponse(FUNDING_ENGINE.open_manual(payload, res["rows"]))


@app.post("/api/funding/close/{trade_id}")
def api_funding_close(trade_id: str) -> JSONResponse:
    return JSONResponse(FUNDING_ENGINE.close_trade(trade_id))


@app.post("/api/funding/reset")
def api_funding_reset(payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    cap = safe_float(payload.get("starting_capital_inr"), 1000000.0)
    FUNDING_ENGINE.reset(starting_capital_inr=cap)
    with FUNDING_ENGINE.lock:
        return JSONResponse({"ok": True, "paper": FUNDING_ENGINE.snapshot_locked()})


@app.get("/api/funding/history/{trade_id}")
def api_funding_trade_history(trade_id: str) -> JSONResponse:
    h = FUNDING_ENGINE.get_trade_history(trade_id)
    if not h:
        return JSONResponse({"ok": False, "error": "Trade not found"}, status_code=404)
    return JSONResponse({"ok": True, **h})


FUNDING_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Funding Rate Arbitrage (Delta & Bybit)</title>
  <style>
    :root {
      --bg: #0b0f17; --card: #131a26; --border: #232d3f; --text: #e6edf3;
      --muted: #8b9bb4; --green: #10b981; --red: #ef4444; --blue: #3b82f6;
      --amber: #f59e0b; --purple: #a855f7;
    }
    * { box-sizing: border-box; }
    body { margin: 0; font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif; background: var(--bg); color: var(--text); }
    .container { max-width: 1460px; margin: 0 auto; padding: 18px; }
    header { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 12px; margin-bottom: 14px; }
    h1 { margin: 0; font-size: 20px; }
    .nav { display: flex; gap: 8px; flex-wrap: wrap; }
    .nav a { text-decoration: none; color: var(--muted); background: var(--card); border: 1px solid var(--border); padding: 7px 14px; border-radius: 8px; font-size: 13px; font-weight: 600; }
    .nav a.active { background: var(--blue); color: white; border-color: var(--blue); }
    .status { display: flex; align-items: center; gap: 12px; font-size: 12px; color: var(--muted); flex-wrap: wrap; }
    .dot { width: 9px; height: 9px; border-radius: 50%; background: var(--green); display: inline-block; }
    .card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 14px; margin-bottom: 14px; }
    .controls { display: flex; flex-wrap: wrap; gap: 10px; align-items: end; }
    .field { display: flex; flex-direction: column; gap: 4px; }
    .field label { font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.4px; }
    input, select, button { background: #0e1420; border: 1px solid var(--border); color: var(--text); padding: 7px 10px; border-radius: 7px; font-size: 13px; }
    button { cursor: pointer; font-weight: 600; }
    button.primary { background: var(--blue); border-color: var(--blue); color: #fff; }
    button.toggle-on { background: var(--green); border-color: var(--green); color: #052e16; }
    button.danger { background: #3f181c; border-color: var(--red); color: #fecaca; }
    button.mini { padding: 4px 8px; font-size: 11px; }
    .pill-btn.active { background: var(--blue); border-color: var(--blue); color: #fff; }
    .kpi-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; margin-bottom: 12px; }
    .strat-grid { display: grid; grid-template-columns: repeat(2, 1fr); gap: 12px; }
    .chart-grid { display: grid; grid-template-columns: repeat(2, 1fr); gap: 12px; }
    @media (max-width: 960px) { .kpi-grid, .strat-grid, .chart-grid { grid-template-columns: 1fr; } }
    .kpi { background: #0e1420; border: 1px solid var(--border); border-radius: 8px; padding: 10px 12px; }
    .kpi-label { font-size: 11px; color: var(--muted); text-transform: uppercase; }
    .kpi-val { font-size: 17px; font-weight: 700; margin-top: 3px; }
    .kpi-sub { font-size: 11px; color: var(--muted); margin-top: 2px; }
    .strat-card { background: #0e1420; border: 1px solid var(--border); border-radius: 9px; padding: 12px; }
    .strat-card.enabled { border-color: var(--green); }
    .badge { display: inline-block; padding: 2px 7px; border-radius: 5px; font-size: 11px; font-weight: 700; }
    .badge-green { background: #064e3b; color: #6ee7b7; }
    .badge-blue { background: #1e3a8a; color: #93c5fd; }
    .badge-amber { background: #78350f; color: #fcd34d; }
    .badge-purple { background: #4c1d95; color: #d8b4fe; }
    .badge-red { background: #7f1d1d; color: #fecaca; }
    table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
    th, td { padding: 8px 9px; border-bottom: 1px solid var(--border); text-align: left; white-space: nowrap; }
    th { font-size: 11px; color: var(--muted); text-transform: uppercase; }
    tr:hover { background: #172030; }
    .error-banner { display: none; background: #3f181c; border: 1px solid var(--red); color: #fecaca; padding: 10px 12px; border-radius: 8px; margin-bottom: 12px; font-size: 13px; }
    .deposit-bar { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; background: #0e1420; border: 1px solid #1e3a2f; border-radius: 8px; padding: 10px 12px; margin-bottom: 12px; }
    .modal-backdrop { display: none; position: fixed; inset: 0; background: rgba(0,0,0,0.72); z-index: 999; align-items: center; justify-content: center; padding: 16px; }
    .modal-box { background: var(--card); border: 1px solid var(--border); border-radius: 10px; max-width: 820px; width: 100%; padding: 16px; }
    canvas { width: 100%; background: #090d14; border: 1px solid var(--border); border-radius: 8px; display: block; }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:16px; flex-wrap:wrap;">
        <h1>Gold Detector v6 — Funding Arbitrage</h1>
        <div class="nav">
          <a href="/">1. Live Scanner</a>
          <a href="/paper">2. Paper Trading Algo</a>
          <a href="/funding" class="active">3. Funding Arbitrage</a>
        </div>
      </div>
      <div class="status">
        <span><span class="dot"></span> <span id="topTickLabel">Tick-by-Tick: Top 10 (1s)</span></span>
        <span id="fullScanLabel">Full Scan: 5s</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>

    <!-- Quick Insights -->
    <div class="kpi-grid">
      <div class="kpi">
        <div class="kpi-label">Best Carry Spread Right Now</div>
        <div class="kpi-val" id="insBestCoin" style="color:var(--green);">—</div>
        <div class="kpi-sub" id="insBestSub">Scanning Delta & Bybit...</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Fastest Fee Breakeven</div>
        <div class="kpi-val" id="insFastestCoin" style="color:var(--blue);">—</div>
        <div class="kpi-sub" id="insFastestSub">—</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Matched Perpetuals (Delta ↔ Bybit)</div>
        <div class="kpi-val" id="insMatched">0</div>
        <div class="kpi-sub" id="insLatency">Latency: —</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Paper Account Equity</div>
        <div class="kpi-val" id="kpiEquityTop">₹10,00,000</div>
        <div class="kpi-sub" id="kpiFundingTop">Funding Earned: ₹0</div>
      </div>
    </div>

    <!-- Scanner Controls + Top N Tick-by-Tick Selector -->
    <div class="card">
      <div class="controls" style="justify-content:space-between;">
        <div class="controls">
          <div class="field">
            <label>Tick-by-Tick Live Coins</label>
            <div style="display:flex; gap:6px;">
              <button class="pill-btn active" id="btnTop10" onclick="setTopN(10)">Top 10</button>
              <button class="pill-btn" id="btnTop20" onclick="setTopN(20)">Top 20</button>
              <button class="pill-btn" id="btnTop50" onclick="setTopN(50)">Top 50</button>
            </div>
          </div>
          <div class="field">
            <label>All Other Coins Scan</label>
            <select id="fullScanSec" onchange="restartFullScan()">
              <option value="5" selected>Every 5 sec (Fast)</option>
              <option value="10">Every 10 sec (Ultra Light)</option>
            </select>
          </div>
          <div class="field">
            <label>Min 8h Spread (%)</label>
            <input id="fltMinSpread" type="number" value="0.01" step="0.01" style="width:90px;" onchange="fetchFullScan(true)" />
          </div>
          <div class="field">
            <label>Min 24h Vol ($)</label>
            <input id="fltMinVol" type="number" value="500000" step="100000" style="width:110px;" onchange="fetchFullScan(true)" />
          </div>
          <div class="field">
            <label>Settlement Cadence</label>
            <select id="fltInterval" onchange="fetchFullScan(true)">
              <option value="ALL">All (1h / 4h / 8h)</option>
              <option value="FAST">Fast Only (1h / 4h)</option>
              <option value="8H">Standard (8h)</option>
            </select>
          </div>
        </div>
        <button class="primary" onclick="fetchFullScan(true)">Force Refresh Now</button>
      </div>
    </div>

    <!-- Top N Tick-by-Tick Live Table -->
    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:10px; flex-wrap:wrap; gap:8px;">
        <h3 style="margin:0; font-size:15px;">Live Tick-by-Tick Top <span id="topNHeading">10</span> Opportunities <span class="badge badge-green">1s Real-Time</span></h3>
        <span style="font-size:12px; color:var(--muted);">Normalized to 8h equivalent so 1h / 4h / 8h coins compare accurately</span>
      </div>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Coin</th>
              <th>Arbitrage Direction</th>
              <th>Delta (8h Norm)</th>
              <th>Bybit (8h Norm)</th>
              <th>Net 8h Spread | APR</th>
              <th>Entry Basis</th>
              <th>Breakeven (Maker / Taker)</th>
              <th>Next Settle</th>
              <th>Min 24h Vol</th>
              <th>Quick Paper Trade</th>
            </tr>
          </thead>
          <tbody id="topBody"><tr><td colspan="10" style="text-align:center; color:var(--muted);">Loading live funding rates...</td></tr></tbody>
        </table>
      </div>
    </div>

    <!-- Strategy Controls (All 4 Strategies with Details, Adjustments & ON/OFF Toggles) -->
    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:12px; flex-wrap:wrap; gap:8px;">
        <div>
          <h3 style="margin:0; font-size:16px;">Funding Algo Strategies — Control, Details & Adjustments</h3>
          <div style="font-size:12px; color:var(--muted);">Toggle individual strategies ON/OFF and tune leverage, spread, basis, and fee mode</div>
        </div>
        <div style="display:flex; gap:8px; align-items:center; flex-wrap:wrap;">
          <button id="toggleMasterAlgo" onclick="toggleMasterAlgo()">Funding Algo: OFF</button>
          <button class="primary" onclick="saveAllStrategies()">Save All Strategy Settings</button>
        </div>
      </div>
      <div class="strat-grid" id="stratGrid"></div>
    </div>

    <!-- Paper Trading Account (10L Default + Add Virtual Money) -->
    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:12px; flex-wrap:wrap; gap:10px;">
        <h3 style="margin:0; font-size:16px;">Funding Paper Trading Account <span style="font-size:12px; color:var(--muted); font-weight:400;">(Default ₹10,00,000 | 50/50 Delta & Bybit)</span></h3>
        <div style="display:flex; gap:8px; align-items:center; flex-wrap:wrap;">
          <label style="font-size:12px; color:var(--muted);">Delta ₹/$:</label>
          <input id="fxDelta" type="number" value="85" step="0.5" style="width:68px;" />
          <label style="font-size:12px; color:var(--muted);">Bybit ₹/$:</label>
          <input id="fxBybit" type="number" value="102" step="0.5" style="width:68px;" />
          <button class="primary mini" onclick="saveFxRates()">Apply FX</button>
          <button class="danger mini" onclick="resetFundingPaper()">Reset ₹10,00,000</button>
        </div>
      </div>

      <div class="kpi-grid">
        <div class="kpi">
          <div class="kpi-label">Total Equity</div>
          <div class="kpi-val" id="pEquityInr">₹10,00,000</div>
          <div class="kpi-sub" id="pDeposited">Deposited: ₹10,00,000</div>
        </div>
        <div class="kpi">
          <div class="kpi-label">Free Cash (Delta / Bybit)</div>
          <div class="kpi-val" id="pCashInr" style="font-size:14px;">₹5,00,000 / ₹5,00,000</div>
          <div class="kpi-sub" id="pCashUsd">$5,882 / $4,902</div>
        </div>
        <div class="kpi">
          <div class="kpi-label">Total Funding Collected</div>
          <div class="kpi-val" id="pFundingInr" style="color:var(--green);">₹0</div>
          <div class="kpi-sub" id="pLockedInr">Locked Margin: ₹0</div>
        </div>
        <div class="kpi">
          <div class="kpi-label">Net P&L (Unrealized + Realized)</div>
          <div class="kpi-val" id="pNetInr">₹0</div>
          <div class="kpi-sub" id="pBreakdownInr">Unrealized: ₹0 | Realized: ₹0</div>
        </div>
      </div>

      <!-- Add Virtual Money Bar -->
      <div class="deposit-bar">
        <span style="font-size:12px; font-weight:700; color:#6ee7b7;">+ Add Virtual Money:</span>
        <button class="mini" onclick="depositMoney(100000)">+₹1L</button>
        <button class="mini" onclick="depositMoney(500000)">+₹5L</button>
        <button class="mini" onclick="depositMoney(1000000)">+₹10L</button>
        <input id="customDepAmt" type="number" placeholder="Custom ₹" style="width:120px;" />
        <select id="customDepTarget">
          <option value="SPLIT_50_50">50/50 Delta & Bybit</option>
          <option value="DELTA">Delta Exchange Only</option>
          <option value="BYBIT">Bybit Only</option>
        </select>
        <button class="primary mini" onclick="depositMoney(parseFloat(document.getElementById('customDepAmt').value))">Add Funds</button>
      </div>

      <!-- Open Positions -->
      <h4 style="margin:10px 0 6px; font-size:14px;">Open Funding Positions (Includes Strategy Name)</h4>
      <div style="overflow-x:auto; margin-bottom:14px;">
        <table>
          <thead>
            <tr>
              <th>Coin</th>
              <th>Strategy</th>
              <th>Direction</th>
              <th>Lev | Notional</th>
              <th>Margin (₹)</th>
              <th>Settles</th>
              <th>Funding (₹)</th>
              <th>Basis P&L (₹)</th>
              <th>Fees (₹)</th>
              <th>Net P&L (₹ | ROI%)</th>
              <th>Action</th>
            </tr>
          </thead>
          <tbody id="openPosBody"><tr><td colspan="11" style="text-align:center; color:var(--muted);">No open funding positions.</td></tr></tbody>
        </table>
      </div>

      <!-- Closed Trades -->
      <h4 style="margin:10px 0 6px; font-size:14px;">Closed Funding Trades</h4>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Closed At</th>
              <th>Coin</th>
              <th>Strategy</th>
              <th>Reason</th>
              <th>Lev | Notional</th>
              <th>Settles</th>
              <th>Funding (₹)</th>
              <th>Fees (₹)</th>
              <th>Net P&L (₹ | ROI%)</th>
              <th>Graph</th>
            </tr>
          </thead>
          <tbody id="closedPosBody"><tr><td colspan="10" style="text-align:center; color:var(--muted);">No closed funding trades yet.</td></tr></tbody>
        </table>
      </div>
    </div>

    <!-- Detailed Graphs -->
    <div class="chart-grid">
      <div class="card">
        <h3 style="margin-top:0; font-size:15px;">Strategy Performance Comparison (Net P&L vs Funding Earned)</h3>
        <canvas id="stratChart" height="230"></canvas>
        <div id="stratStatsLegend" style="font-size:12px; color:var(--muted); margin-top:8px;"></div>
      </div>
      <div class="card">
        <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:6px; flex-wrap:wrap;">
          <h3 style="margin:0; font-size:15px;">Portfolio Equity & Funding Curve (5-Min)</h3>
          <span id="eqReadout" style="font-size:12px; color:var(--amber);">Hover/Click chart for details</span>
        </div>
        <canvas id="equityChart" height="230"></canvas>
      </div>
    </div>

    <!-- All Other Coins Table (5s/10s Scan) -->
    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">All Other Matched Coins (<span id="otherCount">0</span> coins — <span id="otherScanInfo">5s</span> cached scan)</h3>
      <div style="overflow-x:auto; max-height:420px;">
        <table>
          <thead>
            <tr>
              <th>Coin</th>
              <th>Direction</th>
              <th>Delta (8h)</th>
              <th>Bybit (8h)</th>
              <th>Net 8h Spread | APR</th>
              <th>Basis</th>
              <th>Breakeven (M/T)</th>
              <th>Vol ($)</th>
              <th>Trade</th>
            </tr>
          </thead>
          <tbody id="otherBody"></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- Per-Trade Interactive Graph Modal -->
  <div id="tradeModal" class="modal-backdrop" onclick="if(event.target===this) closeTradeModal()">
    <div class="modal-box">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:8px;">
        <h3 id="modalTitle" style="margin:0; font-size:15px;">Trade P&L Graph</h3>
        <button class="mini danger" onclick="closeTradeModal()">Close</button>
      </div>
      <div id="modalReadout" style="font-size:12px; color:var(--amber); margin-bottom:8px;">Hover or click along the curve to inspect Time, Net P&L, Funding, and Delta/Bybit Prices</div>
      <canvas id="tradeChart" height="260"></canvas>
    </div>
  </div>

  <script>
    let topN = 10;
    let topTimer = null;
    let fullTimer = null;
    let latestPaper = null;
    let latestOtherRows = [];
    let activeTradeHistory = [];
    let pinnedEqIdx = null;
    let pinnedTradeIdx = null;

    function fmtInr(v) {
      const n = Number(v || 0);
      return (n >= 0 ? "₹" : "-₹") + Math.abs(Math.round(n)).toLocaleString("en-IN");
    }
    function fmtSignedInr(v) {
      const n = Number(v || 0);
      return (n >= 0 ? "+₹" : "-₹") + Math.abs(Math.round(n)).toLocaleString("en-IN");
    }
    function fmtCountdown(sec) {
      const s = Math.max(0, Math.floor(sec || 0));
      const h = Math.floor(s / 3600);
      const m = Math.floor((s % 3600) / 60);
      const r = s % 60;
      return `${String(h).padStart(2,"0")}:${String(m).padStart(2,"0")}:${String(r).padStart(2,"0")}`;
    }
    function fmtVol(v) {
      const n = Number(v || 0);
      if (n >= 1e9) return "$" + (n / 1e9).toFixed(2) + "B";
      if (n >= 1e6) return "$" + (n / 1e6).toFixed(2) + "M";
      if (n >= 1e3) return "$" + (n / 1e3).toFixed(0) + "K";
      return "$" + Math.round(n);
    }

    function setTopN(n) {
      topN = n;
      document.getElementById("topNHeading").textContent = String(n);
      document.getElementById("topTickLabel").textContent = `Tick-by-Tick: Top ${n} (1s)`;
      [10, 20, 50].forEach(k => {
        document.getElementById("btnTop" + k).classList.toggle("active", k === n);
      });
      fetchTopTick();
    }

    function renderTopRows(rows) {
      const tbody = document.getElementById("topBody");
      if (!rows || rows.length === 0) {
        tbody.innerHTML = '<tr><td colspan="10" style="text-align:center; color:var(--muted);">No matching Delta/Bybit perpetuals found.</td></tr>';
        return;
      }
      tbody.innerHTML = rows.map(r => {
        const dirBadge = r.direction === "LONG_DELTA_SHORT_BYBIT"
          ? '<span class="badge badge-blue">LONG Delta / SHORT Bybit</span>'
          : '<span class="badge badge-purple">LONG Bybit / SHORT Delta</span>';
        const beColor = r.breakeven_hr_maker <= 24 ? "var(--green)" : (r.breakeven_hr_maker <= 72 ? "var(--amber)" : "var(--red)");
        const basisColor = r.entry_basis_pct >= 0 ? "var(--green)" : "var(--red)";
        return `<tr>
          <td><strong>${r.coin}</strong></td>
          <td>${dirBadge}</td>
          <td>${r.delta_8h_pct.toFixed(4)}% <span class="badge badge-amber">${r.delta_interval_hr}h</span></td>
          <td>${r.bybit_8h_pct.toFixed(4)}% <span class="badge badge-amber">${r.bybit_interval_hr}h</span></td>
          <td style="color:var(--green); font-weight:700;">+${r.net_8h_spread_pct.toFixed(4)}% <span style="color:var(--muted); font-weight:400;">(${r.apr_pct.toFixed(1)}% APR)</span></td>
          <td style="color:${basisColor};">${r.entry_basis_pct >= 0 ? "+" : ""}${r.entry_basis_pct.toFixed(3)}%</td>
          <td style="color:${beColor};">${r.breakeven_hr_maker}h / ${r.breakeven_hr_taker}h</td>
          <td>${fmtCountdown(r.sec_to_settle)}</td>
          <td>${fmtVol(r.min_vol_usd)}</td>
          <td>
            <button class="mini primary" onclick="openManualTrade('${r.coin}', 5, 100000)">5x ₹1L</button>
            <button class="mini" onclick="openManualTrade('${r.coin}', 3, 50000)">3x ₹50K</button>
          </td>
        </tr>`;
      }).join("");
    }

    function renderOtherRows(allRows) {
      const others = (allRows || []).slice(topN);
      document.getElementById("otherCount").textContent = String(others.length);
      const tbody = document.getElementById("otherBody");
      if (others.length === 0) {
        tbody.innerHTML = '<tr><td colspan="9" style="text-align:center; color:var(--muted);">All filtered coins are already shown in the Top N live table above.</td></tr>';
        return;
      }
      tbody.innerHTML = others.map(r => `<tr>
        <td><strong>${r.coin}</strong></td>
        <td>${r.long_ex} L / ${r.short_ex} S</td>
        <td>${r.delta_8h_pct.toFixed(4)}% (${r.delta_interval_hr}h)</td>
        <td>${r.bybit_8h_pct.toFixed(4)}% (${r.bybit_interval_hr}h)</td>
        <td style="color:var(--green);">+${r.net_8h_spread_pct.toFixed(4)}% (${r.apr_pct.toFixed(0)}%)</td>
        <td>${r.entry_basis_pct.toFixed(3)}%</td>
        <td>${r.breakeven_hr_maker}h / ${r.breakeven_hr_taker}h</td>
        <td>${fmtVol(r.min_vol_usd)}</td>
        <td><button class="mini" onclick="openManualTrade('${r.coin}', 3, 50000)">Trade</button></td>
      </tr>`).join("");
    }

    function renderInsights(allRows, meta) {
      if (meta) {
        document.getElementById("insMatched").textContent = String(meta.matched_count || 0);
        document.getElementById("insLatency").textContent = `Delta: ${meta.delta_count} | Bybit: ${meta.bybit_count} | ${meta.latency_ms}ms${meta.cached ? " [Cached]" : ""}`;
      }
      if (!allRows || allRows.length === 0) return;
      const best = allRows[0];
      document.getElementById("insBestCoin").textContent = `${best.coin} (+${best.net_8h_spread_pct.toFixed(3)}% / 8h)`;
      document.getElementById("insBestSub").textContent = `${best.apr_pct.toFixed(1)}% APR | ${best.long_ex} Long / ${best.short_ex} Short`;
      const liquid = allRows.filter(r => r.min_vol_usd >= 500000 && r.net_8h_spread_pct > 0);
      if (liquid.length > 0) {
        const fastest = [...liquid].sort((a, b) => a.breakeven_hr_maker - b.breakeven_hr_maker)[0];
        document.getElementById("insFastestCoin").textContent = `${fastest.coin} (${fastest.breakeven_hr_maker}h Maker)`;
        document.getElementById("insFastestSub").textContent = `Taker BE: ${fastest.breakeven_hr_taker}h | Vol: ${fmtVol(fastest.min_vol_usd)}`;
      }
    }

    function renderStrategies(strategies) {
      if (!strategies) return;
      const grid = document.getElementById("stratGrid");
      const order = ["sniper", "carry", "basis", "velocity"];
      grid.innerHTML = order.map(sid => {
        const s = strategies[sid];
        if (!s) return "";
        const extraField = sid === "sniper"
          ? `<div class="field"><label>Entry Window (sec)</label><input id="st_${sid}_win" type="number" value="${s.entry_window_sec}" style="width:85px;"></div>`
          : (sid === "basis"
            ? `<div class="field"><label>Min Basis (%)</label><input id="st_${sid}_basis" type="number" step="0.01" value="${s.min_basis_pct}" style="width:85px;"></div>`
            : `<div class="field"><label>Flip Exit (%)</label><input id="st_${sid}_flip" type="number" step="0.01" value="${s.flip_exit_pct}" style="width:85px;"></div>`);
        return `<div class="strat-card ${s.enabled ? "enabled" : ""}">
          <div style="display:flex; justify-content:space-between; align-items:center; gap:8px; margin-bottom:6px;">
            <strong style="font-size:14px;">${s.name}</strong>
            <button class="${s.enabled ? "toggle-on" : ""} mini" onclick="toggleSingleStrategy('${sid}', ${!s.enabled})">
              ${s.enabled ? "Strategy: ON" : "Strategy: OFF"}
            </button>
          </div>
          <div style="font-size:12px; color:var(--text); margin-bottom:4px;">${s.description}</div>
          <div style="font-size:11px; color:var(--amber); margin-bottom:8px;">Note: ${s.risk_note}</div>
          <div class="controls" style="gap:7px;">
            <div class="field"><label>Min 8h %</label><input id="st_${sid}_spread" type="number" step="0.01" value="${s.min_spread_pct}" style="width:72px;"></div>
            <div class="field"><label>Leverage</label><input id="st_${sid}_lev" type="number" min="1" max="20" step="1" value="${s.leverage}" style="width:60px;"></div>
            <div class="field"><label>Max Trades</label><input id="st_${sid}_max" type="number" min="1" max="15" value="${s.max_open_trades}" style="width:65px;"></div>
            <div class="field"><label>Alloc %</label><input id="st_${sid}_alloc" type="number" min="2" max="80" value="${s.alloc_pct}" style="width:62px;"></div>
            <div class="field"><label>Fee Mode</label>
              <select id="st_${sid}_fee">
                <option value="MAKER" ${s.fee_mode === "MAKER" ? "selected" : ""}>Maker</option>
                <option value="TAKER" ${s.fee_mode === "TAKER" ? "selected" : ""}>Taker</option>
              </select>
            </div>
            ${extraField}
          </div>
        </div>`;
      }).join("");
    }

    function collectStrategiesPayload() {
      const out = {};
      ["sniper", "carry", "basis", "velocity"].forEach(sid => {
        const sp = document.getElementById(`st_${sid}_spread`);
        if (!sp) return;
        out[sid] = {
          min_spread_pct: parseFloat(sp.value) || 0.01,
          leverage: parseFloat(document.getElementById(`st_${sid}_lev`).value) || 3,
          max_open_trades: parseInt(document.getElementById(`st_${sid}_max`).value) || 2,
          alloc_pct: parseFloat(document.getElementById(`st_${sid}_alloc`).value) || 15,
          fee_mode: document.getElementById(`st_${sid}_fee`).value,
        };
        const w = document.getElementById(`st_${sid}_win`);
        if (w) out[sid].entry_window_sec = parseInt(w.value) || 180;
        const b = document.getElementById(`st_${sid}_basis`);
        if (b) out[sid].min_basis_pct = parseFloat(b.value) || 0.05;
        const f = document.getElementById(`st_${sid}_flip`);
        if (f) out[sid].flip_exit_pct = parseFloat(f.value) || -0.01;
      });
      return out;
    }

    function renderPaper(p) {
      if (!p) return;
      latestPaper = p;
      const mBtn = document.getElementById("toggleMasterAlgo");
      mBtn.textContent = p.algo_enabled ? "Funding Algo: ON" : "Funding Algo: OFF";
      mBtn.className = p.algo_enabled ? "toggle-on" : "";

      document.getElementById("kpiEquityTop").textContent = fmtInr(p.equity_inr);
      document.getElementById("kpiFundingTop").textContent = "Funding Earned: " + fmtSignedInr(p.total_funding_inr);
      document.getElementById("pEquityInr").textContent = fmtInr(p.equity_inr);
      document.getElementById("pDeposited").textContent = "Deposited: " + fmtInr(p.total_deposited_inr);
      document.getElementById("pCashInr").textContent = fmtInr(p.delta_cash_inr) + " / " + fmtInr(p.bybit_cash_inr);
      document.getElementById("pCashUsd").textContent = "$" + p.delta_cash_usd.toLocaleString() + " / $" + p.bybit_cash_usd.toLocaleString();
      document.getElementById("pFundingInr").textContent = fmtSignedInr(p.total_funding_inr);
      document.getElementById("pLockedInr").textContent = "Locked Margin: " + fmtInr(p.locked_margin_inr);
      const netEl = document.getElementById("pNetInr");
      netEl.textContent = fmtSignedInr(p.total_net_pnl_inr);
      netEl.style.color = p.total_net_pnl_inr >= 0 ? "var(--green)" : "var(--red)";
      document.getElementById("pBreakdownInr").textContent = `Unrealized: ${fmtSignedInr(p.unrealized_pnl_inr)} | Realized: ${fmtSignedInr(p.realized_pnl_inr)}`;

      if (!document.activeElement || !document.activeElement.id.startsWith("st_")) {
        renderStrategies(p.strategies);
      }

      const openBody = document.getElementById("openPosBody");
      if (!p.open_positions || p.open_positions.length === 0) {
        openBody.innerHTML = '<tr><td colspan="11" style="text-align:center; color:var(--muted);">No open funding positions. Enable a strategy above or click a Quick Paper Trade button.</td></tr>';
      } else {
        openBody.innerHTML = p.open_positions.map(pos => `<tr>
          <td><strong>${pos.coin}</strong></td>
          <td><span class="badge badge-blue">${pos.strategy_name}</span></td>
          <td>${pos.long_ex} L / ${pos.short_ex} S</td>
          <td>${pos.leverage}x | $${Math.round(pos.notional_usd).toLocaleString()}</td>
          <td>${fmtInr(pos.total_margin_inr)}</td>
          <td>${pos.settlements_count}</td>
          <td style="color:${pos.funding_collected_inr >= 0 ? "var(--green)" : "var(--red)"};">${fmtSignedInr(pos.funding_collected_inr)}</td>
          <td style="color:${pos.basis_pnl_inr >= 0 ? "var(--green)" : "var(--red)"};">${fmtSignedInr(pos.basis_pnl_inr)}</td>
          <td>${fmtInr(pos.fees_paid_inr)}</td>
          <td style="color:${pos.net_pnl_inr >= 0 ? "var(--green)" : "var(--red)"}; font-weight:700;">${fmtSignedInr(pos.net_pnl_inr)} (${pos.roi_pct >= 0 ? "+" : ""}${pos.roi_pct}%)</td>
          <td>
            <button class="mini" onclick="openTradeModal('${pos.id}')">📈 Graph</button>
            <button class="mini danger" onclick="closeFundingTrade('${pos.id}')">Close</button>
          </td>
        </tr>`).join("");
      }

      const closedBody = document.getElementById("closedPosBody");
      if (!p.closed_trades || p.closed_trades.length === 0) {
        closedBody.innerHTML = '<tr><td colspan="10" style="text-align:center; color:var(--muted);">No closed funding trades yet.</td></tr>';
      } else {
        closedBody.innerHTML = p.closed_trades.map(t => `<tr>
          <td>${t.closed_at_ist}</td>
          <td><strong>${t.coin}</strong></td>
          <td><span class="badge badge-purple">${t.strategy_name}</span></td>
          <td>${t.reason}</td>
          <td>${t.leverage}x | $${Math.round(t.notional_usd).toLocaleString()}</td>
          <td>${t.settlements_count}</td>
          <td>${fmtSignedInr(t.funding_collected_inr)}</td>
          <td>${fmtInr(t.fees_paid_inr)}</td>
          <td style="color:${t.net_pnl_inr >= 0 ? "var(--green)" : "var(--red)"}; font-weight:700;">${fmtSignedInr(t.net_pnl_inr)} (${t.roi_pct >= 0 ? "+" : ""}${t.roi_pct}%)</td>
          <td><button class="mini" onclick="openTradeModal('${t.id}')">📈 Graph</button></td>
        </tr>`).join("");
      }

      drawStrategyChart(p.strategy_stats || []);
      drawEquityChart(p.equity_history || []);
    }

    function drawStrategyChart(stats) {
      const canvas = document.getElementById("stratChart");
      const ctx = canvas.getContext("2d");
      const w = canvas.width = canvas.clientWidth || 560;
      const h = canvas.height = 230;
      ctx.clearRect(0, 0, w, h);
      const items = stats.filter(s => s.open_count + s.closed_count > 0 || s.id !== "manual");
      if (items.length === 0) return;

      const vals = items.flatMap(s => [s.net_pnl_inr, s.funding_inr, 0]);
      const maxV = Math.max(100, ...vals);
      const minV = Math.min(-100, ...vals);
      const span = Math.max(1, maxV - minV);
      const padL = 58, padR = 16, padT = 22, padB = 38;
      const zeroY = padT + ((maxV - 0) / span) * (h - padT - padB);

      ctx.strokeStyle = "#2b374d";
      ctx.beginPath(); ctx.moveTo(padL, zeroY); ctx.lineTo(w - padR, zeroY); ctx.stroke();

      const groupW = (w - padL - padR) / items.length;
      items.forEach((s, i) => {
        const x0 = padL + i * groupW + groupW * 0.15;
        const barW = Math.max(10, groupW * 0.28);
        // Funding bar (blue)
        const fy = padT + ((maxV - s.funding_inr) / span) * (h - padT - padB);
        ctx.fillStyle = "#3b82f6";
        ctx.fillRect(x0, Math.min(zeroY, fy), barW, Math.max(2, Math.abs(zeroY - fy)));
        // Net PnL bar (green/red)
        const ny = padT + ((maxV - s.net_pnl_inr) / span) * (h - padT - padB);
        ctx.fillStyle = s.net_pnl_inr >= 0 ? "#10b981" : "#ef4444";
        ctx.fillRect(x0 + barW + 4, Math.min(zeroY, ny), barW, Math.max(2, Math.abs(zeroY - ny)));

        ctx.fillStyle = "#94a3b8";
        ctx.font = "11px sans-serif";
        ctx.textAlign = "center";
        ctx.fillText(s.name.split(" ")[0], x0 + barW, h - 14);
      });
      document.getElementById("stratStatsLegend").innerHTML = items.map(s => {
        const total = s.open_count + s.closed_count;
        const wr = s.closed_count > 0 ? Math.round((s.wins / s.closed_count) * 100) + "%" : "—";
        return `<span style="margin-right:12px;"><strong>${s.name}:</strong> ${total} trades | Win ${wr} | Net ${fmtSignedInr(s.net_pnl_inr)}</span>`;
      }).join("");
    }

    function drawInteractiveLineChart(canvasId, series, valueKey, secondaryKey, labelFn, pinnedIdx) {
      const canvas = document.getElementById(canvasId);
      const ctx = canvas.getContext("2d");
      const w = canvas.width = canvas.clientWidth || 560;
      const h = canvas.height = 230;
      ctx.clearRect(0, 0, w, h);
      if (!series || series.length === 0) {
        ctx.fillStyle = "#8b9bb4";
        ctx.font = "13px sans-serif";
        ctx.fillText("Waiting for 5-minute history points...", 20, 115);
        return;
      }
      const vals = series.map(p => Number(p[valueKey] || 0));
      const minV = Math.min(...vals);
      const maxV = Math.max(...vals);
      const span = Math.max(1, maxV - minV);
      const padL = 62, padR = 16, padT = 18, padB = 26;
      const getX = i => series.length === 1 ? (padL + w - padR) / 2 : padL + (i / (series.length - 1)) * (w - padL - padR);
      const getY = v => padT + ((maxV - v) / span) * (h - padT - padB);

      ctx.strokeStyle = "#10b981";
      ctx.lineWidth = 2;
      ctx.beginPath();
      series.forEach((p, i) => {
        const x = getX(i), y = getY(p[valueKey]);
        if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
      });
      ctx.stroke();

      if (secondaryKey) {
        ctx.strokeStyle = "#3b82f6";
        ctx.lineWidth = 1.5;
        ctx.beginPath();
        series.forEach((p, i) => {
          const x = getX(i), y = getY(p[secondaryKey]);
          if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
        });
        ctx.stroke();
      }

      if (pinnedIdx !== null && pinnedIdx >= 0 && pinnedIdx < series.length) {
        const pt = series[pinnedIdx];
        const x = getX(pinnedIdx), y = getY(pt[valueKey]);
        ctx.strokeStyle = "#f59e0b";
        ctx.setLineDash([4, 4]);
        ctx.beginPath(); ctx.moveTo(x, padT); ctx.lineTo(x, h - padB); ctx.stroke();
        ctx.setLineDash([]);
        ctx.fillStyle = "#f59e0b";
        ctx.beginPath(); ctx.arc(x, y, 4.5, 0, Math.PI * 2); ctx.fill();
        labelFn(pt);
      }
    }

    function drawEquityChart(hist) {
      drawInteractiveLineChart("equityChart", hist, "net_pnl_inr", "funding_inr", pt => {
        document.getElementById("eqReadout").textContent = `${pt.t} IST | Equity: ${fmtInr(pt.equity_inr)} | Funding: ${fmtSignedInr(pt.funding_inr)} | Net: ${fmtSignedInr(pt.net_pnl_inr)}`;
      }, pinnedEqIdx);
    }

    function bindChartHover(canvasId, getSeries, setPin, redraw) {
      const c = document.getElementById(canvasId);
      const handle = evt => {
        const s = getSeries();
        if (!s || s.length === 0) return;
        const rect = c.getBoundingClientRect();
        const x = evt.clientX - rect.left;
        const padL = 62, padR = 16;
        const ratio = Math.max(0, Math.min(1, (x - padL) / Math.max(1, rect.width - padL - padR)));
        setPin(Math.round(ratio * (s.length - 1)));
        redraw();
      };
      c.addEventListener("mousemove", handle);
      c.addEventListener("click", handle);
    }

    async function fetchTopTick() {
      try {
        const res = await fetch("/api/funding/top-tick?top_n=" + topN);
        const data = await res.json();
        document.getElementById("lastUpdate").textContent = data.timestamp_ist || "";
        renderTopRows(data.rows || []);
        if (data.paper) renderPaper(data.paper);
      } catch (e) {}
    }

    async function fetchFullScan(force = false) {
      try {
        const ms = document.getElementById("fltMinSpread").value || 0;
        const mv = document.getElementById("fltMinVol").value || 0;
        const iv = document.getElementById("fltInterval").value || "ALL";
        const sec = document.getElementById("fullScanSec").value || 5;
        document.getElementById("fullScanLabel").textContent = `Full Scan: ${sec}s`;
        document.getElementById("otherScanInfo").textContent = `${sec}s`;
        const res = await fetch(`/api/funding/scan?min_spread=${ms}&min_vol=${mv}&interval_filter=${iv}&scan_sec=${sec}&force=${force}`);
        const data = await res.json();
        const err = document.getElementById("errorBanner");
        if (data.errors && data.errors.length > 0) {
          err.style.display = "block"; err.textContent = data.errors.join(" | ");
        } else {
          err.style.display = "none";
        }
        latestOtherRows = data.rows || [];
        renderInsights(latestOtherRows, data);
        renderOtherRows(latestOtherRows);
        if (data.paper) renderPaper(data.paper);
      } catch (e) {
        const err = document.getElementById("errorBanner");
        err.style.display = "block"; err.textContent = "Funding scan error: " + e.message;
      }
    }

    function restartFullScan() {
      if (fullTimer) clearInterval(fullTimer);
      const sec = parseInt(document.getElementById("fullScanSec").value) || 5;
      fetchFullScan(false);
      fullTimer = setInterval(() => fetchFullScan(false), sec * 1000);
    }

    async function toggleMasterAlgo() {
      const next = !(latestPaper && latestPaper.algo_enabled);
      const res = await fetch("/api/funding/config", {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({ algo_enabled: next, strategies: collectStrategiesPayload() })
      });
      const data = await res.json();
      renderPaper(data.paper);
    }

    async function toggleSingleStrategy(sid, enabled) {
      const strategies = collectStrategiesPayload();
      if (!strategies[sid]) strategies[sid] = {};
      strategies[sid].enabled = enabled;
      const res = await fetch("/api/funding/config", {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({ strategies })
      });
      const data = await res.json();
      renderPaper(data.paper);
    }

    async function saveAllStrategies() {
      const res = await fetch("/api/funding/config", {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({ strategies: collectStrategiesPayload() })
      });
      const data = await res.json();
      renderPaper(data.paper);
    }

    async function saveFxRates() {
      const res = await fetch("/api/funding/config", {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({
          delta_rate: parseFloat(document.getElementById("fxDelta").value) || 85,
          bybit_rate: parseFloat(document.getElementById("fxBybit").value) || 102,
        })
      });
      const data = await res.json();
      renderPaper(data.paper);
    }

    async function depositMoney(amt) {
      if (!amt || amt <= 0) return;
      const target = document.getElementById("customDepTarget").value;
      const res = await fetch("/api/funding/deposit", {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({ amount_inr: amt, target })
      });
      const data = await res.json();
      if (data.paper) renderPaper(data.paper);
    }

    async function openManualTrade(coin, lev, marginInr) {
      const res = await fetch("/api/funding/manual", {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({ coin, leverage: lev, margin_inr: marginInr, fee_mode: "MAKER", strategy_name: "Manual Trade" })
      });
      const data = await res.json();
      if (!data.ok) alert(data.error || "Could not open trade");
      if (data.paper) renderPaper(data.paper);
    }

    async function closeFundingTrade(id) {
      const res = await fetch("/api/funding/close/" + encodeURIComponent(id), { method: "POST" });
      const data = await res.json();
      if (data.paper) renderPaper(data.paper);
    }

    async function resetFundingPaper() {
      const res = await fetch("/api/funding/reset", {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({ starting_capital_inr: 1000000 })
      });
      const data = await res.json();
      if (data.paper) renderPaper(data.paper);
    }

    async function openTradeModal(id) {
      const res = await fetch("/api/funding/history/" + encodeURIComponent(id));
      const data = await res.json();
      if (!data.ok) return;
      activeTradeHistory = data.history || [];
      pinnedTradeIdx = activeTradeHistory.length - 1;
      document.getElementById("modalTitle").textContent = `${data.coin} — ${data.strategy_name}`;
      document.getElementById("tradeModal").style.display = "flex";
      redrawTradeChart();
    }

    function closeTradeModal() { document.getElementById("tradeModal").style.display = "none"; }

    function redrawTradeChart() {
      drawInteractiveLineChart("tradeChart", activeTradeHistory, "net_inr", "funding_inr", pt => {
        document.getElementById("modalReadout").textContent = `${pt.t} IST | Net: ${fmtSignedInr(pt.net_inr)} | Funding: ${fmtSignedInr(pt.funding_inr)} | Basis: ${fmtSignedInr(pt.basis_inr)} | Prices: $${pt.long_price} / $${pt.short_price}`;
      }, pinnedTradeIdx);
    }

    bindChartHover("equityChart", () => (latestPaper && latestPaper.equity_history) || [], idx => { pinnedEqIdx = idx; }, () => drawEquityChart((latestPaper && latestPaper.equity_history) || []));
    bindChartHover("tradeChart", () => activeTradeHistory, idx => { pinnedTradeIdx = idx; }, redrawTradeChart);

    fetchTopTick();
    topTimer = setInterval(fetchTopTick, 1000);
    restartFullScan();
  </script>
</body>
</html>
"""


@app.get("/funding", response_class=HTMLResponse)
def funding_page() -> HTMLResponse:
    return HTMLResponse(FUNDING_HTML)


if __name__ == "__main__":
    print("Starting Gold Detector v6 (Scanner: http://localhost:8000 | Paper Algo: http://localhost:8000/paper | Funding: http://localhost:8000/funding) ...")
    uvicorn.run(app, host="0.0.0.0", port=8000)
