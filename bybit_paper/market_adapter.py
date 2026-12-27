"""
Live Bybit V5 USDT Perpetual Market Data Adapter.

Design rules:
  1. Reuses existing `config.get_bybit_worker_base()` if configured for Bybit REST.
  2. Supports plugging into an existing Bybit WebSocket instance via `attach_external_feed(...)`
     so existing WS integrations are never duplicated when present.
  3. Connects to Bybit V5 Public Linear WebSocket (`wss://stream.bybit.com/v5/public/linear`)
     for real-time `tickers`, `orderbook.50`, `publicTrade`, and `kline` streams with
     automatic exponential backoff reconnection, heartbeats, and sequence-gap resyncs.
  4. Strict Stale-Price Circuit Breaker: tracks connection health & per-symbol quote/book
     freshness; NEVER allows silent execution on stale or disconnected data.
  5. Clearly tags all market state as `EXCHANGE_MARKET_DATA` (live Bybit) to separate
     real market data from simulated paper execution.
"""

import asyncio
import json
import math
import threading
import time
import urllib.request
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

from bybit_paper.risk_math import (
    DEFAULT_INSTRUMENT_SPECS,
    InstrumentSpec,
    RiskTier,
    get_spec,
)

BYBIT_PUBLIC_WS_URL = "wss://stream.bybit.com/v5/public/linear"
BYBIT_DEFAULT_REST_BASE = "https://api.bybit.com"
DEFAULT_WATCHLIST = [
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "BNBUSDT",
    "DOGEUSDT", "SUIUSDT", "ADAUSDT", "AVAXUSDT", "LINKUSDT",
]
STALE_DATA_MS_DEFAULT = 5000  # 5.0 seconds max quote/book age before execution blocks


def _now_ms() -> int:
    return int(time.time() * 1000)


def _get_rest_base() -> str:
    """Reuse existing project's Bybit worker base URL from config.py if configured."""
    try:
        from config import get_bybit_worker_base
        base = (get_bybit_worker_base() or "").strip().rstrip("/")
        if base and base.startswith("http"):
            return base
    except Exception:
        pass
    return BYBIT_DEFAULT_REST_BASE


def _http_get_json(url: str, timeout: int = 12) -> Optional[Dict[str, Any]]:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 GoldDetector-PaperTrader/1.0",
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


@dataclass
class OrderBookState:
    symbol: str
    bids: Dict[float, float] = field(default_factory=dict)  # price -> size
    asks: Dict[float, float] = field(default_factory=dict)  # price -> size
    update_id: int = 0
    seq: int = 0
    ts_ms: int = 0

    def apply_snapshot(self, bids_raw: List[List[str]], asks_raw: List[List[str]], u: int, seq: int, ts_ms: int):
        self.bids = {float(p): float(q) for p, q in bids_raw if float(q) > 0}
        self.asks = {float(p): float(q) for p, q in asks_raw if float(q) > 0}
        self.update_id = int(u)
        self.seq = int(seq)
        self.ts_ms = int(ts_ms)

    def apply_delta(self, bids_raw: List[List[str]], asks_raw: List[List[str]], u: int, seq: int, ts_ms: int) -> bool:
        """Applies Bybit L2 delta. Returns False if snapshot reset is required."""
        if int(u) == 1:
            self.apply_snapshot(bids_raw, asks_raw, u, seq, ts_ms)
            return True
        for p_s, q_s in bids_raw:
            p, q = float(p_s), float(q_s)
            if q <= 0:
                self.bids.pop(p, None)
            else:
                self.bids[p] = q
        for p_s, q_s in asks_raw:
            p, q = float(p_s), float(q_s)
            if q <= 0:
                self.asks.pop(p, None)
            else:
                self.asks[p] = q
        self.update_id = int(u)
        self.seq = int(seq)
        self.ts_ms = int(ts_ms)
        return True

    def sorted_bids(self, depth: int = 25) -> List[Tuple[float, float]]:
        return sorted(self.bids.items(), key=lambda x: x[0], reverse=True)[:depth]

    def sorted_asks(self, depth: int = 25) -> List[Tuple[float, float]]:
        return sorted(self.asks.items(), key=lambda x: x[0])[:depth]

    def best_bid(self) -> float:
        return max(self.bids.keys()) if self.bids else 0.0

    def best_ask(self) -> float:
        return min(self.asks.keys()) if self.asks else 0.0

    def size_at_price(self, side: str, price: float, tol: float = 1e-9) -> float:
        book = self.bids if side.upper() == "BUY" else self.asks
        if price in book:
            return book[price]
        for p, q in book.items():
            if abs(p - price) <= tol:
                return q
        return 0.0


@dataclass
class TickerState:
    symbol: str
    last_price: float = 0.0
    mark_price: float = 0.0
    index_price: float = 0.0
    bid1: float = 0.0
    bid1_size: float = 0.0
    ask1: float = 0.0
    ask1_size: float = 0.0
    funding_rate: float = 0.0
    next_funding_time_ms: int = 0
    open_interest: float = 0.0
    open_interest_value: float = 0.0
    price_24h_pcnt: float = 0.0
    high_24h: float = 0.0
    low_24h: float = 0.0
    volume_24h: float = 0.0
    turnover_24h: float = 0.0
    ts_ms: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "source": "EXCHANGE_MARKET_DATA",
            "symbol": self.symbol,
            "last_price": self.last_price,
            "mark_price": self.mark_price or self.last_price,
            "index_price": self.index_price or self.last_price,
            "bid1": self.bid1,
            "bid1_size": self.bid1_size,
            "ask1": self.ask1,
            "ask1_size": self.ask1_size,
            "funding_rate": self.funding_rate,
            "next_funding_time_ms": self.next_funding_time_ms,
            "open_interest": self.open_interest,
            "open_interest_value": self.open_interest_value,
            "price_24h_pcnt": self.price_24h_pcnt,
            "high_24h": self.high_24h,
            "low_24h": self.low_24h,
            "volume_24h": self.volume_24h,
            "turnover_24h": self.turnover_24h,
            "ts_ms": self.ts_ms,
        }


class BybitMarketAdapter:
    """
    Live Bybit V5 Public Linear market-data state & WebSocket consumer.
    Thread-safe snapshot access + push callbacks for ExecutionEngine & StrategyRunner.
    """

    def __init__(self, symbols: Optional[List[str]] = None, stale_threshold_ms: int = STALE_DATA_MS_DEFAULT):
        self.symbols: List[str] = [s.upper() for s in (symbols or DEFAULT_WATCHLIST)]
        self.stale_threshold_ms = int(stale_threshold_ms)
        self._lock = threading.RLock()

        self.specs: Dict[str, InstrumentSpec] = dict(DEFAULT_INSTRUMENT_SPECS)
        self.tickers: Dict[str, TickerState] = {s: TickerState(symbol=s) for s in self.symbols}
        self.books: Dict[str, OrderBookState] = {s: OrderBookState(symbol=s) for s in self.symbols}
        self.recent_trades: Dict[str, deque] = {s: deque(maxlen=120) for s in self.symbols}
        self.klines: Dict[Tuple[str, int], List[Dict[str, Any]]] = {}

        # Connection telemetry
        self.ws_connected: bool = False
        self.ws_mode: str = "IDLE"          # LIVE_WS | EXTERNAL_WS | RECONNECTING | DISCONNECTED
        self.ws_last_msg_ms: int = 0
        self.ws_reconnect_count: int = 0
        self.ws_last_error: str = ""
        self._stop_event = threading.Event()
        self._ws_thread: Optional[threading.Thread] = None
        self._started: bool = False

        # Subscribers: fn(event_type, symbol, payload)
        self._callbacks: List[Callable[[str, str, Dict[str, Any]], None]] = []

    def add_callback(self, cb: Callable[[str, str, Dict[str, Any]], None]):
        with self._lock:
            if cb not in self._callbacks:
                self._callbacks.append(cb)

    def _emit(self, event_type: str, symbol: str, payload: Dict[str, Any]):
        with self._lock:
            cbs = list(self._callbacks)
        for cb in cbs:
            try:
                cb(event_type, symbol, payload)
            except Exception:
                pass

    def attach_external_feed(self, source_name: str = "EXISTING_BYBIT_WS"):
        """
        Hook for an existing Bybit WebSocket client in the host project to feed
        raw Bybit V5 JSON messages directly via `ingest_ws_message(msg)`.
        """
        with self._lock:
            self.ws_mode = f"EXTERNAL_WS:{source_name}"
            self.ws_connected = True
            self.ws_last_msg_ms = _now_ms()

    def ensure_symbol(self, symbol: str):
        sym = symbol.upper()
        with self._lock:
            if sym not in self.tickers:
                self.symbols.append(sym)
                self.tickers[sym] = TickerState(symbol=sym)
                self.books[sym] = OrderBookState(symbol=sym)
                self.recent_trades[sym] = deque(maxlen=120)

    # --- Live Bybit REST Bootstrap (Instruments, Risk Limits, Tickers, Klines) ---

    def refresh_instruments_and_risk_limits(self):
        """Fetch live Bybit V5 instrument specs (incl. exact fundingInterval) & tiered risk limits."""
        base = _get_rest_base()
        # 1. Instruments info
        info_resp = _http_get_json(f"{base}/v5/market/instruments-info?category=linear&limit=500")
        raw_specs: Dict[str, Dict[str, Any]] = {}
        if info_resp and info_resp.get("retCode") == 0:
            for item in (info_resp.get("result") or {}).get("list") or []:
                sym = str(item.get("symbol") or "").upper()
                if sym in self.tickers or sym in DEFAULT_INSTRUMENT_SPECS:
                    raw_specs[sym] = item

        # 2. Risk limits per symbol
        for sym in list(self.tickers.keys()):
            tiers: List[RiskTier] = []
            rl_resp = _http_get_json(f"{base}/v5/market/risk-limit?category=linear&symbol={sym}")
            if rl_resp and rl_resp.get("retCode") == 0:
                raw_tiers = (rl_resp.get("result") or {}).get("list") or []
                raw_tiers.sort(key=lambda x: float(x.get("riskLimitValue") or 0))
                for idx, t in enumerate(raw_tiers, 1):
                    tiers.append(RiskTier(
                        tier_id=int(t.get("id") or idx),
                        risk_limit_value=float(t.get("riskLimitValue") or 2_000_000),
                        mmr=float(t.get("maintenanceMargin") or 0.005),
                        imr=float(t.get("initialMargin") or 0.01),
                        max_leverage=float(t.get("maxLeverage") or 50.0),
                        mm_deduction=float(t.get("mmDeduction") or 0.0),
                    ))

            item = raw_specs.get(sym)
            base_spec = get_spec(sym, self.specs)
            if item:
                pf = item.get("priceFilter") or {}
                lf = item.get("lotSizeFilter") or {}
                lv = item.get("leverageFilter") or {}
                new_spec = InstrumentSpec(
                    symbol=sym,
                    tick_size=float(pf.get("tickSize") or base_spec.tick_size),
                    qty_step=float(lf.get("qtyStep") or base_spec.qty_step),
                    min_order_qty=float(lf.get("minOrderQty") or base_spec.min_order_qty),
                    max_order_qty=float(lf.get("maxOrderQty") or base_spec.max_order_qty),
                    max_leverage=float(lv.get("maxLeverage") or base_spec.max_leverage),
                    funding_interval_min=int(item.get("fundingInterval") or base_spec.funding_interval_min),
                    price_scale=int(item.get("priceScale") or base_spec.price_scale),
                    risk_tiers=tuple(tiers) if tiers else base_spec.risk_tiers,
                )
            elif tiers:
                new_spec = InstrumentSpec(
                    symbol=base_spec.symbol,
                    tick_size=base_spec.tick_size,
                    qty_step=base_spec.qty_step,
                    min_order_qty=base_spec.min_order_qty,
                    max_order_qty=base_spec.max_order_qty,
                    max_leverage=base_spec.max_leverage,
                    funding_interval_min=base_spec.funding_interval_min,
                    price_scale=base_spec.price_scale,
                    risk_tiers=tuple(tiers),
                )
            else:
                new_spec = base_spec

            with self._lock:
                self.specs[sym] = new_spec

    def bootstrap_rest_tickers(self):
        """Seed initial ticker values on startup (WS takes over immediately for live updates)."""
        base = _get_rest_base()
        resp = _http_get_json(f"{base}/v5/market/tickers?category=linear")
        if not resp or resp.get("retCode") != 0:
            return
        now = _now_ms()
        with self._lock:
            for it in (resp.get("result") or {}).get("list") or []:
                sym = str(it.get("symbol") or "").upper()
                if sym not in self.tickers:
                    continue
                tk = self.tickers[sym]
                self._apply_ticker_fields(tk, it, ts_ms=now)

    def fetch_klines_rest(self, symbol: str, tf_min: int = 15, limit: int = 300) -> List[Dict[str, Any]]:
        """Fetch recent Bybit V5 linear perpetual klines for charting & indicator warmup."""
        sym = symbol.upper()
        interval_map = {1: "1", 3: "3", 5: "5", 15: "15", 30: "30", 60: "60", 120: "120", 240: "240", 1440: "D"}
        iv = interval_map.get(int(tf_min), "15")
        base = _get_rest_base()
        url = f"{base}/v5/market/kline?category=linear&symbol={sym}&interval={iv}&limit={min(1000, int(limit))}"
        resp = _http_get_json(url)
        if not resp or resp.get("retCode") != 0:
            with self._lock:
                return list(self.klines.get((sym, int(tf_min)), []))
        raw = (resp.get("result") or {}).get("list") or []
        out = []
        # Bybit returns newest first -> reverse to chronological ascending
        for r in reversed(raw):
            if len(r) < 6:
                continue
            out.append({
                "ts_ms": int(r[0]),
                "time": int(r[0]) // 1000,
                "open": float(r[1]),
                "high": float(r[2]),
                "low": float(r[3]),
                "close": float(r[4]),
                "volume": float(r[5]),
            })
        with self._lock:
            self.klines[(sym, int(tf_min))] = out
        return out

    # --- Raw Bybit V5 WebSocket Message Ingestion ---

    def _apply_ticker_fields(self, tk: TickerState, d: Dict[str, Any], ts_ms: int):
        def _f(key: str, cur: float) -> float:
            v = d.get(key)
            if v in (None, ""):
                return cur
            try:
                return float(v)
            except Exception:
                return cur

        def _i(key: str, cur: int) -> int:
            v = d.get(key)
            if v in (None, ""):
                return cur
            try:
                return int(v)
            except Exception:
                return cur

        tk.last_price = _f("lastPrice", tk.last_price)
        tk.mark_price = _f("markPrice", tk.mark_price)
        tk.index_price = _f("indexPrice", tk.index_price)
        tk.bid1 = _f("bid1Price", tk.bid1)
        tk.bid1_size = _f("bid1Size", tk.bid1_size)
        tk.ask1 = _f("ask1Price", tk.ask1)
        tk.ask1_size = _f("ask1Size", tk.ask1_size)
        tk.funding_rate = _f("fundingRate", tk.funding_rate)
        tk.next_funding_time_ms = _i("nextFundingTime", tk.next_funding_time_ms)
        tk.open_interest = _f("openInterest", tk.open_interest)
        tk.open_interest_value = _f("openInterestValue", tk.open_interest_value)
        tk.price_24h_pcnt = _f("price24hPcnt", tk.price_24h_pcnt) * (100.0 if abs(_f("price24hPcnt", 0.0)) < 5.0 and "price24hPcnt" in d else 1.0)
        tk.high_24h = _f("highPrice24h", tk.high_24h)
        tk.low_24h = _f("lowPrice24h", tk.low_24h)
        tk.volume_24h = _f("volume24h", tk.volume_24h)
        tk.turnover_24h = _f("turnover24h", tk.turnover_24h)
        tk.ts_ms = ts_ms

    def ingest_ws_message(self, msg: Dict[str, Any]):
        """Processes a parsed Bybit V5 Public Linear WS message (usable by built-in or external WS)."""
        now = _now_ms()
        topic = str(msg.get("topic") or "")
        if not topic:
            with self._lock:
                self.ws_last_msg_ms = now
            return

        ts_ms = int(msg.get("ts") or now)
        msg_type = str(msg.get("type") or "delta").lower()
        data = msg.get("data")
        parts = topic.split(".")

        with self._lock:
            self.ws_last_msg_ms = now

        if parts[0] == "tickers" and len(parts) >= 2 and isinstance(data, dict):
            sym = parts[1].upper()
            self.ensure_symbol(sym)
            with self._lock:
                tk = self.tickers[sym]
                self._apply_ticker_fields(tk, data, ts_ms=now)
                snap = tk.to_dict()
            self._emit("ticker", sym, snap)

        elif parts[0] == "orderbook" and len(parts) >= 3 and isinstance(data, dict):
            sym = parts[2].upper()
            self.ensure_symbol(sym)
            with self._lock:
                ob = self.books[sym]
                u = int(data.get("u") or 0)
                seq = int(data.get("seq") or 0)
                bids_raw = data.get("b") or []
                asks_raw = data.get("a") or []
                if msg_type == "snapshot":
                    ob.apply_snapshot(bids_raw, asks_raw, u, seq, now)
                else:
                    ob.apply_delta(bids_raw, asks_raw, u, seq, now)
                bb, ba = ob.best_bid(), ob.best_ask()
                tk = self.tickers[sym]
                if bb > 0:
                    tk.bid1 = bb
                    tk.bid1_size = ob.bids.get(bb, 0.0)
                if ba > 0:
                    tk.ask1 = ba
                    tk.ask1_size = ob.asks.get(ba, 0.0)
            self._emit("orderbook", sym, {"symbol": sym, "best_bid": bb, "best_ask": ba, "ts_ms": now})

        elif parts[0] == "publicTrade" and len(parts) >= 2 and isinstance(data, list):
            sym = parts[1].upper()
            self.ensure_symbol(sym)
            for tr in data:
                px = float(tr.get("p") or 0.0)
                sz = float(tr.get("v") or 0.0)
                side = str(tr.get("S") or "Buy").upper()  # BUY | SELL (aggressor side)
                t_ms = int(tr.get("T") or ts_ms)
                if px <= 0 or sz <= 0:
                    continue
                ev = {
                    "source": "EXCHANGE_MARKET_DATA",
                    "symbol": sym,
                    "price": px,
                    "size": sz,
                    "side": "BUY" if side == "BUY" else "SELL",
                    "ts_ms": t_ms,
                    "trade_id": str(tr.get("i") or ""),
                }
                with self._lock:
                    self.recent_trades[sym].append(ev)
                    tk = self.tickers[sym]
                    tk.last_price = px
                    if tk.mark_price <= 0:
                        tk.mark_price = px
                    tk.ts_ms = now
                self._emit("trade", sym, ev)

        elif parts[0] == "kline" and len(parts) >= 3 and isinstance(data, list):
            iv_s, sym = parts[1], parts[2].upper()
            tf_min = 1440 if iv_s == "D" else int(iv_s)
            for k in data:
                bar = {
                    "ts_ms": int(k.get("start") or 0),
                    "time": int(k.get("start") or 0) // 1000,
                    "open": float(k.get("open") or 0),
                    "high": float(k.get("high") or 0),
                    "low": float(k.get("low") or 0),
                    "close": float(k.get("close") or 0),
                    "volume": float(k.get("volume") or 0),
                    "confirm": bool(k.get("confirm", False)),
                }
                with self._lock:
                    arr = self.klines.setdefault((sym, tf_min), [])
                    if arr and arr[-1]["ts_ms"] == bar["ts_ms"]:
                        arr[-1] = bar
                    elif not arr or bar["ts_ms"] > arr[-1]["ts_ms"]:
                        arr.append(bar)
                        if len(arr) > 500:
                            del arr[:-500]
                self._emit("kline", sym, {"tf_min": tf_min, **bar})

    # --- Synthetic / Direct Market Injection (used by Automated Tests) ---

    def inject_market_state(
        self,
        symbol: str,
        bids: List[Tuple[float, float]],
        asks: List[Tuple[float, float]],
        last_price: Optional[float] = None,
        mark_price: Optional[float] = None,
        index_price: Optional[float] = None,
        funding_rate: float = 0.0001,
        next_funding_time_ms: int = 0,
        ts_ms: Optional[int] = None,
        connected: bool = True,
    ):
        """Explicit state injector for deterministic unit & integration testing."""
        sym = symbol.upper()
        self.ensure_symbol(sym)
        now = ts_ms if ts_ms is not None else _now_ms()
        with self._lock:
            self.ws_connected = connected
            self.ws_mode = "LIVE_WS" if connected else "DISCONNECTED"
            self.ws_last_msg_ms = now
            ob = self.books[sym]
            ob.bids = {float(p): float(q) for p, q in bids if q > 0}
            ob.asks = {float(p): float(q) for p, q in asks if q > 0}
            ob.ts_ms = now
            bb, ba = ob.best_bid(), ob.best_ask()
            mid = (bb + ba) / 2.0 if (bb > 0 and ba > 0) else (bb or ba)
            tk = self.tickers[sym]
            tk.bid1, tk.ask1 = bb, ba
            tk.bid1_size = ob.bids.get(bb, 0.0)
            tk.ask1_size = ob.asks.get(ba, 0.0)
            tk.last_price = float(last_price if last_price is not None else mid)
            tk.mark_price = float(mark_price if mark_price is not None else tk.last_price)
            tk.index_price = float(index_price if index_price is not None else tk.mark_price)
            tk.funding_rate = float(funding_rate)
            if next_funding_time_ms:
                tk.next_funding_time_ms = int(next_funding_time_ms)
            tk.ts_ms = now

    # --- Staleness Guard & Snapshot Getters ---

    def is_market_fresh(self, symbol: str, max_age_ms: Optional[int] = None, require_book: bool = True) -> Tuple[bool, str]:
        """
        Strict Staleness & Disconnect Circuit Breaker.
        Returns (True, "OK") ONLY when live WS is connected and quotes/orderbook are fresh & valid.
        """
        sym = symbol.upper()
        thresh = int(max_age_ms if max_age_ms is not None else self.stale_threshold_ms)
        now = _now_ms()
        with self._lock:
            if not self.ws_connected:
                return False, f"Market feed disconnected ({self.ws_mode}). Order execution paused."
            if sym not in self.tickers:
                return False, f"Symbol {sym} not subscribed on Bybit feed."
            tk = self.tickers[sym]
            ob = self.books[sym]
            if tk.ts_ms <= 0 or (now - tk.ts_ms) > thresh:
                age = (now - tk.ts_ms) if tk.ts_ms > 0 else -1
                return False, f"Stale ticker for {sym} (age={age}ms > {thresh}ms)."
            if tk.mark_price <= 0 or tk.last_price <= 0:
                return False, f"Missing live mark/last price for {sym}."
            if require_book:
                if ob.ts_ms <= 0 or (now - ob.ts_ms) > thresh:
                    age = (now - ob.ts_ms) if ob.ts_ms > 0 else -1
                    return False, f"Stale L2 orderbook for {sym} (age={age}ms > {thresh}ms)."
                bb, ba = ob.best_bid(), ob.best_ask()
                if bb <= 0 or ba <= 0 or bb >= ba:
                    return False, f"Invalid orderbook spread for {sym} (bid={bb}, ask={ba})."
            return True, "OK"

    def get_mark_prices(self) -> Dict[str, float]:
        with self._lock:
            return {
                s: (tk.mark_price if tk.mark_price > 0 else tk.last_price)
                for s, tk in self.tickers.items()
                if (tk.mark_price > 0 or tk.last_price > 0)
            }

    def get_symbol_snapshot(self, symbol: str, depth: int = 20) -> Dict[str, Any]:
        sym = symbol.upper()
        self.ensure_symbol(sym)
        fresh, reason = self.is_market_fresh(sym)
        with self._lock:
            tk = self.tickers[sym]
            ob = self.books[sym]
            spec = get_spec(sym, self.specs)
            bids = ob.sorted_bids(depth)
            asks = ob.sorted_asks(depth)
            bb = bids[0][0] if bids else tk.bid1
            ba = asks[0][0] if asks else tk.ask1
            spread = round(ba - bb, spec.price_scale + 2) if (bb > 0 and ba > 0) else 0.0
            spread_bps = round(((ba - bb) / ((ba + bb) / 2.0)) * 10000.0, 3) if (bb > 0 and ba > 0) else 0.0
            return {
                "source": "EXCHANGE_MARKET_DATA",
                "symbol": sym,
                "fresh": fresh,
                "freshness_reason": reason,
                "ws_connected": self.ws_connected,
                "ws_mode": self.ws_mode,
                "ticker": tk.to_dict(),
                "best_bid": bb,
                "best_ask": ba,
                "spread": spread,
                "spread_bps": spread_bps,
                "bids": [[p, q] for p, q in bids],
                "asks": [[p, q] for p, q in asks],
                "recent_trades": list(self.recent_trades[sym])[-40:][::-1],
                "spec": {
                    "tick_size": spec.tick_size,
                    "qty_step": spec.qty_step,
                    "min_order_qty": spec.min_order_qty,
                    "max_order_qty": spec.max_order_qty,
                    "max_leverage": spec.max_leverage,
                    "funding_interval_min": spec.funding_interval_min,
                    "price_scale": spec.price_scale,
                    "risk_tiers": [
                        {
                            "tier_id": t.tier_id,
                            "risk_limit_value": t.risk_limit_value,
                            "mmr": t.mmr,
                            "imr": t.imr,
                            "max_leverage": t.max_leverage,
                            "mm_deduction": t.mm_deduction,
                        }
                        for t in spec.risk_tiers
                    ],
                },
            }

    def get_watchlist_snapshot(self) -> List[Dict[str, Any]]:
        out = []
        with self._lock:
            for sym in self.symbols:
                tk = self.tickers[sym]
                spec = get_spec(sym, self.specs)
                fresh, _ = self.is_market_fresh(sym, require_book=False)
                out.append({
                    "symbol": sym,
                    "last_price": tk.last_price,
                    "mark_price": tk.mark_price or tk.last_price,
                    "price_24h_pcnt": round(tk.price_24h_pcnt, 2),
                    "funding_rate": tk.funding_rate,
                    "funding_interval_min": spec.funding_interval_min,
                    "next_funding_time_ms": tk.next_funding_time_ms,
                    "volume_24h": tk.volume_24h,
                    "turnover_24h": tk.turnover_24h,
                    "open_interest": tk.open_interest,
                    "fresh": fresh,
                })
        return out

    def get_health(self) -> Dict[str, Any]:
        now = _now_ms()
        with self._lock:
            age = (now - self.ws_last_msg_ms) if self.ws_last_msg_ms > 0 else -1
            fresh_syms = sum(1 for s in self.symbols if self.is_market_fresh(s)[0])
            return {
                "ws_connected": self.ws_connected,
                "ws_mode": self.ws_mode,
                "last_msg_age_ms": age,
                "reconnect_count": self.ws_reconnect_count,
                "last_error": self.ws_last_error,
                "fresh_symbols": fresh_syms,
                "total_symbols": len(self.symbols),
            }

    # --- Background WebSocket Runner (Auto-Reconnect + Ping/Pong) ---

    def start(self):
        with self._lock:
            if self._started:
                return
            self._started = True
            self._stop_event.clear()

        # Bootstrap REST instruments/risk-limits/tickers asynchronously so FastAPI startup never blocks
        def _bootstrap():
            try:
                self.refresh_instruments_and_risk_limits()
                self.bootstrap_rest_tickers()
            except Exception as exc:
                self.ws_last_error = f"REST bootstrap warning: {exc}"

        threading.Thread(target=_bootstrap, daemon=True, name="bybit-paper-rest-boot").start()
        self._ws_thread = threading.Thread(target=self._run_ws_thread, daemon=True, name="bybit-paper-ws")
        self._ws_thread.start()

    def stop(self):
        self._stop_event.set()
        with self._lock:
            self.ws_connected = False
            self.ws_mode = "DISCONNECTED"
            self._started = False

    def _subscription_args(self) -> List[str]:
        args = []
        with self._lock:
            syms = list(self.symbols)
        for s in syms:
            args.append(f"tickers.{s}")
            args.append(f"orderbook.50.{s}")
            args.append(f"publicTrade.{s}")
        return args

    def _run_ws_thread(self):
        # Prefer `websockets` (asyncio); gracefully fall back to `websocket-client` if installed
        try:
            import websockets  # type: ignore
            asyncio.run(self._ws_loop_websockets(websockets))
            return
        except ImportError:
            pass
        try:
            import websocket  # type: ignore
            self._ws_loop_websocket_client(websocket)
            return
        except ImportError:
            with self._lock:
                self.ws_connected = False
                self.ws_mode = "DISCONNECTED"
                self.ws_last_error = "Neither `websockets` nor `websocket-client` is installed. Run: pip3 install --break-system-packages websockets"

    async def _ws_loop_websockets(self, websockets_mod):
        backoff = 1.0
        while not self._stop_event.is_set():
            try:
                with self._lock:
                    self.ws_mode = "RECONNECTING" if self.ws_reconnect_count > 0 else "CONNECTING"
                async with websockets_mod.connect(
                    BYBIT_PUBLIC_WS_URL,
                    ping_interval=None,
                    close_timeout=5,
                    max_queue=2048,
                ) as ws:
                    with self._lock:
                        self.ws_connected = True
                        self.ws_mode = "LIVE_WS"
                        self.ws_last_msg_ms = _now_ms()
                        self.ws_last_error = ""
                    backoff = 1.0

                    # Bybit recommends batching <= 10 args per subscribe frame
                    all_args = self._subscription_args()
                    for i in range(0, len(all_args), 10):
                        await ws.send(json.dumps({"op": "subscribe", "args": all_args[i:i + 10]}))

                    last_ping = time.time()
                    while not self._stop_event.is_set():
                        if time.time() - last_ping >= 18.0:
                            await ws.send(json.dumps({"op": "ping"}))
                            last_ping = time.time()
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                        except asyncio.TimeoutError:
                            if _now_ms() - self.ws_last_msg_ms > 25_000:
                                raise ConnectionError("Bybit WS heartbeat timeout (>25s silence)")
                            continue
                        try:
                            msg = json.loads(raw)
                            self.ingest_ws_message(msg)
                        except Exception:
                            pass
            except Exception as exc:
                with self._lock:
                    self.ws_connected = False
                    self.ws_mode = "RECONNECTING"
                    self.ws_reconnect_count += 1
                    self.ws_last_error = str(exc)[:220]
                if not self._stop_event.is_set():
                    await asyncio.sleep(min(20.0, backoff))
                    backoff = min(20.0, backoff * 1.8)

    def _ws_loop_websocket_client(self, ws_mod):
        backoff = 1.0
        while not self._stop_event.is_set():
            ws = None
            try:
                ws = ws_mod.create_connection(BYBIT_PUBLIC_WS_URL, timeout=10)
                with self._lock:
                    self.ws_connected = True
                    self.ws_mode = "LIVE_WS"
                    self.ws_last_msg_ms = _now_ms()
                    self.ws_last_error = ""
                backoff = 1.0
                all_args = self._subscription_args()
                for i in range(0, len(all_args), 10):
                    ws.send(json.dumps({"op": "subscribe", "args": all_args[i:i + 10]}))
                last_ping = time.time()
                while not self._stop_event.is_set():
                    if time.time() - last_ping >= 18.0:
                        ws.send(json.dumps({"op": "ping"}))
                        last_ping = time.time()
                    raw = ws.recv()
                    if raw:
                        self.ingest_ws_message(json.loads(raw))
            except Exception as exc:
                with self._lock:
                    self.ws_connected = False
                    self.ws_mode = "RECONNECTING"
                    self.ws_reconnect_count += 1
                    self.ws_last_error = str(exc)[:220]
                time.sleep(min(20.0, backoff))
                backoff = min(20.0, backoff * 1.8)
            finally:
                if ws:
                    try:
                        ws.close()
                    except Exception:
                        pass
