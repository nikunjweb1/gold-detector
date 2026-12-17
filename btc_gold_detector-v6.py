"""
Gold Detector v6 — Unified Options & Funding Rate Arbitrage + Paper & Live Algo Trading
Pages:
    /         -> 1. Live Options Scanner & 24/7 ROI Session Tracker
    /paper    -> 2. Options Paper Trading Algo (₹1 Cr 25/75 Split + 5-Min Interactive Graph)
    /funding  -> 3. Funding Rate Arbitrage Scanner & Algo Paper Trading (₹10L + Strategies)
    /live     -> 4. Live Algo Trading PIN Vault & Execution Controls
"""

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

from fastapi import Body, FastAPI, Header, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
import requests
import uvicorn

app = FastAPI(title="Gold Detector v6 — Options & Funding Arbitrage")

IST_TZ = timezone(timedelta(hours=5, minutes=30))
DATA_DIR = os.path.dirname(os.path.abspath(__file__))

DELTA_TICKERS_URL = "https://api.india.delta.exchange/v2/tickers"
DELTA_PRODUCTS_URL = "https://api.india.delta.exchange/v2/products"
DEFAULT_BYBIT_WORKER_URL = os.environ.get(
    "BYBIT_TICKERS_URL",
    "https://blue-frog-" + "32f2.nikunjwebs.workers.dev/v5/market/tickers",
)
BYBIT_TICKERS_URL = DEFAULT_BYBIT_WORKER_URL

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json", "User-Agent": "GoldDetector/6.0"})

MONTH_MAP = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

SUPPORTED_ASSETS = ("BTC", "ETH", "XAUT")
DELTA_RE = re.compile(r"^([CP])-(BTC|ETH|XAUT)-(\d+(?:\.\d+)?)-(\d{6})$")
BYBIT_RE = re.compile(r"^(BTC|ETH|XAUT)-(\d{1,2})([A-Z]{3})(\d{2})-(\d+(?:\.\d+)?)-([CP])(?:-(?:USDT|USDC))?$")

RUNTIME_CONFIG_LOCK = threading.Lock()
RUNTIME_BYBIT_URL = BYBIT_TICKERS_URL


def get_bybit_tickers_url() -> str:
    with RUNTIME_CONFIG_LOCK:
        return RUNTIME_BYBIT_URL


def set_bybit_tickers_url(url: str) -> str:
    global RUNTIME_BYBIT_URL
    cleaned = (url or "").strip()
    if not cleaned:
        cleaned = DEFAULT_BYBIT_WORKER_URL
    with RUNTIME_CONFIG_LOCK:
        RUNTIME_BYBIT_URL = cleaned
    return cleaned


def derive_bybit_url(path: str) -> str:
    base = get_bybit_tickers_url().rstrip("/")
    if "/v5/" in base:
        root = base.split("/v5/")[0]
        return f"{root}{path}"
    return f"{base}{path}"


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


def safe_int(val: Any, default: int = 0) -> int:
    try:
        if val is None or val == "":
            return default
        return int(float(val))
    except (TypeError, ValueError):
        return default


def now_ist() -> datetime:
    return datetime.now(IST_TZ)


def fmt_ist(ts: Optional[float] = None) -> str:
    dt = datetime.fromtimestamp(ts, IST_TZ) if ts is not None else now_ist()
    return dt.strftime("%Y-%m-%d %H:%M:%S IST")


def fmt_ist_hm(ts: Optional[float] = None) -> str:
    dt = datetime.fromtimestamp(ts, IST_TZ) if ts is not None else now_ist()
    return dt.strftime("%H:%M")


def delta_multiplier(asset: str) -> float:
    return 1000.0 if asset == "BTC" else 100.0


def parse_delta_symbol(symbol: str) -> Optional[Tuple[str, str, str, float]]:
    m = DELTA_RE.match(symbol.strip().upper())
    if not m:
        return None
    opt_type, asset, strike_s, ddmmyy = m.groups()
    try:
        dd = int(ddmmyy[0:2])
        mm = int(ddmmyy[2:4])
        yy = 2000 + int(ddmmyy[4:6])
        expiry_iso = f"{yy:04d}-{mm:02d}-{dd:02d}"
    except ValueError:
        return None
    return (asset, opt_type, expiry_iso, float(strike_s))


def parse_bybit_symbol(symbol: str) -> Optional[Tuple[str, str, str, float]]:
    m = BYBIT_RE.match(symbol.strip().upper())
    if not m:
        return None
    asset, dd_s, mon_s, yy_s, strike_s, opt_type = m.groups()
    mm = MONTH_MAP.get(mon_s)
    if not mm:
        return None
    try:
        expiry_iso = f"{2000 + int(yy_s):04d}-{mm:02d}-{int(dd_s):02d}"
    except ValueError:
        return None
    return (asset, opt_type, expiry_iso, float(strike_s))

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


def fetch_bybit_options_for_coin(base_coin: str, timeout: float = 6.0) -> Dict[Tuple[str, str, str, float], Dict[str, Any]]:
    url = get_bybit_tickers_url()
    params = {"category": "option", "baseCoin": base_coin}
    resp = SESSION.get(url, params=params, timeout=timeout)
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
    spot_price: float = 0.0,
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
    short_margin_per_unit = (spot_price * 0.10 * shark_rate) if spot_price > 0 else (sell_price_usd * shark_rate * 1.5)
    unit_capital_inr = ((buy_price_usd + fee_per_leg_usd) * delta_rate) + max(short_margin_per_unit, sell_price_usd * shark_rate * 1.5, 1.0)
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
    spot_price: float = 0.0,
) -> Dict[str, float]:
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

    short_margin_inr = (spot_price * 0.10 * qty * shark_rate) if spot_price > 0 else (sell_gross_inr * 1.5)
    traded_amount_inr = buy_total_inr + short_margin_inr
    roi_pct = (net_profit_inr / traded_amount_inr * 100.0) if traded_amount_inr > 0 else 0.0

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
        "short_margin_inr": round(short_margin_inr, 2),
        "traded_amount_inr": round(traded_amount_inr, 2),
        "roi_pct": round(roi_pct, 2),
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

        spot_val = round(d["spot"] or b["spot"], 2)
        spread_usd = sell_price - buy_price
        return_pct = (spread_usd / buy_price) * 100.0

        mark_buy = d["mark"] if buy_ex == "Delta" else b["mark"]
        mark_sell = b["mark"] if sell_ex == "CoinSwitch / Bybit" else d["mark"]
        mark_return_pct = ((mark_sell - mark_buy) / mark_buy * 100.0) if mark_buy > 0 and mark_sell > 0 else return_pct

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
            spot_price=spot_val,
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
            "mark_return_pct": round(mark_return_pct, 2),
            "spot": spot_val,
            **sizing,
        })

    rows.sort(key=lambda r: r["return_pct"], reverse=True)
    return rows


# ---------------------------------------------------------------------------
# 24/7 ROI Opportunity Session Tracker (5-Min Anti-Flicker + 5% Hysteresis)
# ---------------------------------------------------------------------------
ROI_STATS_FILE = os.path.join(DATA_DIR, "roi_stats.json")
ROI_TIERS = (50, 100, 150, 200, 300, 400)


class RoiOpportunityTracker:
    """Tracks unique ROI opportunity windows with 5-min anti-flicker cooldown."""

    def __init__(self, filepath: str = ROI_STATS_FILE) -> None:
        self.filepath = filepath
        self.lock = threading.Lock()
        self.cooldown_sec = 300.0
        self.hysteresis_pct = 5.0
        self.days: Dict[str, Dict[str, Any]] = {}
        self.active_sessions: Dict[str, Dict[str, Any]] = {}
        self._last_save_ts = 0.0
        self._load_locked()

    def _empty_day(self, day_str: str) -> Dict[str, Any]:
        return {"date": day_str, "sessions": [], "peak_roi_pct": 0.0}

    def _load_locked(self) -> None:
        if not os.path.exists(self.filepath):
            return
        try:
            with open(self.filepath, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict) and isinstance(data.get("days"), dict):
                self.days = data["days"]
        except Exception:
            pass

    def _save_locked(self, force: bool = False) -> None:
        now_ts = time.time()
        if not force and (now_ts - self._last_save_ts) < 300.0:
            return
        sorted_days = sorted(self.days.keys(), reverse=True)[:7]
        self.days = {d: self.days[d] for d in sorted_days}
        try:
            tmp = self.filepath + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"days": self.days}, f)
            os.replace(tmp, self.filepath)
            self._last_save_ts = now_ts
        except Exception:
            pass

    @staticmethod
    def _tier_for_roi(roi_pct: float) -> int:
        tier = 0
        for t in ROI_TIERS:
            if roi_pct >= t:
                tier = t
        return tier

    def process_rows(self, rows: List[Dict[str, Any]]) -> None:
        now_ts = time.time()
        dt_ist = now_ist()
        day_str = dt_ist.strftime("%Y-%m-%d")
        hm_str = dt_ist.strftime("%H:%M")

        with self.lock:
            if day_str not in self.days:
                self.days[day_str] = self._empty_day(day_str)
            day_rec = self.days[day_str]
            sessions_list: List[Dict[str, Any]] = day_rec.setdefault("sessions", [])

            seen_keys = set()
            for r in rows:
                worst_roi = safe_float(r.get("return_pct"))
                video_roi = safe_float(r.get("mark_return_pct"), worst_roi)
                best_roi = max(worst_roi, video_roi)
                tier = self._tier_for_roi(best_roi)
                if tier < 50:
                    continue

                contract_key = f"{r.get('asset')}|{r.get('expiry')}|{r.get('strike')}|{r.get('type')}"
                seen_keys.add(contract_key)
                if best_roi > safe_float(day_rec.get("peak_roi_pct")):
                    day_rec["peak_roi_pct"] = round(best_roi, 1)

                sess = self.active_sessions.get(contract_key)
                if sess and sess.get("date") == day_str and (now_ts - sess["last_seen_ts"]) <= self.cooldown_sec:
                    sess["last_seen_ts"] = now_ts
                    sess["end_hm"] = hm_str
                    sess["end_hour"] = dt_ist.hour
                    sess["duration_sec"] = int(max(1, now_ts - sess["start_ts"]))
                    if best_roi > sess["peak_video_roi"]:
                        sess["peak_video_roi"] = round(best_roi, 1)
                    if worst_roi > sess["peak_worst_roi"]:
                        sess["peak_worst_roi"] = round(worst_roi, 1)
                    if tier > sess["peak_tier"]:
                        sess["peak_tier"] = tier
                else:
                    new_sess = {
                        "id": str(uuid.uuid4())[:8],
                        "date": day_str,
                        "contract_key": contract_key,
                        "contract": f"{r.get('asset')} {r.get('expiry')} ${int(safe_float(r.get('strike')))} {r.get('type')}",
                        "asset": r.get("asset"),
                        "start_ts": now_ts,
                        "last_seen_ts": now_ts,
                        "start_hm": hm_str,
                        "end_hm": hm_str,
                        "start_hour": dt_ist.hour,
                        "end_hour": dt_ist.hour,
                        "duration_sec": 1,
                        "peak_video_roi": round(best_roi, 1),
                        "peak_worst_roi": round(worst_roi, 1),
                        "peak_tier": tier,
                        "buy_usd": round(safe_float(r.get("buy_price")), 2),
                        "sell_usd": round(safe_float(r.get("sell_price")), 2),
                    }
                    self.active_sessions[contract_key] = new_sess
                    sessions_list.insert(0, new_sess)
                    if len(sessions_list) > 500:
                        del sessions_list[500:]

            stale = [
                k for k, s in self.active_sessions.items()
                if k not in seen_keys and (now_ts - s["last_seen_ts"]) > self.cooldown_sec
            ]
            for k in stale:
                del self.active_sessions[k]

            self._save_locked(force=False)

    def get_summary(self, date_str: Optional[str] = None, min_tier: int = 50) -> Dict[str, Any]:
        target_day = date_str or now_ist().strftime("%Y-%m-%d")
        with self.lock:
            day_rec = self.days.get(target_day) or self._empty_day(target_day)
            sessions = [s for s in day_rec.get("sessions", []) if safe_int(s.get("peak_tier")) >= min_tier]

            tier_counts = {str(t): 0 for t in ROI_TIERS}
            tier_last = {str(t): "—" for t in ROI_TIERS}
            hourly = [{"hour": h, "label": f"{h:02d}:00", "count": 0, "max_tier": 0} for h in range(24)]
            durations = []

            for s in day_rec.get("sessions", []):
                pt = safe_int(s.get("peak_tier"))
                h = safe_int(s.get("start_hour"), 0)
                if 0 <= h < 24:
                    hourly[h]["count"] += 1
                    if pt > hourly[h]["max_tier"]:
                        hourly[h]["max_tier"] = pt
                durations.append(safe_int(s.get("duration_sec"), 1))
                for t in ROI_TIERS:
                    if pt >= t:
                        tier_counts[str(t)] += 1
                        if tier_last[str(t)] == "—":
                            tier_last[str(t)] = s.get("end_hm", "—")

            best_hour = max(hourly, key=lambda x: x["count"]) if any(x["count"] > 0 for x in hourly) else None
            avg_dur = int(sum(durations) / len(durations)) if durations else 0

            return {
                "date": target_day,
                "available_dates": sorted(self.days.keys(), reverse=True) or [target_day],
                "unique_count": len(day_rec.get("sessions", [])),
                "peak_roi_pct": day_rec.get("peak_roi_pct", 0.0),
                "best_hour": f"{best_hour['label']} IST ({best_hour['count']})" if best_hour else "—",
                "avg_duration_sec": avg_dur,
                "tier_counts": tier_counts,
                "tier_last": tier_last,
                "hourly": hourly,
                "sessions": sessions[:100],
            }


ROI_TRACKER = RoiOpportunityTracker()

# ---------------------------------------------------------------------------
# Options Paper Trading Engine (₹1 Cr 25/75 Split + Legacy Migration + 5m Graph)
# ---------------------------------------------------------------------------
PAPER_LEDGER_FILE = os.path.join(DATA_DIR, "paper_ledger.json")
DEFAULT_PAPER_CAPITAL_INR = 10_000_000.0  # ₹1 Crore
PAPER_DELTA_SPLIT = 0.25
PAPER_SHARK_SPLIT = 0.75
GRAPH_INTERVAL_SEC = 300.0  # 5 minutes
DISK_SAVE_INTERVAL_SEC = 300.0  # 5 minutes


class PaperTradingEngine:
    def __init__(self, filepath: str = PAPER_LEDGER_FILE) -> None:
        self.filepath = filepath
        self.lock = threading.Lock()
        self._last_disk_save_ts = 0.0
        self.algo_enabled = False
        self.starting_capital_inr = DEFAULT_PAPER_CAPITAL_INR
        self.delta_cash_inr = round(DEFAULT_PAPER_CAPITAL_INR * PAPER_DELTA_SPLIT, 2)
        self.shark_cash_inr = round(DEFAULT_PAPER_CAPITAL_INR * PAPER_SHARK_SPLIT, 2)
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
            "mtm_mode": "MARK",
            "disaster_hedge_enabled": False,
        }
        self.open_positions: List[Dict[str, Any]] = []
        self.closed_trades: List[Dict[str, Any]] = []
        if not self._load_locked():
            self.reset(starting_capital_inr=DEFAULT_PAPER_CAPITAL_INR, save_now=False)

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
            "mtm_mode": "MARK",
            "disaster_hedge_enabled": False,
        }

    def _migrate_ledger_locked(self, data: Dict[str, Any]) -> None:
        self.algo_enabled = bool(data.get("algo_enabled", False))
        self.starting_capital_inr = safe_float(data.get("starting_capital_inr"), DEFAULT_PAPER_CAPITAL_INR)
        self.delta_cash_inr = safe_float(data.get("delta_cash_inr"), round(self.starting_capital_inr * PAPER_DELTA_SPLIT, 2))
        self.shark_cash_inr = safe_float(data.get("shark_cash_inr"), round(self.starting_capital_inr * PAPER_SHARK_SPLIT, 2))

        cfg = self._default_config()
        raw_cfg = data.get("config") or {}
        if isinstance(raw_cfg, dict):
            for k, default_v in cfg.items():
                if k in raw_cfg and raw_cfg[k] is not None:
                    if isinstance(default_v, bool):
                        cfg[k] = bool(raw_cfg[k])
                    elif isinstance(default_v, int):
                        cfg[k] = max(1, safe_int(raw_cfg[k], default_v))
                    elif isinstance(default_v, float):
                        cfg[k] = safe_float(raw_cfg[k], default_v)
                    else:
                        cfg[k] = str(raw_cfg[k]).upper()
        self.config = cfg

        migrated_open: List[Dict[str, Any]] = []
        for pos in data.get("open_positions") or []:
            if not isinstance(pos, dict):
                continue
            p = dict(pos)
            p.setdefault("id", str(uuid.uuid4())[:8])
            p.setdefault("asset", "BTC")
            p.setdefault("type", "CALL")
            p.setdefault("strike", 0.0)
            p.setdefault("expiry", "2026-12-31")
            p.setdefault("qty", 0.01)
            p.setdefault("delta_lots", 0.0)
            p.setdefault("cs_lots", p["qty"])
            p.setdefault("delta_rate", cfg["delta_rate"])
            p.setdefault("shark_rate", cfg["shark_rate"])
            p.setdefault("fee_per_leg_usd", cfg["fee_per_leg_usd"])
            p.setdefault("entry_buy_usd", 0.0)
            p.setdefault("entry_sell_usd", 0.0)
            p.setdefault("buy_cost_inr", 0.0)
            p.setdefault("sell_credit_inr", 0.0)
            p.setdefault("margin_locked_inr", 0.0)
            p.setdefault("entry_spot", 0.0)
            p.setdefault("live_spot", p.get("entry_spot", 0.0))
            p.setdefault("traded_amount_inr", round(safe_float(p.get("buy_cost_inr")) + safe_float(p.get("margin_locked_inr")), 2))
            p.setdefault("short_decayed", False)
            p.setdefault("short_decay_pnl_inr", 0.0)
            p.setdefault("short_decay_pnl_usd", 0.0)
            p.setdefault("current_delta_bid", p.get("entry_buy_usd", 0.0))
            p.setdefault("current_bybit_ask", p.get("entry_sell_usd", 0.0))
            p.setdefault("current_delta_mark", p.get("current_delta_bid", 0.0))
            p.setdefault("current_bybit_mark", p.get("current_bybit_ask", 0.0))
            p.setdefault("unrealized_inr", 0.0)
            p.setdefault("unrealized_usd", 0.0)
            p.setdefault("roi_pct", 0.0)
            p.setdefault("opened_at", fmt_ist())
            p.setdefault("opened_ts", time.time())
            p.setdefault("last_graph_ts", safe_float(p.get("opened_ts"), time.time()))
            p.setdefault("pnl_history", [])
            p.setdefault("source_mode", "MANUAL")
            migrated_open.append(p)
        self.open_positions = migrated_open

        migrated_closed: List[Dict[str, Any]] = []
        for tr in data.get("closed_trades") or []:
            if not isinstance(tr, dict):
                continue
            t = dict(tr)
            t.setdefault("id", str(uuid.uuid4())[:8])
            t.setdefault("total_fees_usd", 0.0)
            t.setdefault("traded_amount_inr", 0.0)
            t.setdefault("roi_pct", 0.0)
            t.setdefault("pnl_history", [])
            migrated_closed.append(t)
        self.closed_trades = migrated_closed

    def _load_locked(self) -> bool:
        if not os.path.exists(self.filepath):
            return False
        try:
            with open(self.filepath, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                self._migrate_ledger_locked(data)
                return True
        except Exception:
            pass
        return False

    def _save_locked(self, force: bool = False) -> None:
        now_ts = time.time()
        if not force and (now_ts - self._last_disk_save_ts) < DISK_SAVE_INTERVAL_SEC:
            return
        payload = {
            "algo_enabled": self.algo_enabled,
            "starting_capital_inr": self.starting_capital_inr,
            "delta_cash_inr": self.delta_cash_inr,
            "shark_cash_inr": self.shark_cash_inr,
            "config": self.config,
            "open_positions": self.open_positions,
            "closed_trades": self.closed_trades,
        }
        try:
            tmp = self.filepath + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(payload, f)
            os.replace(tmp, self.filepath)
            self._last_disk_save_ts = now_ts
        except Exception:
            pass

    def reset(self, starting_capital_inr: float = DEFAULT_PAPER_CAPITAL_INR, save_now: bool = True) -> None:
        with self.lock:
            cap = max(1000.0, safe_float(starting_capital_inr, DEFAULT_PAPER_CAPITAL_INR))
            self.algo_enabled = False
            self.starting_capital_inr = cap
            self.delta_cash_inr = round(cap * PAPER_DELTA_SPLIT, 2)
            self.shark_cash_inr = round(cap * PAPER_SHARK_SPLIT, 2)
            self.config = self._default_config()
            self.open_positions = []
            self.closed_trades = []
            if save_now:
                self._save_locked(force=True)

    def deposit_virtual_money(self, amount_inr: float, target: str = "shark") -> Dict[str, Any]:
        amt = safe_float(amount_inr, 0.0)
        if amt <= 0:
            raise ValueError("Deposit amount must be positive")
        tgt = (target or "shark").strip().lower()
        with self.lock:
            if tgt == "delta":
                self.delta_cash_inr = round(self.delta_cash_inr + amt, 2)
            elif tgt == "split":
                d_add = round(amt * PAPER_DELTA_SPLIT, 2)
                s_add = round(amt - d_add, 2)
                self.delta_cash_inr = round(self.delta_cash_inr + d_add, 2)
                self.shark_cash_inr = round(self.shark_cash_inr + s_add, 2)
            else:
                self.shark_cash_inr = round(self.shark_cash_inr + amt, 2)
            self.starting_capital_inr = round(self.starting_capital_inr + amt, 2)
            self._save_locked(force=True)
            return self._snapshot_locked()

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "assets", "min_return_pct", "max_open_trades", "liquidity_usage_pct",
                "min_qty", "max_alloc_pct", "delta_rate", "shark_rate", "fee_per_leg_usd",
                "mtm_mode", "disaster_hedge_enabled",
            ):
                if k in updates and updates[k] is not None:
                    if k in ("assets", "mtm_mode"):
                        self.config[k] = str(updates[k]).upper()
                    elif k == "disaster_hedge_enabled":
                        self.config[k] = bool(updates[k])
                    elif k == "max_open_trades":
                        self.config[k] = max(1, int(updates[k]))
                    else:
                        self.config[k] = safe_float(updates[k], self.config[k])
            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])
            self._save_locked(force=True)
            return dict(self.config)

    @staticmethod
    def _intrinsic_value(opt_type: str, strike: float, spot: float) -> float:
        if spot <= 0 or strike <= 0:
            return 0.0
        if opt_type == "CALL":
            return max(0.0, spot - strike)
        return max(0.0, strike - spot)

    def _compute_mtm(self, pos: Dict[str, Any], cur_d_bid: float, cur_b_ask: float, cur_d_mark: float = 0.0, cur_b_mark: float = 0.0) -> Tuple[float, float]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        mtm_mode = str(self.config.get("mtm_mode", "MARK")).upper()

        d_val = cur_d_mark if (mtm_mode == "MARK" and cur_d_mark > 0) else cur_d_bid
        b_val = cur_b_mark if (mtm_mode == "MARK" and cur_b_mark > 0) else cur_b_ask

        delta_mtm_inr = (d_val * qty * d_rate) - pos["buy_cost_inr"]
        if pos.get("short_decayed"):
            shark_mtm_inr = safe_float(pos.get("short_decay_pnl_inr"))
            shark_mtm_usd = safe_float(pos.get("short_decay_pnl_usd"))
        else:
            shark_mtm_inr = pos["sell_credit_inr"] - (b_val * qty * s_rate)
            shark_mtm_usd = (pos["entry_sell_usd"] - b_val) * qty

        mtm_inr = delta_mtm_inr + shark_mtm_inr
        mtm_usd = (d_val - pos["entry_buy_usd"]) * qty + shark_mtm_usd - (pos["fee_per_leg_usd"] * 2 * qty)
        return round(mtm_inr, 2), round(mtm_usd, 2)

    def _record_graph_point_locked(self, pos: Dict[str, Any], d_bid: float, b_ask: float, spot: float, force: bool = False) -> None:
        now_ts = time.time()
        last_ts = safe_float(pos.get("last_graph_ts"), 0.0)
        if not force and (now_ts - last_ts) < GRAPH_INTERVAL_SEC:
            return
        hist: List[Dict[str, Any]] = pos.setdefault("pnl_history", [])
        pt = {
            "ts": round(now_ts, 1),
            "time_ist": fmt_ist_hm(now_ts),
            "pnl_inr": round(safe_float(pos.get("unrealized_inr")), 2),
            "pnl_usd": round(safe_float(pos.get("unrealized_usd")), 2),
            "roi_pct": round(safe_float(pos.get("roi_pct")), 2),
            "delta_bid": round(d_bid, 2),
            "bybit_ask": round(b_ask, 2),
            "spot": round(spot, 2),
        }
        hist.append(pt)
        if len(hist) > 600:
            del hist[0 : len(hist) - 600]
        pos["last_graph_ts"] = now_ts

    def _open_trade_locked(self, row: Dict[str, Any], qty: float, source_mode: str = "AUTO") -> Optional[Dict[str, Any]]:
        if qty <= 0:
            return None
        d_rate = safe_float(self.config["delta_rate"], 85.0)
        s_rate = safe_float(self.config["shark_rate"], 102.0)
        fee_usd = safe_float(self.config["fee_per_leg_usd"], 1.5)
        spot_val = safe_float(row.get("spot"), 0.0)

        bd = compute_trade_breakdown(
            qty=qty,
            buy_price_usd=row["buy_price"],
            sell_price_usd=row["sell_price"],
            delta_rate=d_rate,
            shark_rate=s_rate,
            fee_per_leg_usd=fee_usd,
            spot_price=spot_val,
        )
        buy_cost_inr = bd["buy_total_inr"]
        sell_credit_inr = bd["sell_net_inr"]
        margin_locked_inr = bd["short_margin_inr"]

        if self.delta_cash_inr < buy_cost_inr or self.shark_cash_inr < margin_locked_inr:
            return None

        self.delta_cash_inr = round(self.delta_cash_inr - buy_cost_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr - margin_locked_inr, 2)

        now_ts = time.time()
        pos: Dict[str, Any] = {
            "id": str(uuid.uuid4())[:8],
            "asset": row["asset"],
            "type": row["type"],
            "strike": row["strike"],
            "expiry": row["expiry"],
            "delta_symbol": row["delta_symbol"],
            "bybit_symbol": row["bybit_symbol"],
            "qty": round(qty, 2),
            "delta_lots": round(qty * delta_multiplier(row["asset"]), 1),
            "cs_lots": round(qty, 2),
            "entry_buy_usd": row["buy_price"],
            "entry_sell_usd": row["sell_price"],
            "delta_rate": d_rate,
            "shark_rate": s_rate,
            "fee_per_leg_usd": fee_usd,
            "buy_cost_inr": buy_cost_inr,
            "sell_credit_inr": sell_credit_inr,
            "margin_locked_inr": margin_locked_inr,
            "traded_amount_inr": bd["traded_amount_inr"],
            "entry_spot": spot_val,
            "live_spot": spot_val,
            "short_decayed": False,
            "short_decay_pnl_inr": 0.0,
            "short_decay_pnl_usd": 0.0,
            "current_delta_bid": row["delta_bid"],
            "current_bybit_ask": row["bybit_ask"],
            "current_delta_mark": row["buy_price"],
            "current_bybit_mark": row["sell_price"],
            "unrealized_inr": 0.0,
            "unrealized_usd": 0.0,
            "roi_pct": 0.0,
            "opened_at": fmt_ist(now_ts),
            "opened_ts": now_ts,
            "last_graph_ts": 0.0,
            "pnl_history": [],
            "source_mode": source_mode,
        }
        init_inr, init_usd = self._compute_mtm(pos, row["delta_bid"], row["bybit_ask"], row["buy_price"], row["sell_price"])
        pos["unrealized_inr"] = init_inr
        pos["unrealized_usd"] = init_usd
        pos["roi_pct"] = round((init_inr / bd["traded_amount_inr"] * 100.0), 2) if bd["traded_amount_inr"] > 0 else 0.0
        self._record_graph_point_locked(pos, row["delta_bid"], row["bybit_ask"], spot_val, force=True)
        self.open_positions.append(pos)
        self._save_locked(force=True)
        return pos

    def _close_trade_locked(self, pos: Dict[str, Any], exit_delta_usd: float, exit_shark_usd: float, reason: str, exit_spot: float = 0.0) -> Dict[str, Any]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        fee_usd = pos["fee_per_leg_usd"]

        itm_fee_d = (exit_delta_usd * 0.0005) * qty if exit_delta_usd > 0 else 0.0
        exit_fee_d_usd = max(fee_usd * qty, itm_fee_d)
        delta_exit_inr = (exit_delta_usd * qty * d_rate) - (exit_fee_d_usd * d_rate)

        if pos.get("short_decayed"):
            shark_pnl_inr = safe_float(pos.get("short_decay_pnl_inr"))
            shark_pnl_usd = safe_float(pos.get("short_decay_pnl_usd"))
            exit_fee_s_usd = 0.0
        else:
            itm_fee_s = (exit_shark_usd * 0.0005) * qty if exit_shark_usd > 0 else 0.0
            exit_fee_s_usd = max(fee_usd * qty, itm_fee_s)
            shark_exit_cost_inr = (exit_shark_usd * qty * s_rate) + (exit_fee_s_usd * s_rate)
            shark_pnl_inr = pos["sell_credit_inr"] - shark_exit_cost_inr
            shark_pnl_usd = (pos["entry_sell_usd"] - exit_shark_usd) * qty - exit_fee_s_usd

        self.delta_cash_inr = round(self.delta_cash_inr + max(0.0, delta_exit_inr), 2)
        self.shark_cash_inr = round(self.shark_cash_inr + pos["margin_locked_inr"] + shark_pnl_inr, 2)

        realized_inr = round((delta_exit_inr - pos["buy_cost_inr"]) + shark_pnl_inr, 2)
        realized_usd = round(
            (exit_delta_usd - pos["entry_buy_usd"]) * qty
            + shark_pnl_usd
            - (fee_usd * 2 * qty) - exit_fee_d_usd,
            2,
        )
        traded_amt = safe_float(pos.get("traded_amount_inr"), pos["buy_cost_inr"] + pos["margin_locked_inr"])
        roi_pct = round((realized_inr / traded_amt * 100.0), 2) if traded_amt > 0 else 0.0

        pos["unrealized_inr"] = realized_inr
        pos["unrealized_usd"] = realized_usd
        pos["roi_pct"] = roi_pct
        self._record_graph_point_locked(pos, exit_delta_usd, exit_shark_usd, exit_spot or pos.get("live_spot", 0.0), force=True)

        closed = {
            "id": pos["id"],
            "asset": pos["asset"],
            "type": pos["type"],
            "strike": pos["strike"],
            "expiry": pos["expiry"],
            "qty": qty,
            "entry_buy_usd": pos["entry_buy_usd"],
            "entry_sell_usd": pos["entry_sell_usd"],
            "exit_delta_usd": round(exit_delta_usd, 2),
            "exit_shark_usd": round(exit_shark_usd, 2),
            "total_fees_usd": round((fee_usd * 2 * qty) + exit_fee_d_usd + exit_fee_s_usd, 2),
            "traded_amount_inr": round(traded_amt, 2),
            "realized_inr": realized_inr,
            "realized_usd": realized_usd,
            "roi_pct": roi_pct,
            "reason": reason,
            "opened_at": pos["opened_at"],
            "closed_at": fmt_ist(),
            "pnl_history": pos.get("pnl_history", []),
        }
        self.closed_trades.insert(0, closed)
        if len(self.closed_trades) > 500:
            del self.closed_trades[500:]
        self.open_positions = [p for p in self.open_positions if p["id"] != pos["id"]]
        self._save_locked(force=True)
        return closed

    def open_manual(self, row: Dict[str, Any], qty: float) -> Tuple[bool, str]:
        with self.lock:
            pos = self._open_trade_locked(row, qty, source_mode="MANUAL")
            if not pos:
                return False, "Insufficient virtual INR cash on Delta or CoinSwitch/Shark leg (or qty <= 0)."
            return True, f"Opened paper trade {pos['asset']} ${pos['strike']} {pos['type']} x{pos['qty']}"

    def close_manual(self, trade_id: str) -> Tuple[bool, str]:
        with self.lock:
            for pos in self.open_positions:
                if pos["id"] == trade_id:
                    self._close_trade_locked(
                        pos,
                        pos.get("current_delta_bid", pos["entry_buy_usd"]),
                        pos.get("current_bybit_ask", pos["entry_sell_usd"]),
                        "MANUAL_CLOSE",
                        pos.get("live_spot", 0.0),
                    )
                    return True, f"Closed paper trade {trade_id}"
            return False, "Trade ID not found."

    def process_tick(
        self,
        delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
        bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]],
        rows: List[Dict[str, Any]],
    ) -> None:
        now_dt_ist = now_ist()
        today_iso = now_dt_ist.strftime("%Y-%m-%d")

        with self.lock:
            for pos in list(self.open_positions):
                opt_code = "C" if pos["type"] == "CALL" else "P"
                key = (pos["asset"], opt_code, pos["expiry"], float(pos["strike"]))
                d = delta_map.get(key)
                b = bybit_map.get(key)

                cur_d_bid = d["bid"] if (d and d["bid"] > 0) else pos.get("current_delta_bid", pos["entry_buy_usd"])
                cur_b_ask = b["ask"] if (b and b["ask"] > 0) else pos.get("current_bybit_ask", pos["entry_sell_usd"])
                cur_d_mark = d["mark"] if (d and d["mark"] > 0) else cur_d_bid
                cur_b_mark = b["mark"] if (b and b["mark"] > 0) else cur_b_ask
                live_spot = (d["spot"] if d and d["spot"] > 0 else (b["spot"] if b and b["spot"] > 0 else pos.get("live_spot", 0.0)))

                pos["current_delta_bid"] = round(cur_d_bid, 2)
                pos["current_bybit_ask"] = round(cur_b_ask, 2)
                pos["current_delta_mark"] = round(cur_d_mark, 2)
                pos["current_bybit_mark"] = round(cur_b_mark, 2)
                pos["live_spot"] = round(live_spot, 2)

                # Stage 1: 1:30 PM IST (Bybit/CoinSwitch expiry decay) with spot > 0 guard
                if (not pos.get("short_decayed")) and live_spot > 0 and (today_iso > pos["expiry"] or (today_iso == pos["expiry"] and (now_dt_ist.hour, now_dt_ist.minute) >= (13, 30))):
                    intr = self._intrinsic_value(pos["type"], float(pos["strike"]), live_spot)
                    s_rate = pos["shark_rate"]
                    qty = pos["qty"]
                    settle_cost_inr = intr * qty * s_rate
                    pos["short_decayed"] = True
                    pos["short_decay_pnl_inr"] = round(pos["sell_credit_inr"] - settle_cost_inr, 2)
                    pos["short_decay_pnl_usd"] = round((pos["entry_sell_usd"] - intr) * qty, 2)

                # Stage 2: 5:30 PM IST (Delta expiry settlement) with spot > 0 guard
                if live_spot > 0 and (today_iso > pos["expiry"] or (today_iso == pos["expiry"] and (now_dt_ist.hour, now_dt_ist.minute) >= (17, 30))):
                    intr = self._intrinsic_value(pos["type"], float(pos["strike"]), live_spot)
                    self._close_trade_locked(pos, intr, intr, "EXPIRY_530PM_IST", live_spot)
                    continue

                mtm_inr, mtm_usd = self._compute_mtm(pos, cur_d_bid, cur_b_ask, cur_d_mark, cur_b_mark)
                pos["unrealized_inr"] = mtm_inr
                pos["unrealized_usd"] = mtm_usd
                traded_amt = safe_float(pos.get("traded_amount_inr"), pos["buy_cost_inr"] + pos["margin_locked_inr"])
                pos["roi_pct"] = round((mtm_inr / traded_amt * 100.0), 2) if traded_amt > 0 else 0.0
                self._record_graph_point_locked(pos, cur_d_bid, cur_b_ask, live_spot, force=False)

            if self.algo_enabled and len(self.open_positions) < int(self.config["max_open_trades"]):
                existing_keys = {(p["asset"], p["type"], p["strike"], p["expiry"]) for p in self.open_positions}
                cfg_asset = self.config["assets"]
                min_ret = safe_float(self.config["min_return_pct"], 50.0)
                liq_pct = safe_float(self.config["liquidity_usage_pct"], 50.0)
                min_qty = safe_float(self.config["min_qty"], 0.01)
                max_alloc_inr = self.starting_capital_inr * (safe_float(self.config["max_alloc_pct"], 20.0) / 100.0)
                d_rate = safe_float(self.config["delta_rate"], 85.0)
                s_rate = safe_float(self.config["shark_rate"], 102.0)
                fee_usd = safe_float(self.config["fee_per_leg_usd"], 1.5)

                for r in rows:
                    if len(self.open_positions) >= int(self.config["max_open_trades"]):
                        break
                    if cfg_asset != "ALL" and r["asset"] != cfg_asset:
                        continue
                    if r["return_pct"] < min_ret:
                        continue
                    k = (r["asset"], r["type"], r["strike"], r["expiry"])
                    if k in existing_keys:
                        continue
                    sizing = calculate_dynamic_trade_size(
                        asset=r["asset"],
                        delta_contracts_avail=r["delta_ask_size"],
                        bybit_units_avail=r["bybit_bid_size"],
                        buy_price_usd=r["buy_price"],
                        sell_price_usd=r["sell_price"],
                        liquidity_usage_pct=liq_pct,
                        min_qty=min_qty,
                        max_trade_inr=max_alloc_inr,
                        delta_rate=d_rate,
                        shark_rate=s_rate,
                        fee_per_leg_usd=fee_usd,
                        spot_price=safe_float(r.get("spot")),
                    )
                    if sizing["suggested_qty"] >= min_qty:
                        opened = self._open_trade_locked(r, sizing["suggested_qty"], source_mode="AUTO")
                        if opened:
                            existing_keys.add(k)

            self._save_locked(force=False)

    def _snapshot_locked(self) -> Dict[str, Any]:
        unrealized_inr = round(sum(safe_float(p.get("unrealized_inr")) for p in self.open_positions), 2)
        unrealized_usd = round(sum(safe_float(p.get("unrealized_usd")) for p in self.open_positions), 2)
        realized_inr = round(sum(safe_float(t.get("realized_inr")) for t in self.closed_trades), 2)
        realized_usd = round(sum(safe_float(t.get("realized_usd")) for t in self.closed_trades), 2)

        locked_buy_inr = sum(safe_float(p.get("buy_cost_inr")) for p in self.open_positions)
        locked_margin_inr = sum(safe_float(p.get("margin_locked_inr")) for p in self.open_positions)
        equity_inr = round(self.delta_cash_inr + self.shark_cash_inr + locked_buy_inr + locked_margin_inr + unrealized_inr, 2)

        d_rate = safe_float(self.config.get("delta_rate"), 85.0)
        s_rate = safe_float(self.config.get("shark_rate"), 102.0)
        avg_rate = (d_rate + s_rate) / 2.0

        return {
            "algo_enabled": self.algo_enabled,
            "starting_capital_inr": self.starting_capital_inr,
            "delta_cash_inr": self.delta_cash_inr,
            "shark_cash_inr": self.shark_cash_inr,
            "delta_cash_usd": round(self.delta_cash_inr / d_rate, 2) if d_rate > 0 else 0.0,
            "shark_cash_usd": round(self.shark_cash_inr / s_rate, 2) if s_rate > 0 else 0.0,
            "equity_inr": equity_inr,
            "equity_usd": round(equity_inr / avg_rate, 2) if avg_rate > 0 else 0.0,
            "unrealized_pnl_inr": unrealized_inr,
            "unrealized_pnl_usd": unrealized_usd,
            "realized_pnl_inr": realized_inr,
            "realized_pnl_usd": realized_usd,
            "config": dict(self.config),
            "open_positions": list(self.open_positions),
            "closed_trades": list(self.closed_trades),
        }

    def get_snapshot(self) -> Dict[str, Any]:
        with self.lock:
            return self._snapshot_locked()

    def export_csv(self) -> str:
        with self.lock:
            buf = io.StringIO()
            writer = csv.writer(buf)
            writer.writerow([
                "Status", "ID", "Asset", "Type", "Strike", "Expiry", "Qty",
                "Entry Buy ($)", "Entry Sell ($)", "Exit/Live Delta ($)", "Exit/Live Shark ($)",
                "Traded Amount (INR)", "P&L (USD)", "P&L (INR)", "ROI %", "Opened At", "Closed/Reason",
            ])
            for p in self.open_positions:
                writer.writerow([
                    "OPEN", p["id"], p["asset"], p["type"], p["strike"], p["expiry"], p["qty"],
                    p["entry_buy_usd"], p["entry_sell_usd"], p.get("current_delta_bid"), p.get("current_bybit_ask"),
                    p.get("traded_amount_inr", 0), p.get("unrealized_usd"), p.get("unrealized_inr"), p.get("roi_pct", 0),
                    p["opened_at"], p.get("source_mode", "AUTO"),
                ])
            for t in self.closed_trades:
                writer.writerow([
                    "CLOSED", t["id"], t["asset"], t["type"], t["strike"], t["expiry"], t["qty"],
                    t["entry_buy_usd"], t["entry_sell_usd"], t["exit_delta_usd"], t["exit_shark_usd"],
                    t.get("traded_amount_inr", 0), t["realized_usd"], t["realized_inr"], t.get("roi_pct", 0),
                    t["opened_at"], f"{t['closed_at']} ({t['reason']})",
                ])
            return buf.getvalue()


PAPER_ENGINE = PaperTradingEngine()

# ---------------------------------------------------------------------------
# Funding Rate Arbitrage Scanner & Paper Algo Engine (Delta <-> Bybit)
# ---------------------------------------------------------------------------
FUNDING_LEDGER_FILE = os.path.join(DATA_DIR, "funding_ledger.json")
DEFAULT_FUNDING_CAPITAL_INR = 1_000_000.0  # ₹10 Lakhs

DELTA_PERP_TAKER = 0.00059   # 0.05% + 18% GST
DELTA_PERP_MAKER = 0.000236  # 0.02% + 18% GST
BYBIT_PERP_TAKER = 0.00055   # 0.055%
BYBIT_PERP_MAKER = 0.00020   # 0.020%

ROUND_TRIP_TAKER_PCT = (DELTA_PERP_TAKER + BYBIT_PERP_TAKER) * 2.0 * 100.0  # 0.228%
ROUND_TRIP_MAKER_PCT = (DELTA_PERP_MAKER + BYBIT_PERP_MAKER) * 2.0 * 100.0  # 0.0872%

FUNDING_SPECS_CACHE: Dict[str, Any] = {"ts": 0.0, "delta_intervals": {}, "bybit_intervals": {}}
FUNDING_SPECS_LOCK = threading.Lock()

FUNDING_MARKET_CACHE: Dict[str, Any] = {"ts": 0.0, "rows": [], "errors": [], "bybit_count": 0, "delta_count": 0}
FUNDING_MARKET_LOCK = threading.Lock()


def normalize_perp_base(symbol: str, quote_suffixes: Tuple[str, ...]) -> Tuple[str, float]:
    s = symbol.strip().upper()
    for suf in quote_suffixes:
        if s.endswith(suf):
            s = s[: -len(suf)]
            break
    mult = 1.0
    if s.startswith("1000000"):
        s = s[7:]
        mult = 1_000_000.0
    elif s.startswith("100000"):
        s = s[6:]
        mult = 100_000.0
    elif s.startswith("10000"):
        s = s[5:]
        mult = 10_000.0
    elif s.startswith("1000"):
        s = s[4:]
        mult = 1000.0
    elif s.startswith("100"):
        s = s[3:]
        mult = 100.0
    elif s.startswith("K") and len(s) > 3 and s[1:] in ("PEPE", "SHIB", "BONK", "FLOKI", "LUNC", "NEIRO"):
        s = s[1:]
        mult = 1000.0
    return s, mult


def _refresh_funding_specs_if_needed() -> Tuple[Dict[str, float], Dict[str, float]]:
    now_ts = time.time()
    with FUNDING_SPECS_LOCK:
        if (now_ts - FUNDING_SPECS_CACHE["ts"]) < 900.0 and FUNDING_SPECS_CACHE["delta_intervals"]:
            return FUNDING_SPECS_CACHE["delta_intervals"], FUNDING_SPECS_CACHE["bybit_intervals"]

    delta_int: Dict[str, float] = {}
    bybit_int: Dict[str, float] = {}
    try:
        r = SESSION.get(DELTA_PRODUCTS_URL, params={"contract_types": "perpetual_futures"}, timeout=6.0)
        if r.status_code == 200:
            for item in (r.json() or {}).get("result", []):
                sym = str(item.get("symbol", "")).upper()
                fi = safe_float(item.get("funding_interval"), 0.0)
                if fi > 0:
                    # Delta funding_interval can be in hours or seconds
                    hrs = fi / 3600.0 if fi > 24 else fi
                    delta_int[sym] = hrs if hrs in (1.0, 4.0, 8.0) else 8.0
    except Exception:
        pass

    try:
        inst_url = derive_bybit_url("/v5/market/instruments-info")
        r2 = SESSION.get(inst_url, params={"category": "linear", "limit": "1000"}, timeout=6.0)
        if r2.status_code == 200:
            for item in ((r2.json() or {}).get("result") or {}).get("list", []):
                sym = str(item.get("symbol", "")).upper()
                fi_min = safe_float(item.get("fundingInterval"), 480.0)
                bybit_int[sym] = max(1.0, fi_min / 60.0)
    except Exception:
        pass

    with FUNDING_SPECS_LOCK:
        if delta_int:
            FUNDING_SPECS_CACHE["delta_intervals"] = delta_int
        if bybit_int:
            FUNDING_SPECS_CACHE["bybit_intervals"] = bybit_int
        FUNDING_SPECS_CACHE["ts"] = now_ts
        return FUNDING_SPECS_CACHE["delta_intervals"], FUNDING_SPECS_CACHE["bybit_intervals"]


def _next_settlement_sec(interval_hrs: float, next_funding_ms: float = 0.0) -> int:
    now_ts = time.time()
    if next_funding_ms > 0:
        nf_sec = next_funding_ms / 1000.0
        if nf_sec > now_ts:
            return int(nf_sec - now_ts)
    # IST anchors: 00:00, 08:00, 16:00 UTC == 05:30, 13:30, 21:30 IST
    period = max(1.0, interval_hrs) * 3600.0
    rem = period - (now_ts % period)
    return int(rem)


def fetch_funding_arbitrage_rows(force: bool = False, cache_ttl_sec: float = 5.0) -> Tuple[List[Dict[str, Any]], List[str], int, int]:
    now_ts = time.time()
    with FUNDING_MARKET_LOCK:
        if not force and FUNDING_MARKET_CACHE["rows"] and (now_ts - FUNDING_MARKET_CACHE["ts"]) < cache_ttl_sec:
            return (
                list(FUNDING_MARKET_CACHE["rows"]),
                list(FUNDING_MARKET_CACHE["errors"]),
                FUNDING_MARKET_CACHE["delta_count"],
                FUNDING_MARKET_CACHE["bybit_count"],
            )

    delta_int_map, bybit_int_map = _refresh_funding_specs_if_needed()
    errors: List[str] = []
    delta_perps: Dict[str, Dict[str, Any]] = {}
    bybit_perps: Dict[str, Dict[str, Any]] = {}

    def _get_delta() -> None:
        resp = SESSION.get(DELTA_TICKERS_URL, params={"contract_types": "perpetual_futures"}, timeout=6.0)
        resp.raise_for_status()
        for item in (resp.json() or {}).get("result", []):
            sym = str(item.get("symbol", "")).upper()
            if not sym.endswith("USD"):
                continue
            base, mult = normalize_perp_base(sym, ("USD",))
            quotes = item.get("quotes") or {}
            bid = safe_float(quotes.get("best_bid"))
            ask = safe_float(quotes.get("best_ask"))
            mark = safe_float(item.get("mark_price")) or ((bid + ask) / 2.0 if bid > 0 and ask > 0 else 0.0)
            if mark <= 0 and bid <= 0:
                continue
            fr_raw = safe_float(item.get("funding_rate"))
            # Delta funding_rate is in % (e.g. 0.01 = 0.01%) or decimal depending on endpoint;
            # /v2/tickers returns percentage string like "0.0100" for 0.01% -> check magnitude
            # Actually Delta /v2/tickers funding_rate is percentage (e.g. 0.01 means 0.01%), whereas Bybit is decimal (0.0001 = 0.01%)
            fr_pct = fr_raw if abs(fr_raw) > 0.005 else (fr_raw * 100.0 if abs(fr_raw) <= 0.005 and fr_raw != 0 else 0.0)
            # Wait: let's handle Delta cleanly: Delta v2/tickers funding_rate is already in % (e.g. "0.0100" = 0.01%)
            # Wait if funding_rate is 0.0025 (0.0025%) vs decimal 0.0001: Delta docs say funding_rate is percentage!
            fr_pct = fr_raw
            interval_h = delta_int_map.get(sym, 8.0)
            delta_perps[base] = {
                "symbol": sym,
                "base": base,
                "mult": mult,
                "bid": bid / mult if bid > 0 else 0.0,
                "ask": ask / mult if ask > 0 else 0.0,
                "mark": mark / mult,
                "fr_native_pct": fr_pct,
                "fr_8h_pct": fr_pct * (8.0 / interval_h),
                "interval_h": interval_h,
                "vol_usd": safe_float(item.get("turnover_usd")) or safe_float(item.get("volume")) * mark,
            }

    def _get_bybit() -> None:
        url = get_bybit_tickers_url()
        resp = SESSION.get(url, params={"category": "linear"}, timeout=6.0)
        resp.raise_for_status()
        payload = resp.json()
        if isinstance(payload, dict) and payload.get("retCode", 0) != 0:
            raise RuntimeError(f"Bybit linear retCode={payload.get('retCode')} {payload.get('retMsg')}")
        for item in ((payload or {}).get("result") or {}).get("list", []):
            sym = str(item.get("symbol", "")).upper()
            if not sym.endswith("USDT"):
                continue
            base, mult = normalize_perp_base(sym, ("USDT",))
            bid = safe_float(item.get("bid1Price"))
            ask = safe_float(item.get("ask1Price"))
            mark = safe_float(item.get("markPrice")) or ((bid + ask) / 2.0 if bid > 0 and ask > 0 else 0.0)
            if mark <= 0 and bid <= 0:
                continue
            fr_dec = safe_float(item.get("fundingRate"))
            fr_pct = fr_dec * 100.0  # Bybit fundingRate is decimal (0.0001 = 0.01%)
            interval_h = safe_float(item.get("fundingIntervalHour"), bybit_int_map.get(sym, 8.0))
            if interval_h <= 0:
                interval_h = 8.0
            bybit_perps[base] = {
                "symbol": sym,
                "base": base,
                "mult": mult,
                "bid": bid / mult if bid > 0 else 0.0,
                "ask": ask / mult if ask > 0 else 0.0,
                "mark": mark / mult,
                "fr_native_pct": fr_pct,
                "fr_8h_pct": fr_pct * (8.0 / interval_h),
                "interval_h": interval_h,
                "next_funding_ms": safe_float(item.get("nextFundingTime")),
                "vol_usd": safe_float(item.get("turnover24h")),
            }

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_d = pool.submit(_get_delta)
        f_b = pool.submit(_get_bybit)
        try:
            f_d.result()
        except Exception as exc:
            errors.append(f"Delta Perp Error: {exc}")
        try:
            f_b.result()
        except Exception as exc:
            errors.append(f"Bybit Perp Error: {exc}")

    rows: List[Dict[str, Any]] = []
    common_bases = set(delta_perps.keys()) & set(bybit_perps.keys())
    for base in common_bases:
        d = delta_perps[base]
        b = bybit_perps[base]
        if d["bid"] <= 0 or d["ask"] <= 0 or b["bid"] <= 0 or b["ask"] <= 0:
            continue

        # Option A: Long Delta, Short Bybit -> earn (-delta_8h) + (+bybit_8h)
        spread_long_d = b["fr_8h_pct"] - d["fr_8h_pct"]
        # Option B: Short Delta, Long Bybit -> earn (+delta_8h) + (-bybit_8h)
        spread_short_d = d["fr_8h_pct"] - b["fr_8h_pct"]

        if spread_long_d >= spread_short_d:
            long_ex, short_ex = "Delta", "Bybit"
            long_sym, short_sym = d["symbol"], b["symbol"]
            long_ask, short_bid = d["ask"], b["bid"]
            long_bid, short_ask = d["bid"], b["ask"]
            spread_8h_pct = spread_long_d
        else:
            long_ex, short_ex = "Bybit", "Delta"
            long_sym, short_sym = b["symbol"], d["symbol"]
            long_ask, short_bid = b["ask"], d["bid"]
            long_bid, short_ask = b["bid"], d["ask"]
            spread_8h_pct = spread_short_d

        basis_pct = ((short_bid - long_ask) / long_ask * 100.0) if long_ask > 0 else 0.0
        apr_pct = spread_8h_pct * 3.0 * 365.0
        be_taker_hrs = (ROUND_TRIP_TAKER_PCT / spread_8h_pct * 8.0) if spread_8h_pct > 0.0001 else 9999.0
        be_maker_hrs = (ROUND_TRIP_MAKER_PCT / spread_8h_pct * 8.0) if spread_8h_pct > 0.0001 else 9999.0

        min_interval = min(d["interval_h"], b["interval_h"])
        next_sec = _next_settlement_sec(min_interval, b.get("next_funding_ms", 0.0))

        rows.append({
            "base": base,
            "delta_symbol": d["symbol"],
            "bybit_symbol": b["symbol"],
            "long_ex": long_ex,
            "short_ex": short_ex,
            "long_sym": long_sym,
            "short_sym": short_sym,
            "delta_fr_native": round(d["fr_native_pct"], 4),
            "delta_fr_8h": round(d["fr_8h_pct"], 4),
            "delta_interval_h": int(d["interval_h"]),
            "bybit_fr_native": round(b["fr_native_pct"], 4),
            "bybit_fr_8h": round(b["fr_8h_pct"], 4),
            "bybit_interval_h": int(b["interval_h"]),
            "spread_8h_pct": round(spread_8h_pct, 4),
            "apr_pct": round(apr_pct, 1),
            "basis_pct": round(basis_pct, 4),
            "long_ask": long_ask,
            "short_bid": short_bid,
            "long_bid": long_bid,
            "short_ask": short_ask,
            "be_taker_hrs": round(be_taker_hrs, 1),
            "be_maker_hrs": round(be_maker_hrs, 1),
            "next_settle_sec": next_sec,
            "min_interval_h": int(min_interval),
            "min_vol_usd": round(min(d["vol_usd"], b["vol_usd"]), 0),
        })

    rows.sort(key=lambda x: x["spread_8h_pct"], reverse=True)
    with FUNDING_MARKET_LOCK:
        FUNDING_MARKET_CACHE["ts"] = now_ts
        FUNDING_MARKET_CACHE["rows"] = rows
        FUNDING_MARKET_CACHE["errors"] = errors
        FUNDING_MARKET_CACHE["delta_count"] = len(delta_perps)
        FUNDING_MARKET_CACHE["bybit_count"] = len(bybit_perps)
    return rows, errors, len(delta_perps), len(bybit_perps)


class FundingPaperEngine:
    def __init__(self, filepath: str = FUNDING_LEDGER_FILE) -> None:
        self.filepath = filepath
        self.lock = threading.Lock()
        self._last_save_ts = 0.0
        self._last_portfolio_graph_ts = 0.0
        self.algo_enabled = False
        self.starting_capital_inr = DEFAULT_FUNDING_CAPITAL_INR
        self.delta_cash_inr = round(DEFAULT_FUNDING_CAPITAL_INR / 2.0, 2)
        self.bybit_cash_inr = round(DEFAULT_FUNDING_CAPITAL_INR / 2.0, 2)
        self.config: Dict[str, Any] = self._default_config()
        self.strategies: Dict[str, Dict[str, Any]] = self._default_strategies()
        self.open_positions: List[Dict[str, Any]] = []
        self.closed_trades: List[Dict[str, Any]] = []
        self.portfolio_history: List[Dict[str, Any]] = []
        if not self._load_locked():
            self.reset(DEFAULT_FUNDING_CAPITAL_INR, save_now=False)

    @staticmethod
    def _default_config() -> Dict[str, Any]:
        return {
            "delta_rate": 85.0,
            "bybit_rate": 102.0,
            "fee_mode": "MAKER",  # MAKER or TAKER
            "top_n_live": 10,     # 10, 20, or 50
            "scan_interval_sec": 5,  # 5 or 10
            "min_vol_usd": 500000.0,
            "max_open_trades": 6,
            "flip_exit_enabled": True,
        }

    @staticmethod
    def _default_strategies() -> Dict[str, Dict[str, Any]]:
        return {
            "Sniper (Quick Exit)": {
                "enabled": True,
                "min_spread_8h_pct": 0.50,
                "leverage": 10.0,
                "max_trades": 2,
                "alloc_pct": 15.0,
                "entry_window_sec": 180,
                "auto_exit_after_settle": True,
                "description": "Enters 1–180s before funding settlement on extreme spreads (≥0.50%) with higher leverage and exits right after payout.",
                "risk_note": "High slippage/liquidation risk at >10x. Use Maker limit orders when possible.",
            },
            "Long-Term Carry": {
                "enabled": True,
                "min_spread_8h_pct": 0.03,
                "leverage": 3.0,
                "max_trades": 3,
                "alloc_pct": 20.0,
                "entry_window_sec": 28800,
                "auto_exit_after_settle": False,
                "description": "Holds steady spreads (≥0.03%/8h) across multiple settlements at moderate leverage (3x–5x) to minimize trading fees.",
                "risk_note": "Low stress. Exits automatically if spread flips negative.",
            },
            "Basis-Adjusted Entry": {
                "enabled": True,
                "min_spread_8h_pct": 0.03,
                "min_basis_pct": 0.05,
                "leverage": 4.0,
                "max_trades": 2,
                "alloc_pct": 15.0,
                "entry_window_sec": 28800,
                "auto_exit_after_settle": False,
                "description": "Enters only when Short Bid > Long Ask (+0.05% basis) so Day-0 price edge pays off your entry/exit fees immediately.",
                "risk_note": "Best risk-reward entry; fewer trades but highest net win rate.",
            },
            "1h / 4h Compound": {
                "enabled": True,
                "min_spread_8h_pct": 0.04,
                "leverage": 4.0,
                "max_trades": 2,
                "alloc_pct": 15.0,
                "entry_window_sec": 14400,
                "auto_exit_after_settle": False,
                "description": "Targets fast-settling 1h or 4h perpetual contracts that compound funding payouts 6×–24× per day.",
                "risk_note": "Requires watching funding flips since 1h rates change rapidly.",
            },
        }

    def _load_locked(self) -> bool:
        if not os.path.exists(self.filepath):
            return False
        try:
            with open(self.filepath, "r", encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                return False
            self.algo_enabled = bool(data.get("algo_enabled", False))
            self.starting_capital_inr = safe_float(data.get("starting_capital_inr"), DEFAULT_FUNDING_CAPITAL_INR)
            self.delta_cash_inr = safe_float(data.get("delta_cash_inr"), self.starting_capital_inr / 2.0)
            self.bybit_cash_inr = safe_float(data.get("bybit_cash_inr"), self.starting_capital_inr / 2.0)
            cfg = self._default_config()
            cfg.update(data.get("config") or {})
            self.config = cfg
            strats = self._default_strategies()
            for k, v in (data.get("strategies") or {}).items():
                if k in strats and isinstance(v, dict):
                    strats[k].update(v)
            self.strategies = strats
            self.open_positions = list(data.get("open_positions") or [])
            self.closed_trades = list(data.get("closed_trades") or [])
            self.portfolio_history = list(data.get("portfolio_history") or [])
            return True
        except Exception:
            return False

    def _save_locked(self, force: bool = False) -> None:
        now_ts = time.time()
        if not force and (now_ts - self._last_save_ts) < 300.0:
            return
        payload = {
            "algo_enabled": self.algo_enabled,
            "starting_capital_inr": self.starting_capital_inr,
            "delta_cash_inr": self.delta_cash_inr,
            "bybit_cash_inr": self.bybit_cash_inr,
            "config": self.config,
            "strategies": self.strategies,
            "open_positions": self.open_positions,
            "closed_trades": self.closed_trades,
            "portfolio_history": self.portfolio_history[-400:],
        }
        try:
            tmp = self.filepath + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(payload, f)
            os.replace(tmp, self.filepath)
            self._last_save_ts = now_ts
        except Exception:
            pass

    def reset(self, capital_inr: float = DEFAULT_FUNDING_CAPITAL_INR, save_now: bool = True) -> None:
        with self.lock:
            cap = max(10000.0, safe_float(capital_inr, DEFAULT_FUNDING_CAPITAL_INR))
            self.algo_enabled = False
            self.starting_capital_inr = cap
            self.delta_cash_inr = round(cap / 2.0, 2)
            self.bybit_cash_inr = round(cap / 2.0, 2)
            self.config = self._default_config()
            self.strategies = self._default_strategies()
            self.open_positions = []
            self.closed_trades = []
            self.portfolio_history = []
            if save_now:
                self._save_locked(force=True)

    def deposit_virtual_money(self, amount_inr: float, target: str = "split") -> Dict[str, Any]:
        amt = safe_float(amount_inr, 0.0)
        if amt <= 0:
            raise ValueError("Deposit amount must be positive")
        tgt = (target or "split").strip().lower()
        with self.lock:
            if tgt == "delta":
                self.delta_cash_inr = round(self.delta_cash_inr + amt, 2)
            elif tgt == "bybit":
                self.bybit_cash_inr = round(self.bybit_cash_inr + amt, 2)
            else:
                half = round(amt / 2.0, 2)
                self.delta_cash_inr = round(self.delta_cash_inr + half, 2)
                self.bybit_cash_inr = round(self.bybit_cash_inr + (amt - half), 2)
            self.starting_capital_inr = round(self.starting_capital_inr + amt, 2)
            self._save_locked(force=True)
            return self._snapshot_locked()

    def update_config(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            if "algo_enabled" in payload:
                self.algo_enabled = bool(payload["algo_enabled"])
            cfg = payload.get("config") or payload
            for k in ("delta_rate", "bybit_rate", "min_vol_usd"):
                if k in cfg and cfg[k] is not None:
                    self.config[k] = safe_float(cfg[k], self.config[k])
            for k in ("top_n_live", "scan_interval_sec", "max_open_trades"):
                if k in cfg and cfg[k] is not None:
                    self.config[k] = max(1, safe_int(cfg[k], self.config[k]))
            if "fee_mode" in cfg and cfg["fee_mode"]:
                self.config["fee_mode"] = str(cfg["fee_mode"]).upper()
            if "flip_exit_enabled" in cfg:
                self.config["flip_exit_enabled"] = bool(cfg["flip_exit_enabled"])

            if isinstance(payload.get("strategies"), dict):
                for sname, supd in payload["strategies"].items():
                    if sname in self.strategies and isinstance(supd, dict):
                        for sk, sv in supd.items():
                            if sk in ("enabled", "auto_exit_after_settle"):
                                self.strategies[sname][sk] = bool(sv)
                            elif sk in ("max_trades", "entry_window_sec"):
                                self.strategies[sname][sk] = max(1, safe_int(sv, self.strategies[sname].get(sk, 1)))
                            elif sk in ("min_spread_8h_pct", "leverage", "alloc_pct", "min_basis_pct"):
                                self.strategies[sname][sk] = safe_float(sv, self.strategies[sname].get(sk, 1.0))
            self._save_locked(force=True)
            return self._snapshot_locked()

    def _fee_rates(self) -> Tuple[float, float]:
        if str(self.config.get("fee_mode", "MAKER")).upper() == "TAKER":
            return DELTA_PERP_TAKER, BYBIT_PERP_TAKER
        return DELTA_PERP_MAKER, BYBIT_PERP_MAKER

    def _open_trade_locked(self, row: Dict[str, Any], strategy_name: str, leverage: float, alloc_pct: float) -> Optional[Dict[str, Any]]:
        d_rate = safe_float(self.config.get("delta_rate"), 85.0)
        b_rate = safe_float(self.config.get("bybit_rate"), 102.0)
        lev = max(1.0, min(20.0, leverage))
        margin_total_inr = self.starting_capital_inr * (max(1.0, min(50.0, alloc_pct)) / 100.0)
        margin_per_leg_inr = round(margin_total_inr / 2.0, 2)

        if self.delta_cash_inr < margin_per_leg_inr or self.bybit_cash_inr < margin_per_leg_inr:
            return None

        notional_d_usd = (margin_per_leg_inr / d_rate) * lev
        notional_b_usd = (margin_per_leg_inr / b_rate) * lev
        notional_usd = round(min(notional_d_usd, notional_b_usd), 2)
        if notional_usd < 10.0:
            return None

        d_fee_r, b_fee_r = self._fee_rates()
        entry_fee_d_inr = round(notional_usd * d_fee_r * d_rate, 2)
        entry_fee_b_inr = round(notional_usd * b_fee_r * b_rate, 2)
        entry_fees_inr = round(entry_fee_d_inr + entry_fee_b_inr, 2)

        self.delta_cash_inr = round(self.delta_cash_inr - margin_per_leg_inr - entry_fee_d_inr, 2)
        self.bybit_cash_inr = round(self.bybit_cash_inr - margin_per_leg_inr - entry_fee_b_inr, 2)

        now_ts = time.time()
        pos: Dict[str, Any] = {
            "id": str(uuid.uuid4())[:8],
            "base": row["base"],
            "strategy_name": strategy_name,
            "long_ex": row["long_ex"],
            "short_ex": row["short_ex"],
            "long_sym": row["long_sym"],
            "short_sym": row["short_sym"],
            "leverage": lev,
            "notional_usd": notional_usd,
            "margin_delta_inr": margin_per_leg_inr,
            "margin_bybit_inr": margin_per_leg_inr,
            "margin_total_inr": round(margin_per_leg_inr * 2.0, 2),
            "entry_long_ask": row["long_ask"],
            "entry_short_bid": row["short_bid"],
            "live_long_bid": row["long_bid"],
            "live_short_ask": row["short_ask"],
            "entry_basis_pct": row["basis_pct"],
            "entry_spread_8h_pct": row["spread_8h_pct"],
            "live_spread_8h_pct": row["spread_8h_pct"],
            "min_interval_h": row["min_interval_h"],
            "settlements_count": 0,
            "funding_collected_inr": 0.0,
            "basis_pnl_inr": 0.0,
            "fees_inr": entry_fees_inr,
            "net_pnl_inr": round(-entry_fees_inr, 2),
            "roi_pct": round(-entry_fees_inr / (margin_per_leg_inr * 2.0) * 100.0, 2),
            "opened_at": fmt_ist(now_ts),
            "opened_ts": now_ts,
            "last_settle_bucket": int(now_ts // (max(1, row["min_interval_h"]) * 3600)),
            "last_graph_ts": now_ts,
            "pnl_history": [{
                "ts": round(now_ts, 1),
                "time_ist": fmt_ist_hm(now_ts),
                "net_pnl_inr": round(-entry_fees_inr, 2),
                "funding_inr": 0.0,
                "basis_inr": 0.0,
                "long_price": row["long_ask"],
                "short_price": row["short_bid"],
            }],
        }
        self.open_positions.append(pos)
        self._save_locked(force=True)
        return pos

    def _close_trade_locked(self, pos: Dict[str, Any], reason: str) -> Dict[str, Any]:
        d_rate = safe_float(self.config.get("delta_rate"), 85.0)
        b_rate = safe_float(self.config.get("bybit_rate"), 102.0)
        d_fee_r, b_fee_r = self._fee_rates()
        exit_fee_d_inr = round(pos["notional_usd"] * d_fee_r * d_rate, 2)
        exit_fee_b_inr = round(pos["notional_usd"] * b_fee_r * b_rate, 2)
        total_fees = round(pos["fees_inr"] + exit_fee_d_inr + exit_fee_b_inr, 2)

        net_pnl_inr = round(pos["funding_collected_inr"] + pos["basis_pnl_inr"] - total_fees, 2)
        roi_pct = round((net_pnl_inr / pos["margin_total_inr"] * 100.0), 2) if pos["margin_total_inr"] > 0 else 0.0

        # Return margins + P&L split proportionally
        half_pnl = net_pnl_inr / 2.0
        self.delta_cash_inr = round(self.delta_cash_inr + pos["margin_delta_inr"] + half_pnl - exit_fee_d_inr, 2)
        self.bybit_cash_inr = round(self.bybit_cash_inr + pos["margin_bybit_inr"] + half_pnl - exit_fee_b_inr, 2)

        now_ts = time.time()
        pos["pnl_history"].append({
            "ts": round(now_ts, 1),
            "time_ist": fmt_ist_hm(now_ts),
            "net_pnl_inr": net_pnl_inr,
            "funding_inr": pos["funding_collected_inr"],
            "basis_inr": pos["basis_pnl_inr"],
            "long_price": pos["live_long_bid"],
            "short_price": pos["live_short_ask"],
        })

        closed = {
            "id": pos["id"],
            "base": pos["base"],
            "strategy_name": pos["strategy_name"],
            "long_ex": pos["long_ex"],
            "short_ex": pos["short_ex"],
            "leverage": pos["leverage"],
            "notional_usd": pos["notional_usd"],
            "margin_total_inr": pos["margin_total_inr"],
            "settlements_count": pos["settlements_count"],
            "funding_collected_inr": pos["funding_collected_inr"],
            "basis_pnl_inr": pos["basis_pnl_inr"],
            "fees_inr": total_fees,
            "net_pnl_inr": net_pnl_inr,
            "roi_pct": roi_pct,
            "reason": reason,
            "opened_at": pos["opened_at"],
            "closed_at": fmt_ist(now_ts),
            "pnl_history": pos["pnl_history"],
        }
        self.closed_trades.insert(0, closed)
        if len(self.closed_trades) > 500:
            del self.closed_trades[500:]
        self.open_positions = [p for p in self.open_positions if p["id"] != pos["id"]]
        self._save_locked(force=True)
        return closed

    def open_manual(self, row: Dict[str, Any], strategy_name: str = "Manual Trade", leverage: float = 3.0, alloc_pct: float = 15.0) -> Tuple[bool, str]:
        with self.lock:
            pos = self._open_trade_locked(row, strategy_name, leverage, alloc_pct)
            if not pos:
                return False, "Insufficient virtual INR cash on Delta or Bybit."
            return True, f"Opened {pos['base']} ({pos['strategy_name']}) x{pos['leverage']}"

    def close_manual(self, trade_id: str) -> Tuple[bool, str]:
        with self.lock:
            for pos in self.open_positions:
                if pos["id"] == trade_id:
                    self._close_trade_locked(pos, "MANUAL_CLOSE")
                    return True, f"Closed {trade_id}"
            return False, "Trade ID not found"

    def process_tick(self, rows: List[Dict[str, Any]]) -> None:
        now_ts = time.time()
        row_map = {r["base"]: r for r in rows}
        with self.lock:
            d_rate = safe_float(self.config.get("delta_rate"), 85.0)
            b_rate = safe_float(self.config.get("bybit_rate"), 102.0)
            avg_rate = (d_rate + b_rate) / 2.0

            for pos in list(self.open_positions):
                r = row_map.get(pos["base"])
                if r:
                    pos["live_long_bid"] = r["long_bid"]
                    pos["live_short_ask"] = r["short_ask"]
                    pos["live_spread_8h_pct"] = r["spread_8h_pct"]

                    # Basis P&L from price convergence
                    long_ret = (r["long_bid"] - pos["entry_long_ask"]) / pos["entry_long_ask"] if pos["entry_long_ask"] > 0 else 0.0
                    short_ret = (pos["entry_short_bid"] - r["short_ask"]) / pos["entry_short_bid"] if pos["entry_short_bid"] > 0 else 0.0
                    pos["basis_pnl_inr"] = round((long_ret + short_ret) * pos["notional_usd"] * avg_rate, 2)

                    # Settlement check
                    bucket_sec = max(1, safe_int(pos.get("min_interval_h"), 8)) * 3600
                    cur_bucket = int(now_ts // bucket_sec)
                    if cur_bucket > safe_int(pos.get("last_settle_bucket"), cur_bucket):
                        pos["last_settle_bucket"] = cur_bucket
                        pos["settlements_count"] += 1
                        # Payout based on native interval share of 8h spread
                        payout_pct = (r["spread_8h_pct"] * (pos["min_interval_h"] / 8.0)) / 100.0
                        payout_inr = round(pos["notional_usd"] * payout_pct * avg_rate, 2)
                        pos["funding_collected_inr"] = round(pos["funding_collected_inr"] + payout_inr, 2)

                        strat_cfg = self.strategies.get(pos["strategy_name"]) or {}
                        if strat_cfg.get("auto_exit_after_settle"):
                            self._close_trade_locked(pos, "SNIPER_POST_SETTLE")
                            continue

                    # Flip exit guard
                    if self.config.get("flip_exit_enabled") and r["spread_8h_pct"] < -0.02 and pos["settlements_count"] >= 1:
                        self._close_trade_locked(pos, "SPREAD_FLIP_EXIT")
                        continue

                pos["net_pnl_inr"] = round(pos["funding_collected_inr"] + pos["basis_pnl_inr"] - pos["fees_inr"], 2)
                pos["roi_pct"] = round((pos["net_pnl_inr"] / pos["margin_total_inr"] * 100.0), 2) if pos["margin_total_inr"] > 0 else 0.0

                if (now_ts - safe_float(pos.get("last_graph_ts"), 0.0)) >= 300.0:
                    pos["last_graph_ts"] = now_ts
                    pos["pnl_history"].append({
                        "ts": round(now_ts, 1),
                        "time_ist": fmt_ist_hm(now_ts),
                        "net_pnl_inr": pos["net_pnl_inr"],
                        "funding_inr": pos["funding_collected_inr"],
                        "basis_inr": pos["basis_pnl_inr"],
                        "long_price": pos["live_long_bid"],
                        "short_price": pos["live_short_ask"],
                    })
                    if len(pos["pnl_history"]) > 400:
                        del pos["pnl_history"][0 : len(pos["pnl_history"]) - 400]

            # Auto-enter trades for enabled strategies
            if self.algo_enabled and len(self.open_positions) < safe_int(self.config.get("max_open_trades"), 6):
                open_bases = {p["base"] for p in self.open_positions}
                min_vol = safe_float(self.config.get("min_vol_usd"), 500000.0)

                for sname, scfg in self.strategies.items():
                    if not scfg.get("enabled"):
                        continue
                    active_for_strat = sum(1 for p in self.open_positions if p["strategy_name"] == sname)
                    if active_for_strat >= safe_int(scfg.get("max_trades"), 2):
                        continue

                    for r in rows:
                        if len(self.open_positions) >= safe_int(self.config.get("max_open_trades"), 6):
                            break
                        if active_for_strat >= safe_int(scfg.get("max_trades"), 2):
                            break
                        if r["base"] in open_bases or r["min_vol_usd"] < min_vol:
                            continue
                        if r["spread_8h_pct"] < safe_float(scfg.get("min_spread_8h_pct"), 0.03):
                            continue
                        if r["next_settle_sec"] > safe_int(scfg.get("entry_window_sec"), 28800):
                            continue
                        if sname == "Basis-Adjusted Entry" and r["basis_pct"] < safe_float(scfg.get("min_basis_pct"), 0.05):
                            continue
                        if sname == "1h / 4h Compound" and r["min_interval_h"] not in (1, 4):
                            continue

                        opened = self._open_trade_locked(
                            r,
                            strategy_name=sname,
                            leverage=safe_float(scfg.get("leverage"), 3.0),
                            alloc_pct=safe_float(scfg.get("alloc_pct"), 15.0),
                        )
                        if opened:
                            open_bases.add(r["base"])
                            active_for_strat += 1

            # Record portfolio 5-min curve
            if (now_ts - self._last_portfolio_graph_ts) >= 300.0 or not self.portfolio_history:
                self._last_portfolio_graph_ts = now_ts
                snap = self._snapshot_locked()
                self.portfolio_history.append({
                    "ts": round(now_ts, 1),
                    "time_ist": fmt_ist_hm(now_ts),
                    "equity_inr": snap["equity_inr"],
                    "funding_inr": snap["total_funding_inr"],
                    "net_pnl_inr": snap["total_pnl_inr"],
                })
                if len(self.portfolio_history) > 400:
                    del self.portfolio_history[0 : len(self.portfolio_history) - 400]

            self._save_locked(force=False)

    def _snapshot_locked(self) -> Dict[str, Any]:
        un_pnl = round(sum(safe_float(p.get("net_pnl_inr")) for p in self.open_positions), 2)
        re_pnl = round(sum(safe_float(t.get("net_pnl_inr")) for t in self.closed_trades), 2)
        locked_margin = round(sum(safe_float(p.get("margin_total_inr")) for p in self.open_positions), 2)
        total_funding = round(
            sum(safe_float(p.get("funding_collected_inr")) for p in self.open_positions)
            + sum(safe_float(t.get("funding_collected_inr")) for t in self.closed_trades),
            2,
        )
        equity_inr = round(self.delta_cash_inr + self.bybit_cash_inr + locked_margin + un_pnl, 2)

        # Per-strategy performance breakdown
        strat_perf: Dict[str, Dict[str, Any]] = {}
        for sname in list(self.strategies.keys()) + ["Manual Trade"]:
            strat_perf[sname] = {"trades": 0, "wins": 0, "funding_inr": 0.0, "net_pnl_inr": 0.0}
        for p in self.open_positions:
            sn = p.get("strategy_name", "Manual Trade")
            sp = strat_perf.setdefault(sn, {"trades": 0, "wins": 0, "funding_inr": 0.0, "net_pnl_inr": 0.0})
            sp["trades"] += 1
            sp["funding_inr"] = round(sp["funding_inr"] + safe_float(p.get("funding_collected_inr")), 2)
            sp["net_pnl_inr"] = round(sp["net_pnl_inr"] + safe_float(p.get("net_pnl_inr")), 2)
            if safe_float(p.get("net_pnl_inr")) > 0:
                sp["wins"] += 1
        for t in self.closed_trades:
            sn = t.get("strategy_name", "Manual Trade")
            sp = strat_perf.setdefault(sn, {"trades": 0, "wins": 0, "funding_inr": 0.0, "net_pnl_inr": 0.0})
            sp["trades"] += 1
            sp["funding_inr"] = round(sp["funding_inr"] + safe_float(t.get("funding_collected_inr")), 2)
            sp["net_pnl_inr"] = round(sp["net_pnl_inr"] + safe_float(t.get("net_pnl_inr")), 2)
            if safe_float(t.get("net_pnl_inr")) > 0:
                sp["wins"] += 1

        return {
            "algo_enabled": self.algo_enabled,
            "starting_capital_inr": self.starting_capital_inr,
            "delta_cash_inr": self.delta_cash_inr,
            "bybit_cash_inr": self.bybit_cash_inr,
            "equity_inr": equity_inr,
            "unrealized_pnl_inr": un_pnl,
            "realized_pnl_inr": re_pnl,
            "total_pnl_inr": round(un_pnl + re_pnl, 2),
            "total_funding_inr": total_funding,
            "config": dict(self.config),
            "strategies": self.strategies,
            "strategy_perf": strat_perf,
            "open_positions": list(self.open_positions),
            "closed_trades": list(self.closed_trades),
            "portfolio_history": list(self.portfolio_history),
        }

    def get_snapshot(self) -> Dict[str, Any]:
        with self.lock:
            return self._snapshot_locked()


FUNDING_ENGINE = FundingPaperEngine()

# ---------------------------------------------------------------------------
# Live Algo Trading PIN Vault & Execution Controls (/live)
# ---------------------------------------------------------------------------
LIVE_VAULT_FILE = os.path.join(DATA_DIR, "live_vault.json")


class LiveTradingVault:
    def __init__(self, filepath: str = LIVE_VAULT_FILE) -> None:
        self.filepath = filepath
        self.lock = threading.Lock()
        self.pin_hash = hashlib.sha256(b"1234").hexdigest()  # Default PIN: 1234
        self.active_tokens: Dict[str, float] = {}
        self.keys: Dict[str, str] = {
            "delta_api_key": "",
            "delta_api_secret": "",
            "bybit_api_key": "",
            "bybit_api_secret": "",
        }
        self.settings: Dict[str, Any] = {
            "options_live_enabled": False,
            "funding_live_enabled": False,
            "max_live_trades": 2,
            "max_capital_per_trade_inr": 25000.0,
            "dry_run_only": True,
            "kill_switch_tripped": False,
        }
        self.logs: List[Dict[str, Any]] = []
        self._load_locked()

    def _load_locked(self) -> None:
        if not os.path.exists(self.filepath):
            return
        try:
            with open(self.filepath, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                if data.get("pin_hash"):
                    self.pin_hash = str(data["pin_hash"])
                if isinstance(data.get("keys"), dict):
                    self.keys.update(data["keys"])
                if isinstance(data.get("settings"), dict):
                    self.settings.update(data["settings"])
                if isinstance(data.get("logs"), list):
                    self.logs = data["logs"][:200]
        except Exception:
            pass

    def _save_locked(self) -> None:
        payload = {
            "pin_hash": self.pin_hash,
            "keys": self.keys,
            "settings": self.settings,
            "logs": self.logs[:200],
        }
        try:
            tmp = self.filepath + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(payload, f)
            os.replace(tmp, self.filepath)
        except Exception:
            pass

    @staticmethod
    def _mask(val: str) -> str:
        if not val:
            return ""
        if len(val) <= 6:
            return "*" * len(val)
        return val[:3] + "*" * (len(val) - 6) + val[-3:]

    def unlock(self, pin: str) -> Optional[str]:
        h = hashlib.sha256((pin or "").encode("utf-8")).hexdigest()
        with self.lock:
            if not hmac.compare_digest(h, self.pin_hash):
                return None
            tok = secrets.token_hex(24)
            self.active_tokens[tok] = time.time() + 3600.0
            return tok

    def is_valid_token(self, token: Optional[str]) -> bool:
        if not token:
            return False
        with self.lock:
            exp = self.active_tokens.get(token)
            if not exp or exp < time.time():
                self.active_tokens.pop(token, None)
                return False
            return True

    def change_pin(self, old_pin: str, new_pin: str) -> Tuple[bool, str]:
        if not new_pin or len(new_pin.strip()) < 4:
            return False, "New PIN must be at least 4 characters."
        old_h = hashlib.sha256((old_pin or "").encode("utf-8")).hexdigest()
        with self.lock:
            if not hmac.compare_digest(old_h, self.pin_hash):
                return False, "Current PIN is incorrect."
            self.pin_hash = hashlib.sha256(new_pin.strip().encode("utf-8")).hexdigest()
            self._log_locked("PIN_CHANGED", "Vault PIN updated.")
            self._save_locked()
            return True, "PIN updated successfully."

    def _log_locked(self, event: str, msg: str) -> None:
        self.logs.insert(0, {"time": fmt_ist(), "event": event, "message": msg})
        if len(self.logs) > 200:
            del self.logs[200:]

    def get_status(self, token: Optional[str]) -> Dict[str, Any]:
        unlocked = self.is_valid_token(token)
        with self.lock:
            if not unlocked:
                return {"unlocked": False, "settings": dict(self.settings)}
            return {
                "unlocked": True,
                "masked_keys": {k: self._mask(v) for k, v in self.keys.items()},
                "has_delta_keys": bool(self.keys["delta_api_key"] and self.keys["delta_api_secret"]),
                "has_bybit_keys": bool(self.keys["bybit_api_key"] and self.keys["bybit_api_secret"]),
                "settings": dict(self.settings),
                "logs": list(self.logs[:50]),
            }

    def update_vault(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in ("delta_api_key", "delta_api_secret", "bybit_api_key", "bybit_api_secret"):
                if k in payload and payload[k] is not None and str(payload[k]).strip() != "":
                    self.keys[k] = str(payload[k]).strip()
            for sk in ("options_live_enabled", "funding_live_enabled", "dry_run_only", "kill_switch_tripped"):
                if sk in payload and payload[sk] is not None:
                    self.settings[sk] = bool(payload[sk])
            if "max_live_trades" in payload and payload["max_live_trades"] is not None:
                self.settings["max_live_trades"] = max(1, min(10, safe_int(payload["max_live_trades"], 2)))
            if "max_capital_per_trade_inr" in payload and payload["max_capital_per_trade_inr"] is not None:
                self.settings["max_capital_per_trade_inr"] = max(1000.0, safe_float(payload["max_capital_per_trade_inr"], 25000.0))
            if self.settings.get("kill_switch_tripped"):
                self.settings["options_live_enabled"] = False
                self.settings["funding_live_enabled"] = False
                self._log_locked("KILL_SWITCH", "Emergency Kill Switch activated — live trading halted.")
            else:
                self._log_locked("SETTINGS_SAVED", f"Options Live={self.settings['options_live_enabled']} | Funding Live={self.settings['funding_live_enabled']} | DryRun={self.settings['dry_run_only']}")
            self._save_locked()
            return dict(self.settings)


LIVE_VAULT = LiveTradingVault()

# ---------------------------------------------------------------------------
# Shared Market Cache, Global JSON Error Handler & All API Routes
# ---------------------------------------------------------------------------
MARKET_CACHE: Dict[str, Any] = {"ts": 0.0, "delta_map": {}, "bybit_map": {}, "errors": []}
MARKET_CACHE_LOCK = threading.Lock()


@app.exception_handler(Exception)
async def global_json_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    return JSONResponse(
        status_code=500,
        content={"ok": False, "error": f"{type(exc).__name__}: {exc}", "path": str(request.url.path)},
    )


def _fetch_raw_options_cached(ttl_sec: float = 2.0) -> Tuple[Dict[Tuple[str, str, str, float], Dict[str, Any]], Dict[Tuple[str, str, str, float], Dict[str, Any]], List[str]]:
    now_ts = time.time()
    with MARKET_CACHE_LOCK:
        if MARKET_CACHE["ts"] > 0 and (now_ts - MARKET_CACHE["ts"]) < ttl_sec and (MARKET_CACHE["delta_map"] or MARKET_CACHE["bybit_map"]):
            return MARKET_CACHE["delta_map"], MARKET_CACHE["bybit_map"], list(MARKET_CACHE["errors"])

    errors: List[str] = []
    delta_map: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}
    bybit_map: Dict[Tuple[str, str, str, float], Dict[str, Any]] = {}

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_delta = pool.submit(fetch_delta_options, SUPPORTED_ASSETS)
        f_bybit = pool.submit(fetch_bybit_options, SUPPORTED_ASSETS)
        try:
            delta_map = f_delta.result()
        except Exception as exc:
            errors.append(f"Delta API error: {exc}")
        try:
            bybit_map, bybit_warnings = f_bybit.result()
            errors.extend(bybit_warnings)
        except Exception as exc:
            errors.append(f"Bybit API error: {exc}")

    with MARKET_CACHE_LOCK:
        if delta_map or bybit_map:
            MARKET_CACHE["ts"] = now_ts
            MARKET_CACHE["delta_map"] = delta_map
            MARKET_CACHE["bybit_map"] = bybit_map
        MARKET_CACHE["errors"] = errors
    return delta_map, bybit_map, errors


def _run_market_fetch(asset_upper: str, min_return: float, option_type: str, direction: str, only_liquid: bool) -> Dict[str, Any]:
    delta_map, bybit_map, errors = _fetch_raw_options_cached(ttl_sec=2.0)

    with PAPER_ENGINE.lock:
        cfg = dict(PAPER_ENGINE.config)
        max_trade_inr = PAPER_ENGINE.starting_capital_inr * (safe_float(cfg.get("max_alloc_pct"), 20.0) / 100.0)

    all_rows_default_dir = compute_arbitrage_rows(
        delta_map=delta_map,
        bybit_map=bybit_map,
        asset_filter="ALL",
        min_return_pct=-1000.0,
        option_type="ALL",
        direction="SELL_COINSWITCH_BUY_DELTA",
        only_liquid=True,
        liquidity_usage_pct=safe_float(cfg.get("liquidity_usage_pct"), 50.0),
        min_qty=safe_float(cfg.get("min_qty"), 0.01),
        max_trade_inr=max_trade_inr,
        delta_rate=safe_float(cfg.get("delta_rate"), 85.0),
        shark_rate=safe_float(cfg.get("shark_rate"), 102.0),
        fee_per_leg_usd=safe_float(cfg.get("fee_per_leg_usd"), 1.5),
    )

    try:
        ROI_TRACKER.process_rows(all_rows_default_dir)
    except Exception:
        pass
    try:
        PAPER_ENGINE.process_tick(delta_map, bybit_map, all_rows_default_dir)
    except Exception as exc:
        errors.append(f"Paper tick warning: {exc}")

    filtered_rows = compute_arbitrage_rows(
        delta_map=delta_map,
        bybit_map=bybit_map,
        asset_filter=asset_upper,
        min_return_pct=min_return,
        option_type=option_type,
        direction=direction,
        only_liquid=only_liquid,
        liquidity_usage_pct=safe_float(cfg.get("liquidity_usage_pct"), 50.0),
        min_qty=safe_float(cfg.get("min_qty"), 0.01),
        max_trade_inr=max_trade_inr,
        delta_rate=safe_float(cfg.get("delta_rate"), 85.0),
        shark_rate=safe_float(cfg.get("shark_rate"), 102.0),
        fee_per_leg_usd=safe_float(cfg.get("fee_per_leg_usd"), 1.5),
    )

    return {
        "timestamp_utc": fmt_ist(),
        "delta_count": len(delta_map),
        "bybit_count": len(bybit_map),
        "matched_count": len(set(delta_map.keys()) & set(bybit_map.keys())),
        "opportunities_count": len(filtered_rows),
        "errors": errors,
        "bybit_worker_url": get_bybit_tickers_url(),
        "rows": filtered_rows,
    }


@app.get("/api/scan")
def scan_market(
    asset: str = Query("ALL"),
    min_return: float = Query(0.0),
    option_type: str = Query("ALL"),
    direction: str = Query("SELL_COINSWITCH_BUY_DELTA"),
    only_liquid: bool = Query(True),
) -> JSONResponse:
    return JSONResponse(_run_market_fetch(asset.upper(), min_return, option_type.upper(), direction, only_liquid))


@app.post("/api/settings/worker")
def update_worker_url(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    new_url = set_bybit_tickers_url(str(payload.get("url", "")))
    with MARKET_CACHE_LOCK:
        MARKET_CACHE["ts"] = 0.0
    return JSONResponse({"ok": True, "bybit_worker_url": new_url})


@app.get("/api/roi-stats")
def get_roi_stats(date: Optional[str] = Query(None), min_tier: int = Query(50)) -> JSONResponse:
    return JSONResponse(ROI_TRACKER.get_summary(date_str=date, min_tier=min_tier))


@app.get("/api/roi-stats/export")
def export_roi_stats_csv(date: Optional[str] = Query(None)) -> PlainTextResponse:
    summary = ROI_TRACKER.get_summary(date_str=date, min_tier=50)
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["Date", "Contract", "Start (IST)", "End (IST)", "Duration (s)", "Peak Video ROI %", "Worst ROI %", "Peak Tier", "Buy ($)", "Sell ($)"])
    for s in summary.get("sessions", []):
        w.writerow([
            s.get("date"), s.get("contract"), s.get("start_hm"), s.get("end_hm"),
            s.get("duration_sec"), s.get("peak_video_roi"), s.get("peak_worst_roi"),
            f"{s.get('peak_tier')}%+", s.get("buy_usd"), s.get("sell_usd"),
        ])
    return PlainTextResponse(buf.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=roi_sessions.csv"})


@app.get("/api/paper/tick")
def paper_tick() -> JSONResponse:
    data = _run_market_fetch("ALL", -1000.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True)
    return JSONResponse({"timestamp_utc": data["timestamp_utc"], "errors": data["errors"], "paper": PAPER_ENGINE.get_snapshot()})


@app.post("/api/paper/config")
def update_paper_config(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    cfg = PAPER_ENGINE.update_config(payload)
    return JSONResponse({"ok": True, "config": cfg, "paper": PAPER_ENGINE.get_snapshot()})


@app.post("/api/paper/manual")
def open_paper_manual(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    row = payload.get("row") or {}
    qty = safe_float(payload.get("qty"), 0.0)
    ok, msg = PAPER_ENGINE.open_manual(row, qty)
    return JSONResponse({"ok": ok, "message": msg, "paper": PAPER_ENGINE.get_snapshot()})


@app.post("/api/paper/deposit")
def deposit_paper_money(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    amt = safe_float(payload.get("amount_inr"), 0.0)
    target = str(payload.get("target", "shark"))
    snap = PAPER_ENGINE.deposit_virtual_money(amt, target=target)
    return JSONResponse({"ok": True, "message": f"Added ₹{int(amt):,} to {target}", "paper": snap})


@app.post("/api/paper/close/{trade_id}")
def close_paper_trade(trade_id: str) -> JSONResponse:
    ok, msg = PAPER_ENGINE.close_manual(trade_id)
    return JSONResponse({"ok": ok, "message": msg, "paper": PAPER_ENGINE.get_snapshot()})


@app.post("/api/paper/reset")
def reset_paper_account(payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    cap = safe_float(payload.get("starting_capital_inr"), DEFAULT_PAPER_CAPITAL_INR)
    PAPER_ENGINE.reset(starting_capital_inr=cap)
    return JSONResponse({"ok": True, "paper": PAPER_ENGINE.get_snapshot()})


@app.get("/api/paper/export")
def export_paper_csv() -> PlainTextResponse:
    return PlainTextResponse(PAPER_ENGINE.export_csv(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=gold_detector_paper_trades.csv"})


# --- Funding Arbitrage Routes ---
@app.get("/api/funding/scan")
def funding_scan(
    mode: str = Query("TOP"),
    top_n: int = Query(10),
    scan_interval: int = Query(5),
    min_spread: float = Query(-100.0),
    min_vol: float = Query(0.0),
    search: str = Query(""),
) -> JSONResponse:
    ttl = 1.0 if mode.upper() == "TOP" else max(3.0, float(scan_interval))
    rows, errors, d_cnt, b_cnt = fetch_funding_arbitrage_rows(cache_ttl_sec=ttl)
    try:
        FUNDING_ENGINE.process_tick(rows)
    except Exception as exc:
        errors.append(f"Funding algo tick warning: {exc}")

    q = search.strip().upper()
    filtered = [
        r for r in rows
        if r["spread_8h_pct"] >= min_spread
        and r["min_vol_usd"] >= min_vol
        and (not q or q in r["base"])
    ]
    if mode.upper() == "TOP":
        filtered = filtered[: max(1, min(100, top_n))]

    return JSONResponse({
        "timestamp_ist": fmt_ist(),
        "delta_count": d_cnt,
        "bybit_count": b_cnt,
        "matched_count": len(rows),
        "returned_count": len(filtered),
        "errors": errors,
        "rows": filtered,
        "paper": FUNDING_ENGINE.get_snapshot(),
    })


@app.get("/api/funding/tick")
def funding_tick() -> JSONResponse:
    rows, errors, _, _ = fetch_funding_arbitrage_rows(cache_ttl_sec=3.0)
    try:
        FUNDING_ENGINE.process_tick(rows)
    except Exception as exc:
        errors.append(str(exc))
    return JSONResponse({"timestamp_ist": fmt_ist(), "errors": errors, "paper": FUNDING_ENGINE.get_snapshot()})


@app.post("/api/funding/config")
def funding_config(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    snap = FUNDING_ENGINE.update_config(payload)
    return JSONResponse({"ok": True, "paper": snap})


@app.post("/api/funding/manual")
def funding_manual_open(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    row = payload.get("row") or {}
    strat = str(payload.get("strategy_name", "Manual Trade"))
    lev = safe_float(payload.get("leverage"), 3.0)
    alloc = safe_float(payload.get("alloc_pct"), 15.0)
    ok, msg = FUNDING_ENGINE.open_manual(row, strategy_name=strat, leverage=lev, alloc_pct=alloc)
    return JSONResponse({"ok": ok, "message": msg, "paper": FUNDING_ENGINE.get_snapshot()})


@app.post("/api/funding/deposit")
def funding_deposit(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    amt = safe_float(payload.get("amount_inr"), 0.0)
    target = str(payload.get("target", "split"))
    snap = FUNDING_ENGINE.deposit_virtual_money(amt, target=target)
    return JSONResponse({"ok": True, "message": f"Added ₹{int(amt):,} to {target}", "paper": snap})


@app.post("/api/funding/close/{trade_id}")
def funding_close(trade_id: str) -> JSONResponse:
    ok, msg = FUNDING_ENGINE.close_manual(trade_id)
    return JSONResponse({"ok": ok, "message": msg, "paper": FUNDING_ENGINE.get_snapshot()})


@app.post("/api/funding/reset")
def funding_reset(payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    cap = safe_float(payload.get("capital_inr"), DEFAULT_FUNDING_CAPITAL_INR)
    FUNDING_ENGINE.reset(capital_inr=cap)
    return JSONResponse({"ok": True, "paper": FUNDING_ENGINE.get_snapshot()})


# --- Live Vault Routes (/live) ---
@app.post("/api/live/unlock")
def live_unlock(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    tok = LIVE_VAULT.unlock(str(payload.get("pin", "")))
    if not tok:
        return JSONResponse({"ok": False, "message": "Invalid PIN"}, status_code=403)
    return JSONResponse({"ok": True, "token": tok, "vault": LIVE_VAULT.get_status(tok)})


@app.get("/api/live/status")
def live_status(x_vault_token: Optional[str] = Header(default=None)) -> JSONResponse:
    return JSONResponse({"ok": True, "vault": LIVE_VAULT.get_status(x_vault_token)})


@app.post("/api/live/save")
def live_save(payload: Dict[str, Any] = Body(...), x_vault_token: Optional[str] = Header(default=None)) -> JSONResponse:
    if not LIVE_VAULT.is_valid_token(x_vault_token):
        return JSONResponse({"ok": False, "message": "Vault locked. Please enter PIN."}, status_code=403)
    settings = LIVE_VAULT.update_vault(payload)
    return JSONResponse({"ok": True, "settings": settings, "vault": LIVE_VAULT.get_status(x_vault_token)})


@app.post("/api/live/change-pin")
def live_change_pin(payload: Dict[str, Any] = Body(...), x_vault_token: Optional[str] = Header(default=None)) -> JSONResponse:
    if not LIVE_VAULT.is_valid_token(x_vault_token):
        return JSONResponse({"ok": False, "message": "Vault locked."}, status_code=403)
    ok, msg = LIVE_VAULT.change_pin(str(payload.get("old_pin", "")), str(payload.get("new_pin", "")))
    return JSONResponse({"ok": ok, "message": msg})


@app.post("/api/live/kill")
def live_kill_switch(x_vault_token: Optional[str] = Header(default=None)) -> JSONResponse:
    if not LIVE_VAULT.is_valid_token(x_vault_token):
        return JSONResponse({"ok": False, "message": "Vault locked."}, status_code=403)
    settings = LIVE_VAULT.update_vault({"kill_switch_tripped": True, "options_live_enabled": False, "funding_live_enabled": False})
    return JSONResponse({"ok": True, "settings": settings, "vault": LIVE_VAULT.get_status(x_vault_token)})


def _background_loop() -> None:
    while True:
        try:
            _run_market_fetch("ALL", -1000.0, "ALL", "SELL_COINSWITCH_BUY_DELTA", True)
        except Exception:
            pass
        try:
            rows, _, _, _ = fetch_funding_arbitrage_rows(cache_ttl_sec=4.0)
            FUNDING_ENGINE.process_tick(rows)
        except Exception:
            pass
        time.sleep(5.0)


@app.on_event("startup")
def _start_bg() -> None:
    t = threading.Thread(target=_background_loop, daemon=True)
    t.start()

# ---------------------------------------------------------------------------
# HTML Pages: 1. Live Options Scanner (/) & 2. Options Paper Trading (/paper)
# ---------------------------------------------------------------------------
SHARED_CSS = """
  :root {
    --bg: #0b0e14; --panel: #131822; --border: #232b3b; --text: #e6edf3;
    --muted: #8b949e; --green: #2ea043; --red: #f85149; --gold: #f0b90b; --blue: #58a6ff;
  }
  * { box-sizing: border-box; }
  body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); }
  .container { max-width: 1460px; margin: 0 auto; padding: 18px; }
  header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px; margin-bottom: 14px; }
  h1 { margin: 0; font-size: 20px; color: var(--gold); }
  .nav { display: flex; gap: 8px; flex-wrap: wrap; }
  .nav a {
    text-decoration: none; color: var(--text); background: var(--panel); border: 1px solid var(--border);
    padding: 7px 13px; border-radius: 6px; font-size: 13px; font-weight: 600;
  }
  .nav a.active { background: #1f6feb; border-color: #1f6feb; color: #fff; }
  .status { display: flex; gap: 14px; align-items: center; font-size: 13px; color: var(--muted); }
  .dot { width: 9px; height: 9px; border-radius: 50%; background: var(--green); display: inline-block; margin-right: 5px; }
  .card { background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 14px; margin-bottom: 14px; }
  .controls { display: flex; flex-wrap: wrap; gap: 10px; align-items: flex-end; }
  .field { display: flex; flex-direction: column; gap: 4px; font-size: 12px; color: var(--muted); }
  select, input, button { background: #0e1420; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 7px 10px; font-size: 13px; }
  button { cursor: pointer; font-weight: 600; }
  button.primary { background: #1f6feb; border-color: #1f6feb; color: #fff; }
  button.success { background: #238636; border-color: #2ea043; color: #fff; }
  button.danger { background: #da3633; border-color: #da3633; color: #fff; }
  button.toggle-on { background: #238636; border-color: #2ea043; color: #fff; }
  button.mini { padding: 4px 8px; font-size: 12px; }
  .error-banner { background: #3b1219; border: 1px solid var(--red); color: #ffb4ae; padding: 10px 14px; border-radius: 8px; margin-bottom: 14px; display: none; font-size: 13px; }
  .info-banner { background: #11243b; border: 1px solid var(--blue); color: #c9e2ff; padding: 10px 14px; border-radius: 8px; margin-bottom: 14px; display: none; font-size: 13px; }
  table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
  th, td { padding: 8px 9px; border-bottom: 1px solid var(--border); text-align: left; white-space: nowrap; }
  th { color: var(--muted); font-weight: 600; font-size: 11px; text-transform: uppercase; background: #10151f; }
  tr:hover td { background: rgba(255,255,255,0.02); }
  .ret-high { color: var(--green); font-weight: 700; }
  .ret-neg { color: var(--red); font-weight: 700; }
  .asset-btc { color: #f7931a; font-weight: 700; }
  .asset-eth { color: #627eea; font-weight: 700; }
  .asset-xaut { color: var(--gold); font-weight: 700; }
  .pill { display: inline-block; padding: 2px 7px; border-radius: 999px; font-size: 11px; font-weight: 700; }
  .pill-good { background: rgba(46,160,67,0.2); color: #3fb950; }
  .pill-mod { background: rgba(240,185,11,0.2); color: var(--gold); }
  .pill-thin { background: rgba(248,81,73,0.2); color: var(--red); }
  .kpi-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; margin-bottom: 14px; }
  @media (max-width: 850px) { .kpi-grid { grid-template-columns: repeat(2, 1fr); } }
  .kpi { background: #0e1420; border: 1px solid var(--border); border-radius: 8px; padding: 11px; }
  .kpi-label { font-size: 11px; color: var(--muted); text-transform: uppercase; }
  .kpi-val { font-size: 17px; font-weight: 700; margin-top: 4px; }
  .kpi-sub { font-size: 12px; color: var(--muted); margin-top: 2px; }
  .modal-backdrop { position: fixed; inset: 0; background: rgba(0,0,0,0.75); display: none; align-items: center; justify-content: center; z-index: 999; padding: 16px; }
  .modal-box { background: var(--panel); border: 1px solid var(--border); border-radius: 12px; max-width: 880px; width: 100%; padding: 16px; }
"""

SAFE_FETCH_JS = """
  async function fetchJsonSafe(url, opts) {
    const res = await fetch(url, opts);
    const txt = await res.text();
    let data;
    try { data = JSON.parse(txt); }
    catch (e) { throw new Error("HTTP " + res.status + ": " + txt.slice(0, 140)); }
    if (!res.ok && data && data.error) throw new Error(data.error);
    return data;
  }
"""


def nav_html(active: str) -> str:
    items = [
        ("/", "1. Live Scanner", "scanner"),
        ("/paper", "2. Paper Trading Algo", "paper"),
        ("/funding", "3. Funding Arbitrage", "funding"),
        ("/live", "4. Live Algo Trading", "live"),
    ]
    links = []
    for href, label, key in items:
        cls = ' class="active"' if key == active else ""
        links.append(f'<a href="{href}"{cls}>{label}</a>')
    return '<div class="nav">' + "".join(links) + "</div>"


SCANNER_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Live Options Scanner</title>
  <style>{SHARED_CSS}
    .tier-grid {{ display: grid; grid-template-columns: repeat(6, 1fr); gap: 8px; margin-bottom: 12px; }}
    @media (max-width: 900px) {{ .tier-grid {{ grid-template-columns: repeat(3, 1fr); }} }}
    .bar-chart {{ display: flex; align-items: flex-end; gap: 4px; height: 110px; padding: 10px 6px 4px; background: #0e1420; border: 1px solid var(--border); border-radius: 8px; margin-bottom: 12px; }}
    .bar-col {{ flex: 1; display: flex; flex-direction: column; align-items: center; height: 100%; justify-content: flex-end; }}
    .bar-fill {{ width: 100%; min-height: 3px; border-radius: 3px 3px 0 0; transition: height 0.2s; }}
    .bar-lbl {{ font-size: 9px; color: var(--muted); margin-top: 3px; }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:14px; flex-wrap:wrap;">
        <h1>Gold Detector v6</h1>
        {nav_html("scanner")}
      </div>
      <div class="status">
        <span><span class="dot"></span> Auto-refresh 1s</span>
        <span id="lastUpdate">—</span>
        <span id="counts">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>
    <div id="infoBanner" class="info-banner"></div>

    <div class="card">
      <div class="controls">
        <div class="field"><label>Asset</label>
          <select id="asset"><option value="ALL">All (BTC + ETH + Gold)</option><option value="BTC">BTC</option><option value="ETH">ETH</option><option value="XAUT">Gold (XAUT)</option></select>
        </div>
        <div class="field"><label>Type</label>
          <select id="optionType"><option value="ALL">All</option><option value="CALL">Call</option><option value="PUT">Put</option></select>
        </div>
        <div class="field"><label>Direction</label>
          <select id="direction">
            <option value="SELL_COINSWITCH_BUY_DELTA">Buy Delta → Sell CoinSwitch/Bybit</option>
            <option value="SELL_DELTA_BUY_COINSWITCH">Buy CoinSwitch/Bybit → Sell Delta</option>
          </select>
        </div>
        <div class="field"><label>Min Return (%)</label><input id="minReturn" type="number" value="0" step="5" style="width:90px;" /></div>
        <div class="field"><label>Only Liquid</label><select id="onlyLiquid"><option value="true">Yes</option><option value="false">No</option></select></div>
        <div class="field"><label>Delta (₹/USD)</label><input id="deltaRate" type="number" value="85" step="0.5" style="width:75px;" /></div>
        <div class="field"><label>Shark/CS (₹)</label><input id="sharkRate" type="number" value="102" step="0.5" style="width:75px;" /></div>
        <div class="field"><label>Fee ($/leg)</label><input id="feePerLeg" type="number" value="1.5" step="0.5" style="width:70px;" /></div>
        <div class="field"><label>Disaster Hedge</label><select id="disasterHedge"><option value="false">OFF</option><option value="true">ON (Cost Alert)</option></select></div>
        <button class="primary" id="refreshNow">Refresh Now</button>
        <button id="toggleAuto" class="toggle-on">Auto: ON</button>
      </div>
      <div class="controls" style="margin-top:10px; padding-top:10px; border-top:1px solid var(--border);">
        <div class="field" style="flex:1; min-width:260px;"><label>Bybit Proxy Worker URL</label><input id="workerUrl" type="text" value="" placeholder="https://blue-frog-..." /></div>
        <button id="saveWorkerBtn">Update Worker URL</button>
      </div>
    </div>

    <div class="card">
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Asset</th><th>Expiry</th><th>Strike</th><th>Type</th>
              <th>Buy Leg</th><th>Sell Leg</th><th>Spread ($)</th><th>Return (%)</th>
              <th>Liquidity (D / B)</th><th>Sug. Qty</th><th>Action</th>
            </tr>
          </thead>
          <tbody id="tableBody"><tr><td colspan="11" style="text-align:center; color:var(--muted);">Loading live options...</td></tr></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:10px;">
        <div>
          <h3 style="margin:0; font-size:15px;">24/7 ROI Opportunity Sessions <span style="font-size:12px; color:var(--muted); font-weight:400;">(5-Min Anti-Flicker Deduplication — IST)</span></h3>
          <div style="font-size:12px; color:var(--muted); margin-top:2px;" id="roiInsights">Loading insights...</div>
        </div>
        <div style="display:flex; gap:8px; align-items:center; flex-wrap:wrap;">
          <select id="roiDateFilter"></select>
          <select id="roiTierFilter">
            <option value="50">50%+ Tier</option><option value="100">100%+ Tier</option>
            <option value="150">150%+ Tier</option><option value="200">200%+ Tier</option>
            <option value="300">300%+ Tier</option><option value="400">400%+ Tier</option>
          </select>
          <button id="exportRoiBtn">Export ROI CSV</button>
        </div>
      </div>
      <div class="tier-grid" id="tierCards"></div>
      <div class="bar-chart" id="hourlyChart"></div>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr><th>Contract</th><th>Window (IST)</th><th>Duration</th><th>Peak Video ROI</th><th>Worst ROI</th><th>Peak Tier</th><th>Buy / Sell ($)</th></tr>
          </thead>
          <tbody id="roiSessionsBody"><tr><td colspan="7" style="text-align:center; color:var(--muted);">No sessions logged yet.</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <script>
    {SAFE_FETCH_JS}
    let autoRefresh = true;
    let timer = null;
    let latestRows = [];

    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}

    async function fetchScan() {{
      try {{
        const q = new URLSearchParams({{
          asset: document.getElementById("asset").value,
          min_return: document.getElementById("minReturn").value || "0",
          option_type: document.getElementById("optionType").value,
          direction: document.getElementById("direction").value,
          only_liquid: document.getElementById("onlyLiquid").value,
        }});
        const data = await fetchJsonSafe("/api/scan?" + q.toString());
        document.getElementById("lastUpdate").textContent = data.timestamp_utc || "—";
        document.getElementById("counts").textContent = `Delta: ${{data.delta_count}} | Bybit: ${{data.bybit_count}} | Matched: ${{data.matched_count}} | Opps: ${{data.opportunities_count}}`;
        const wInput = document.getElementById("workerUrl");
        if (!wInput.value && data.bybit_worker_url) wInput.value = data.bybit_worker_url;

        const errBanner = document.getElementById("errorBanner");
        if (data.errors && data.errors.length > 0) {{
          errBanner.style.display = "block";
          errBanner.textContent = data.errors.join(" | ");
        }} else {{
          errBanner.style.display = "none";
        }}

        latestRows = data.rows || [];
        const dRate = parseFloat(document.getElementById("deltaRate").value) || 85;
        const sRate = parseFloat(document.getElementById("sharkRate").value) || 102;
        const tbody = document.getElementById("tableBody");
        if (latestRows.length === 0) {{
          tbody.innerHTML = '<tr><td colspan="11" style="text-align:center; color:var(--muted);">No opportunities matching filters.</td></tr>';
        }} else {{
          tbody.innerHTML = latestRows.slice(0, 80).map((r, idx) => {{
            const retCls = r.return_pct >= 50 ? "ret-high" : (r.return_pct < 0 ? "ret-neg" : "");
            const liqCls = r.liquidity_tier === "GOOD" ? "pill-good" : (r.liquidity_tier === "MODERATE" ? "pill-mod" : "pill-thin");
            const spot = r.spot || 0;
            const traded1 = (r.buy_price * dRate) + (spot > 0 ? spot * 0.10 * sRate : r.sell_price * sRate * 1.5);
            return `<tr>
              <td class="${{assetClass(r.asset)}}">${{r.asset}}</td>
              <td>${{r.expiry}}</td>
              <td>$${{Number(r.strike).toLocaleString()}}</td>
              <td>${{r.type}}</td>
              <td>${{r.buy_exchange}} <b>$${{r.buy_price}}</b></td>
              <td>${{r.sell_exchange}} <b>$${{r.sell_price}}</b></td>
              <td>$${{r.spread_usd}}</td>
              <td class="${{retCls}}">${{r.return_pct}}% <span style="color:var(--muted);font-weight:400;">(Mark ${{r.mark_return_pct}}%)</span></td>
              <td><span class="pill ${{liqCls}}">${{r.delta_units}} / ${{r.bybit_units}}</span></td>
              <td>${{r.suggested_qty}} <span style="color:var(--muted);font-size:11px;">(~₹${{Math.round(traded1 * (r.suggested_qty || 0.01)).toLocaleString()}})</span></td>
              <td><button class="mini success" onclick="sendPaper(${{idx}})">Paper Trade</button></td>
            </tr>`;
          }}).join("");
        }}
      }} catch (e) {{
        const errBanner = document.getElementById("errorBanner");
        errBanner.style.display = "block";
        errBanner.textContent = "Scanner error: " + e.message;
      }}
    }}

    async function sendPaper(idx) {{
      const row = latestRows[idx];
      if (!row) return;
      const qty = row.suggested_qty > 0 ? row.suggested_qty : 0.01;
      const data = await fetchJsonSafe("/api/paper/manual", {{
        method: "POST",
        headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{row, qty}})
      }});
      const b = document.getElementById("infoBanner");
      b.style.display = "block";
      b.textContent = data.message || "Paper trade submitted.";
      setTimeout(() => {{ b.style.display = "none"; }}, 4000);
    }}

    async function fetchRoiStats() {{
      try {{
        const dt = document.getElementById("roiDateFilter").value || "";
        const tier = document.getElementById("roiTierFilter").value || "50";
        const data = await fetchJsonSafe(`/api/roi-stats?date=${{encodeURIComponent(dt)}}&min_tier=${{tier}}`);
        const sel = document.getElementById("roiDateFilter");
        if (sel.options.length === 0 && data.available_dates) {{
          sel.innerHTML = data.available_dates.map(d => `<option value="${{d}}">${{d}}</option>`).join("");
        }}
        document.getElementById("roiInsights").textContent =
          `Unique Windows: ${{data.unique_count}} | Peak ROI: ${{data.peak_roi_pct}}% | Best Hour: ${{data.best_hour}} | Avg Duration: ${{data.avg_duration_sec}}s`;

        const tiers = [50, 100, 150, 200, 300, 400];
        document.getElementById("tierCards").innerHTML = tiers.map(t => `
          <div class="kpi">
            <div class="kpi-label">${{t}}%+ Opps</div>
            <div class="kpi-val">${{(data.tier_counts || {{}})[t] || 0}}x</div>
            <div class="kpi-sub">Last: ${{(data.tier_last || {{}})[t] || "—"}}</div>
          </div>
        `).join("");

        const hourly = data.hourly || [];
        const maxC = Math.max(1, ...hourly.map(h => h.count));
        document.getElementById("hourlyChart").innerHTML = hourly.map(h => {{
          const pct = Math.max(4, Math.round((h.count / maxC) * 100));
          const col = h.max_tier >= 200 ? "var(--gold)" : (h.max_tier >= 100 ? "var(--green)" : (h.count > 0 ? "var(--blue)" : "#1e2636"));
          return `<div class="bar-col" title="${{h.label}} IST: ${{h.count}} sessions (Max ${{h.max_tier}}%+)">
            <div class="bar-fill" style="height:${{pct}}%; background:${{col}};"></div>
            <div class="bar-lbl">${{h.hour}}</div>
          </div>`;
        }}).join("");

        const sBody = document.getElementById("roiSessionsBody");
        const sess = data.sessions || [];
        if (sess.length === 0) {{
          sBody.innerHTML = '<tr><td colspan="7" style="text-align:center; color:var(--muted);">No opportunity windows logged for this filter yet.</td></tr>';
        }} else {{
          sBody.innerHTML = sess.map(s => `<tr>
            <td><b>${{s.contract}}</b></td>
            <td>${{s.start_hm}} → ${{s.end_hm}}</td>
            <td>${{s.duration_sec}}s</td>
            <td class="ret-high">${{s.peak_video_roi}}%</td>
            <td>${{s.peak_worst_roi}}%</td>
            <td><span class="pill pill-good">${{s.peak_tier}}%+</span></td>
            <td>$${{s.buy_usd}} / $${{s.sell_usd}}</td>
          </tr>`).join("");
        }}
      }} catch (e) {{}}
    }}

    document.getElementById("saveWorkerBtn").addEventListener("click", async () => {{
      const url = document.getElementById("workerUrl").value.trim();
      await fetchJsonSafe("/api/settings/worker", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{url}})}});
      fetchScan();
    }});
    document.getElementById("refreshNow").addEventListener("click", fetchScan);
    document.getElementById("toggleAuto").addEventListener("click", () => {{
      autoRefresh = !autoRefresh;
      const b = document.getElementById("toggleAuto");
      b.textContent = autoRefresh ? "Auto: ON" : "Auto: OFF";
      b.className = autoRefresh ? "toggle-on" : "";
      if (autoRefresh) {{ fetchScan(); timer = setInterval(fetchScan, 1000); }}
      else {{ clearInterval(timer); }}
    }});
    ["asset", "optionType", "direction", "minReturn", "onlyLiquid"].forEach(id => document.getElementById(id).addEventListener("change", fetchScan));
    document.getElementById("roiDateFilter").addEventListener("change", fetchRoiStats);
    document.getElementById("roiTierFilter").addEventListener("change", fetchRoiStats);
    document.getElementById("exportRoiBtn").addEventListener("click", () => {{ window.location.href = "/api/roi-stats/export"; }});

    fetchScan();
    fetchRoiStats();
    timer = setInterval(fetchScan, 1000);
    setInterval(fetchRoiStats, 15000);
  </script>
</body>
</html>
"""

PAPER_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Options Paper Trading</title>
  <style>{SHARED_CSS}</style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:14px; flex-wrap:wrap;">
        <h1>Gold Detector v6</h1>
        {nav_html("paper")}
      </div>
      <div class="status">
        <span><span class="dot"></span> Live Algo Tick (1s)</span>
        <span id="lastUpdate">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>
    <div id="infoBanner" class="info-banner"></div>

    <div class="card">
      <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:12px;">
        <h3 style="margin:0; font-size:16px;">Options Paper Trading Algo <span style="font-size:12px; color:var(--muted); font-weight:400;">(₹1 Cr Default | 25% Delta / 75% Shark | 5-Min Graph)</span></h3>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button id="toggleAlgoBtn">Start Paper Algo: OFF</button>
          <button id="saveAlgoBtn" class="primary">Apply Settings</button>
          <button id="exportCsvBtn">Export CSV</button>
          <button id="resetPaperBtn" class="danger">Reset ₹1 Cr (25/75)</button>
        </div>
      </div>

      <div class="kpi-grid">
        <div class="kpi"><div class="kpi-label">Total Equity</div><div class="kpi-val" id="kpiEquityInr">₹1,00,00,000</div><div class="kpi-sub" id="kpiEquityUsd">~$0</div></div>
        <div class="kpi"><div class="kpi-label">Delta (25%) / Shark (75%) Cash</div><div class="kpi-val" id="kpiCashInr" style="font-size:14px;">₹25,00,000 / ₹75,00,000</div><div class="kpi-sub" id="kpiCashUsd">$0 / $0</div></div>
        <div class="kpi"><div class="kpi-label">Unrealized P&L</div><div class="kpi-val" id="kpiUnInr">₹0</div><div class="kpi-sub" id="kpiUnUsd">$0.00</div></div>
        <div class="kpi"><div class="kpi-label">Realized P&L</div><div class="kpi-val" id="kpiReInr">₹0</div><div class="kpi-sub" id="kpiReUsd">$0.00</div></div>
      </div>

      <div style="display:flex; flex-wrap:wrap; gap:8px; align-items:center; background:#0d1f16; border:1px solid #2ea043; border-radius:8px; padding:10px; margin-bottom:12px;">
        <b style="color:#3fb950; font-size:13px;">+ Add Virtual Money:</b>
        <button class="mini success" onclick="quickDeposit(100000)">+₹1L</button>
        <button class="mini success" onclick="quickDeposit(500000)">+₹5L</button>
        <button class="mini success" onclick="quickDeposit(2500000)">+₹25L</button>
        <button class="mini success" onclick="quickDeposit(10000000)">+₹1 Cr</button>
        <input id="customDepAmt" type="number" placeholder="Custom ₹" style="width:120px;" />
        <select id="depTarget">
          <option value="shark">CoinSwitch / Shark (Margin)</option>
          <option value="delta">Delta Exchange (Buy)</option>
          <option value="split">Split (25% Delta / 75% Shark)</option>
        </select>
        <button class="mini primary" onclick="customDeposit()">Add Money</button>
      </div>

      <div class="controls">
        <div class="field"><label>Assets</label><select id="algoAssets"><option value="ALL">All</option><option value="BTC">BTC</option><option value="ETH">ETH</option><option value="XAUT">XAUT</option></select></div>
        <div class="field"><label>Min Return (%)</label><input id="algoMinReturn" type="number" value="50" step="5" style="width:85px;" /></div>
        <div class="field"><label>Book Usage (%)</label><input id="algoLiqPct" type="number" value="50" step="5" style="width:85px;" /></div>
        <div class="field"><label>Max Cap / Trade (%)</label><input id="algoMaxAlloc" type="number" value="20" step="5" style="width:90px;" /></div>
        <div class="field"><label>Max Open</label><input id="algoMaxTrades" type="number" value="3" min="1" max="20" style="width:70px;" /></div>
        <div class="field"><label>Min Lot</label><input id="algoMinQty" type="number" value="0.01" step="0.01" style="width:75px;" /></div>
        <div class="field"><label>Delta (₹)</label><input id="algoDeltaRate" type="number" value="85" step="0.5" style="width:70px;" /></div>
        <div class="field"><label>Shark (₹)</label><input id="algoSharkRate" type="number" value="102" step="0.5" style="width:70px;" /></div>
        <div class="field"><label>Fee ($/leg)</label><input id="algoFee" type="number" value="1.5" step="0.5" style="width:70px;" /></div>
        <div class="field"><label>MTM Mode</label><select id="algoMtmMode"><option value="MARK">MARK (Fair)</option><option value="WORST_CASE">WORST_CASE (Bid/Ask)</option></select></div>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Open Paper Positions</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr><th>Asset</th><th>Contract</th><th>Qty</th><th>Traded Amt</th><th>Margin Locked</th><th>Live (D Bid / B Ask)</th><th>Unrealized P&L (₹ | $)</th><th>ROI %</th><th>Actions</th></tr>
          </thead>
          <tbody id="openBody"><tr><td colspan="9" style="text-align:center; color:var(--muted);">No open paper positions.</td></tr></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Closed Paper Trades</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr><th>Closed At</th><th>Asset</th><th>Contract</th><th>Qty</th><th>Reason</th><th>Traded Amt</th><th>Realized P&L (₹ | $)</th><th>ROI %</th><th>Graph</th></tr>
          </thead>
          <tbody id="closedBody"><tr><td colspan="9" style="text-align:center; color:var(--muted);">No closed trades yet.</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <div id="graphModal" class="modal-backdrop">
    <div class="modal-box">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:10px;">
        <h3 id="graphTitle" style="margin:0; font-size:15px;">Trade P&L History (5-Min Intervals)</h3>
        <div style="display:flex; gap:8px;">
          <button class="mini" id="unpinBtn" style="display:none;" onclick="unpinGraph()">Unpin Line</button>
          <button class="mini danger" onclick="closeGraph()">Close</button>
        </div>
      </div>
      <div id="graphReadout" style="background:#0e1420; border:1px solid var(--border); border-radius:6px; padding:8px 12px; font-size:12.5px; margin-bottom:10px; color:var(--muted);">
        Hover or click anywhere on the graph to inspect exact Time, Profit, and Prices.
      </div>
      <svg id="graphSvg" viewBox="0 0 800 280" style="width:100%; height:280px; background:#0b0e14; border:1px solid var(--border); border-radius:8px; cursor:crosshair;"></svg>
    </div>
  </div>

  <script>
    {SAFE_FETCH_JS}
    let algoEnabled = false;
    let latestPaper = null;
    let activeGraphPts = [];
    let graphPinnedIdx = null;
    let cfgSynced = false;

    function assetClass(a) {{ return a === "BTC" ? "asset-btc" : (a === "ETH" ? "asset-eth" : "asset-xaut"); }}
    function fmtUsd(v) {{ return (v >= 0 ? "+$" : "-$") + Math.abs(v).toFixed(2); }}
    function fmtInr(v) {{ return (v >= 0 ? "+₹" : "-₹") + Math.abs(Math.round(v)).toLocaleString(); }}

    function renderPaper(p) {{
      if (!p) return;
      latestPaper = p;
      algoEnabled = !!p.algo_enabled;
      const btn = document.getElementById("toggleAlgoBtn");
      btn.textContent = algoEnabled ? "Start Paper Algo: ON" : "Start Paper Algo: OFF";
      btn.className = algoEnabled ? "toggle-on" : "";

      if (!cfgSynced && p.config) {{
        cfgSynced = true;
        document.getElementById("algoAssets").value = p.config.assets || "ALL";
        document.getElementById("algoMinReturn").value = p.config.min_return_pct ?? 50;
        document.getElementById("algoLiqPct").value = p.config.liquidity_usage_pct ?? 50;
        document.getElementById("algoMaxAlloc").value = p.config.max_alloc_pct ?? 20;
        document.getElementById("algoMaxTrades").value = p.config.max_open_trades ?? 3;
        document.getElementById("algoMinQty").value = p.config.min_qty ?? 0.01;
        document.getElementById("algoDeltaRate").value = p.config.delta_rate ?? 85;
        document.getElementById("algoSharkRate").value = p.config.shark_rate ?? 102;
        document.getElementById("algoFee").value = p.config.fee_per_leg_usd ?? 1.5;
        document.getElementById("algoMtmMode").value = p.config.mtm_mode || "MARK";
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
        openBody.innerHTML = '<tr><td colspan="9" style="color:var(--muted); text-align:center;">No open paper positions.</td></tr>';
      }} else {{
        openBody.innerHTML = p.open_positions.map(pos => `<tr>
          <td class="${{assetClass(pos.asset)}}">${{pos.asset}}</td>
          <td>${{pos.expiry}} $${{pos.strike}} ${{pos.type}}</td>
          <td>${{pos.qty}}</td>
          <td>₹${{Math.round(pos.traded_amount_inr || 0).toLocaleString()}}</td>
          <td>₹${{Math.round(pos.margin_locked_inr || 0).toLocaleString()}}</td>
          <td>$${{Number(pos.current_delta_bid).toFixed(2)}} / $${{Number(pos.current_bybit_ask).toFixed(2)}}</td>
          <td style="color:${{pos.unrealized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">${{fmtInr(pos.unrealized_inr)}} | ${{fmtUsd(pos.unrealized_usd)}}</td>
          <td>${{pos.roi_pct || 0}}%</td>
          <td>
            <button class="mini primary" onclick="openGraph('open','${{pos.id}}')">📈 Graph</button>
            <button class="mini danger" onclick="closePaper('${{pos.id}}')">Close</button>
          </td>
        </tr>`).join("");
      }}

      const closedBody = document.getElementById("closedBody");
      if (!p.closed_trades || p.closed_trades.length === 0) {{
        closedBody.innerHTML = '<tr><td colspan="9" style="color:var(--muted); text-align:center;">No closed paper trades yet.</td></tr>';
      }} else {{
        closedBody.innerHTML = p.closed_trades.map(t => `<tr>
          <td>${{t.closed_at}}</td>
          <td class="${{assetClass(t.asset)}}">${{t.asset}}</td>
          <td>${{t.expiry}} $${{t.strike}} ${{t.type}}</td>
          <td>${{t.qty}}</td>
          <td>${{t.reason}}</td>
          <td>₹${{Math.round(t.traded_amount_inr || 0).toLocaleString()}}</td>
          <td style="color:${{t.realized_inr >= 0 ? 'var(--green)' : 'var(--red)'}}; font-weight:700;">${{fmtInr(t.realized_inr)}} | ${{fmtUsd(t.realized_usd)}}</td>
          <td>${{t.roi_pct || 0}}%</td>
          <td><button class="mini primary" onclick="openGraph('closed','${{t.id}}')">📈 Graph</button></td>
        </tr>`).join("");
      }}
    }}

    function openGraph(kind, id) {{
      if (!latestPaper) return;
      const list = kind === "open" ? latestPaper.open_positions : latestPaper.closed_trades;
      const item = (list || []).find(x => x.id === id);
      if (!item) return;
      activeGraphPts = item.pnl_history || [];
      graphPinnedIdx = null;
      document.getElementById("unpinBtn").style.display = "none";
      document.getElementById("graphTitle").textContent = `${{item.asset}} ${{item.expiry}} $${{item.strike}} ${{item.type}} — 5-Min P&L History`;
      document.getElementById("graphModal").style.display = "flex";
      drawGraph(null);
    }}

    function closeGraph() {{ document.getElementById("graphModal").style.display = "none"; }}
    function unpinGraph() {{ graphPinnedIdx = null; document.getElementById("unpinBtn").style.display = "none"; drawGraph(null); }}

    function drawGraph(hoverIdx) {{
      const svg = document.getElementById("graphSvg");
      const pts = activeGraphPts;
      if (!pts || pts.length === 0) {{
        svg.innerHTML = '<text x="400" y="140" fill="#8b949e" text-anchor="middle" font-size="14">No 5-min history points recorded yet.</text>';
        return;
      }}
      const W = 800, H = 280, padL = 58, padR = 20, padT = 20, padB = 30;
      const vals = pts.map(p => p.pnl_inr);
      let minV = Math.min(0, ...vals), maxV = Math.max(100, ...vals);
      if (maxV === minV) maxV = minV + 100;

      const xOf = i => pts.length === 1 ? (padL + W - padR) / 2 : padL + (i / (pts.length - 1)) * (W - padL - padR);
      const yOf = v => H - padB - ((v - minV) / (maxV - minV)) * (H - padT - padB);
      const yZero = yOf(0);

      let pathD = pts.map((p, i) => (i === 0 ? "M" : "L") + xOf(i).toFixed(1) + "," + yOf(p.pnl_inr).toFixed(1)).join(" ");
      let html = `<line x1="${{padL}}" y1="${{yZero}}" x2="${{W - padR}}" y2="${{yZero}}" stroke="#30363d" stroke-dasharray="4,4" />`;
      html += `<path d="${{pathD}}" fill="none" stroke="#58a6ff" stroke-width="2.5" />`;
      pts.forEach((p, i) => {{
        const col = p.pnl_inr >= 0 ? "#2ea043" : "#f85149";
        html += `<circle cx="${{xOf(i)}}" cy="${{yOf(p.pnl_inr)}}" r="3.5" fill="${{col}}" />`;
      }});

      const activeIdx = graphPinnedIdx !== null ? graphPinnedIdx : hoverIdx;
      if (activeIdx !== null && pts[activeIdx]) {{
        const p = pts[activeIdx];
        const cx = xOf(activeIdx), cy = yOf(p.pnl_inr);
        html += `<line x1="${{cx}}" y1="${{padT}}" x2="${{cx}}" y2="${{H - padB}}" stroke="#f0b90b" stroke-width="1.5" stroke-dasharray="4,3" />`;
        html += `<circle cx="${{cx}}" cy="${{cy}}" r="6" fill="#f0b90b" stroke="#0b0e14" stroke-width="2" />`;
        document.getElementById("graphReadout").innerHTML =
          `<b>Time:</b> ${{p.time_ist}} IST &nbsp;|&nbsp; <b>Profit:</b> <span style="color:${{p.pnl_inr >= 0 ? '#3fb950' : '#f85149'}}">${{fmtInr(p.pnl_inr)}} (${{fmtUsd(p.pnl_usd)}})</span> &nbsp;|&nbsp; <b>ROI:</b> ${{p.roi_pct}}% &nbsp;|&nbsp; <b>Delta Bid:</b> $${{p.delta_bid}} &nbsp;|&nbsp; <b>Bybit Ask:</b> $${{p.bybit_ask}} &nbsp;|&nbsp; <b>Spot:</b> $${{p.spot}}`;
      }}
      svg.innerHTML = html;
    }}

    function idxFromMouse(evt) {{
      if (!activeGraphPts.length) return null;
      const svg = document.getElementById("graphSvg");
      const rect = svg.getBoundingClientRect();
      const x = ((evt.clientX - rect.left) / rect.width) * 800;
      const norm = Math.max(0, Math.min(1, (x - 58) / (800 - 78)));
      return Math.round(norm * (activeGraphPts.length - 1));
    }}
    document.getElementById("graphSvg").addEventListener("mousemove", e => {{ if (graphPinnedIdx === null) drawGraph(idxFromMouse(e)); }});
    document.getElementById("graphSvg").addEventListener("click", e => {{
      graphPinnedIdx = idxFromMouse(e);
      document.getElementById("unpinBtn").style.display = "inline-block";
      drawGraph(graphPinnedIdx);
    }});

    async function quickDeposit(amt) {{
      const target = document.getElementById("depTarget").value;
      const data = await fetchJsonSafe("/api/paper/deposit", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{amount_inr: amt, target}})}});
      renderPaper(data.paper);
    }}
    function customDeposit() {{
      const amt = parseFloat(document.getElementById("customDepAmt").value);
      if (amt > 0) quickDeposit(amt);
    }}

    async function tickPaper() {{
      try {{
        const data = await fetchJsonSafe("/api/paper/tick");
        document.getElementById("lastUpdate").textContent = data.timestamp_utc;
        const eb = document.getElementById("errorBanner");
        if (data.errors && data.errors.length) {{ eb.style.display = "block"; eb.textContent = data.errors.join(" | "); }}
        else {{ eb.style.display = "none"; }}
        renderPaper(data.paper);
      }} catch (e) {{
        const eb = document.getElementById("errorBanner");
        eb.style.display = "block";
        eb.textContent = "Paper tick error: " + e.message;
      }}
    }}

    async function closePaper(id) {{
      const data = await fetchJsonSafe("/api/paper/close/" + encodeURIComponent(id), {{method: "POST"}});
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
        mtm_mode: document.getElementById("algoMtmMode").value,
      }};
      const data = await fetchJsonSafe("/api/paper/config", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify(payload)}});
      renderPaper(data.paper);
    }}

    document.getElementById("toggleAlgoBtn").addEventListener("click", () => pushAlgoConfig(!algoEnabled));
    document.getElementById("saveAlgoBtn").addEventListener("click", () => pushAlgoConfig(algoEnabled));
    document.getElementById("exportCsvBtn").addEventListener("click", () => {{ window.location.href = "/api/paper/export"; }});
    document.getElementById("resetPaperBtn").addEventListener("click", async () => {{
      const data = await fetchJsonSafe("/api/paper/reset", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{starting_capital_inr: 10000000}})}});
      renderPaper(data.paper);
    }});

    tickPaper();
    setInterval(tickPaper, 1000);
  </script>
</body>
</html>
"""

# ---------------------------------------------------------------------------
# HTML Pages: 3. Funding Arbitrage (/funding) & 4. Live Algo Trading (/live)
# ---------------------------------------------------------------------------
FUNDING_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Funding Rate Arbitrage & Algo</title>
  <style>{SHARED_CSS}
    .strat-grid {{ display: grid; grid-template-columns: repeat(2, 1fr); gap: 12px; margin-bottom: 14px; }}
    @media (max-width: 900px) {{ .strat-grid {{ grid-template-columns: 1fr; }} }}
    .strat-card {{ background: #0e1420; border: 1px solid var(--border); border-radius: 10px; padding: 12px; }}
    .strat-card.on {{ border-color: #2ea043; }}
    .charts-grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 12px; margin-bottom: 14px; }}
    @media (max-width: 950px) {{ .charts-grid {{ grid-template-columns: 1fr; }} }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:14px; flex-wrap:wrap;">
        <h1>Gold Detector v6</h1>
        {nav_html("funding")}
      </div>
      <div class="status">
        <span><span class="dot"></span> <span id="scanModeLabel">Top 10 Tick-by-Tick (1s)</span></span>
        <span id="lastUpdate">—</span>
        <span id="counts">—</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>
    <div id="infoBanner" class="info-banner"></div>

    <div class="card">
      <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:12px;">
        <h3 style="margin:0; font-size:16px;">Funding Paper Trading Algo <span style="font-size:12px; color:var(--muted); font-weight:400;">(₹10L Default | Delta ↔ Bybit Perpetuals)</span></h3>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button id="toggleAlgoBtn">Start Funding Algo: OFF</button>
          <button id="saveAllBtn" class="primary">Apply All Settings</button>
          <button id="resetFundingBtn" class="danger">Reset ₹10,00,000</button>
        </div>
      </div>

      <div class="kpi-grid">
        <div class="kpi"><div class="kpi-label">Total Equity</div><div class="kpi-val" id="kpiEquity">₹10,00,000</div><div class="kpi-sub" id="kpiTotalPnl">Net P&L: ₹0</div></div>
        <div class="kpi"><div class="kpi-label">Delta / Bybit Cash</div><div class="kpi-val" id="kpiCash" style="font-size:14px;">₹5,00,000 / ₹5,00,000</div><div class="kpi-sub" id="kpiFx">FX: ₹85 / ₹102</div></div>
        <div class="kpi"><div class="kpi-label">Total Funding Earned</div><div class="kpi-val" id="kpiFunding" style="color:var(--green);">₹0</div><div class="kpi-sub" id="kpiUnrealized">Unrealized: ₹0</div></div>
        <div class="kpi"><div class="kpi-label">Realized P&L</div><div class="kpi-val" id="kpiRealized">₹0</div><div class="kpi-sub" id="kpiTradeCount">Open: 0 | Closed: 0</div></div>
      </div>

      <div style="display:flex; flex-wrap:wrap; gap:8px; align-items:center; background:#0d1f16; border:1px solid #2ea043; border-radius:8px; padding:10px; margin-bottom:12px;">
        <b style="color:#3fb950; font-size:13px;">+ Add Virtual Money (₹10L Account):</b>
        <button class="mini success" onclick="quickDep(100000)">+₹1L</button>
        <button class="mini success" onclick="quickDep(500000)">+₹5L</button>
        <button class="mini success" onclick="quickDep(1000000)">+₹10L</button>
        <input id="customDepAmt" type="number" placeholder="Custom ₹" style="width:110px;" />
        <select id="depTarget"><option value="split">50/50 Split</option><option value="delta">Delta Only</option><option value="bybit">Bybit Only</option></select>
        <button class="mini primary" onclick="customDep()">Add Money</button>
      </div>

      <div class="controls">
        <div class="field"><label>Delta (₹/USD)</label><input id="fDeltaRate" type="number" value="85" step="0.5" style="width:75px;" /></div>
        <div class="field"><label>Bybit (₹/USDT)</label><input id="fBybitRate" type="number" value="102" step="0.5" style="width:75px;" /></div>
        <div class="field"><label>Fee Mode</label><select id="fFeeMode"><option value="MAKER">Maker (0.087% RT)</option><option value="TAKER">Taker (0.228% RT)</option></select></div>
        <div class="field"><label>Min 24h Vol ($)</label><input id="fMinVol" type="number" value="500000" step="100000" style="width:110px;" /></div>
        <div class="field"><label>Max Open Trades</label><input id="fMaxOpen" type="number" value="6" min="1" max="20" style="width:80px;" /></div>
        <div class="field"><label>Flip Exit Guard</label><select id="fFlipExit"><option value="true">ON</option><option value="false">OFF</option></select></div>
      </div>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px; margin-bottom:10px;">
        <h3 style="margin:0; font-size:15px;">Funding Strategies (Toggle ON/OFF & Adjust Parameters)</h3>
        <span style="font-size:12px; color:var(--muted);">Click "Apply All Settings" after editing numbers.</span>
      </div>
      <div class="strat-grid" id="stratGrid"></div>
    </div>

    <div class="charts-grid">
      <div class="card" style="margin-bottom:0;">
        <h3 style="margin-top:0; font-size:15px;">Strategy Performance Comparison</h3>
        <div id="stratPerfChart" style="margin-bottom:10px;"></div>
        <table>
          <thead><tr><th>Strategy</th><th>Trades</th><th>Win %</th><th>Funding (₹)</th><th>Net P&L (₹)</th></tr></thead>
          <tbody id="stratPerfBody"></tbody>
        </table>
      </div>
      <div class="card" style="margin-bottom:0;">
        <h3 style="margin-top:0; font-size:15px;">Portfolio Equity & Funding Curve (5-Min)</h3>
        <div id="portReadout" style="font-size:12px; color:var(--muted); margin-bottom:8px;">Hover over curve to inspect Time, Equity & Funding.</div>
        <svg id="portSvg" viewBox="0 0 600 200" style="width:100%; height:200px; background:#0b0e14; border:1px solid var(--border); border-radius:8px;"></svg>
      </div>
    </div>

    <div class="card" style="margin-top:14px;">
      <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:10px;">
        <h3 style="margin:0; font-size:15px;">Live Delta ↔ Bybit Perpetual Funding Scanner</h3>
        <div style="display:flex; gap:6px; flex-wrap:wrap; align-items:center;">
          <button class="mini primary" id="btnTop10" onclick="setScanMode('TOP',10,1)">Top 10 (1s)</button>
          <button class="mini" id="btnTop20" onclick="setScanMode('TOP',20,1)">Top 20 (1s)</button>
          <button class="mini" id="btnTop50" onclick="setScanMode('TOP',50,1)">Top 50 (1s)</button>
          <button class="mini" id="btnAll5" onclick="setScanMode('ALL',500,5)">All Coins (5s)</button>
          <button class="mini" id="btnAll10" onclick="setScanMode('ALL',500,10)">All Coins (10s)</button>
          <input id="coinSearch" type="text" placeholder="Search coin..." style="width:110px;" />
        </div>
      </div>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>Coin</th><th>Strategy Direction</th><th>Delta FR (8h)</th><th>Bybit FR (8h)</th>
              <th>8h Net Spread</th><th>APR %</th><th>Entry Basis</th><th>Breakeven (M/T)</th>
              <th>Next Settle</th><th>24h Vol</th><th>Action</th>
            </tr>
          </thead>
          <tbody id="scanBody"><tr><td colspan="11" style="text-align:center; color:var(--muted);">Loading perpetual funding rates...</td></tr></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Open Funding Paper Positions</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr><th>Coin</th><th>Strategy Name</th><th>Direction</th><th>Lev</th><th>Margin</th><th>Settles</th><th>Funding (₹)</th><th>Basis (₹)</th><th>Fees (₹)</th><th>Net P&L (₹ | ROI%)</th><th>Action</th></tr>
          </thead>
          <tbody id="openBody"><tr><td colspan="11" style="text-align:center; color:var(--muted);">No open funding positions.</td></tr></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0; font-size:15px;">Closed Funding Paper Trades</h3>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr><th>Closed At</th><th>Coin</th><th>Strategy Name</th><th>Lev</th><th>Settles</th><th>Funding (₹)</th><th>Fees (₹)</th><th>Net P&L (₹ | ROI%)</th><th>Reason</th></tr>
          </thead>
          <tbody id="closedBody"><tr><td colspan="9" style="text-align:center; color:var(--muted);">No closed funding trades yet.</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <script>
    {SAFE_FETCH_JS}
    let scanMode = "TOP";
    let topN = 10;
    let scanIntervalSec = 1;
    let timer = null;
    let algoEnabled = false;
    let latestRows = [];
    let latestPaper = null;
    let cfgSynced = false;

    function fmtInr(v) {{ return (v >= 0 ? "+₹" : "-₹") + Math.abs(Math.round(v)).toLocaleString(); }}
    function fmtSec(s) {{
      const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), sec = s % 60;
      return `${{String(h).padStart(2,'0')}}:${{String(m).padStart(2,'0')}}:${{String(sec).padStart(2,'0')}}`;
    }}

    function setScanMode(mode, n, sec) {{
      scanMode = mode; topN = n; scanIntervalSec = sec;
      document.getElementById("scanModeLabel").textContent = mode === "TOP" ? `Top ${{n}} Tick-by-Tick (1s)` : `All Coins (${{sec}}s)`;
      ["btnTop10","btnTop20","btnTop50","btnAll5","btnAll10"].forEach(id => document.getElementById(id).className = "mini");
      const activeId = mode === "TOP" ? (n === 10 ? "btnTop10" : (n === 20 ? "btnTop20" : "btnTop50")) : (sec === 5 ? "btnAll5" : "btnAll10");
      document.getElementById(activeId).className = "mini primary";
      clearInterval(timer);
      fetchFundingScan();
      timer = setInterval(fetchFundingScan, sec * 1000);
    }}

    function renderStrategies(strats) {{
      const grid = document.getElementById("stratGrid");
      const keys = Object.keys(strats || {{}});
      grid.innerHTML = keys.map((name, idx) => {{
        const s = strats[name];
        const onCls = s.enabled ? "on" : "";
        const btnCls = s.enabled ? "mini toggle-on" : "mini";
        const extraField = name === "Basis-Adjusted Entry"
          ? `<div class="field"><label>Min Basis %</label><input id="st_basis_${{idx}}" type="number" step="0.01" value="${{s.min_basis_pct ?? 0.05}}" style="width:75px;" /></div>`
          : `<div class="field"><label>Entry Win (s)</label><input id="st_win_${{idx}}" type="number" step="60" value="${{s.entry_window_sec ?? 28800}}" style="width:85px;" /></div>`;
        return `<div class="strat-card ${{onCls}}" data-strat="${{name}}">
          <div style="display:flex; justify-content:space-between; align-items:center; gap:8px; margin-bottom:6px;">
            <b style="font-size:14px; color:var(--gold);">${{name}}</b>
            <button class="${{btnCls}}" onclick="toggleStrat('${{name}}')">${{s.enabled ? "Algo: ON" : "Algo: OFF"}}</button>
          </div>
          <div style="font-size:12px; color:var(--text); margin-bottom:4px;">${{s.description || ""}}</div>
          <div style="font-size:11.5px; color:var(--muted); margin-bottom:8px;">⚠️ ${{s.risk_note || ""}}</div>
          <div class="controls" style="gap:8px;">
            <div class="field"><label>Min 8h %</label><input id="st_spread_${{idx}}" type="number" step="0.01" value="${{s.min_spread_8h_pct}}" style="width:75px;" /></div>
            <div class="field"><label>Leverage</label><input id="st_lev_${{idx}}" type="number" step="1" min="1" max="20" value="${{s.leverage}}" style="width:65px;" /></div>
            <div class="field"><label>Max Trades</label><input id="st_max_${{idx}}" type="number" step="1" min="1" max="10" value="${{s.max_trades}}" style="width:70px;" /></div>
            <div class="field"><label>Alloc %</label><input id="st_alloc_${{idx}}" type="number" step="1" min="1" max="50" value="${{s.alloc_pct}}" style="width:65px;" /></div>
            ${{extraField}}
          </div>
        </div>`;
      }}).join("");
    }}

    function collectStrategiesFromDom() {{
      const out = {{}};
      const cards = document.querySelectorAll(".strat-card");
      cards.forEach((card, idx) => {{
        const name = card.getAttribute("data-strat");
        const cur = (latestPaper && latestPaper.strategies && latestPaper.strategies[name]) || {{}};
        const obj = {{
          enabled: !!cur.enabled,
          min_spread_8h_pct: parseFloat(document.getElementById(`st_spread_${{idx}}`)?.value) || 0.03,
          leverage: parseFloat(document.getElementById(`st_lev_${{idx}}`)?.value) || 3,
          max_trades: parseInt(document.getElementById(`st_max_${{idx}}`)?.value) || 2,
          alloc_pct: parseFloat(document.getElementById(`st_alloc_${{idx}}`)?.value) || 15,
        }};
        const basisEl = document.getElementById(`st_basis_${{idx}}`);
        if (basisEl) obj.min_basis_pct = parseFloat(basisEl.value) || 0.05;
        const winEl = document.getElementById(`st_win_${{idx}}`);
        if (winEl) obj.entry_window_sec = parseInt(winEl.value) || 28800;
        out[name] = obj;
      }});
      return out;
    }}

    async function toggleStrat(name) {{
      if (!latestPaper || !latestPaper.strategies) return;
      const cur = latestPaper.strategies[name];
      if (!cur) return;
      const strats = collectStrategiesFromDom();
      strats[name].enabled = !cur.enabled;
      const data = await fetchJsonSafe("/api/funding/config", {{
        method: "POST", headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{strategies: strats}})
      }});
      renderPaper(data.paper, true);
    }}

    function renderPaper(p, forceStrats = false) {{
      if (!p) return;
      latestPaper = p;
      algoEnabled = !!p.algo_enabled;
      const btn = document.getElementById("toggleAlgoBtn");
      btn.textContent = algoEnabled ? "Start Funding Algo: ON" : "Start Funding Algo: OFF";
      btn.className = algoEnabled ? "toggle-on" : "";

      if (!cfgSynced && p.config) {{
        cfgSynced = true;
        document.getElementById("fDeltaRate").value = p.config.delta_rate ?? 85;
        document.getElementById("fBybitRate").value = p.config.bybit_rate ?? 102;
        document.getElementById("fFeeMode").value = p.config.fee_mode || "MAKER";
        document.getElementById("fMinVol").value = p.config.min_vol_usd ?? 500000;
        document.getElementById("fMaxOpen").value = p.config.max_open_trades ?? 6;
        document.getElementById("fFlipExit").value = String(p.config.flip_exit_enabled !== false);
        renderStrategies(p.strategies);
      }} else if (forceStrats) {{
        renderStrategies(p.strategies);
      }}

      document.getElementById("kpiEquity").textContent = "₹" + Math.round(p.equity_inr).toLocaleString();
      document.getElementById("kpiTotalPnl").textContent = "Net P&L: " + fmtInr(p.total_pnl_inr);
      document.getElementById("kpiCash").textContent = "₹" + Math.round(p.delta_cash_inr).toLocaleString() + " / ₹" + Math.round(p.bybit_cash_inr).toLocaleString();
      document.getElementById("kpiFunding").textContent = fmtInr(p.total_funding_inr);
      document.getElementById("kpiUnrealized").textContent = "Unrealized: " + fmtInr(p.unrealized_pnl_inr);
      document.getElementById("kpiRealized").textContent = fmtInr(p.realized_pnl_inr);
      document.getElementById("kpiTradeCount").textContent = `Open: ${{(p.open_positions||[]).length}} | Closed: ${{(p.closed_trades||[]).length}}`;

      // Strategy Perf Table + Visual Bars
      const perf = p.strategy_perf || {{}};
      const pKeys = Object.keys(perf);
      const maxAbs = Math.max(100, ...pKeys.map(k => Math.abs(perf[k].net_pnl_inr || 0)));
      document.getElementById("stratPerfChart").innerHTML = pKeys.map(k => {{
        const v = perf[k].net_pnl_inr || 0;
        const w = Math.max(4, Math.round((Math.abs(v) / maxAbs) * 100));
        const col = v >= 0 ? "var(--green)" : "var(--red)";
        return `<div style="display:flex; align-items:center; gap:8px; margin-bottom:5px; font-size:12px;">
          <div style="width:140px; color:var(--muted); overflow:hidden; text-overflow:ellipsis;">${{k}}</div>
          <div style="flex:1; background:#0b0e14; height:12px; border-radius:4px; overflow:hidden;">
            <div style="width:${{w}}%; height:100%; background:${{col}};"></div>
          </div>
          <div style="width:85px; text-align:right; color:${{col}}; font-weight:700;">${{fmtInr(v)}}</div>
        </div>`;
      }}).join("");

      document.getElementById("stratPerfBody").innerHTML = pKeys.map(k => {{
        const s = perf[k];
        const wr = s.trades > 0 ? Math.round((s.wins / s.trades) * 100) : 0;
        return `<tr><td><b>${{k}}</b></td><td>${{s.trades}}</td><td>${{wr}}%</td><td style="color:var(--green);">${{fmtInr(s.funding_inr)}}</td><td style="color:${{s.net_pnl_inr>=0?'var(--green)':'var(--red)'}};">${{fmtInr(s.net_pnl_inr)}}</td></tr>`;
      }}).join("");

      // Portfolio Equity SVG
      const ph = p.portfolio_history || [];
      const svg = document.getElementById("portSvg");
      if (ph.length > 0) {{
        const vals = ph.map(x => x.equity_inr);
        let minV = Math.min(...vals), maxV = Math.max(...vals);
        if (maxV === minV) {{ maxV += 1000; minV -= 1000; }}
        const xOf = i => ph.length === 1 ? 300 : 40 + (i / (ph.length - 1)) * 540;
        const yOf = v => 180 - ((v - minV) / (maxV - minV)) * 160;
        const dPath = ph.map((pt, i) => (i === 0 ? "M" : "L") + xOf(i).toFixed(1) + "," + yOf(pt.equity_inr).toFixed(1)).join(" ");
        svg.innerHTML = `<path d="${{dPath}}" fill="none" stroke="#2ea043" stroke-width="2.5" />` +
          ph.map((pt, i) => `<circle cx="${{xOf(i)}}" cy="${{yOf(pt.equity_inr)}}" r="3" fill="#f0b90b"><title>${{pt.time_ist}} IST | Equity: ₹${{Math.round(pt.equity_inr).toLocaleString()}} | Funding: ₹${{Math.round(pt.funding_inr).toLocaleString()}}</title></circle>`).join("");
      }}

      const ob = document.getElementById("openBody");
      if (!p.open_positions || p.open_positions.length === 0) {{
        ob.innerHTML = '<tr><td colspan="11" style="text-align:center; color:var(--muted);">No open funding positions.</td></tr>';
      }} else {{
        ob.innerHTML = p.open_positions.map(pos => `<tr>
          <td><b>${{pos.base}}</b></td>
          <td><span class="pill pill-good">${{pos.strategy_name}}</span></td>
          <td>Long ${{pos.long_ex}} / Short ${{pos.short_ex}}</td>
          <td>${{pos.leverage}}x</td>
          <td>₹${{Math.round(pos.margin_total_inr).toLocaleString()}}</td>
          <td>${{pos.settlements_count}}</td>
          <td style="color:var(--green);">${{fmtInr(pos.funding_collected_inr)}}</td>
          <td>${{fmtInr(pos.basis_pnl_inr)}}</td>
          <td>₹${{Math.round(pos.fees_inr).toLocaleString()}}</td>
          <td style="color:${{pos.net_pnl_inr>=0?'var(--green)':'var(--red)'}}; font-weight:700;">${{fmtInr(pos.net_pnl_inr)}} (${{pos.roi_pct}}%)</td>
          <td><button class="mini danger" onclick="closeFunding('${{pos.id}}')">Close</button></td>
        </tr>`).join("");
      }}

      const cb = document.getElementById("closedBody");
      if (!p.closed_trades || p.closed_trades.length === 0) {{
        cb.innerHTML = '<tr><td colspan="9" style="text-align:center; color:var(--muted);">No closed funding trades yet.</td></tr>';
      }} else {{
        cb.innerHTML = p.closed_trades.map(t => `<tr>
          <td>${{t.closed_at}}</td>
          <td><b>${{t.base}}</b></td>
          <td><span class="pill pill-mod">${{t.strategy_name}}</span></td>
          <td>${{t.leverage}}x</td>
          <td>${{t.settlements_count}}</td>
          <td style="color:var(--green);">${{fmtInr(t.funding_collected_inr)}}</td>
          <td>₹${{Math.round(t.fees_inr).toLocaleString()}}</td>
          <td style="color:${{t.net_pnl_inr>=0?'var(--green)':'var(--red)'}}; font-weight:700;">${{fmtInr(t.net_pnl_inr)}} (${{t.roi_pct}}%)</td>
          <td>${{t.reason}}</td>
        </tr>`).join("");
      }}
    }}

    async function fetchFundingScan() {{
      try {{
        const q = new URLSearchParams({{
          mode: scanMode,
          top_n: topN,
          scan_interval: scanIntervalSec,
          search: document.getElementById("coinSearch").value.trim(),
        }});
        const data = await fetchJsonSafe("/api/funding/scan?" + q.toString());
        document.getElementById("lastUpdate").textContent = data.timestamp_ist || "—";
        document.getElementById("counts").textContent = `Delta Perps: ${{data.delta_count}} | Bybit Perps: ${{data.bybit_count}} | Matched: ${{data.matched_count}}`;
        const eb = document.getElementById("errorBanner");
        if (data.errors && data.errors.length) {{ eb.style.display = "block"; eb.textContent = data.errors.join(" | "); }}
        else {{ eb.style.display = "none"; }}

        latestRows = data.rows || [];
        const sb = document.getElementById("scanBody");
        if (latestRows.length === 0) {{
          sb.innerHTML = '<tr><td colspan="11" style="text-align:center; color:var(--muted);">No matching perpetuals found.</td></tr>';
        }} else {{
          sb.innerHTML = latestRows.map((r, idx) => `<tr>
            <td><b>${{r.base}}</b></td>
            <td>Long <b>${{r.long_ex}}</b> / Short <b>${{r.short_ex}}</b></td>
            <td>${{r.delta_fr_8h}}% <span style="color:var(--muted);font-size:11px;">(${{r.delta_interval_h}}h)</span></td>
            <td>${{r.bybit_fr_8h}}% <span style="color:var(--muted);font-size:11px;">(${{r.bybit_interval_h}}h)</span></td>
            <td class="${{r.spread_8h_pct >= 0.05 ? 'ret-high' : ''}}">${{r.spread_8h_pct}}%</td>
            <td class="${{r.apr_pct >= 50 ? 'ret-high' : ''}}">${{r.apr_pct}}%</td>
            <td style="color:${{r.basis_pct >= 0 ? 'var(--green)' : 'var(--red)'}};">${{r.basis_pct}}%</td>
            <td>${{r.be_maker_hrs}}h / ${{r.be_taker_hrs}}h</td>
            <td>${{fmtSec(r.next_settle_sec)}}</td>
            <td>$${{Math.round(r.min_vol_usd / 1000).toLocaleString()}}k</td>
            <td><button class="mini success" onclick="openManual(${{idx}})">Paper Trade</button></td>
          </tr>`).join("");
        }}
        renderPaper(data.paper);
      }} catch (e) {{
        const eb = document.getElementById("errorBanner");
        eb.style.display = "block";
        eb.textContent = "Funding scan error: " + e.message;
      }}
    }}

    async function openManual(idx) {{
      const row = latestRows[idx];
      if (!row) return;
      const data = await fetchJsonSafe("/api/funding/manual", {{
        method: "POST", headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{row, strategy_name: "Manual Trade", leverage: 3, alloc_pct: 15}})
      }});
      renderPaper(data.paper);
    }}

    async function closeFunding(id) {{
      const data = await fetchJsonSafe("/api/funding/close/" + encodeURIComponent(id), {{method: "POST"}});
      renderPaper(data.paper);
    }}

    async function quickDep(amt) {{
      const target = document.getElementById("depTarget").value;
      const data = await fetchJsonSafe("/api/funding/deposit", {{
        method: "POST", headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify({{amount_inr: amt, target}})
      }});
      renderPaper(data.paper);
    }}
    function customDep() {{
      const amt = parseFloat(document.getElementById("customDepAmt").value);
      if (amt > 0) quickDep(amt);
    }}

    async function saveConfig(toggleAlgo) {{
      const payload = {{
        algo_enabled: toggleAlgo !== undefined ? toggleAlgo : algoEnabled,
        config: {{
          delta_rate: parseFloat(document.getElementById("fDeltaRate").value) || 85,
          bybit_rate: parseFloat(document.getElementById("fBybitRate").value) || 102,
          fee_mode: document.getElementById("fFeeMode").value,
          min_vol_usd: parseFloat(document.getElementById("fMinVol").value) || 500000,
          max_open_trades: parseInt(document.getElementById("fMaxOpen").value) || 6,
          flip_exit_enabled: document.getElementById("fFlipExit").value === "true",
        }},
        strategies: collectStrategiesFromDom(),
      }};
      const data = await fetchJsonSafe("/api/funding/config", {{
        method: "POST", headers: {{"Content-Type": "application/json"}},
        body: JSON.stringify(payload)
      }});
      renderPaper(data.paper, true);
    }}

    document.getElementById("toggleAlgoBtn").addEventListener("click", () => saveConfig(!algoEnabled));
    document.getElementById("saveAllBtn").addEventListener("click", () => saveConfig(algoEnabled));
    document.getElementById("resetFundingBtn").addEventListener("click", async () => {{
      const data = await fetchJsonSafe("/api/funding/reset", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{capital_inr: 1000000}})}});
      renderPaper(data.paper, true);
    }});
    document.getElementById("coinSearch").addEventListener("input", fetchFundingScan);

    setScanMode("TOP", 10, 1);
  </script>
</body>
</html>
"""

LIVE_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Gold Detector v6 — Live Algo Trading PIN Vault</title>
  <style>{SHARED_CSS}</style>
</head>
<body>
  <div class="container">
    <header>
      <div style="display:flex; align-items:center; gap:14px; flex-wrap:wrap;">
        <h1>Gold Detector v6</h1>
        {nav_html("live")}
      </div>
      <div class="status">
        <span><span class="dot"></span> PIN-Protected Live Vault</span>
      </div>
    </header>

    <div id="errorBanner" class="error-banner"></div>
    <div id="infoBanner" class="info-banner"></div>

    <div id="lockCard" class="card" style="max-width:460px; margin:30px auto;">
      <h3 style="margin-top:0;">Unlock Live Algo Trading Vault</h3>
      <p style="font-size:13px; color:var(--muted);">Enter your Vault PIN (default: <b>1234</b>) to manage API keys, live execution toggles, and safety limits.</p>
      <div style="display:flex; gap:8px;">
        <input id="pinInput" type="password" placeholder="Enter PIN" style="flex:1;" />
        <button class="primary" onclick="unlockVault()">Unlock</button>
      </div>
    </div>

    <div id="vaultPanel" style="display:none;">
      <div class="card">
        <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:12px;">
          <h3 style="margin:0;">Live Execution Controls & Safety Caps</h3>
          <div style="display:flex; gap:8px;">
            <button class="primary" onclick="saveVault()">Save Vault & Settings</button>
            <button class="danger" onclick="tripKillSwitch()">🛑 EMERGENCY KILL SWITCH</button>
          </div>
        </div>
        <div class="controls">
          <div class="field"><label>Options Live Algo</label><select id="optLive"><option value="false">OFF (Paper Only)</option><option value="true">ON (Live)</option></select></div>
          <div class="field"><label>Funding Live Algo</label><select id="fundLive"><option value="false">OFF (Paper Only)</option><option value="true">ON (Live)</option></select></div>
          <div class="field"><label>Execution Mode</label><select id="dryRun"><option value="true">Dry-Run Pre-Flight Only</option><option value="false">Real Orders (Caution)</option></select></div>
          <div class="field"><label>Max Live Trades</label><input id="maxLiveTrades" type="number" value="2" min="1" max="10" style="width:90px;" /></div>
          <div class="field"><label>Max Cap / Trade (₹)</label><input id="maxLiveCap" type="number" value="25000" step="5000" style="width:130px;" /></div>
        </div>
      </div>

      <div class="card">
        <h3 style="margin-top:0;">Exchange API Keys (Encrypted/Masked at Rest)</h3>
        <div class="controls">
          <div class="field" style="min-width:240px;"><label>Delta India API Key (<span id="mDeltaK">—</span>)</label><input id="deltaApiKey" type="password" placeholder="Leave blank to keep existing" /></div>
          <div class="field" style="min-width:240px;"><label>Delta India API Secret (<span id="mDeltaS">—</span>)</label><input id="deltaApiSecret" type="password" placeholder="Leave blank to keep existing" /></div>
          <div class="field" style="min-width:240px;"><label>Bybit / CS API Key (<span id="mBybitK">—</span>)</label><input id="bybitApiKey" type="password" placeholder="Leave blank to keep existing" /></div>
          <div class="field" style="min-width:240px;"><label>Bybit / CS API Secret (<span id="mBybitS">—</span>)</label><input id="bybitApiSecret" type="password" placeholder="Leave blank to keep existing" /></div>
        </div>
      </div>

      <div class="card">
        <h3 style="margin-top:0;">Change Vault PIN</h3>
        <div class="controls">
          <div class="field"><label>Current PIN</label><input id="oldPin" type="password" style="width:130px;" /></div>
          <div class="field"><label>New PIN (4+ chars)</label><input id="newPin" type="password" style="width:150px;" /></div>
          <button onclick="changePin()">Update PIN</button>
        </div>
      </div>

      <div class="card">
        <h3 style="margin-top:0;">Live Vault Audit Log</h3>
        <table><thead><tr><th>Time (IST)</th><th>Event</th><th>Details</th></tr></thead><tbody id="logBody"></tbody></table>
      </div>
    </div>
  </div>

  <script>
    {SAFE_FETCH_JS}
    let vaultToken = sessionStorage.getItem("gd_vault_token") || "";

    async function loadVault() {{
      const data = await fetchJsonSafe("/api/live/status", {{headers: {{"X-Vault-Token": vaultToken}}}});
      const v = data.vault;
      if (!v || !v.unlocked) {{
        document.getElementById("lockCard").style.display = "block";
        document.getElementById("vaultPanel").style.display = "none";
        return;
      }}
      document.getElementById("lockCard").style.display = "none";
      document.getElementById("vaultPanel").style.display = "block";

      const s = v.settings || {{}};
      document.getElementById("optLive").value = String(!!s.options_live_enabled);
      document.getElementById("fundLive").value = String(!!s.funding_live_enabled);
      document.getElementById("dryRun").value = String(s.dry_run_only !== false);
      document.getElementById("maxLiveTrades").value = s.max_live_trades ?? 2;
      document.getElementById("maxLiveCap").value = s.max_capital_per_trade_inr ?? 25000;

      const mk = v.masked_keys || {{}};
      document.getElementById("mDeltaK").textContent = mk.delta_api_key || "Not set";
      document.getElementById("mDeltaS").textContent = mk.delta_api_secret || "Not set";
      document.getElementById("mBybitK").textContent = mk.bybit_api_key || "Not set";
      document.getElementById("mBybitS").textContent = mk.bybit_api_secret || "Not set";

      const lb = document.getElementById("logBody");
      lb.innerHTML = (v.logs || []).map(l => `<tr><td>${{l.time}}</td><td><b>${{l.event}}</b></td><td>${{l.message}}</td></tr>`).join("") ||
        '<tr><td colspan="3" style="color:var(--muted);">No events logged yet.</td></tr>';
    }}

    async function unlockVault() {{
      try {{
        const pin = document.getElementById("pinInput").value;
        const data = await fetchJsonSafe("/api/live/unlock", {{method: "POST", headers: {{"Content-Type": "application/json"}}, body: JSON.stringify({{pin}})}});
        if (!data.ok) throw new Error(data.message || "Invalid PIN");
        vaultToken = data.token;
        sessionStorage.setItem("gd_vault_token", vaultToken);
        document.getElementById("errorBanner").style.display = "none";
        loadVault();
      }} catch (e) {{
        const eb = document.getElementById("errorBanner");
        eb.style.display = "block"; eb.textContent = e.message;
      }}
    }}

    async function saveVault() {{
      const payload = {{
        options_live_enabled: document.getElementById("optLive").value === "true",
        funding_live_enabled: document.getElementById("fundLive").value === "true",
        dry_run_only: document.getElementById("dryRun").value === "true",
        max_live_trades: parseInt(document.getElementById("maxLiveTrades").value) || 2,
        max_capital_per_trade_inr: parseFloat(document.getElementById("maxLiveCap").value) || 25000,
        kill_switch_tripped: false,
        delta_api_key: document.getElementById("deltaApiKey").value,
        delta_api_secret: document.getElementById("deltaApiSecret").value,
        bybit_api_key: document.getElementById("bybitApiKey").value,
        bybit_api_secret: document.getElementById("bybitApiSecret").value,
      }};
      await fetchJsonSafe("/api/live/save", {{method: "POST", headers: {{"Content-Type": "application/json", "X-Vault-Token": vaultToken}}, body: JSON.stringify(payload)}});
      ["deltaApiKey","deltaApiSecret","bybitApiKey","bybitApiSecret"].forEach(id => document.getElementById(id).value = "");
      loadVault();
    }}

    async function tripKillSwitch() {{
      await fetchJsonSafe("/api/live/kill", {{method: "POST", headers: {{"X-Vault-Token": vaultToken}}}});
      loadVault();
    }}

    async function changePin() {{
      const data = await fetchJsonSafe("/api/live/change-pin", {{
        method: "POST", headers: {{"Content-Type": "application/json", "X-Vault-Token": vaultToken}},
        body: JSON.stringify({{old_pin: document.getElementById("oldPin").value, new_pin: document.getElementById("newPin").value}})
      }});
      const ib = document.getElementById("infoBanner");
      ib.style.display = "block"; ib.textContent = data.message;
    }}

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


@app.get("/funding", response_class=HTMLResponse)
def funding_page() -> HTMLResponse:
    return HTMLResponse(FUNDING_HTML)


@app.get("/live", response_class=HTMLResponse)
def live_page() -> HTMLResponse:
    return HTMLResponse(LIVE_HTML)


if __name__ == "__main__":
    print("Starting Gold Detector v6 (Scanner: / | Options Paper: /paper | Funding: /funding | Live Vault: /live) ...")
    uvicorn.run(app, host="0.0.0.0", port=8000)
