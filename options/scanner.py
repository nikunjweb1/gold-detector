"""
Options Arbitrage Scanner (Delta Exchange India vs. Bybit / CoinSwitch)
Includes 2-second shared market cache and 5-minute anti-flicker ROI Opportunity Session Tracker.
"""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import math
import re
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from config import (
    DELTA_TICKERS_URL,
    MONTH_MAP,
    SESSION,
    SUPPORTED_ASSETS,
    atomic_save_json,
    bybit_request_json,
    ist_now,
    ist_str,
    load_json,
    safe_float,
)

DELTA_RE = re.compile(r"^([CP])-(BTC|ETH|XAUT)-(\d+(?:\.\d+)?)-(\d{6})$")
BYBIT_RE = re.compile(r"^(BTC|ETH|XAUT)-(\d{1,2})([A-Z]{3})(\d{2})-(\d+(?:\.\d+)?)-([CP])(?:-(?:USDT|USDC))?$")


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


def fetch_delta_options(
    assets: Tuple[str, ...] = SUPPORTED_ASSETS, timeout: float = 5.0
) -> Dict[Tuple[str, str, str, float], Dict[str, Any]]:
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


def fetch_bybit_options_for_coin(
    base_coin: str, timeout: float = 5.0
) -> Dict[Tuple[str, str, str, float], Dict[str, Any]]:
    params = {"category": "option", "baseCoin": base_coin}
    payload = bybit_request_json("/v5/market/tickers", params=params, timeout=timeout)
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
        raise RuntimeError(
            f"Bybit ({base_coin}) returned {len(items)} items but none matched symbol format. Samples: {unparsed_samples}"
        )
    return parsed


def fetch_bybit_options(
    assets: Tuple[str, ...] = SUPPORTED_ASSETS, timeout: float = 5.0
) -> Tuple[Dict[Tuple[str, str, str, float], Dict[str, Any]], List[str]]:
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


def compute_real_option_leg_fee(
    qty: float,
    option_price_usd: float,
    spot_usd: float,
    notional_fee_pct: float = 0.015,
    premium_cap_pct: float = 10.0,
    gst_pct: float = 0.0,
) -> Dict[str, Any]:
    """
    Real-exchange crypto options fee model:
    Leg Fee ($) = min(Spot * Qty * NotionalFee%, OptionPrice * Qty * PremiumCap%) * (1 + GST%)
    """
    q = max(0.0, float(qty))
    opt_p = max(0.0, float(option_price_usd))
    sp = max(0.0, float(spot_usd))
    notional_fee_usd = sp * q * (max(0.0, float(notional_fee_pct)) / 100.0)
    cap_fee_usd = opt_p * q * (max(0.0, float(premium_cap_pct)) / 100.0)
    base_fee_usd = min(notional_fee_usd, cap_fee_usd) if sp > 0 else cap_fee_usd
    gst_usd = base_fee_usd * (max(0.0, float(gst_pct)) / 100.0)
    total_fee_usd = base_fee_usd + gst_usd
    return {
        "notional_fee_usd": round(notional_fee_usd, 4),
        "cap_fee_usd": round(cap_fee_usd, 4),
        "base_fee_usd": round(base_fee_usd, 4),
        "gst_usd": round(gst_usd, 4),
        "total_fee_usd": round(total_fee_usd, 4),
        "capped_by_premium": bool(sp > 0 and cap_fee_usd <= notional_fee_usd),
    }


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
    spot_usd: float = 0.0,
    delta_fee_pct: float = 0.015,
    delta_cap_pct: float = 10.0,
    delta_gst_pct: float = 18.0,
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
    if spot_usd > 0:
        unit_fee_usd = compute_real_option_leg_fee(1.0, buy_price_usd, spot_usd, delta_fee_pct, delta_cap_pct, delta_gst_pct)["total_fee_usd"]
    else:
        unit_fee_usd = min(fee_per_leg_usd, buy_price_usd * 0.125)
    unit_capital_inr = ((buy_price_usd + unit_fee_usd) * delta_rate) + max(sell_price_usd * shark_rate * 0.10, 1.0)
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
    fee_per_leg_usd: Optional[float] = None,
    spot_usd: float = 0.0,
    delta_fee_pct: float = 0.015,
    delta_cap_pct: float = 10.0,
    delta_gst_pct: float = 18.0,
    shark_fee_pct: float = 0.020,
    shark_cap_pct: float = 12.5,
    shark_gst_pct: float = 0.0,
) -> Dict[str, Any]:
    buy_gross_usd = buy_price_usd * qty
    sell_gross_usd = sell_price_usd * qty

    if spot_usd > 0 or fee_per_leg_usd is None:
        d_fee_info = compute_real_option_leg_fee(qty, buy_price_usd, spot_usd, delta_fee_pct, delta_cap_pct, delta_gst_pct)
        s_fee_info = compute_real_option_leg_fee(qty, sell_price_usd, spot_usd, shark_fee_pct, shark_cap_pct, shark_gst_pct)
        fee_delta_usd = d_fee_info["total_fee_usd"]
        fee_shark_usd = s_fee_info["total_fee_usd"]
    else:
        fee_delta_usd = fee_per_leg_usd * qty
        fee_shark_usd = fee_per_leg_usd * qty
        d_fee_info = {"total_fee_usd": round(fee_delta_usd, 4), "capped_by_premium": False, "gst_usd": 0.0, "base_fee_usd": round(fee_delta_usd, 4), "notional_fee_usd": round(fee_delta_usd, 4), "cap_fee_usd": round(fee_delta_usd, 4)}
        s_fee_info = {"total_fee_usd": round(fee_shark_usd, 4), "capped_by_premium": False, "gst_usd": 0.0, "base_fee_usd": round(fee_shark_usd, 4), "notional_fee_usd": round(fee_shark_usd, 4), "cap_fee_usd": round(fee_shark_usd, 4)}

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
        "delta_fee_detail": d_fee_info,
        "shark_fee_detail": s_fee_info,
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
    max_trade_inr: float = 200000.0,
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

        spot_val = round(d["spot"] or b["spot"], 2)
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
            spot_usd=spot_val,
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


# ---------------------------------------------------------------------------
# 24/7 ROI Opportunity Session Tracker (5-min anti-flicker + 5% hysteresis)
# ---------------------------------------------------------------------------

ROI_TIERS = [400, 300, 200, 150, 100, 50]


def _tier_for_roi(roi: float) -> Optional[str]:
    for t in ROI_TIERS:
        if roi >= t:
            return f"{t}%+"
    return None


class ROISessionTracker:
    """
    Persistent 24/7 ROI Opportunity Session Tracker (no midnight wipe):
    - Keeps rolling 14-day history across midnight & server restarts/deployments.
    - Auto-migrates legacy sessions in roi_stats.json (extracting asset/expiry if missing).
    - Only counts GOOD liquidity trades (ignores MODERATE and THIN).
    - Only counts near-term expiries under 2 weeks (0 <= days_left < 14).
    - 5-minute cooldown + 5% hysteresis buffer + Option A (Peak Tier only).
    """

    RETENTION_SEC = 14 * 86400

    def __init__(self, cooldown_sec: int = 300) -> None:
        self.lock = threading.Lock()
        self.cooldown_sec = cooldown_sec
        saved = load_json("roi_stats.json", {})
        self.date_ist: str = saved.get("date_ist") or ist_now().strftime("%Y-%m-%d")
        self.sessions: List[Dict[str, Any]] = saved.get("sessions") or []
        self.hourly_counts: Dict[str, Dict[str, int]] = saved.get("hourly_counts") or {}
        self._migrate_and_prune()

    @staticmethod
    def _days_left_ist(expiry_str: str) -> Optional[int]:
        try:
            exp_date = datetime.strptime(expiry_str, "%Y-%m-%d").date()
            today_ist = ist_now().date()
            return (exp_date - today_ist).days
        except Exception:
            return None

    def _migrate_and_prune(self) -> None:
        """Preserve old sessions across updates/midnight; backfill missing fields and prune >14d old."""
        now_ts = time.time()
        today = ist_now().strftime("%Y-%m-%d")
        self.date_ist = today
        kept: List[Dict[str, Any]] = []
        changed = False

        for s in self.sessions:
            if not isinstance(s, dict):
                changed = True
                continue
            last_ts = safe_float(s.get("last_seen_ts") or s.get("start_ts"), now_ts)
            if (now_ts - last_ts) > self.RETENTION_SEC:
                changed = True
                continue

            # Backfill asset & expiry from contract string like "ETH 2026-12-19 $1340 P"
            contract = str(s.get("contract") or "")
            parts = contract.split()
            if not s.get("asset") and len(parts) >= 1:
                s["asset"] = parts[0]
                changed = True
            if not s.get("expiry") and len(parts) >= 2 and re.match(r"^\d{4}-\d{2}-\d{2}$", parts[1]):
                s["expiry"] = parts[1]
                changed = True
            if not s.get("liquidity_tier"):
                s["liquidity_tier"] = "GOOD"
                changed = True
            if not s.get("date_ist"):
                s["date_ist"] = today
                changed = True
            kept.append(s)

        if len(kept) > 2000:
            kept = kept[-2000:]
            changed = True
        self.sessions = kept
        if changed:
            self._rebuild_hourly_locked()
            atomic_save_json(
                "roi_stats.json",
                {
                    "date_ist": self.date_ist,
                    "sessions": self.sessions,
                    "hourly_counts": self.hourly_counts,
                },
            )

    def _rebuild_hourly_locked(self) -> None:
        new_hourly: Dict[str, Dict[str, int]] = {}
        for s in self.sessions:
            if str(s.get("liquidity_tier") or "").upper() != "GOOD":
                continue
            dl = self._days_left_ist(str(s.get("expiry") or ""))
            if dl is None or dl < 0 or dl >= 14:
                continue
            hk = s.get("hour") or "00:00"
            hb = new_hourly.setdefault(hk, {"total": 0, "max_tier": 0})
            hb["total"] += 1
            try:
                t_num = int(str(s.get("peak_tier") or "0%+").replace("%+", ""))
            except ValueError:
                t_num = 0
            if t_num > hb["max_tier"]:
                hb["max_tier"] = t_num
        self.hourly_counts = new_hourly

    def _roll_day_if_needed(self) -> None:
        today = ist_now().strftime("%Y-%m-%d")
        if today != self.date_ist:
            self._migrate_and_prune()

    def record_scan(self, rows: List[Dict[str, Any]]) -> None:
        now_dt = ist_now()
        now_ts = time.time()
        today_str = now_dt.strftime("%Y-%m-%d")
        hour_key = now_dt.strftime("%H:00")
        hm = now_dt.strftime("%H:%M")

        with self.lock:
            self._roll_day_if_needed()
            changed = False

            for r in rows:
                # Filter 1: Only count GOOD quality (high-liquidity) trades
                if str(r.get("liquidity_tier") or "").upper() != "GOOD":
                    continue

                # Filter 2: Only count near-term expiries under 2 weeks (0..13 days)
                expiry_str = str(r.get("expiry") or "")
                days_left = self._days_left_ist(expiry_str)
                if days_left is None or days_left < 0 or days_left >= 14:
                    continue

                roi = safe_float(r.get("return_pct"))
                tier = _tier_for_roi(roi)
                if not tier:
                    continue
                strike_val = r["strike"]
                strike_lbl = int(strike_val) if strike_val == int(strike_val) else strike_val
                contract_id = f"{r['asset']} {expiry_str} ${strike_lbl} {r['type'][0]}"

                existing = None
                for s in reversed(self.sessions):
                    if s["contract"] == contract_id:
                        existing = s
                        break

                if existing and (
                    now_ts - existing["last_seen_ts"] <= self.cooldown_sec
                    or (roi >= existing["peak_roi"] - 5.0 and now_ts - existing["last_seen_ts"] <= self.cooldown_sec * 2)
                ):
                    existing["last_seen_ts"] = now_ts
                    existing["end_time"] = hm
                    existing["date_ist"] = today_str
                    existing["duration_sec"] = int(max(0, now_ts - existing["start_ts"]))
                    existing["liquidity_tier"] = "GOOD"
                    existing["expiry"] = expiry_str
                    existing["days_left"] = days_left
                    if roi > existing["peak_roi"]:
                        existing["peak_roi"] = round(roi, 2)
                        existing["peak_tier"] = _tier_for_roi(roi) or existing["peak_tier"]
                    if roi < existing["worst_roi"]:
                        existing["worst_roi"] = round(roi, 2)
                    changed = True
                else:
                    new_sess = {
                        "contract": contract_id,
                        "asset": r["asset"],
                        "expiry": expiry_str,
                        "days_left": days_left,
                        "liquidity_tier": "GOOD",
                        "date_ist": today_str,
                        "start_ts": now_ts,
                        "last_seen_ts": now_ts,
                        "start_time": hm,
                        "end_time": hm,
                        "hour": hour_key,
                        "duration_sec": 0,
                        "peak_roi": round(roi, 2),
                        "worst_roi": round(roi, 2),
                        "peak_tier": tier,
                    }
                    self.sessions.append(new_sess)
                    if len(self.sessions) > 2000:
                        self.sessions = self.sessions[-2000:]
                    changed = True

            if changed:
                self._rebuild_hourly_locked()
                atomic_save_json(
                    "roi_stats.json",
                    {
                        "date_ist": self.date_ist,
                        "sessions": self.sessions,
                        "hourly_counts": self.hourly_counts,
                    },
                )

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            self._roll_day_if_needed()
            valid_sessions: List[Dict[str, Any]] = []
            tier_counts = {f"{t}%+": 0 for t in ROI_TIERS}
            total_dur = 0
            hourly_map: Dict[str, Dict[str, int]] = {}
            expiry_buckets: Dict[str, Dict[str, Any]] = {}

            for s in self.sessions:
                if str(s.get("liquidity_tier") or "").upper() != "GOOD":
                    continue
                exp = str(s.get("expiry") or "")
                dl = self._days_left_ist(exp)
                if dl is None or dl < 0 or dl >= 14:
                    continue

                s_copy = dict(s)
                s_copy["days_left"] = dl
                valid_sessions.append(s_copy)

                pt = s_copy.get("peak_tier")
                if pt in tier_counts:
                    tier_counts[pt] += 1
                total_dur += int(s_copy.get("duration_sec", 0))

                hk = s_copy.get("hour") or "00:00"
                hb = hourly_map.setdefault(hk, {"total": 0, "max_tier": 0})
                hb["total"] += 1
                try:
                    t_num = int(str(pt or "0%+").replace("%+", ""))
                except ValueError:
                    t_num = 0
                if t_num > hb["max_tier"]:
                    hb["max_tier"] = t_num

                eb = expiry_buckets.setdefault(
                    exp,
                    {
                        "expiry": exp,
                        "days_left": dl,
                        "total_good": 0,
                        "peak_roi": 0.0,
                        "tiers": {f"{t}%+": 0 for t in ROI_TIERS},
                    },
                )
                eb["total_good"] += 1
                if pt in eb["tiers"]:
                    eb["tiers"][pt] += 1
                if safe_float(s_copy.get("peak_roi")) > eb["peak_roi"]:
                    eb["peak_roi"] = round(safe_float(s_copy.get("peak_roi")), 2)

            avg_dur = int(total_dur / len(valid_sessions)) if valid_sessions else 0

            best_hour = "—"
            if hourly_map:
                best_hour = max(hourly_map.items(), key=lambda kv: (kv[1].get("total", 0), kv[1].get("max_tier", 0)))[0]

            hours_24 = []
            for h in range(24):
                hk = f"{h:02d}:00"
                b = hourly_map.get(hk, {"total": 0, "max_tier": 0})
                hours_24.append({"hour": hk, "count": b["total"], "max_tier": b["max_tier"]})

            expiry_matrix = sorted(expiry_buckets.values(), key=lambda x: x["expiry"])
            best_expiry = None
            if expiry_matrix:
                best_expiry = max(expiry_matrix, key=lambda x: (x["total_good"], x["peak_roi"]))

            return {
                "date_ist": self.date_ist,
                "unique_contracts": len(valid_sessions),
                "best_hour": best_hour,
                "avg_duration_sec": avg_dur,
                "tier_counts": tier_counts,
                "hours_24": hours_24,
                "expiry_matrix": expiry_matrix,
                "best_expiry": best_expiry,
                "sessions": list(reversed(valid_sessions[-500:])),
            }


ROI_TRACKER = ROISessionTracker()


# ---------------------------------------------------------------------------
# Shared 2-second Market Cache
# ---------------------------------------------------------------------------

_MARKET_CACHE_LOCK = threading.Lock()
_MARKET_CACHE: Dict[str, Any] = {
    "ts": 0.0,
    "delta_map": {},
    "bybit_map": {},
    "warnings": [],
    "delta_count": 0,
    "bybit_count": 0,
}


def get_cached_options_maps(force: bool = False) -> Tuple[Dict, Dict, List[str], int, int]:
    now = time.time()
    with _MARKET_CACHE_LOCK:
        if not force and (now - _MARKET_CACHE["ts"]) < 2.0 and _MARKET_CACHE["delta_map"]:
            return (
                _MARKET_CACHE["delta_map"],
                _MARKET_CACHE["bybit_map"],
                list(_MARKET_CACHE["warnings"]),
                _MARKET_CACHE["delta_count"],
                _MARKET_CACHE["bybit_count"],
            )

    warnings: List[str] = []
    delta_map: Dict = {}
    bybit_map: Dict = {}

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_delta = pool.submit(fetch_delta_options, SUPPORTED_ASSETS)
        f_bybit = pool.submit(fetch_bybit_options, SUPPORTED_ASSETS)
        try:
            delta_map = f_delta.result()
        except Exception as exc:
            warnings.append(f"Delta: {exc}")
        try:
            bybit_map, b_warns = f_bybit.result()
            warnings.extend(b_warns)
        except Exception as exc:
            warnings.append(f"Bybit: {exc}")

    with _MARKET_CACHE_LOCK:
        _MARKET_CACHE["ts"] = time.time()
        _MARKET_CACHE["delta_map"] = delta_map
        _MARKET_CACHE["bybit_map"] = bybit_map
        _MARKET_CACHE["warnings"] = warnings
        _MARKET_CACHE["delta_count"] = len(delta_map)
        _MARKET_CACHE["bybit_count"] = len(bybit_map)

    return delta_map, bybit_map, warnings, len(delta_map), len(bybit_map)


def run_market_fetch(
    asset_upper: str = "ALL",
    min_return: float = 0.0,
    option_type: str = "ALL",
    direction: str = "SELL_COINSWITCH_BUY_DELTA",
    only_liquid: bool = True,
) -> Dict[str, Any]:
    delta_map, bybit_map, warnings, d_cnt, b_cnt = get_cached_options_maps()

    all_rows_for_tracker = compute_arbitrage_rows(
        delta_map=delta_map,
        bybit_map=bybit_map,
        asset_filter="ALL",
        min_return_pct=50.0,
        option_type="ALL",
        direction="SELL_COINSWITCH_BUY_DELTA",
        only_liquid=True,
    )
    ROI_TRACKER.record_scan(all_rows_for_tracker)

    rows = compute_arbitrage_rows(
        delta_map=delta_map,
        bybit_map=bybit_map,
        asset_filter=asset_upper,
        min_return_pct=min_return,
        option_type=option_type,
        direction=direction,
        only_liquid=only_liquid,
    )

    return {
        "timestamp": ist_str(),
        "delta_contracts": d_cnt,
        "bybit_contracts": b_cnt,
        "matched_count": len(rows),
        "warnings": warnings,
        "rows": rows,
        "roi_stats": ROI_TRACKER.snapshot(),
    }
