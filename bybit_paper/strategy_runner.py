"""
Live Forward-Testing Strategy Bridge (Common Interface with Existing Backtester).

Directly reuses `orderflow.strategies.STRATEGY_FUNCS` and `STRATEGY_META` WITHOUT
modifying or duplicating the backtesting engine:
  - Aggregates live Bybit `publicTrade` events into real-time footprint bars with
    exact 300% diagonal imbalances, stacked footprints, VWAP ±1.8σ, CVD, VPIN,
    ATR(14), VMA(20), swing high/low, HTF EMAs, and prior-day Volume Profile.
  - Seeds warmup history from existing local `orderflow.backtest_engine.load_bars`
    (when cached) or live Bybit REST klines so indicators work immediately on startup.
  - Evaluates enabled forward-test bots on bar close and routes signals through
    `PaperExecutionEngine` (realistic L2 fills, fees, margin, SL/TP/trailing).
  - Keeps forward-testing results strictly separated from historical backtests.
"""

import math
import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from bybit_paper.account_ledger import PaperAccountLedger
from bybit_paper.execution_engine import PaperExecutionEngine
from bybit_paper.market_adapter import BybitMarketAdapter
from bybit_paper.risk_math import get_spec, round_to_step

try:
    from orderflow.strategies import STRATEGY_FUNCS, STRATEGY_META
except Exception:
    STRATEGY_FUNCS = {}
    STRATEGY_META = []

try:
    from orderflow.data_builder import BIN_MAP as OF_BIN_MAP
except Exception:
    OF_BIN_MAP = {
        "BTCUSDT": {"bin": 10.0, "min_usd": 5000.0},
        "ETHUSDT": {"bin": 1.0, "min_usd": 2500.0},
        "SOLUSDT": {"bin": 0.1, "min_usd": 1000.0},
        "XRPUSDT": {"bin": 0.002, "min_usd": 1000.0},
        "BNBUSDT": {"bin": 0.5, "min_usd": 1000.0},
        "DOGEUSDT": {"bin": 0.0005, "min_usd": 1000.0},
        "SUIUSDT": {"bin": 0.005, "min_usd": 1000.0},
        "ADAUSDT": {"bin": 0.001, "min_usd": 1000.0},
        "AVAXUSDT": {"bin": 0.05, "min_usd": 1000.0},
        "LINKUSDT": {"bin": 0.02, "min_usd": 1000.0},
    }


def _calc_vp_from_bins(bins: Dict[float, float], hi: float, lo: float) -> Optional[Dict[str, float]]:
    if not bins:
        return None
    ordered = sorted(bins.items(), key=lambda x: x[0])
    tot = sum(v for _, v in ordered)
    if tot <= 0:
        return None
    poc_i = max(range(len(ordered)), key=lambda i: ordered[i][1])
    lo_i = hi_i = poc_i
    cum = ordered[poc_i][1]
    while cum < 0.70 * tot and (lo_i > 0 or hi_i < len(ordered) - 1):
        lv = ordered[lo_i - 1][1] if lo_i > 0 else -1.0
        hv = ordered[hi_i + 1][1] if hi_i < len(ordered) - 1 else -1.0
        if hv >= lv:
            hi_i += 1
            cum += ordered[hi_i][1]
        else:
            lo_i -= 1
            cum += ordered[lo_i][1]
    return {
        "poc": float(ordered[poc_i][0]),
        "val": float(ordered[lo_i][0]),
        "vah": float(ordered[hi_i][0]),
        "hi": float(hi),
        "lo": float(lo),
    }


def _minute_imbalances(levels: Dict[int, List[float]], bin_sz: float, min_usd: float) -> Tuple[int, int, int, int]:
    """Exact 300% diagonal buy/sell imbalance & 3-level stacked footprint detector."""
    if not levels:
        return 0, 0, 0, 0
    bns = sorted(levels.keys())
    bi_flags = {}
    si_flags = {}
    for bn in bns:
        bv, sv = levels[bn]
        prev_sv = levels.get(bn - 1, [0.0, 0.0])[1]
        next_bv = levels.get(bn + 1, [0.0, 0.0])[0]
        bi = 1 if (bv * bn * bin_sz >= min_usd and bv >= 3.0 * prev_sv) else 0
        si = 1 if (sv * bn * bin_sz >= min_usd and sv >= 3.0 * next_bv) else 0
        bi_flags[bn] = bi
        si_flags[bn] = si

    stk_b = 0
    stk_s = 0
    for bn in bns:
        if bi_flags.get(bn) == 1 and bi_flags.get(bn - 1) == 1 and bi_flags.get(bn - 2) == 1:
            stk_b = 1
        if si_flags.get(bn) == 1 and si_flags.get(bn - 1) == 1 and si_flags.get(bn - 2) == 1:
            stk_s = 1
    return sum(bi_flags.values()), sum(si_flags.values()), stk_b, stk_s


def _compute_footprint_imbalances(levels, bin_sz, min_usd):
    """Sum imbalance counts and take the max stacked flag over 1-minute footprints."""
    minutes = {}
    for key, val in levels.items():
        minute, bn = key if isinstance(key, tuple) else (0, key)
        minutes.setdefault(minute, {})[bn] = val
    rows = [_minute_imbalances(m, bin_sz, min_usd) for m in minutes.values()]
    if not rows:
        return 0, 0, 0, 0
    bi, si, sb, ss = zip(*rows)
    return sum(bi), sum(si), max(sb), max(ss)


class LiveFootprintAggregator:
    """
    Maintains rolling footprint bars for one (symbol, tf_min) pair matching the EXACT
    bar dictionary structure consumed by `orderflow.strategies.STRATEGY_FUNCS`.
    """

    def __init__(self, symbol: str, tf_min: int):
        self.symbol = symbol.upper()
        self.tf_min = int(tf_min)
        self.tf_sec = self.tf_min * 60
        cfg = OF_BIN_MAP.get(self.symbol, {"bin": 1.0, "min_usd": 1000.0})
        self.bin_sz = float(cfg["bin"])
        self.min_usd = float(cfg["min_usd"])

        self.bars: List[Dict[str, Any]] = []
        self.cur_bar: Optional[Dict[str, Any]] = None
        self.cur_levels: Dict[int, List[float]] = {}

        # Intraday running state
        self.cur_day: Optional[str] = None
        self.cum_pv = 0.0
        self.cum_v = 0.0
        self.cum_p2v = 0.0
        self.cvd = 0.0
        self.day_bins: Dict[float, float] = {}
        self.day_hi = 0.0
        self.day_lo = float("inf")
        self.prev_vp: Optional[Dict[str, float]] = None

        self.bars_per_hr = max(1, 60 // self.tf_min) if self.tf_min <= 60 else 1
        self.sw_win = max(6, 6 * self.bars_per_hr) if self.tf_min <= 60 else max(6, 360 // self.tf_min)
        self.cvd_win = max(2, min(15, 60 // self.tf_min)) if self.tf_min <= 60 else 3
        self.ema_fast_p = max(8, 8 * self.bars_per_hr) if self.tf_min <= 60 else 8
        self.ema_slow_p = max(21, 21 * self.bars_per_hr) if self.tf_min <= 60 else 21

    def seed_bars(self, hist_bars: List[Dict[str, Any]]):
        """Seeds enriched historical bars AND reconstructs current UTC day VWAP/band/VP state."""
        if not hist_bars:
            return
        self.bars = list(hist_bars[-400:])
        last = self.bars[-1]
        self.cur_day = last.get("day")
        self.cvd = float(last.get("cvd") or 0.0)
        self.prev_vp = last.get("pvp")
        # Rebuild intraday VWAP accumulators & volume bins for the current UTC day (fixes restart skew!)
        self.cum_pv = self.cum_v = self.cum_p2v = 0.0
        self.day_bins = {}
        self.day_hi = 0.0
        self.day_lo = float("inf")
        for b in self.bars:
            if b.get("day") != self.cur_day:
                continue
            vol = float(b.get("vol") or 0.0)
            h, l, c = float(b["h"]), float(b["l"]), float(b["c"])
            typ_px = (h + l + c) / 3.0
            self.cum_v += vol
            self.cum_pv += typ_px * vol
            self.cum_p2v += (typ_px * typ_px) * vol
            self.day_hi = max(self.day_hi, h)
            self.day_lo = min(self.day_lo, l)
            b_px = math.floor(typ_px / self.bin_sz) * self.bin_sz
            self.day_bins[b_px] = self.day_bins.get(b_px, 0.0) + vol

    def seed_from_rest_klines(self, klines: List[Dict[str, Any]]):
        """Builds warm indicator bars from Bybit REST klines when local footprint cache isn't present."""
        if not klines:
            return
        self.bars = []
        self.cur_day = None
        self.prev_vp = None
        for k in klines[:-1]:  # Exclude still-developing final candle
            ts = int(k["time"])
            o, h, l, c, vol = float(k["open"]), float(k["high"]), float(k["low"]), float(k["close"]), float(k["volume"])
            # Estimate directional split for warmup indicators only (live bars use exact WS trades)
            rng = max(h - l, 1e-9)
            buy_frac = max(0.15, min(0.85, (c - l) / rng))
            bvol = vol * buy_frac
            svol = vol - bvol
            delta = bvol - svol
            pv = vol * ((h + l + c) / 3.0)
            self._finalize_and_append_bar(ts, o, h, l, c, vol, delta, pv, bi=0, si=0, sb=0, ss=0)

    def _finalize_and_append_bar(
        self,
        ts: int, o: float, h: float, l: float, c: float,
        vol: float, delta: float, pv: float,
        bi: int, si: int, sb: int, ss: int,
    ) -> Dict[str, Any]:
        d_str = datetime.fromtimestamp(ts, tz=timezone.utc).date().isoformat()
        if d_str != self.cur_day:
            if self.cur_day is not None and self.day_bins:
                self.prev_vp = _calc_vp_from_bins(self.day_bins, self.day_hi, self.day_lo)
            self.cur_day = d_str
            self.cum_pv = self.cum_v = self.cum_p2v = self.cvd = 0.0
            self.day_bins = {}
            self.day_hi = h
            self.day_lo = l

        self.day_hi = max(self.day_hi, h)
        self.day_lo = min(self.day_lo, l)
        b_px = math.floor(((h + l + c) / 3.0) / self.bin_sz) * self.bin_sz
        self.day_bins[b_px] = self.day_bins.get(b_px, 0.0) + vol

        self.cum_pv += pv
        self.cum_v += vol
        self.cum_p2v += (((h + l + c) / 3.0) ** 2) * vol
        self.cvd += delta
        vwap = self.cum_pv / self.cum_v if self.cum_v > 0 else c
        var_vwap = max(0.0, (self.cum_p2v / self.cum_v) - (vwap * vwap)) if self.cum_v > 0 else 0.0
        std_vwap = math.sqrt(var_vwap)

        prev_c = self.bars[-1]["c"] if self.bars else c
        tr = max(h - l, abs(h - prev_c), abs(l - prev_c)) if self.bars else (h - l)

        # Rolling ATR(14), VMA(20), DABS(20), VPIN(20)
        recent_tr = [b["tr"] for b in self.bars[-13:]] + [tr]
        atr = sum(recent_tr) / len(recent_tr)

        recent_vol = [b["vol"] for b in self.bars[-19:]] + [vol]
        vma = sum(recent_vol) / len(recent_vol)
        vol_sum = sum(recent_vol)

        recent_dabs = [abs(b["delta"]) for b in self.bars[-19:]] + [abs(delta)]
        dabs = sum(recent_dabs) / len(recent_dabs)
        vpin = (sum(recent_dabs) / vol_sum) if vol_sum > 0 else 0.0

        # Causal prior swing high/low strictly before this bar
        hi_sw = max((b["h"] for b in self.bars[-self.sw_win:]), default=None) if len(self.bars) >= self.sw_win else None
        lo_sw = min((b["l"] for b in self.bars[-self.sw_win:]), default=None) if len(self.bars) >= self.sw_win else None

        cvd_slope = (
            self.cvd - self.bars[-self.cvd_win]["cvd"]
            if len(self.bars) >= self.cvd_win and self.bars[-self.cvd_win]["day"] == d_str
            else delta
        )

        # Causal EMAs
        ema_fast = None
        if len(self.bars) + 1 >= self.ema_fast_p:
            prev_ef = self.bars[-1].get("ema_fast") if self.bars else None
            if prev_ef is None:
                ema_fast = (sum(b["c"] for b in self.bars[-(self.ema_fast_p - 1):]) + c) / self.ema_fast_p
            else:
                k = 2.0 / (self.ema_fast_p + 1.0)
                ema_fast = c * k + prev_ef * (1.0 - k)

        ema_slow = None
        if len(self.bars) + 1 >= self.ema_slow_p:
            prev_es = self.bars[-1].get("ema_slow") if self.bars else None
            if prev_es is None:
                ema_slow = (sum(b["c"] for b in self.bars[-(self.ema_slow_p - 1):]) + c) / self.ema_slow_p
            else:
                k = 2.0 / (self.ema_slow_p + 1.0)
                ema_slow = c * k + prev_es * (1.0 - k)

        bar = {
            "ts": int(ts), "day": d_str, "o": o, "h": h, "l": l, "c": c, "vol": vol,
            "delta": delta, "cvd": self.cvd, "vwap": vwap,
            "vwap_up": vwap + 1.8 * std_vwap if std_vwap > 0 else None,
            "vwap_dn": vwap - 1.8 * std_vwap if std_vwap > 0 else None,
            "tr": tr, "bi": bi, "si": si, "sb": sb, "ss": ss,
            "atr": atr, "vma": vma, "dabs": dabs, "vpin": vpin,
            "cvd_slope": cvd_slope, "hi_sw": hi_sw, "lo_sw": lo_sw,
            "pvp": self.prev_vp, "ema_fast": ema_fast, "ema_slow": ema_slow,
        }
        self.bars.append(bar)
        if len(self.bars) > 500:
            del self.bars[:-500]
        return bar

    def on_trade(self, price: float, size: float, side: str, ts_ms: int) -> Optional[Dict[str, Any]]:
        """Ingests a live Bybit trade; returns newly closed footprint bar when bar boundary rolls over."""
        bar_ts = (int(ts_ms // 1000) // self.tf_sec) * self.tf_sec
        closed_bar = None

        if self.cur_bar is not None and bar_ts > self.cur_bar["ts"]:
            bi, si, sb, ss = _compute_footprint_imbalances(self.cur_levels, self.bin_sz, self.min_usd)
            cb = self.cur_bar
            closed_bar = self._finalize_and_append_bar(
                cb["ts"], cb["o"], cb["h"], cb["l"], cb["c"],
                cb["vol"], cb["bvol"] - cb["svol"], cb["pv"], bi, si, sb, ss,
            )
            self.cur_bar = None
            self.cur_levels = {}

        if self.cur_bar is None:
            self.cur_bar = {
                "ts": bar_ts, "o": price, "h": price, "l": price, "c": price,
                "vol": 0.0, "bvol": 0.0, "svol": 0.0, "pv": 0.0,
            }
            self.cur_levels = {}

        cb = self.cur_bar
        cb["h"] = max(cb["h"], price)
        cb["l"] = min(cb["l"], price)
        cb["c"] = price
        cb["vol"] += size
        cb["pv"] += price * size
        bn = int(math.floor(price / self.bin_sz))
        lvl = self.cur_levels.setdefault((ts_ms // 60000, bn), [0.0, 0.0])
        if side == "BUY":
            cb["bvol"] += size
            lvl[0] += size
        else:
            cb["svol"] += size
            lvl[1] += size

        return closed_bar


class ForwardStrategyRunner:
    """
    Runs existing `orderflow.strategies` in real-time forward-testing mode over live Bybit ticks
    and executes signals through `PaperExecutionEngine`.
    """

    def __init__(self, ledger: PaperAccountLedger, market: BybitMarketAdapter, engine: PaperExecutionEngine):
        self.ledger = ledger
        self.market = market
        self.engine = engine
        self._lock = threading.RLock()
        self.aggregators: Dict[Tuple[str, int], LiveFootprintAggregator] = {}
        self.signal_log: deque = deque(maxlen=100)
        self.market.add_callback(self._on_market_event)

    def _get_or_init_aggregator(self, symbol: str, tf_min: int) -> LiveFootprintAggregator:
        key = (symbol.upper(), int(tf_min))
        with self._lock:
            agg = self.aggregators.get(key)
            if agg is not None:
                return agg
            agg = LiveFootprintAggregator(key[0], key[1])
            # Seed warmup from existing local backtester cache if available, else REST klines
            seeded = False
            try:
                from orderflow.backtest_engine import load_bars
                cached = load_bars(key[0], days=14, tf_min=key[1], source="tick")
                if len(cached) >= 30:
                    agg.seed_bars(cached)
                    seeded = True
            except Exception:
                pass
            if not seeded:
                try:
                    kl = self.market.fetch_klines_rest(key[0], tf_min=key[1], limit=250)
                    if kl:
                        agg.seed_from_rest_klines(kl)
                except Exception:
                    pass
            self.aggregators[key] = agg
            return agg

    def _on_market_event(self, ev_type: str, symbol: str, payload: Dict[str, Any]):
        if ev_type != "trade":
            return
        bots = [
            b for b in self.ledger.get_strategy_bots()
            if b["enabled"] and b["symbol"].upper() == symbol.upper()
        ]
        if not bots:
            return

        tfs = sorted({int(b["tf_min"]) for b in bots})
        px = float(payload["price"])
        sz = float(payload["size"])
        side = str(payload["side"]).upper()
        ts_ms = int(payload["ts_ms"])

        for tf in tfs:
            agg = self._get_or_init_aggregator(symbol, tf)
            closed_bar = agg.on_trade(px, sz, side, ts_ms)
            if closed_bar is not None:
                for bot in bots:
                    if int(bot["tf_min"]) == tf:
                        self.evaluate_bot_on_bar(bot, agg)

    def evaluate_bot_on_bar(self, bot: Dict[str, Any], agg: LiveFootprintAggregator) -> Optional[Dict[str, Any]]:
        """
        Common strategy evaluation hook: calls the exact `STRATEGY_FUNCS[key](bars, idx, cfg)`
        used by the backtester and translates signals into realistic PaperExecutionEngine orders.
        """
        skey = bot["strategy_key"]
        fn = STRATEGY_FUNCS.get(skey)
        if fn is None or len(agg.bars) < 25:
            return None

        idx = len(agg.bars) - 1
        bar = agg.bars[idx]
        if bar["ts"] <= int(bot.get("last_bar_ts") or 0):
            return None

        sym = bot["symbol"].upper()
        tf_sec = int(bot["tf_min"]) * 60
        cooldown_sec = int(bot.get("cooldown") or 4) * tf_sec
        last_exit = int(bot.get("last_exit_bar_ts") or 0)
        if last_exit > 0 and (bar["ts"] - last_exit) < cooldown_sec:
            self.ledger.update_bot_progress(bot["bot_id"], bar["ts"])
            return None

        # Skip if already holding an open position in this symbol
        if self.ledger.get_position(sym) is not None:
            self.ledger.update_bot_progress(bot["bot_id"], bar["ts"])
            return None

        cfg = {
            "vol_mult": float(bot["vol_mult"]),
            "sl_mult": float(bot["sl_mult"]),
            "tp_mult": float(bot["tp_mult"]),
            "direction": str(bot.get("direction") or "BOTH").upper(),
            "sig_thresh": bot.get("sig_thresh"),
        }
        sig = fn(agg.bars, idx, cfg)
        if sig is None:
            self.ledger.update_bot_progress(bot["bot_id"], bar["ts"])
            return None

        side_int, sl_m, tp_m, hold_bars, custom_sl, reason = sig
        fresh, f_reason = self.market.is_market_fresh(sym, require_book=True)
        if not fresh:
            self._record_signal(sym, skey, "SKIPPED_STALE", f"{reason} | {f_reason}", bar["ts"])
            self.ledger.update_bot_progress(bot["bot_id"], bar["ts"])
            return None

        snap = self.market.get_symbol_snapshot(sym, depth=5)
        ent_px = snap["best_ask"] if side_int == 1 else snap["best_bid"]
        if ent_px <= 0:
            return None

        acc = self.ledger.get_account()
        acct_sum = self.engine.get_account_summary()
        spec = get_spec(sym, self.market.specs)
        fee_rt = float(acc["taker_fee_rate"]) * 2.0
        min_sl_pct = max(0.0035, fee_rt * 3.0)
        atr = float(bar["atr"] or (ent_px * 0.005))

        if custom_sl is not None and ((side_int == 1 and custom_sl < ent_px) or (side_int == -1 and custom_sl > ent_px)):
            dist = max(min(abs(ent_px - custom_sl), max(atr * max(sl_m * 1.35, 1.5), ent_px * min_sl_pct)), ent_px * min_sl_pct)
        else:
            dist = max(atr * sl_m, ent_px * min_sl_pct)
        dist = min(dist, ent_px * 0.025)
        tp_dist = min(max(atr * tp_m, dist * 1.25), dist * 3.0)
        if fee_rt > 0 and tp_dist / ent_px < fee_rt * 5.0:
            self.ledger.update_bot_progress(bot["bot_id"], bar["ts"])
            return None

        sl_px = round_to_step(ent_px - side_int * dist, spec.tick_size, mode="nearest")
        tp_px = round_to_step(ent_px + side_int * tp_dist, spec.tick_size, mode="nearest")

        risk_usd = acct_sum["equity"] * (float(bot["risk_pct"]) / 100.0)
        eff_risk_pct = (dist / ent_px) + fee_rt
        max_notional = acct_sum["equity"] * float(bot["leverage"])
        notional = min(risk_usd / max(eff_risk_pct, 1e-6), max_notional)
        qty = round_to_step(notional / ent_px, spec.qty_step, mode="down")
        if qty < spec.min_order_qty:
            self._record_signal(sym, skey, "SKIPPED_MIN_QTY", f"Computed qty {qty} < min {spec.min_order_qty}", bar["ts"])
            self.ledger.update_bot_progress(bot["bot_id"], bar["ts"])
            return None

        trail_cb = round((1.4 * atr / ent_px) * 100.0, 2) if bot.get("use_trail") else None
        order_res = self.engine.place_order({
            "symbol": sym,
            "side": "BUY" if side_int == 1 else "SELL",
            "order_type": "MARKET",
            "qty": qty,
            "leverage": float(bot["leverage"]),
            "margin_mode": str(bot.get("margin_mode") or "ISOLATED"),
            "sl_price": sl_px,
            "tp_price": tp_px,
            "trail_callback_pct": trail_cb,
            "strategy_key": skey,
            "note": f"[FWD {bot['tf_min']}m] {reason}",
        })

        self.ledger.update_bot_progress(bot["bot_id"], bar["ts"], inc_signals=1)
        self._record_signal(sym, skey, order_res["status"], f"{'LONG' if side_int==1 else 'SHORT'} {qty} @ ~{ent_px} | {reason}", bar["ts"])
        return order_res

    def _record_signal(self, sym: str, skey: str, status: str, detail: str, bar_ts: int):
        self.signal_log.appendleft({
            "ts_ms": int(time.time() * 1000),
            "bar_ts": bar_ts,
            "symbol": sym,
            "strategy_key": skey,
            "status": status,
            "detail": detail,
        })

    def get_status(self) -> Dict[str, Any]:
        bots = self.ledger.get_strategy_bots()
        with self._lock:
            agg_info = {
                f"{sym}:{tf}m": len(agg.bars)
                for (sym, tf), agg in self.aggregators.items()
            }
            logs = list(self.signal_log)[:50]
        return {
            "available_strategies": STRATEGY_META,
            "bots": bots,
            "warmed_feeds": agg_info,
            "signal_log": logs,
        }
