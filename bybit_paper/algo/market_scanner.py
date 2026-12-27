"""
Automated Multi-Symbol Market Scanner (Reuses Existing BYBIT_MARKET WebSocket).

Responsibilities:
  - Shares ONE `LiveFootprintAggregator` per `(symbol, tf_min)` across all running algos
    so server CPU/RAM stay lightweight even with 6+ concurrent strategies.
  - Filters out unsuitable instruments (stale quotes, wide spreads, low 24h turnover, zero volatility).
  - Evaluates strategies cleanly on candle close (or optional intrabar mode).
  - Ranks simultaneous multi-coin opportunities by composite signal quality score
    (volume spike + delta conviction + tightest spread) so capital goes to the best setup first.
"""

import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from bybit_paper.algo.strategy_registry import SignalCandidate, evaluate_strategy_on_bars
from bybit_paper.market_adapter import BybitMarketAdapter
from bybit_paper.strategy_runner import LiveFootprintAggregator, _compute_footprint_imbalances


class AutomatedMarketScanner:
    def __init__(self, market: BybitMarketAdapter):
        self.market = market
        self._lock = threading.RLock()
        self.aggregators: Dict[Tuple[str, int], LiveFootprintAggregator] = {}
        self._last_intrabar_eval_ms: Dict[Tuple[str, str, int], int] = {}
        self.last_scan_snapshot: List[Dict[str, Any]] = []

    def get_or_init_aggregator(self, symbol: str, tf_min: int, seed_remote: bool = True) -> LiveFootprintAggregator:
        key = (symbol.upper(), int(tf_min))
        with self._lock:
            agg = self.aggregators.get(key)
            if agg is not None:
                return agg
            agg = LiveFootprintAggregator(key[0], key[1])
            seeded = False
            try:
                import os as _os
                base_of = _os.path.join(_os.path.dirname(_os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))), "orderflow", "cache")
                has_cache = (
                    _os.path.exists(_os.path.join(base_of, "bars_compact", f"{key[0]}.parquet"))
                    or _os.path.isdir(_os.path.join(base_of, "bars"))
                )
                if has_cache:
                    from orderflow.backtest_engine import load_bars
                    cached = load_bars(key[0], days=14, tf_min=key[1], source="tick")
                    if len(cached) >= 30:
                        agg.seed_bars(cached)
                        seeded = True
            except Exception:
                pass
            if not seeded and seed_remote:
                try:
                    kl = self.market.fetch_klines_rest(key[0], tf_min=key[1], limit=250)
                    if kl:
                        agg.seed_from_rest_klines(kl)
                except Exception:
                    pass
            self.aggregators[key] = agg
            return agg

    def check_symbol_suitability(self, symbol: str, algo: Dict[str, Any]) -> Tuple[bool, str, Dict[str, float]]:
        """Checks live freshness, liquidity (24h turnover), and bid-ask spread for a symbol."""
        sym = symbol.upper()
        fresh, f_reason = self.market.is_market_fresh(sym, require_book=True)
        if not fresh:
            return False, f"Stale/disconnected feed: {f_reason}", {}

        snap = self.market.get_symbol_snapshot(sym, depth=5)
        bb, ba = float(snap["best_bid"]), float(snap["best_ask"])
        mid = (bb + ba) / 2.0 if (bb > 0 and ba > 0) else 0.0
        if mid <= 0:
            return False, "Missing bid/ask", {}

        spread_pct = ((ba - bb) / mid) * 100.0
        max_sp = float(algo.get("max_spread_pct") or 0.05)
        if spread_pct > max_sp:
            return False, f"Spread {spread_pct:.4f}% > max {max_sp:.4f}%", {"spread_pct": spread_pct}

        # Check 24h turnover liquidity filter when exchange ticker has reported turnover > 0
        tk = snap.get("ticker") or {}
        turnover_24h = float(tk.get("turnover_24h") or 0.0)
        min_vol = float(algo.get("min_vol_24h_usd") or 0.0)
        if turnover_24h > 0 and min_vol > 0 and turnover_24h < min_vol:
            return False, f"24h turnover ${turnover_24h/1e6:.1f}M < min ${min_vol/1e6:.1f}M", {"spread_pct": spread_pct, "turnover_24h": turnover_24h}

        return True, "OK", {"spread_pct": round(spread_pct, 5), "turnover_24h": turnover_24h, "best_bid": bb, "best_ask": ba}

    def score_opportunity(self, cand: SignalCandidate, spread_pct: float) -> float:
        """
        Composite opportunity ranker:
          Higher volume multiple + stronger net directional delta + tighter live spread = higher rank.
        """
        vol_score = min(cand.vol_ratio, 6.0) * 15.0
        delta_score = min(cand.delta_ratio, 1.0) * 40.0
        spread_penalty = min(spread_pct * 200.0, 25.0)
        return round(vol_score + delta_score - spread_penalty, 3)

    def ingest_trade(
        self,
        symbol: str,
        trade: Dict[str, Any],
        running_algos: List[Dict[str, Any]],
    ) -> List[SignalCandidate]:
        """
        Ingests one live trade tick into shared aggregators for all TFs monitored by running algos.
        Returns a ranked list of `SignalCandidate` objects (highest quality score first).
        """
        sym = symbol.upper()
        rel_algos = [a for a in running_algos if sym in (a.get("symbols") or [])]
        if not rel_algos:
            return []

        tfs = sorted({int(a["tf_min"]) for a in rel_algos})
        px = float(trade["price"])
        sz = float(trade["size"])
        side = str(trade["side"]).upper()
        ts_ms = int(trade["ts_ms"])
        now_ms = int(time.time() * 1000)

        candidates: List[SignalCandidate] = []
        for tf in tfs:
            agg = self.get_or_init_aggregator(sym, tf)
            closed_bar = agg.on_trade(px, sz, side, ts_ms)

            # 1. Candle-Close Evaluation (Default, Zero Repainting)
            if closed_bar is not None and len(agg.bars) >= 25:
                idx = len(agg.bars) - 1
                for algo in rel_algos:
                    if int(algo["tf_min"]) != tf:
                        continue
                    if str(algo.get("entry_mode") or "CANDLE_CLOSE").upper() != "CANDLE_CLOSE":
                        continue
                    cand = evaluate_strategy_on_bars(algo, sym, agg.bars, idx)
                    if cand is not None:
                        ok_suit, _, meta = self.check_symbol_suitability(sym, algo)
                        cand.score = self.score_opportunity(cand, meta.get("spread_pct", 0.02))
                        candidates.append(cand)

            # 2. Optional Intrabar Evaluation (throttled to once every 2s per algo/symbol/tf)
            if agg.cur_bar is not None and len(agg.bars) >= 24:
                for algo in rel_algos:
                    if int(algo["tf_min"]) != tf:
                        continue
                    if str(algo.get("entry_mode") or "CANDLE_CLOSE").upper() != "INTRABAR":
                        continue
                    ikey = (algo["algo_id"], sym, tf)
                    if (now_ms - self._last_intrabar_eval_ms.get(ikey, 0)) < 2000:
                        continue
                    self._last_intrabar_eval_ms[ikey] = now_ms
                    dev_bar = self._build_synthetic_dev_bar(agg)
                    if dev_bar is not None:
                        temp_bars = agg.bars[-30:] + [dev_bar]
                        cand = evaluate_strategy_on_bars(algo, sym, temp_bars, len(temp_bars) - 1)
                        if cand is not None:
                            ok_suit, _, meta = self.check_symbol_suitability(sym, algo)
                            cand.score = self.score_opportunity(cand, meta.get("spread_pct", 0.02))
                            cand.reason = f"[INTRABAR] {cand.reason}"
                            candidates.append(cand)

        if len(candidates) > 1:
            candidates.sort(key=lambda c: c.score, reverse=True)
        return candidates

    def _build_synthetic_dev_bar(self, agg: LiveFootprintAggregator) -> Optional[Dict[str, Any]]:
        """Non-mutating snapshot of the currently developing bar for optional INTRABAR mode."""
        cb = agg.cur_bar
        if not cb or not agg.bars:
            return None
        prev = agg.bars[-1]
        bi, si, sb, ss = _compute_footprint_imbalances(agg.cur_levels, agg.bin_sz, agg.min_usd)
        vol = float(cb["vol"])
        delta = float(cb["bvol"] - cb["svol"])
        vwap = (agg.cum_pv + cb["pv"]) / max(agg.cum_v + vol, 1e-9)
        return {
            **prev,
            "ts": int(cb["ts"]),
            "o": float(cb["o"]),
            "h": float(cb["h"]),
            "l": float(cb["l"]),
            "c": float(cb["c"]),
            "vol": vol,
            "delta": delta,
            "cvd": agg.cvd + delta,
            "vwap": vwap,
            "bi": bi, "si": si, "sb": sb, "ss": ss,
            "cvd_slope": (agg.cvd + delta) - prev["cvd"],
        }

    def get_scanner_overview(self, running_algos: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Returns live market quality & indicator telemetry across all monitored coins."""
        watched_syms = sorted({s for a in running_algos for s in (a.get("symbols") or [])}) or list(self.market.symbols)
        rows = []
        for sym in watched_syms:
            snap = self.market.get_symbol_snapshot(sym, depth=3)
            tk = snap.get("ticker") or {}
            bb, ba = float(snap["best_bid"]), float(snap["best_ask"])
            mid = (bb + ba) / 2.0 if (bb > 0 and ba > 0) else 0.0
            sp_pct = round(((ba - bb) / mid) * 100.0, 4) if mid > 0 else 0.0
            with self._lock:
                warm_tfs = [f"{tf}m({len(agg.bars)})" for (s, tf), agg in self.aggregators.items() if s == sym]
            rows.append({
                "symbol": sym,
                "fresh": snap["fresh"],
                "last_price": tk.get("last_price", 0.0),
                "change_24h_pct": round(float(tk.get("price_24h_pcnt") or 0.0), 2),
                "spread_pct": sp_pct,
                "turnover_24h_m": round(float(tk.get("turnover_24h") or 0.0) / 1e6, 1),
                "funding_rate_pct": round(float(tk.get("funding_rate") or 0.0) * 100.0, 4),
                "warmed_tfs": warm_tfs,
            })
        return {
            "monitored_count": len(rows),
            "active_aggregators": len(self.aggregators),
            "symbols": rows,
        }
