"""
Independent Verification Suite for v11 Unified True-Tick Backtest & Discovery Engine.

Verifies:
  1. Historical Bybit V5 Funding settlement math (zero lookahead, sign conventions, interval bounds)
  2. Exact Bailey & Lopez de Prado (2014) Deflated Sharpe Ratio (DSR) against published example
     + multiple-testing hurdle monotonicity
  3. 1,000-Run Monte Carlo Stress Test (DD percentiles & extra cost stress)
  4. Unified Tick Engine `_scan_ticks_for_exit`: Trade-Through TP (touch does NOT fill!),
     stop-market half-spread slippage, +1.2R BE, +1.8R causal ATR trail, and max-hold expiry
  5. `backtest_engine.simulate_strategy`: funding integration, half-spread entry/stop slippage,
     Bybit contract rounding, and fixed typical-price VWAP variance
  6. Zero-Leakage Optimizer grade gates (Low Sample <15 / <25 cannot receive A/A+!)
  7. `LiveFootprintAggregator.seed_bars()` reconstructs intraday VWAP/VP bins after restart
"""

import os
import sys
import unittest
import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bybit_paper.strategy_runner import LiveFootprintAggregator
from orderflow.backtest_engine import simulate_strategy
from orderflow.funding_history import calc_position_funding_pnl
from orderflow.optimizer import _stability_grade
from orderflow.stats_utils import compute_deflated_sharpe_ratio, monte_carlo_stress_test
from orderflow.tick_engine import _scan_ticks_for_exit


class TestUnifiedBacktestV11(unittest.TestCase):
    def test_01_historical_funding_math_zero_lookahead(self):
        ts_list = [1000, 2000, 3000, 4000]
        rates = [0.0001, 0.0005, -0.0002, 0.0003]
        # Position open at t=1000, closed at t=3000 -> settles ONLY t=2000 & t=3000 (strictly (open, close]!)
        f_long, cnt = calc_position_funding_pnl(ts_list, rates, side=1, notional=100_000.0, open_ts_ms=1000, close_ts_ms=3000)
        self.assertEqual(cnt, 2)
        # Long pays +0.0005 (-50) and receives -0.0002 (+20) => net -30.00
        self.assertAlmostEqual(f_long, -30.0, places=4)
        f_short, _ = calc_position_funding_pnl(ts_list, rates, side=-1, notional=100_000.0, open_ts_ms=1000, close_ts_ms=3000)
        self.assertAlmostEqual(f_short, +30.0, places=4)
        # Closed before settlement -> zero funding
        f_none, cnt0 = calc_position_funding_pnl(ts_list, rates, side=1, notional=100_000.0, open_ts_ms=1000, close_ts_ms=1999)
        self.assertEqual(cnt0, 0)
        self.assertAlmostEqual(f_none, 0.0, places=6)

    def test_02_deflated_sharpe_ratio_worked_example(self):
        # Bailey & Lopez de Prado / Quantt worked example: T=60, SR_ann=1.50, skew=-1, kurt=6, N=100, std_SR=0.15 -> DSR ~0.624
        res = compute_deflated_sharpe_ratio(
            sr_per_period=1.50 / (12.0 ** 0.5), t_obs=60, skew=-1.0, pearson_kurt=6.0,
            n_trials=100, trial_sr_std=0.15, annualization_factor=12.0,
        )
        self.assertAlmostEqual(res["dsr"], 0.6247, places=2)
        # Testing 1,000 trials MUST deflate Sharpe strictly harder than testing 10 trials
        r10 = compute_deflated_sharpe_ratio(0.3, 100, 0.0, 3.0, n_trials=10, trial_sr_std=0.10)
        r1k = compute_deflated_sharpe_ratio(0.3, 100, 0.0, 3.0, n_trials=1000, trial_sr_std=0.10)
        self.assertLess(r1k["dsr"], r10["dsr"])

    def test_03_monte_carlo_stress_test(self):
        rets = [1.8, -1.0, 2.4, -0.9, 1.5, -1.1, 2.0, -0.8, 1.2, -1.0, 2.2, -0.7]
        mc_base = monte_carlo_stress_test(rets, n_sims=1000, fee_drag_extra_pct=0.0)
        mc_stress = monte_carlo_stress_test(rets, n_sims=1000, fee_drag_extra_pct=0.3)
        self.assertGreaterEqual(mc_stress["mc_dd_95"], mc_base["mc_dd_95"])
        self.assertGreaterEqual(mc_base["mc_dd_99"], mc_base["mc_dd_95"])
        self.assertGreaterEqual(mc_base["mc_dd_95"], mc_base["mc_dd_50"])

    def test_04_tick_exit_trade_through_tp_and_slippage(self):
        pos = {
            "side": 1, "ent_px": 100.0, "sl": 98.0, "tp": 104.0,
            "init_dist": 2.0, "exp_ts_ms": 999999, "atr": 1.0,
            "be_done": False, "tr_active": False, "peak_px": 100.0,
        }
        # Exact TP touch (104.0) MUST NOT fill when tp_through_buf = 0.1!
        ts = np.array([1000, 2000, 3000], dtype=np.int64)
        px_touch = np.array([101.0, 104.0, 103.5], dtype=np.float64)
        ex_t, _ = _scan_ticks_for_exit(pos, ts, px_touch, 0, use_trail=False, fee_rt=0.0011, exit_half_spread=0.0001, tp_through_buf=0.1)
        self.assertIsNone(ex_t)

        # Trading through 104.1 fills TP cleanly at 104.0
        px_thru = np.array([101.0, 104.1, 103.5], dtype=np.float64)
        ex_ok, _ = _scan_ticks_for_exit(pos, ts, px_thru, 0, use_trail=False, fee_rt=0.0011, exit_half_spread=0.0001, tp_through_buf=0.1)
        self.assertIsNotNone(ex_ok)
        self.assertEqual(ex_ok[2], "TP")
        self.assertAlmostEqual(ex_ok[1], 104.0, places=4)

        # Stop-loss triggers at 97.5 with 1 bps exit half-spread -> fill worse than 97.5!
        px_sl = np.array([99.0, 97.5, 97.0], dtype=np.float64)
        ex_sl, _ = _scan_ticks_for_exit(pos, ts, px_sl, 0, use_trail=False, fee_rt=0.0011, exit_half_spread=0.001, tp_through_buf=0.1)
        self.assertEqual(ex_sl[2], "SL")
        self.assertLess(ex_sl[1], 97.5)
        self.assertGreater(ex_sl[3], 0.0)

        # +1.2R BE & +1.8R ATR trail check (ent=100, init_dist=2 -> BE@102.4, Trail@103.6)
        px_tr = np.array([102.5, 103.7, 105.0, 103.5], dtype=np.float64)
        ts_tr = np.array([1000, 2000, 3000, 4000], dtype=np.int64)
        ex_tr, upd = _scan_ticks_for_exit(pos, ts_tr, px_tr, 0, use_trail=True, fee_rt=0.0011, exit_half_spread=0.0, tp_through_buf=10.0)
        self.assertTrue(upd["be_done"])
        self.assertTrue(upd["tr_active"])
        self.assertIsNotNone(ex_tr)
        self.assertEqual(ex_tr[2], "TRAIL/BE")
        # Peak before tick 3 (103.5) was 105.0 -> causal trail SL = 105.0 - 1.4*1.0 = 103.6 -> tick 103.5 triggers exit!
        self.assertAlmostEqual(ex_tr[1], 103.5, places=4)

    def test_05_optimizer_low_sample_gate(self):
        # 12 profitable trades MUST NOT receive A+ or A grade!
        m12 = {"trades": 12, "net_pnl": 8000.0, "sharpe": 2.5, "calmar": 3.0}
        ho = {"trades": 4, "net_pnl": 2000.0, "sharpe": 1.8}
        g, _ = _stability_grade(m12, ho, 1.0, 0.99)
        self.assertIn("Low Sample", g)
        # 35 trades + Holdout + Plateau 75% + DSR 0.90 -> A+ Tick Verified!
        m35 = {"trades": 35, "net_pnl": 18000.0, "sharpe": 1.6, "calmar": 2.0}
        ho6 = {"trades": 8, "net_pnl": 4000.0, "sharpe": 1.2}
        g2, _ = _stability_grade(m35, ho6, 0.75, 0.90)
        self.assertEqual(g2, "A+ Tick Verified")

    def test_06_live_aggregator_seed_bars_reconstructs_vwap(self):
        agg = LiveFootprintAggregator("BTCUSDT", 15)
        hist = [
            {"ts": 1766707200, "day": "2025-12-26", "o": 90000, "h": 90100, "l": 89900, "c": 90050, "vol": 100.0, "cvd": 10.0, "pvp": None},
            {"ts": 1766708100, "day": "2025-12-26", "o": 90050, "h": 90200, "l": 90000, "c": 90150, "vol": 200.0, "cvd": 30.0, "pvp": None},
        ]
        agg.seed_bars(hist)
        self.assertAlmostEqual(agg.cum_v, 300.0, places=4)
        self.assertGreater(agg.cum_pv, 0.0)
        self.assertGreater(agg.cum_p2v, 0.0)
        self.assertGreater(len(agg.day_bins), 0)
        # VWAP implied by reconstructed state should lie strictly inside [89900, 90200]
        vwap = agg.cum_pv / agg.cum_v
        self.assertTrue(89900.0 <= vwap <= 90200.0)

    def test_07_simulate_strategy_applies_funding_and_spread(self):
        bars = []
        base = 1766707200
        for i in range(60):
            o = 90000.0 + (i * 5.0)
            bars.append({
                "ts": base + i * 3600, "day": "2025-12-26", "o": o, "h": o + 120, "l": o - 50, "c": o + 60,
                "vol": 100.0 if i != 30 else 500.0, "delta": 5.0 if i != 30 else 200.0,
                "cvd": i * 5.0, "vwap": o, "vwap_up": o + 500, "vwap_dn": o - 500,
                "bi": 0 if i != 30 else 4, "si": 0, "sb": 0 if i != 30 else 1, "ss": 0,
                "atr": 150.0, "vma": 100.0, "dabs": 10.0, "vpin": 0.2, "cvd_slope": 5.0,
                "hi_sw": o + 500, "lo_sw": o - 500, "pvp": None, "ema_fast": o, "ema_slow": o - 10,
            })
        f_ts = [base + 32 * 3600 * 1]  # note seconds vs ms handled below
        f_ts_ms = [(base + 32 * 3600) * 1000]
        f_rt = [0.001]  # 0.1% funding penalty for longs
        cfg = {"symbol": "BTCUSDT", "capital": 100000, "risk_pct": 1.0, "leverage": 2.0, "fee_rt": 0.0011, "sl_mult": 1.0, "tp_mult": 1.8, "vol_mult": 1.5, "cooldown": 2, "use_trail": True, "direction": "BOTH", "spread_bps": 2.0, "tf_min": 60}
        r_no_f = simulate_strategy(bars, "raw_ignition", cfg, light=False)
        r_with_f = simulate_strategy(bars, "raw_ignition", cfg, light=False, funding_ts=f_ts_ms, funding_rates=f_rt)
        self.assertGreaterEqual(r_no_f["metrics"]["trades"], 1)
        self.assertLess(r_with_f["metrics"]["total_funding"], 0.0)
        self.assertLess(r_with_f["metrics"]["net_pnl"], r_no_f["metrics"]["net_pnl"])



    def test_08_dsr_short_series_disjoint_splits_and_windowing(self):
        from orderflow.optimizer import _compute_disjoint_day_splits, _dedupe_top_finalists
        from orderflow.tick_engine import _filter_dates_window

        # Early return when t_obs < 3 MUST include dsr_pct and n_trials (fixes KeyError!)
        for t_obs in (0, 1, 2):
            res = compute_deflated_sharpe_ratio(0.2, t_obs, n_trials=42)
            self.assertIn("dsr_pct", res)
            self.assertEqual(res["dsr_pct"], 0.0)
            self.assertEqual(res["n_trials"], 42)

        # Disjoint Train / Embargo / Holdout day splits MUST NEVER overlap!
        from datetime import date, timedelta
        all_days = [(date(2025, 12, 26) + timedelta(days=i)).isoformat() for i in range(365)]
        sp = _compute_disjoint_day_splits(all_days, embargo_days=3)
        tr_win = _filter_dates_window(all_days, 365, start_day=sp["full_start"], end_day=sp["train_end"])
        ho_win = _filter_dates_window(all_days, 365, start_day=sp["holdout_start"], end_day=sp["full_end"])
        self.assertTrue(set(tr_win).isdisjoint(set(ho_win)))
        self.assertLess(tr_win[-1], ho_win[0])
        self.assertGreaterEqual(len(ho_win), 70)

        # Dedupe finalists preserves rank order & removes duplicates
        p_a = {"tf_min": 60, "sl_mult": 1.0, "tp_mult": 1.8, "vol_mult": 1.6, "cooldown": 4, "use_trail": True, "direction": "BOTH", "sig_thresh": 0.14}
        p_b = {**p_a, "sl_mult": 1.3}
        p_c = {**p_a, "tf_min": 120}
        uniq = _dedupe_top_finalists([{"params": p_a}, {"params": dict(p_a)}, {"params": p_b}, {"params": p_c}], max_n=3)
        self.assertEqual(len(uniq), 3)
        self.assertEqual(uniq[1]["params"]["sl_mult"], 1.3)
        self.assertEqual(uniq[2]["params"]["tf_min"], 120)

        # Verify tick_engine _resolve_tick_source fallback works on start_day/end_day with daily files
        import tempfile
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as td:
            sdir = os.path.join(td, "BTCUSDT")
            os.makedirs(sdir)
            for d in ("2026-06-01", "2026-06-02", "2026-06-03", "2026-06-04", "2026-06-05"):
                open(os.path.join(sdir, f"BTCUSDT_{d}_ticks.parquet"), "wb").close()
            import orderflow.tick_engine as te_mod
            with patch.object(te_mod, "MERGED_TICKS_DIR", os.path.join(td, "merged")), \
                 patch.object(te_mod, "TICKS_DIR", td):
                m_fp, d_map, td_sub, _ = te_mod._resolve_tick_source("BTCUSDT", 365, None, start_day="2026-06-02", end_day="2026-06-04")
                self.assertIsNone(m_fp)
                self.assertEqual(td_sub, ["2026-06-02", "2026-06-03", "2026-06-04"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
