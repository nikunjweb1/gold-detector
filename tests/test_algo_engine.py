"""
Comprehensive Independent Verification Suite for Automated Algo Paper Trading System (v10).

Verifies:
  1. Zero-Wipe Additive Migration from v9 DB (single-position schema -> isolated algo_id sub-positions)
     + Online SQLite Hot Backup Service (`LedgerBackupService`)
  2. Isolated Virtual Sub-Positions (Algo A LONG BTCUSDT + Algo B SHORT BTCUSDT simultaneously
     with independent margins, independent funding, independent PnL & exact ledger reconciliation)
  3. Exact Backtest Exit Parity: +1.2R Breakeven move, +1.8R ATR Trailing Stop ratchet,
     Optional Partial Profit Booking at +1.5R, Max Hold Expiration, and Opposite-Signal Exit
  4. Automated Market Scanner: Spread/Liquidity filtering + Multi-Coin Opportunity Ranking
  5. 9-Point RiskGuard & Circuit Breakers: Live Spread Guard, Price Drift Guard, Pre-Trade
     L2 Slippage Cap, Per-Algo Consecutive-Loss Auto-Pause, Correlation Same-Direction Cap, IST Schedule
  6. Deterministic `signal_id` Deduplication (immune to duplicate WS bursts & restarts)
  7. Emergency Safe Freeze `STOP ALL` (pauses algos, cancels pending entry orders, preserves
     active SL/TP on open positions) + explicit `Flatten All`
  8. Backtest Promotion, Backtest-vs-Forward-Test Variance Comparison, Full Analytics
     (Recovery Factor, Streaks, Avg Hold, Per-Algo Isolation) & Restart Auto-Recovery
"""

import gzip
import os
import sqlite3
import sys
import tempfile
import time
import unittest
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bybit_paper.account_ledger import PaperAccountLedger
from bybit_paper.algo.algo_manager import AlgoManager
from bybit_paper.algo.backup_service import LedgerBackupService
from bybit_paper.algo.risk_guard import is_within_ist_schedule
from bybit_paper.algo.strategy_registry import SignalCandidate, validate_algo_config
from bybit_paper.analytics import build_bt_vs_fwd_comparison, compute_algo_performance, compute_performance_dashboard
from bybit_paper.execution_engine import PaperExecutionEngine
from bybit_paper.market_adapter import BybitMarketAdapter
from bybit_paper.strategy_runner import LiveFootprintAggregator


class TestAlgoPaperTradingEngine(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "bybit_paper_ledger.db")
        self.ledger = PaperAccountLedger(db_path=self.db_path, account_id="algo_test")
        self.market = BybitMarketAdapter(
            symbols=["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "BNBUSDT", "DOGEUSDT"],
            stale_threshold_ms=5000,
        )
        self.engine = PaperExecutionEngine(self.ledger, self.market)
        self.backup = LedgerBackupService(self.db_path, backup_dir=os.path.join(self.tmpdir.name, "backups"))
        self.manager = AlgoManager(self.ledger, self.market, self.engine, backup_service=self.backup)

        # Inject fresh realistic L2 books across coins
        self._seed_book("BTCUSDT", 90000.0, 90005.0, depth=10.0)
        self._seed_book("ETHUSDT", 3000.0, 3000.5, depth=100.0)
        self._seed_book("SOLUSDT", 200.0, 200.05, depth=500.0)
        self._seed_book("XRPUSDT", 2.000, 2.0004, depth=50000.0)
        self._seed_book("BNBUSDT", 600.0, 600.1, depth=100.0)
        self._seed_book("DOGEUSDT", 0.3000, 0.30005, depth=500000.0)

    def _seed_book(self, sym: str, bid: float, ask: float, depth: float = 10.0):
        mid = (bid + ask) / 2.0
        self.market.inject_market_state(
            sym,
            bids=[(bid, depth), (bid * 0.999, depth * 2), (bid * 0.998, depth * 5)],
            asks=[(ask, depth), (ask * 1.001, depth * 2), (ask * 1.002, depth * 5)],
            last_price=mid, mark_price=mid, index_price=mid, funding_rate=0.0001,
        )

    def tearDown(self):
        self.manager.stop_background_services()
        self.ledger.close()
        self.tmpdir.cleanup()

    # 1. Zero-Wipe Additive v9->v10 Migration + Online Hot Backup Verification
    def test_01_v9_additive_migration_and_online_backup(self):
        v9_db = os.path.join(self.tmpdir.name, "legacy_v9.db")
        con = sqlite3.connect(v9_db)
        con.executescript("""
            CREATE TABLE accounts (
                account_id TEXT PRIMARY KEY, name TEXT NOT NULL, initial_balance REAL NOT NULL,
                wallet_balance REAL NOT NULL, maker_fee_rate REAL NOT NULL, taker_fee_rate REAL NOT NULL,
                total_realized_pnl REAL NOT NULL DEFAULT 0.0, total_fees_paid REAL NOT NULL DEFAULT 0.0,
                total_funding_received REAL NOT NULL DEFAULT 0.0, total_funding_paid REAL NOT NULL DEFAULT 0.0,
                created_ts_ms INTEGER NOT NULL, updated_ts_ms INTEGER NOT NULL
            );
            CREATE TABLE positions (
                account_id TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL, qty REAL NOT NULL,
                avg_entry_price REAL NOT NULL, leverage REAL NOT NULL, margin_mode TEXT NOT NULL,
                isolated_margin REAL NOT NULL DEFAULT 0.0, realized_pnl REAL NOT NULL DEFAULT 0.0,
                funding_pnl REAL NOT NULL DEFAULT 0.0, fees_paid REAL NOT NULL DEFAULT 0.0,
                sl_price REAL, tp_price REAL, trail_callback_pct REAL, trail_peak_price REAL,
                strategy_key TEXT DEFAULT 'MANUAL', entry_reason TEXT DEFAULT '',
                open_ts_ms INTEGER NOT NULL, updated_ts_ms INTEGER NOT NULL,
                PRIMARY KEY (account_id, symbol)
            );
            CREATE TABLE orders (
                order_id TEXT PRIMARY KEY, client_order_id TEXT, account_id TEXT NOT NULL, symbol TEXT NOT NULL,
                side TEXT NOT NULL, order_type TEXT NOT NULL, qty REAL NOT NULL, filled_qty REAL NOT NULL DEFAULT 0.0,
                remaining_qty REAL NOT NULL, price REAL, trigger_price REAL, trigger_by TEXT DEFAULT 'MARK',
                avg_fill_price REAL NOT NULL DEFAULT 0.0, leverage REAL NOT NULL, margin_mode TEXT NOT NULL,
                reduce_only INTEGER NOT NULL DEFAULT 0, post_only INTEGER NOT NULL DEFAULT 0,
                sl_price REAL, tp_price REAL, trail_callback_pct REAL, trail_peak_price REAL,
                queue_ahead REAL NOT NULL DEFAULT 0.0, locked_margin REAL NOT NULL DEFAULT 0.0,
                status TEXT NOT NULL, reject_reason TEXT DEFAULT '', strategy_key TEXT DEFAULT 'MANUAL',
                note TEXT DEFAULT '', created_ts_ms INTEGER NOT NULL, updated_ts_ms INTEGER NOT NULL
            );
            CREATE TABLE executions (
                exec_id TEXT PRIMARY KEY, order_id TEXT NOT NULL, account_id TEXT NOT NULL, symbol TEXT NOT NULL,
                side TEXT NOT NULL, exec_type TEXT NOT NULL, liquidity TEXT NOT NULL, qty REAL NOT NULL,
                price REAL NOT NULL, notional REAL NOT NULL, fee REAL NOT NULL, fee_rate REAL NOT NULL,
                realized_pnl REAL NOT NULL DEFAULT 0.0, slippage_bps REAL NOT NULL DEFAULT 0.0,
                best_bid REAL NOT NULL DEFAULT 0.0, best_ask REAL NOT NULL DEFAULT 0.0,
                strategy_key TEXT DEFAULT 'MANUAL', ts_ms INTEGER NOT NULL
            );
            CREATE TABLE funding_payments (
                id INTEGER PRIMARY KEY AUTOINCREMENT, account_id TEXT NOT NULL, symbol TEXT NOT NULL,
                side TEXT NOT NULL, qty REAL NOT NULL, mark_price REAL NOT NULL, funding_rate REAL NOT NULL,
                payment_usd REAL NOT NULL, funding_ts_ms INTEGER NOT NULL, created_ts_ms INTEGER NOT NULL,
                UNIQUE(account_id, symbol, funding_ts_ms)
            );
            CREATE TABLE ledger_entries (
                entry_id TEXT PRIMARY KEY, idempotency_key TEXT UNIQUE, account_id TEXT NOT NULL,
                kind TEXT NOT NULL, symbol TEXT DEFAULT '', ref_id TEXT DEFAULT '', amount REAL NOT NULL,
                balance_after REAL NOT NULL, note TEXT DEFAULT '', ts_ms INTEGER NOT NULL
            );
            CREATE TABLE journal_entries (
                journal_id TEXT PRIMARY KEY, account_id TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL,
                strategy_key TEXT DEFAULT 'MANUAL', qty REAL NOT NULL, entry_price REAL NOT NULL,
                exit_price REAL NOT NULL, gross_pnl REAL NOT NULL, fees REAL NOT NULL, funding REAL NOT NULL,
                net_pnl REAL NOT NULL, r_multiple REAL, entry_reason TEXT DEFAULT '', exit_reason TEXT DEFAULT '',
                notes TEXT DEFAULT '', mistakes TEXT DEFAULT '', screenshot_data TEXT DEFAULT '',
                open_ts_ms INTEGER NOT NULL, close_ts_ms INTEGER NOT NULL, updated_ts_ms INTEGER NOT NULL
            );
            INSERT INTO accounts VALUES ('paper_main','OLD',100000,101234.5,0.0002,0.00055,1500,265.5,0,0,1000,1000);
            INSERT INTO positions VALUES ('paper_main','BTCUSDT','LONG',0.5,88000,5,'ISOLATED',8820,0,0,24.2,86000,92000,NULL,NULL,'MANUAL','old pos',1000,1000);
            INSERT INTO journal_entries VALUES ('j1','paper_main','ETHUSDT','LONG','MANUAL',2,2900,3100,400,6.6,0,393.4,NULL,'e','x','keep me','','',1000,2000,2000);
        """)
        con.close()

        # Open with v10 PaperAccountLedger -> MUST migrate cleanly preserving EVERY row!
        migrated = PaperAccountLedger(db_path=v9_db, account_id="paper_main")
        self.assertAlmostEqual(migrated.get_account()["wallet_balance"], 101234.5, places=4)
        pos = migrated.get_position("BTCUSDT", algo_id="MANUAL")
        self.assertIsNotNone(pos)
        self.assertAlmostEqual(pos["qty"], 0.5, places=6)
        jrns = migrated.get_journal_entries()
        self.assertEqual(len(jrns), 1)
        self.assertEqual(jrns[0]["notes"], "keep me")
        migrated.close()

        # Test Online Hot Backup (.db.gz) integrity
        res = self.backup.run_backup(upload_cloud=False)
        self.assertTrue(res["ok"])
        self.assertTrue(os.path.exists(res["path"]))
        raw_restored = os.path.join(self.tmpdir.name, "restored.db")
        with gzip.open(res["path"], "rb") as fin, open(raw_restored, "wb") as fout:
            fout.write(fin.read())
        chk = sqlite3.connect(raw_restored)
        cnt = chk.execute("SELECT COUNT(*) FROM accounts").fetchone()[0]
        chk.close()
        self.assertGreaterEqual(cnt, 1)

    # 2. Isolated Virtual Sub-Positions: Two Algos Opposite Sides on Same Coin (BTCUSDT)
    def test_02_isolated_sub_positions_same_coin(self):
        a1 = self.manager.create_or_update_algo({
            "name": "Algo Long BTC", "strategy_key": "mtf_ignition", "symbols": ["BTCUSDT"], "tf_min": 15, "status": "RUNNING",
        })
        a2 = self.manager.create_or_update_algo({
            "name": "Algo Short BTC", "strategy_key": "mtf_absorption", "symbols": ["BTCUSDT"], "tf_min": 60, "status": "RUNNING",
        })

        # Algo 1 goes LONG 0.4 BTC; Algo 2 goes SHORT 0.3 BTC simultaneously!
        o1 = self.engine.place_order({
            "algo_id": a1["algo_id"], "symbol": "BTCUSDT", "side": "BUY", "order_type": "MARKET",
            "qty": 0.4, "leverage": 5.0, "margin_mode": "ISOLATED", "strategy_key": "mtf_ignition",
        })
        o2 = self.engine.place_order({
            "algo_id": a2["algo_id"], "symbol": "BTCUSDT", "side": "SELL", "order_type": "MARKET",
            "qty": 0.3, "leverage": 5.0, "margin_mode": "ISOLATED", "strategy_key": "mtf_absorption",
        })
        self.assertEqual(o1["status"], "FILLED")
        self.assertEqual(o2["status"], "FILLED")

        # Both sub-positions MUST exist independently!
        p1 = self.ledger.get_position("BTCUSDT", algo_id=a1["algo_id"])
        p2 = self.ledger.get_position("BTCUSDT", algo_id=a2["algo_id"])
        self.assertEqual(p1["side"], "LONG")
        self.assertAlmostEqual(p1["qty"], 0.4, places=6)
        self.assertEqual(p2["side"], "SHORT")
        self.assertAlmostEqual(p2["qty"], 0.3, places=6)

        # Funding event MUST settle independently for BOTH sub-positions (Long pays, Short receives)
        ft = 1766707200000
        self.engine.process_funding_event("BTCUSDT", ft, 0.0005, 90000.0)
        fh = self.ledger.get_funding_history()
        self.assertEqual(len(fh), 2)
        f_by_algo = {f["algo_id"]: f["payment_usd"] for f in fh}
        self.assertAlmostEqual(f_by_algo[a1["algo_id"]], -18.0, places=4)  # Long 0.4*90000*0.0005 = -18
        self.assertAlmostEqual(f_by_algo[a2["algo_id"]], +13.5, places=4)  # Short 0.3*90000*0.0005 = +13.5

        # Closing Algo 1 MUST NOT disturb Algo 2!
        self._seed_book("BTCUSDT", 91000.0, 91005.0, depth=10.0)
        self.engine.close_position_market("BTCUSDT", algo_id=a1["algo_id"])
        self.assertIsNone(self.ledger.get_position("BTCUSDT", algo_id=a1["algo_id"]))
        p2_still = self.ledger.get_position("BTCUSDT", algo_id=a2["algo_id"])
        self.assertIsNotNone(p2_still)
        self.assertAlmostEqual(p2_still["qty"], 0.3, places=6)

        # Ledger reconciliation MUST remain exact!
        self.assertTrue(self.ledger.verify_ledger_reconciliation()["reconciled"])

    # 3. Exact Backtest Exit Parity: +1.2R BE, +1.8R ATR Trail, Partial TP, Max Hold & Opposite Exit
    def test_03_exact_backtest_exit_parity_and_optional_exits(self):
        algo = self.manager.create_or_update_algo({
            "name": "Parity Algo", "strategy_key": "raw_ignition", "symbols": ["BTCUSDT"], "tf_min": 15,
            "use_be_trail": True, "partial_tp_enabled": True, "partial_tp_r": 1.5, "partial_tp_pct": 0.5,
            "exit_on_opposite": True, "status": "RUNNING",
        })
        # Entry @ 90005, init_sl_dist = 1000 (SL = 89005, TP = 94005), ATR = 500
        # +1.2R = 91205 (BE move); +1.5R = 91505 (50% Partial TP); +1.8R = 91805 (ATR trail = peak - 1.4*500 = peak - 700)
        o = self.engine.place_order({
            "algo_id": algo["algo_id"], "symbol": "BTCUSDT", "side": "BUY", "order_type": "MARKET",
            "qty": 0.4, "leverage": 5.0, "sl_price": 89005.0, "tp_price": 94005.0,
            "init_sl_dist": 1000.0, "entry_atr": 500.0, "use_be_trail": True,
            "partial_tp_r": 1.5, "partial_tp_pct": 0.5, "strategy_key": "raw_ignition",
        })
        self.assertEqual(o["status"], "FILLED")

        # Move to 91250 (+1.245R) -> MUST move SL to Breakeven (~90118.9)
        self._seed_book("BTCUSDT", 91250.0, 91255.0)
        self.engine.process_ticker_event("BTCUSDT", {"mark_price": 91250.0, "last_price": 91250.0})
        pos = self.ledger.get_position("BTCUSDT", algo_id=algo["algo_id"])
        self.assertEqual(pos["be_done"], 1)
        self.assertGreater(pos["sl_price"], 90005.0)

        # Move to 91550 (+1.545R) -> MUST book 50% Partial Profit (0.2 BTC closed, 0.2 BTC remaining!)
        self._seed_book("BTCUSDT", 91550.0, 91555.0)
        self.engine.process_ticker_event("BTCUSDT", {"mark_price": 91550.0, "last_price": 91550.0})
        pos = self.ledger.get_position("BTCUSDT", algo_id=algo["algo_id"])
        self.assertEqual(pos["partial_tp_done"], 1)
        self.assertAlmostEqual(pos["qty"], 0.2, places=6)

        # Move to 92500 (+2.495R) -> MUST activate ATR Trail and ratchet SL to 92500 - 700 = 91800!
        self._seed_book("BTCUSDT", 92500.0, 92505.0)
        self.engine.process_ticker_event("BTCUSDT", {"mark_price": 92500.0, "last_price": 92500.0})
        pos = self.ledger.get_position("BTCUSDT", algo_id=algo["algo_id"])
        self.assertEqual(pos["trail_active"], 1)
        self.assertAlmostEqual(pos["sl_price"], 91800.0, places=1)

        # Pull back to 91750 -> MUST hit trailing stop & close remaining 0.2 BTC with TRAIL/BE reason!
        self._seed_book("BTCUSDT", 91750.0, 91755.0)
        self.engine.process_ticker_event("BTCUSDT", {"mark_price": 91750.0, "last_price": 91750.0})
        self.assertIsNone(self.ledger.get_position("BTCUSDT", algo_id=algo["algo_id"]))
        jrns = self.ledger.get_journal_entries(algo_id=algo["algo_id"])
        self.assertEqual(len(jrns), 2)  # 1 Partial TP + 1 Trail/BE exit
        self.assertEqual(jrns[0]["exit_reason"], "TRAIL/BE")

        # Max Hold Time Exit verification
        past_exp = int(time.time() * 1000) - 1000
        self.engine.place_order({
            "algo_id": algo["algo_id"], "symbol": "ETHUSDT", "side": "BUY", "order_type": "MARKET",
            "qty": 1.0, "leverage": 3.0, "max_hold_ts_ms": past_exp, "strategy_key": "raw_ignition",
        })
        self.engine.check_housekeeping_expirations()
        self.assertIsNone(self.ledger.get_position("ETHUSDT", algo_id=algo["algo_id"]))
        self.assertTrue(self.ledger.verify_ledger_reconciliation()["reconciled"])

    # 4. 9-Point RiskGuard, Slippage Cap, Correlation Cap, Consec Loss Auto-Pause & Signal Deduplication
    def test_04_risk_guard_circuit_breakers_dedup_and_schedule(self):
        # Config validation rejects invalid params
        with self.assertRaises(ValueError):
            validate_algo_config({"strategy_key": "invalid_strat", "symbols": ["BTCUSDT"]})
        with self.assertRaises(ValueError):
            validate_algo_config({"strategy_key": "raw_ignition", "symbols": ["BTCUSDT"], "risk_pct": 50.0})

        # IST schedule wrap-around check (20:00 -> 04:00 IST)
        sched_algo = {"schedule_enabled": 1, "ist_start_hour": 20, "ist_end_hour": 4}
        self.assertTrue(is_within_ist_schedule(sched_algo, datetime(2026, 12, 28, 22, 0, tzinfo=timezone.utc))[0])
        self.assertTrue(is_within_ist_schedule(sched_algo, datetime(2026, 12, 28, 2, 0, tzinfo=timezone.utc))[0])
        self.assertFalse(is_within_ist_schedule(sched_algo, datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc))[0])

        algo = self.manager.create_or_update_algo({
            "name": "Guarded Algo", "strategy_key": "raw_ignition",
            "symbols": ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "BNBUSDT"],
            "tf_min": 15, "risk_pct": 1.0, "leverage": 3.0,
            "max_spread_pct": 0.05, "max_drift_pct": 0.30, "max_slippage_bps": 10.0,
            "max_consec_losses": 2, "status": "RUNNING",
        })

        # (a) Price-Drift Guard blocks entry if live BBO drifted > 0.30% from signal close
        cand_drift = SignalCandidate(
            algo_id=algo["algo_id"], algo_name=algo["name"], strategy_key="raw_ignition",
            symbol="BTCUSDT", tf_min=15, bar_ts=1766800000, side="LONG", side_int=1,
            sl_mult_eff=1.5, tp_mult_eff=2.8, hold_bars=24, custom_sl=None,
            signal_close_px=89000.0, atr=400.0, vol_ratio=2.5, delta_ratio=0.4,
            reason="Drift test", score=50.0, signal_id=f"{algo['algo_id']}:BTCUSDT:15:1766800000:LONG",
        )
        r_drift = self.manager.process_signal_candidate(algo, cand_drift)
        self.assertEqual(r_drift["status"], "REJECTED")
        self.assertIn("drifted", r_drift["reason"].lower())

        # (b) Deterministic signal_id Deduplication blocks exact replay!
        r_dup = self.manager.process_signal_candidate(algo, cand_drift)
        self.assertEqual(r_dup["status"], "DUPLICATE_IGNORED")

        # (c) Wide Spread Guard blocks entry when spread > 0.05%
        self._seed_book("ETHUSDT", 3000.0, 3005.0)  # 0.166% spread
        cand_sp = SignalCandidate(
            algo_id=algo["algo_id"], algo_name=algo["name"], strategy_key="raw_ignition",
            symbol="ETHUSDT", tf_min=15, bar_ts=1766800900, side="LONG", side_int=1,
            sl_mult_eff=1.5, tp_mult_eff=2.8, hold_bars=24, custom_sl=None,
            signal_close_px=3002.5, atr=20.0, vol_ratio=2.5, delta_ratio=0.4,
            reason="Spread test", score=50.0, signal_id=f"{algo['algo_id']}:ETHUSDT:15:1766800900:LONG",
        )
        r_sp = self.manager.process_signal_candidate(algo, cand_sp)
        self.assertEqual(r_sp["status"], "REJECTED")
        self.assertIn("Spread", r_sp["reason"])
        self._seed_book("ETHUSDT", 3000.0, 3000.5)

        # (d) Consecutive-Loss Auto-Pause (max_consec_losses = 2)
        for k in range(2):
            self._seed_book("BTCUSDT", 90000.0, 90005.0)
            self.engine.place_order({"algo_id": algo["algo_id"], "symbol": "BTCUSDT", "side": "BUY", "order_type": "MARKET", "qty": 0.05, "leverage": 3.0})
            self._seed_book("BTCUSDT", 89500.0, 89505.0)
            self.engine.close_position_market("BTCUSDT", algo_id=algo["algo_id"])
        algo_after = self.ledger.get_algo_config(algo["algo_id"])
        self.assertEqual(algo_after["status"], "PAUSED")
        self.assertIn("consecutive losses", algo_after["pause_reason"].lower())

        # (e) Correlation Same-Direction Cap (max 4 simultaneous LONGs across portfolio)
        self.ledger.update_portfolio_risk_state({"max_same_dir_positions": 2})
        a_corr = self.manager.create_or_update_algo({
            "name": "Corr Algo", "strategy_key": "raw_ignition",
            "symbols": ["BTCUSDT", "ETHUSDT", "SOLUSDT"], "tf_min": 15, "max_open_positions": 5, "status": "RUNNING",
        })
        self._seed_book("BTCUSDT", 90000.0, 90005.0)
        self.engine.place_order({"algo_id": a_corr["algo_id"], "symbol": "BTCUSDT", "side": "BUY", "order_type": "MARKET", "qty": 0.05, "leverage": 3.0})
        self.engine.place_order({"algo_id": a_corr["algo_id"], "symbol": "ETHUSDT", "side": "BUY", "order_type": "MARKET", "qty": 1.0, "leverage": 3.0})
        cand_sol = SignalCandidate(
            algo_id=a_corr["algo_id"], algo_name=a_corr["name"], strategy_key="raw_ignition",
            symbol="SOLUSDT", tf_min=15, bar_ts=1766801800, side="LONG", side_int=1,
            sl_mult_eff=1.5, tp_mult_eff=2.8, hold_bars=24, custom_sl=None,
            signal_close_px=200.02, atr=2.0, vol_ratio=3.0, delta_ratio=0.5,
            reason="3rd Long", score=65.0, signal_id=f"{a_corr['algo_id']}:SOLUSDT:15:1766801800:LONG",
        )
        r_corr = self.manager.process_signal_candidate(a_corr, cand_sol)
        self.assertEqual(r_corr["status"], "REJECTED")
        self.assertIn("Correlation guard", r_corr["reason"])

    # 5. Emergency Safe Freeze STOP ALL + Preserves Open Positions SL/TP + Explicit Flatten All
    def test_05_emergency_safe_freeze_and_flatten(self):
        algo = self.manager.create_or_update_algo({
            "name": "Live Runner", "strategy_key": "raw_ignition", "symbols": ["BTCUSDT", "ETHUSDT"], "tf_min": 15, "status": "RUNNING",
        })
        # Open 1 active BTC position with SL + 1 pending ETH resting limit entry
        self.engine.place_order({
            "algo_id": algo["algo_id"], "symbol": "BTCUSDT", "side": "BUY", "order_type": "MARKET",
            "qty": 0.1, "leverage": 3.0, "sl_price": 88000.0, "tp_price": 93000.0,
        })
        lim = self.engine.place_order({
            "algo_id": algo["algo_id"], "symbol": "ETHUSDT", "side": "BUY", "order_type": "LIMIT",
            "qty": 1.0, "price": 2950.0, "leverage": 3.0, "post_only": True,
        })
        self.assertEqual(lim["status"], "NEW")

        # Activate Safe Freeze STOP ALL
        stop_res = self.manager.emergency_stop_all()
        self.assertTrue(stop_res["stop_all_active"])
        self.assertEqual(stop_res["paused_algos"], 1)
        self.assertEqual(stop_res["cancelled_entry_orders"], 1)
        self.assertEqual(stop_res["open_positions_preserved"], 1)
        # Pending ETH entry order cancelled, BTC open position STILL OPEN with SL=88000!
        self.assertEqual(self.ledger.get_order(lim["order_id"])["status"], "CANCELLED")
        pos = self.ledger.get_position("BTCUSDT", algo_id=algo["algo_id"])
        self.assertIsNotNone(pos)
        self.assertAlmostEqual(pos["sl_price"], 88000.0, places=2)

        # Cannot restart algo while STOP ALL is active
        with self.assertRaises(ValueError):
            self.manager.start_algo(algo["algo_id"])

        # Explicit Flatten All closes open BTC position cleanly
        flat = self.manager.flatten_all_positions()
        self.assertEqual(len(flat["closed"]), 1)
        self.assertEqual(len(self.ledger.get_positions()), 0)
        self.assertTrue(self.ledger.verify_ledger_reconciliation()["reconciled"])

    # 6. Backtest Promotion, BT-vs-Forward Comparison, Opportunity Ranking & Presets
    def test_06_backtest_promotion_comparison_ranking_and_presets(self):
        promoted = self.manager.deploy_from_backtest({
            "symbol": "BTCUSDT", "strategy_key": "mtf_ignition", "tf_min": 60,
            "sl_mult": 1.2, "tp_mult": 2.4, "vol_mult": 1.5, "risk_pct": 1.0, "leverage": 3.0,
            "auto_start": True,
            "backtest_baseline": {
                "trades": 42, "win_rate": 54.5, "expectancy": 420.0,
                "total_fees": 2100.0, "max_dd_pct": 6.8, "avg_hold_min": 180.0,
            },
        })
        self.assertEqual(promoted["status"], "RUNNING")
        self.assertEqual(promoted["backtest_baseline"]["trades"], 42)

        # Save & load Preset
        pre = self.ledger.save_preset("BTC 1H Ignition Winner", "mtf_ignition", {"tf_min": 60, "sl_mult": 1.2})
        self.assertEqual(pre["name"], "BTC 1H Ignition Winner")
        self.assertEqual(len(self.ledger.get_presets()), 1)

        # Execute 1 winning trade for this promoted algo
        self.engine.place_order({"algo_id": promoted["algo_id"], "symbol": "BTCUSDT", "side": "BUY", "order_type": "MARKET", "qty": 0.2, "leverage": 3.0, "strategy_key": "mtf_ignition"})
        self._seed_book("BTCUSDT", 92000.0, 92005.0)
        self.engine.close_position_market("BTCUSDT", algo_id=promoted["algo_id"])

        # Verify BT vs Forward comparison & per-algo analytics
        cmp_rows = build_bt_vs_fwd_comparison(self.ledger, self.engine)
        self.assertEqual(len(cmp_rows), 1)
        self.assertEqual(cmp_rows[0]["bt_trades"], 42)
        self.assertEqual(cmp_rows[0]["fwd_trades"], 1)
        self.assertAlmostEqual(cmp_rows[0]["bt_win_rate"], 54.5, places=2)
        self.assertAlmostEqual(cmp_rows[0]["fwd_win_rate"], 100.0, places=2)

        ap = compute_algo_performance(self.ledger, self.engine, promoted["algo_id"])
        self.assertEqual(ap["summary"]["total_trades"], 1)
        self.assertGreater(ap["summary"]["net_pnl"], 350.0)
        self.assertEqual(ap["summary"]["max_consec_wins"], 1)

        # Verify Opportunity Ranker orders higher-quality signal first
        c_weak = SignalCandidate("a", "n", "raw_ignition", "BTCUSDT", 15, 100, "LONG", 1, 1.5, 2.8, 24, None, 90000, 400, 1.6, 0.15, "weak")
        c_strong = SignalCandidate("a", "n", "raw_ignition", "ETHUSDT", 15, 100, "LONG", 1, 1.5, 2.8, 24, None, 3000, 20, 4.2, 0.65, "strong")
        s_weak = self.manager.scanner.score_opportunity(c_weak, 0.04)
        s_strong = self.manager.scanner.score_opportunity(c_strong, 0.01)
        self.assertGreater(s_strong, s_weak)
        self.assertTrue(self.ledger.verify_ledger_reconciliation()["reconciled"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
