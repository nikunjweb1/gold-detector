"""
Comprehensive Independent Verification Suite for Bybit Paper Trading System.

Verifies every financial formula, execution rule, accounting invariant, staleness guard,
persistence guarantee, and strategy forward-test bridge against independently calculated
hand-checked numbers.
"""

import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bybit_paper.account_ledger import PaperAccountLedger
from bybit_paper.analytics import compute_performance_dashboard
from bybit_paper.execution_engine import PaperExecutionEngine
from bybit_paper.market_adapter import BybitMarketAdapter
from bybit_paper.risk_math import (
    DEFAULT_MAKER_FEE,
    DEFAULT_TAKER_FEE,
    calc_fee,
    cross_account_risk,
    estimate_order_preview,
    fee_to_close,
    funding_payment,
    get_spec,
    initial_margin,
    isolated_liquidation_price,
    maintenance_margin,
    realized_pnl_on_close,
    risk_size_calculator,
    unrealized_pnl,
    weighted_avg_entry,
)
from bybit_paper.strategy_runner import ForwardStrategyRunner, LiveFootprintAggregator


class TestBybitPaperTrading(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "test_paper.db")
        self.ledger = PaperAccountLedger(db_path=self.db_path, account_id="test_acct")
        self.market = BybitMarketAdapter(symbols=["BTCUSDT", "ETHUSDT"], stale_threshold_ms=5000)
        self.engine = PaperExecutionEngine(self.ledger, self.market)

        # Inject fresh realistic L2 book for BTCUSDT & ETHUSDT
        self.market.inject_market_state(
            "BTCUSDT",
            bids=[(90000.0, 1.0), (89990.0, 2.0), (89980.0, 5.0)],
            asks=[(90010.0, 1.0), (90020.0, 2.0), (90030.0, 5.0)],
            last_price=90005.0,
            mark_price=90005.0,
            index_price=90004.0,
            funding_rate=0.0001,
        )
        self.market.inject_market_state(
            "ETHUSDT",
            bids=[(3000.0, 10.0), (2999.0, 20.0)],
            asks=[(3001.0, 10.0), (3002.0, 20.0)],
            last_price=3000.5,
            mark_price=3000.5,
            funding_rate=-0.0002,
        )

    def tearDown(self):
        self.ledger.close()
        self.tmpdir.cleanup()

    # 1. Independent Hand-Calculated Financial Math Verification
    def test_01_bybit_exact_financial_formulas(self):
        btc_spec = get_spec("BTCUSDT")

        # (a) Bybit official UTA Isolated Liquidation Price example:
        # Long 1 BTC @ 40,000, Lev=50x (IMR=2%), MMR=0.5%, ExtraMargin=3,000, Taker=0.055%
        # Hand calculation:
        #   num = 40000 - 40000/50 - 3000/(1 - 0.00055) - 0 = 36198.3490920006...
        #   den = 1 * (1 - 0.005) = 0.995
        #   LP  = 36380.2503437... -> 36380.25
        lp_long = isolated_liquidation_price("LONG", 1.0, 40000.0, 50.0, btc_spec, extra_margin=3000.0, taker_rate=0.00055)
        self.assertAlmostEqual(lp_long, 36380.25, places=2)

        # (b) Short Isolated Liquidation Price:
        # Short 1 BTC @ 40,000, Lev=50x, MMR=0.5%, ExtraMargin=0
        #   num = 40000 + 800 = 40800; den = 1.005 -> LP = 40597.0149...
        lp_short = isolated_liquidation_price("SHORT", 1.0, 40000.0, 50.0, btc_spec, extra_margin=0.0, taker_rate=0.00055)
        self.assertAlmostEqual(lp_short, 40800.0 / 1.005, places=4)

        # (c) Initial Margin & Fee to Close (Long vs Short):
        # Long 2 BTC @ 50,000 (PV=100,000), 10x:
        #   FeeToClose = 100000 * (1 - 0.1) * 0.00055 = 49.50
        #   IM = 10000 + 49.50 = 10049.50
        self.assertAlmostEqual(fee_to_close(2.0, 50000.0, 10.0, "LONG", 0.00055), 49.50, places=4)
        self.assertAlmostEqual(initial_margin(2.0, 50000.0, 10.0, "LONG", 0.00055), 10049.50, places=4)
        # Short FeeToClose = 100000 * (1 + 0.1) * 0.00055 = 60.50
        self.assertAlmostEqual(fee_to_close(2.0, 50000.0, 10.0, "SHORT", 0.00055), 60.50, places=4)

        # (d) Maintenance Margin with Tier 2 MM Deduction (> $2,000,000 BTC notional):
        # 50 BTC @ 60,000 = $3,000,000 -> Tier 2 (MMR=1.0%, MM_Ded = 2,000,000*(0.01-0.005) = 10,000)
        # Raw MM = 3,000,000 * 0.01 - 10,000 = 20,000
        mm_val, tier = maintenance_margin(50.0, 60000.0, 10.0, "LONG", btc_spec, 0.00055, include_close_fee=False)
        self.assertEqual(tier.tier_id, 2)
        self.assertAlmostEqual(mm_val, 20000.0, places=2)

        # (e) PnL, Weighted Avg Entry, Funding
        self.assertAlmostEqual(unrealized_pnl("LONG", 2.0, 50000.0, 51500.0), 3000.0, places=4)
        self.assertAlmostEqual(unrealized_pnl("SHORT", 2.0, 50000.0, 51500.0), -3000.0, places=4)
        self.assertAlmostEqual(weighted_avg_entry(1.0, 90000.0, 3.0, 92000.0), 91500.0, places=4)
        # Funding: Long 2 BTC @ Mark 90,000, rate +0.01% -> Long pays -18.00; Short receives +18.00
        self.assertAlmostEqual(funding_payment("LONG", 2.0, 90000.0, 0.0001), -18.0, places=6)
        self.assertAlmostEqual(funding_payment("SHORT", 2.0, 90000.0, 0.0001), 18.0, places=6)

        # (f) Risk Sizing Calculator
        rc = risk_size_calculator("BTCUSDT", "LONG", 100000.0, 1.0, 90000.0, 89000.0, 10.0, tp_price=92000.0)
        # Max loss = 1000; per unit loss = 1000 + 90000*0.00055 + 89000*0.00055 = 1098.45 -> qty = floor(0.91037, 0.001) = 0.910
        self.assertAlmostEqual(rc["recommended_qty"], 0.910, places=3)

    # 2. L2 Orderbook Depth Walk, Slippage, Scale-in, Partial Exit & Reversal + Ledger Audit
    def test_02_l2_depth_walk_scale_partial_reversal_and_reconciliation(self):
        # Buy 2.0 BTC Market -> sweeps 1.0 @ 90010 + 1.0 @ 90020 => exact VWAP = 90015.0!
        o1 = self.engine.place_order({
            "symbol": "BTCUSDT", "side": "BUY", "order_type": "MARKET",
            "qty": 2.0, "leverage": 10.0, "margin_mode": "ISOLATED",
        })
        self.assertEqual(o1["status"], "FILLED")
        self.assertAlmostEqual(o1["avg_fill_price"], 90015.0, places=4)
        self.assertGreater(o1["execution"]["slippage_bps"], 0.0)
        expected_fee1 = 2.0 * 90015.0 * DEFAULT_TAKER_FEE  # 99.0165
        self.assertAlmostEqual(o1["execution"]["fee"], expected_fee1, places=4)

        # Scale in +1.0 BTC @ 90010 (reset book first)
        self.market.inject_market_state("BTCUSDT", bids=[(91000.0, 5.0)], asks=[(91010.0, 5.0)], last_price=91005.0, mark_price=91005.0)
        o2 = self.engine.place_order({
            "symbol": "BTCUSDT", "side": "BUY", "order_type": "MARKET",
            "qty": 1.0, "leverage": 10.0, "margin_mode": "ISOLATED",
        })
        pos = self.ledger.get_position("BTCUSDT")
        # Weighted avg entry: (2*90015 + 1*91010)/3 = 90346.6666667
        self.assertAlmostEqual(pos["qty"], 3.0, places=6)
        self.assertAlmostEqual(pos["avg_entry_price"], (2 * 90015.0 + 91010.0) / 3.0, places=4)

        # Partial exit: Sell 1.0 BTC @ 92000 -> leaves 2.0 BTC LONG, books exact realized PnL!
        self.market.inject_market_state("BTCUSDT", bids=[(92000.0, 5.0)], asks=[(92010.0, 5.0)], last_price=92005.0, mark_price=92005.0)
        o3 = self.engine.place_order({
            "symbol": "BTCUSDT", "side": "SELL", "order_type": "MARKET",
            "qty": 1.0, "leverage": 10.0, "margin_mode": "ISOLATED", "reduce_only": True,
        })
        expected_rpnl3 = (92000.0 - pos["avg_entry_price"]) * 1.0
        self.assertAlmostEqual(o3["execution"]["realized_pnl"], expected_rpnl3, places=3)
        self.assertAlmostEqual(self.ledger.get_position("BTCUSDT")["qty"], 2.0, places=6)

        # Position Reversal: Sell 3.5 BTC @ 92000 (not reduce_only) -> closes 2.0 LONG + opens 1.5 SHORT @ 92000!
        o4 = self.engine.place_order({
            "symbol": "BTCUSDT", "side": "SELL", "order_type": "MARKET",
            "qty": 3.5, "leverage": 10.0, "margin_mode": "ISOLATED", "reduce_only": False,
        })
        pos_rev = self.ledger.get_position("BTCUSDT")
        self.assertEqual(pos_rev["side"], "SHORT")
        self.assertAlmostEqual(pos_rev["qty"], 1.5, places=6)
        self.assertAlmostEqual(pos_rev["avg_entry_price"], 92000.0, places=4)

        # Double-entry ledger MUST strictly reconcile to wallet_balance!
        audit = self.ledger.verify_ledger_reconciliation()
        self.assertTrue(audit["reconciled"], f"Ledger mismatch: {audit}")

    # 3. Queue-Based Resting Limit Orders (No Instant Touch-Fill!) + Partial Fills + Post-Only + Cancel/Modify
    def test_03_limit_queue_partial_fills_post_only_modify_cancel(self):
        # Post-Only Buy at 90010 (best ask = 90010) -> MUST be REJECTED!
        rej = self.engine.place_order({
            "symbol": "BTCUSDT", "side": "BUY", "order_type": "LIMIT",
            "qty": 0.5, "price": 90010.0, "leverage": 10.0, "post_only": True,
        })
        self.assertEqual(rej["status"], "REJECTED")
        self.assertIn("Post-Only", rej["reject_reason"])

        # Place resting Post-Only Buy Limit at 90000.0 where visible bid size = 1.0 BTC -> queue_ahead = 1.0
        lim = self.engine.place_order({
            "symbol": "BTCUSDT", "side": "BUY", "order_type": "LIMIT",
            "qty": 0.5, "price": 90000.0, "leverage": 10.0, "post_only": True,
        })
        self.assertEqual(lim["status"], "NEW")
        self.assertAlmostEqual(lim["queue_ahead"], 1.0, places=6)

        # Trade #1: 0.6 BTC sells at 90000.0 -> touches price, depletes queue to 0.4, ZERO fill yet!
        self.engine.process_trade_event("BTCUSDT", {"price": 90000.0, "size": 0.6, "side": "SELL", "ts_ms": int(time.time() * 1000)})
        lim_after1 = self.ledger.get_order(lim["order_id"])
        self.assertEqual(lim_after1["status"], "NEW")
        self.assertAlmostEqual(lim_after1["filled_qty"], 0.0, places=6)
        self.assertAlmostEqual(lim_after1["queue_ahead"], 0.4, places=6)

        # Trade #2: 0.6 BTC sells at 90000.0 -> clears remaining 0.4 queue + PARTIALLY fills 0.2 BTC at MAKER fee!
        self.engine.process_trade_event("BTCUSDT", {"price": 90000.0, "size": 0.6, "side": "SELL", "ts_ms": int(time.time() * 1000)})
        lim_after2 = self.ledger.get_order(lim["order_id"])
        self.assertEqual(lim_after2["status"], "PARTIALLY_FILLED")
        self.assertAlmostEqual(lim_after2["filled_qty"], 0.2, places=6)
        self.assertAlmostEqual(lim_after2["remaining_qty"], 0.3, places=6)

        # Verify MAKER fee rate was charged on partial fill
        execs = self.ledger.get_executions()
        self.assertEqual(execs[0]["liquidity"], "MAKER")
        self.assertAlmostEqual(execs[0]["fee"], 0.2 * 90000.0 * DEFAULT_MAKER_FEE, places=4)

        # Modify remaining qty upward to 0.6 & then Cancel remainder
        mod = self.engine.modify_order(lim["order_id"], {"qty": 0.6})
        self.assertAlmostEqual(mod["remaining_qty"], 0.4, places=6)
        can = self.engine.cancel_order(lim["order_id"])
        self.assertEqual(can["status"], "CANCELLED")
        self.assertAlmostEqual(can["locked_margin"], 0.0, places=6)
        self.assertTrue(self.ledger.verify_ledger_reconciliation()["reconciled"])

    # 4. Funding Idempotency & Isolated + Cross Liquidation Verification
    def test_04_funding_idempotency_and_liquidations(self):
        # Reset to 10,000 USDT for clean liquidation test
        self.ledger.reset_account(10000.0)
        self.market.inject_market_state("BTCUSDT", bids=[(39999.9, 10.0)], asks=[(40000.0, 10.0)], last_price=40000.0, mark_price=40000.0, funding_rate=0.0005)

        # Open Long 1 BTC @ 40,000, 50x Isolated (IM = 800 + 21.56 = 821.56; Entry fee = 22.00)
        self.engine.place_order({"symbol": "BTCUSDT", "side": "BUY", "order_type": "MARKET", "qty": 1.0, "leverage": 50.0, "margin_mode": "ISOLATED"})

        # Fire funding event TWICE with same timestamp -> MUST apply ONLY ONCE (-20.00 USDT)
        ft = 1766707200000  # Exact 8h boundary
        f1 = self.engine.process_funding_event("BTCUSDT", ft, 0.0005, 40000.0)
        f2 = self.engine.process_funding_event("BTCUSDT", ft, 0.0005, 40000.0)
        self.assertIsNotNone(f1)
        self.assertIsNone(f2)
        self.assertAlmostEqual(f1["payment_usd"], -20.0, places=4)
        self.assertEqual(len(self.ledger.get_funding_history()), 1)

        # Trigger Isolated Liquidation: drop Mark Price below Liq (~39,396.98 -> drop to 39,100)
        self.market.inject_market_state("BTCUSDT", bids=[(39100.0, 10.0)], asks=[(39110.0, 10.0)], last_price=39100.0, mark_price=39100.0)
        self.engine.process_ticker_event("BTCUSDT", {"mark_price": 39100.0, "last_price": 39100.0})

        # Position MUST be liquidated & closed; Isolated loss capped at isolated margin (821.56)!
        self.assertIsNone(self.ledger.get_position("BTCUSDT"))
        acc = self.ledger.get_account()
        # Start 10000 - 22 (entry fee) - 20 (funding) - 821.56 (capped iso loss+liq fee) = 9136.44
        self.assertAlmostEqual(acc["wallet_balance"], 10000.0 - 22.0 - 20.0 - 821.56, places=2)
        self.assertTrue(self.ledger.verify_ledger_reconciliation()["reconciled"])

        # Cross Margin Liquidation Test: Reset to 1,000 USDT, open 1 BTC @ 40,000 50x CROSS
        self.ledger.reset_account(1000.0)
        self.market.inject_market_state("BTCUSDT", bids=[(39999.9, 10.0)], asks=[(40000.0, 10.0)], last_price=40000.0, mark_price=40000.0)
        self.engine.place_order({"symbol": "BTCUSDT", "side": "BUY", "order_type": "MARKET", "qty": 1.0, "leverage": 50.0, "margin_mode": "CROSS"})
        # Drop mark to 39,200 -> UPnL = -800, Cross Margin Balance = 978 - 800 = 178 <= Cross MM (200 + 21.56 = 221.56) => MMR > 100%!
        self.market.inject_market_state("BTCUSDT", bids=[(39200.0, 10.0)], asks=[(39210.0, 10.0)], last_price=39200.0, mark_price=39200.0)
        self.engine.process_ticker_event("BTCUSDT", {"mark_price": 39200.0, "last_price": 39200.0})
        self.assertIsNone(self.ledger.get_position("BTCUSDT"))
        self.assertTrue(self.ledger.verify_ledger_reconciliation()["reconciled"])

    # 5. Stop-Loss, Take-Profit, Trailing Stop, Stale-Data Guard & Persistence Across Restart
    def test_05_tpsl_trailing_staleness_guard_and_restart_persistence(self):
        # (a) Open LONG 0.5 BTC @ 90010 with TP=92000, SL=89000, Trailing=1.0%
        o = self.engine.place_order({
            "symbol": "BTCUSDT", "side": "BUY", "order_type": "MARKET",
            "qty": 0.5, "leverage": 10.0, "tp_price": 92000.0, "sl_price": 89000.0, "trail_callback_pct": 1.0,
        })
        self.assertEqual(o["status"], "FILLED")

        # (b) Simulate WebSocket disconnect -> order MUST be blocked (never silently filled on stale price!)
        self.market.inject_market_state("BTCUSDT", bids=[(90000.0, 1.0)], asks=[(90010.0, 1.0)], connected=False)
        blocked = self.engine.place_order({"symbol": "BTCUSDT", "side": "SELL", "order_type": "MARKET", "qty": 0.1, "reduce_only": True})
        self.assertEqual(blocked["status"], "REJECTED")
        self.assertIn("stale-data guard", blocked["reject_reason"])

        # (c) Simulate stale timestamp (>5s old even while connected) -> MUST be blocked!
        self.market.inject_market_state("BTCUSDT", bids=[(90000.0, 1.0)], asks=[(90010.0, 1.0)], ts_ms=int(time.time() * 1000) - 10_000, connected=True)
        blocked2 = self.engine.place_order({"symbol": "BTCUSDT", "side": "SELL", "order_type": "MARKET", "qty": 0.1, "reduce_only": True})
        self.assertEqual(blocked2["status"], "REJECTED")

        # (d) Reconnect fresh -> rally to 91500 (updates trail peak), then pull back 1.1% to 90490 -> Trailing Stop closes position!
        self.market.inject_market_state("BTCUSDT", bids=[(91500.0, 5.0)], asks=[(91510.0, 5.0)], last_price=91500.0, mark_price=91500.0, connected=True)
        self.engine.process_ticker_event("BTCUSDT", {"mark_price": 91500.0, "last_price": 91500.0})
        self.assertIsNotNone(self.ledger.get_position("BTCUSDT"))

        self.market.inject_market_state("BTCUSDT", bids=[(90490.0, 5.0)], asks=[(90500.0, 5.0)], last_price=90490.0, mark_price=90490.0, connected=True)
        self.engine.process_ticker_event("BTCUSDT", {"mark_price": 90490.0, "last_price": 90490.0})
        self.assertIsNone(self.ledger.get_position("BTCUSDT"))

        # (e) Restart Persistence Test: close & reopen fresh ledger + engine on the exact same SQLite DB
        wb_before = self.ledger.get_account()["wallet_balance"]
        j_before = len(self.ledger.get_journal_entries())
        self.ledger.close()

        ledger2 = PaperAccountLedger(db_path=self.db_path, account_id="test_acct")
        engine2 = PaperExecutionEngine(ledger2, self.market)
        self.assertAlmostEqual(ledger2.get_account()["wallet_balance"], wb_before, places=6)
        self.assertEqual(len(ledger2.get_journal_entries()), j_before)
        self.assertTrue(ledger2.verify_ledger_reconciliation()["reconciled"])
        perf = compute_performance_dashboard(ledger2, engine2)
        self.assertEqual(perf["summary"]["total_trades"], j_before)
        ledger2.close()
        # Re-open self.ledger for tearDown
        self.ledger = PaperAccountLedger(db_path=self.db_path, account_id="test_acct")

    # 6. Common Strategy Forward-Test Bridge (Reusing orderflow/strategies.py)
    def test_06_live_orderflow_strategy_bridge(self):
        runner = ForwardStrategyRunner(self.ledger, self.market, self.engine)
        bot = self.ledger.upsert_strategy_bot({
            "symbol": "BTCUSDT", "strategy_key": "raw_ignition", "enabled": True,
            "tf_min": 15, "risk_pct": 1.0, "leverage": 5.0, "vol_mult": 1.5,
        })

        # Warm up 25 bars of calm average volume (vol=10.0, delta=0.5)
        agg = LiveFootprintAggregator("BTCUSDT", 15)
        base_ts = 1766707200
        for k in range(25):
            agg._finalize_and_append_bar(
                base_ts + k * 900, 90000.0, 90050.0, 89950.0, 90010.0,
                vol=10.0, delta=0.5, pv=900100.0, bi=0, si=0, sb=0, ss=0,
            )

        # Now feed a live explosive bar with 3-level stacked 300% buy imbalances + 5x volume spike
        bar26_ms = (base_ts + 25 * 900) * 1000
        agg.on_trade(90000.0, 15.0, "BUY", bar26_ms + 1000)
        agg.on_trade(90010.0, 15.0, "BUY", bar26_ms + 2000)
        agg.on_trade(90020.0, 20.0, "BUY", bar26_ms + 3000)
        # First tick of bar 27 closes bar 26 -> triggers raw_ignition!
        closed = agg.on_trade(90025.0, 0.5, "BUY", (base_ts + 26 * 900) * 1000 + 100)
        self.assertIsNotNone(closed)
        self.assertEqual(closed["sb"], 1)  # Stacked 300% buy imbalance verified!

        res = runner.evaluate_bot_on_bar(bot, agg)
        self.assertIsNotNone(res)
        self.assertEqual(res["status"], "FILLED")
        pos = self.ledger.get_position("BTCUSDT")
        self.assertIsNotNone(pos)
        self.assertEqual(pos["side"], "LONG")
        self.assertEqual(pos["strategy_key"], "raw_ignition")
        self.assertIsNotNone(pos["sl_price"])
        self.assertIsNotNone(pos["tp_price"])
        self.assertTrue(self.ledger.verify_ledger_reconciliation()["reconciled"])


    # 7. Conditional Orders (Stop-Market, Stop-Limit, TP, SL), Deposit/Withdraw/Reset & Performance Analytics
    def test_07_conditional_orders_account_ops_and_analytics(self):
        # Deposit + Withdraw + Reset
        self.ledger.deposit_funds(25000.0)
        self.assertAlmostEqual(self.ledger.get_account()["wallet_balance"], 125000.0, places=4)
        snap = self.engine.get_account_summary()
        self.ledger.withdraw_funds(5000.0, available_balance=snap["available_balance"])
        self.assertAlmostEqual(self.ledger.get_account()["wallet_balance"], 120000.0, places=4)
        self.assertTrue(self.ledger.verify_ledger_reconciliation()["reconciled"])

        # Place STOP_MARKET Buy at trigger 90500 (MARK)
        sm = self.engine.place_order({
            "symbol": "BTCUSDT", "side": "BUY", "order_type": "STOP_MARKET",
            "qty": 0.5, "trigger_price": 90500.0, "trigger_by": "MARK", "leverage": 10.0,
        })
        self.assertEqual(sm["status"], "UNTRIGGERED")

        # Move mark to 90555 -> triggers STOP_MARKET & fills @ best ask 90560
        self.market.inject_market_state("BTCUSDT", bids=[(90550.0, 5.0)], asks=[(90560.0, 5.0)], last_price=90555.0, mark_price=90555.0)
        self.engine.process_ticker_event("BTCUSDT", {"mark_price": 90555.0, "last_price": 90555.0})
        self.assertEqual(self.ledger.get_order(sm["order_id"])["status"], "FILLED")
        self.assertAlmostEqual(self.ledger.get_position("BTCUSDT")["qty"], 0.5, places=6)

        # Place TAKE_PROFIT Sell at trigger 91500 (reduce_only)
        tp = self.engine.place_order({
            "symbol": "BTCUSDT", "side": "SELL", "order_type": "TAKE_PROFIT",
            "qty": 0.5, "trigger_price": 91500.0, "trigger_by": "MARK", "leverage": 10.0, "reduce_only": True,
        })
        self.assertEqual(tp["status"], "UNTRIGGERED")

        # Rally to 91605 -> triggers TP & closes LONG profitably
        self.market.inject_market_state("BTCUSDT", bids=[(91600.0, 5.0)], asks=[(91610.0, 5.0)], last_price=91605.0, mark_price=91605.0)
        self.engine.process_ticker_event("BTCUSDT", {"mark_price": 91605.0, "last_price": 91605.0})
        self.assertIsNone(self.ledger.get_position("BTCUSDT"))
        self.assertEqual(self.ledger.get_order(tp["order_id"])["status"], "FILLED")

        # Place STOP_LIMIT Sell at trigger 91000, limit 90950 -> triggers & converts to resting LIMIT
        slm = self.engine.place_order({
            "symbol": "BTCUSDT", "side": "SELL", "order_type": "STOP_LIMIT",
            "qty": 0.2, "trigger_price": 91000.0, "price": 90950.0, "trigger_by": "LAST", "leverage": 10.0,
        })
        self.assertEqual(slm["status"], "UNTRIGGERED")
        self.market.inject_market_state("BTCUSDT", bids=[(90940.0, 2.0)], asks=[(90950.0, 2.0)], last_price=90945.0, mark_price=90945.0)
        self.engine.process_trade_event("BTCUSDT", {"price": 90945.0, "size": 0.1, "side": "SELL", "ts_ms": int(time.time() * 1000)})
        slm_after = self.ledger.get_order(slm["order_id"])
        self.assertEqual(slm_after["order_type"], "LIMIT")
        self.assertEqual(slm_after["status"], "NEW")

        # Verify performance dashboard & reconciliation
        perf = compute_performance_dashboard(self.ledger, self.engine)
        self.assertEqual(perf["summary"]["total_trades"], 1)
        self.assertEqual(perf["summary"]["winning_trades"], 1)
        self.assertGreater(perf["summary"]["net_pnl"], 0.0)
        self.assertEqual(len(perf["by_instrument"]), 1)
        self.assertTrue(self.ledger.verify_ledger_reconciliation()["reconciled"])

if __name__ == "__main__":
    unittest.main(verbosity=2)
