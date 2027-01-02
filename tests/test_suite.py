"""
Automated self-test suite for Gold Detector v7 (runs offline, no external network calls).
Verifies:
1. All 4 HTML pages (/, /paper, /funding, /live) return HTTP 200
2. Options scanner math, ROI session anti-flicker cooldown, and ₹1Cr Paper Engine + Add Money
3. Funding scanner 1h/4h/8h normalization, 1000x prefix scaling, and ₹10L Paper Engine + 4 strategy toggles
4. Live Vault PIN protection, key masking, and Emergency Kill Switch
"""

import os
import sys
import tempfile

# Ensure isolated temp data dir for tests
os.environ["GD_DATA_DIR"] = tempfile.mkdtemp(prefix="gd_test_")
os.environ["GD_PASSWORD"] = "test-only-password"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from fastapi.testclient import TestClient

from funding.paper_engine import FUNDING_PAPER_ENGINE
from funding.scanner import compute_funding_rows, normalize_base_symbol
from live_vault import LIVE_VAULT
from main import app
from options.paper_engine import PAPER_ENGINE
from options.scanner import ROISessionTracker, _normalize_delta_margin_factor, compute_arbitrage_rows, compute_naked_short_margin_usd, compute_real_option_leg_fee, compute_trade_breakdown


def run_tests() -> None:
    client = TestClient(app)

    # 0. Nothing is reachable without logging in
    assert client.get("/healthz").status_code == 200
    assert client.get("/api/live/status").status_code == 401
    assert client.post("/api/live/kill").status_code == 401
    assert client.get("/", follow_redirects=False).status_code == 303
    login = client.post(
        "/login",
        content="password=test-only-password",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        follow_redirects=False,
    )
    assert login.status_code == 303

    # 1. HTML pages
    for route in ("/", "/paper", "/funding", "/funding-paper", "/live"):
        resp = client.get(route)
        assert resp.status_code == 200, f"Route {route} failed: {resp.status_code}"
        assert "<!DOCTYPE html>" in resp.text

    # 2. Options math & ROI anti-flicker session tracker
    bd = compute_trade_breakdown(qty=1.0, buy_price_usd=100.0, sell_price_usd=160.0, delta_rate=85.0, shark_rate=102.0, fee_per_leg_usd=1.5)
    assert bd["net_profit_usd"] == 57.0
    assert bd["net_profit_inr"] > 0

    delta_map = {
        ("BTC", "C", "2026-12-30", 90000.0): {"symbol": "C-BTC-90000-301226", "bid": 95.0, "ask": 100.0, "bid_size": 500.0, "ask_size": 500.0, "mark": 98.0, "spot": 90000.0}
    }
    bybit_map = {
        ("BTC", "C", "2026-12-30", 90000.0): {"symbol": "BTC-30DEC26-90000-C", "bid": 160.0, "ask": 170.0, "bid_size": 1.0, "ask_size": 1.0, "mark": 162.0, "spot": 90000.0}
    }
    # Add a protective OTM wing on Bybit (sell side) to verify auto-wing selection & Capital ROI
    bybit_map[("BTC", "C", "2026-12-30", 92000.0)] = {
        "symbol": "BTC-30DEC26-92000-C", "bid": 15.0, "ask": 20.0, "bid_size": 2.0, "ask_size": 2.0, "mark": 17.0, "spot": 90000.0
    }
    assert _normalize_delta_margin_factor("10") == 0.10
    assert _normalize_delta_margin_factor("0.12") == 0.12
    nm = compute_naked_short_margin_usd("BTC", "CALL", 90000.0, 90000.0, 160.0, 0.5, "CoinSwitch / Bybit")
    assert nm["margin_source"] == "EXCHANGE_FORMULA"
    assert abs(nm["total_im_usd"] - ((9000.0 + 160.0) * 0.5)) < 1e-2

    opt_rows = compute_arbitrage_rows(delta_map, bybit_map, min_return_pct=50.0)
    assert len(opt_rows) == 1
    assert opt_rows[0]["return_pct"] == 60.0  # Existing Spread ROI unchanged
    assert opt_rows[0]["naked_cap_roi_pct"] > 0
    assert opt_rows[0]["hedge_available"] is True
    assert opt_rows[0]["hedge_wing_strike"] == 92000.0
    assert opt_rows[0]["hedged_short_margin_inr"] < opt_rows[0]["naked_short_margin_inr"]
    assert opt_rows[0]["hedged_cap_roi_pct"] > opt_rows[0]["naked_cap_roi_pct"]

    from datetime import timedelta
    from config import ist_now
    near_exp = (ist_now().date() + timedelta(days=2)).strftime("%Y-%m-%d")
    far_exp = (ist_now().date() + timedelta(days=14)).strftime("%Y-%m-%d")
    tracker = ROISessionTracker(cooldown_sec=300)
    sample_rows = [
        {"asset": "BTC", "expiry": near_exp, "strike": 90000.0, "type": "CALL", "return_pct": 220.0, "liquidity_tier": "GOOD"},
        {"asset": "ETH", "expiry": near_exp, "strike": 3200.0, "type": "PUT", "return_pct": 120.0, "liquidity_tier": "MODERATE"},
        {"asset": "BTC", "expiry": far_exp, "strike": 95000.0, "type": "CALL", "return_pct": 350.0, "liquidity_tier": "GOOD"},
    ]
    tracker.record_scan(sample_rows)
    tracker.record_scan(sample_rows)  # Immediate repeat must NOT create a duplicate session
    snap = tracker.snapshot()
    assert snap["unique_contracts"] == 1, f"Expected 1 GOOD <=14d session, got {snap['unique_contracts']}"
    assert len(snap["expiry_matrix"]) == 1
    assert snap["expiry_matrix"][0]["total_good"] == 1
    assert snap["expiry_matrix"][0]["tiers"]["200%+"] == 1
    assert sum(snap["expiry_matrix"][0]["tiers"].values()) == 1  # Option A: no double counting
    assert snap["best_expiry"]["expiry"] == near_exp

    # Verify midnight date change does NOT wipe collected ROI sessions
    tracker.date_ist = "2020-01-01"
    snap_after_midnight = tracker.snapshot()
    assert snap_after_midnight["unique_contracts"] == 1, "Midnight rollover should preserve active sessions"

    # Verify legacy session backfill (missing asset/expiry/liquidity_tier)
    from config import atomic_save_json
    import time as _t
    atomic_save_json("roi_stats.json", {
        "date_ist": "2020-01-01",
        "sessions": [{
            "contract": f"ETH {near_exp} $1340 P",
            "start_ts": _t.time() - 60,
            "last_seen_ts": _t.time() - 10,
            "start_time": "10:00",
            "end_time": "10:01",
            "hour": "10:00",
            "duration_sec": 50,
            "peak_roi": 180.0,
            "worst_roi": 150.0,
            "peak_tier": "150%+"
        }]
    })
    migrated = ROISessionTracker(cooldown_sec=300).snapshot()
    assert migrated["unique_contracts"] == 1, f"Expected legacy session to migrate, got {migrated}" 

    # 3. Options Paper Engine (₹1Cr + Add Money + MARK/WORST_CASE)
    PAPER_ENGINE.reset(10000000.0)
    p_snap = PAPER_ENGINE.snapshot()
    assert p_snap["starting_capital_inr"] == 10000000.0
    assert p_snap["delta_cash_inr"] == 2500000.0
    assert p_snap["shark_cash_inr"] == 7500000.0
    PAPER_ENGINE.add_funds(1000000.0, target="SPLIT")
    assert PAPER_ENGINE.snapshot()["starting_capital_inr"] == 11000000.0

    # 3b. Real-exchange option fee capping & 0-fee expiry
    eth_fee = compute_real_option_leg_fee(qty=10.0, option_price_usd=0.50, spot_usd=3000.0, notional_fee_pct=0.015, premium_cap_pct=10.0, gst_pct=18.0)
    assert eth_fee["capped_by_premium"] is True
    assert abs(eth_fee["total_fee_usd"] - 0.59) < 1e-4
    eth_pos = PAPER_ENGINE.open_manual({
        "asset": "ETH", "type": "PUT", "strike": 1000.0, "expiry": near_exp,
        "delta_symbol": "P-ETH-1000", "bybit_symbol": "ETH-1000-P",
        "buy_price": 0.50, "sell_price": 2.41, "return_pct": 382.0, "spot": 3000.0, "suggested_qty": 10.0,
    }, qty=10.0)
    assert eth_pos is not None
    assert abs(eth_pos["entry_fees_inr"] - 357.43) < 0.2
    assert eth_pos["expected_profit_inr"] > 1600.0
    closed_exp = PAPER_ENGINE.close_by_id(eth_pos["id"], reason="EXPIRY_530_IST")
    assert closed_exp is not None and closed_exp["exit_fees_inr"] == 0.0

    # 4. Funding normalization (1h vs 8h, 1000x prefix)
    assert normalize_base_symbol("1000PEPE") == ("PEPE", 1000.0)
    assert normalize_base_symbol("kSHIB") == ("SHIB", 1000.0)
    d_perps = {
        "PEPE": {"symbol": "1000PEPEUSD", "base": "PEPE", "mult": 1000.0, "bid": 0.00001, "ask": 0.0000101, "mark": 0.00001, "funding_pct": -0.02, "interval_hr": 1, "next_sec": 120, "vol_24h": 5000000.0},
    }
    b_perps = {
        "PEPE": {"symbol": "1000PEPEUSDT", "base": "PEPE", "mult": 1000.0, "bid": 0.0000102, "ask": 0.0000103, "mark": 0.0000102, "funding_pct": 0.04, "interval_hr": 8, "next_sec": 120, "vol_24h": 8000000.0},
    }
    f_rows = compute_funding_rows(d_perps, b_perps)
    assert len(f_rows) == 1
    # Delta -0.02%/1h => -0.16%/8h; Bybit +0.04%/8h => net 8h spread = 0.20%
    assert abs(f_rows[0]["net_8h"] - 0.20) < 1e-4

    # 5. Funding Paper Engine (₹10L + Add Money + Strategy Toggles + Manual Trade)
    FUNDING_PAPER_ENGINE.reset(1000000.0)
    assert FUNDING_PAPER_ENGINE.snapshot()["starting_capital_inr"] == 1000000.0
    FUNDING_PAPER_ENGINE.add_funds(500000.0, target="SPLIT")
    assert FUNDING_PAPER_ENGINE.snapshot()["starting_capital_inr"] == 1500000.0
    FUNDING_PAPER_ENGINE.update_config({"strategies": {"SNIPER": {"enabled": False}}})
    assert FUNDING_PAPER_ENGINE.snapshot()["strategies"]["SNIPER"]["enabled"] is False
    # Check fresh reset defaults: SNIPER + FAST_COMPOUND ON, others OFF
    FUNDING_PAPER_ENGINE.reset(1000000.0)
    strats_def = FUNDING_PAPER_ENGINE.snapshot()["strategies"]
    assert strats_def["SNIPER"]["enabled"] is True and strats_def["FAST_COMPOUND"]["enabled"] is True
    assert strats_def["LONG_TERM_CARRY"]["enabled"] is False and strats_def["BASIS_ADJUSTED"]["enabled"] is False
    assert strats_def["SNIPER"]["fee_mode"] == "MAKER"

    # Liquidity-capped + Limit (MAKER) order simulation check
    row_liq = dict(f_rows[0])
    row_liq["book_liq_usd"] = 4000.0  # 50% cap => max $2,000 notional
    opened = FUNDING_PAPER_ENGINE.open_manual(row_liq, strategy_key="SNIPER", leverage=5.0, alloc_pct=20.0)
    assert opened is not None
    assert opened["order_type"] == "LIMIT (MAKER)"
    assert opened["notional_usd"] <= 2000.0
    assert abs(opened["entry_long_price"] - row_liq["long_bid"]) < 1e-9
    assert abs(opened["entry_short_price"] - row_liq["short_ask"]) < 1e-9
    assert opened["long_rate"] == 85.0 and opened["short_rate"] == 102.0
    assert opened["notional_short_inr"] > opened["notional_long_inr"]
    assert "min_liq_dist_pct" in opened and "settlement_log" in opened
    assert len(FUNDING_PAPER_ENGINE.snapshot()["equity_history"]) >= 1
    assert "ts_epoch" in FUNDING_PAPER_ENGINE.snapshot()["equity_history"][0]
    r_rst = client.post("/api/funding/reset", json={"starting_capital_inr": 1000000})
    assert r_rst.status_code == 200
    rst_p = r_rst.json()["paper"]
    assert rst_p["starting_capital_inr"] == 1000000.0
    assert rst_p["delta_cash_inr"] == 500000.0
    assert rst_p["bybit_cash_inr"] == 500000.0
    assert len(rst_p["open_positions"]) == 0
    assert len(rst_p["closed_trades"]) == 0
    assert "ts_epoch" in PAPER_ENGINE.snapshot()["equity_history"][0]

    # 5b. Manual Funding Trade Strategy Picker & fee_mode override
    r_man = client.post("/api/funding/manual", json={"row": f_rows[0], "strategy_key": "SNIPER", "leverage": 5.0, "alloc_pct": 10.0, "fee_mode": "TAKER"})
    assert r_man.status_code == 200 and r_man.json()["opened"] is True
    assert r_man.json()["position"]["fee_mode"] == "TAKER"
    assert "deployModal" in client.get("/funding").text

    # 6. Live Vault PIN & Kill Switch
    r_bad = client.post("/api/live/toggle", json={"pin": "0000", "options_live_enabled": True})
    assert r_bad.status_code == 403
    keys_payload = {"pin": "1234", "delta_api_key": "dkey_123456", "bybit_api_key": "bkey_123456"}
    assert client.post("/api/live/keys", json=keys_payload).status_code == 400  # default PIN must be changed
    r_ok = client.post("/api/live/keys", json={**keys_payload, "new_pin": "test-pin-4829"})
    assert r_ok.status_code == 200
    assert "dke" in r_ok.json()["vault"]["delta_key_masked"]
    r_kill = client.post("/api/live/kill")
    assert r_kill.status_code == 200
    assert r_kill.json()["vault"]["options_live_enabled"] is False

    print("ALL MODULAR V7 TESTS PASSED!")


if __name__ == "__main__":
    run_tests()
