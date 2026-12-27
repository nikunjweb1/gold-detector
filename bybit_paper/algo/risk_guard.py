"""
Independent 9-Point Risk Management & Circuit Breaker Engine.

Enforces independent risk limits per algorithm AND across the entire portfolio:
  1. Global Emergency STOP ALL gate
  2. Portfolio Circuit Breakers (-5% daily loss, -15% portfolio DD)
  3. Per-Algo Circuit Breakers (-3% daily loss, 4 consecutive losses, -10% strategy DD)
  4. IST Active Hours schedule check
  5. Live spread (<= max_spread_pct) & signal-close-to-BBO drift (<= max_drift_pct)
  6. Simultaneous position caps (<= 3 per algo, <= 6 portfolio-wide)
  7. Per-coin concentration cap (<= 30% equity margin) & portfolio notional exposure cap (<= 5x equity)
  8. Correlation-aware same-direction cap (<= 4 simultaneous same-side positions across correlated crypto)
  9. Pre-trade L2 slippage cap (<= max_slippage_bps) & available margin check
"""

import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from bybit_paper.account_ledger import PaperAccountLedger
from bybit_paper.execution_engine import PaperExecutionEngine
from bybit_paper.risk_math import calc_fee, initial_margin

IST_OFFSET = 19800


def _ist_now() -> datetime:
    return datetime.fromtimestamp(time.time() + IST_OFFSET, tz=timezone.utc)


def _ist_date(ts_ms: int) -> str:
    return datetime.fromtimestamp((ts_ms / 1000.0) + IST_OFFSET, tz=timezone.utc).date().isoformat()


def is_within_ist_schedule(algo: Dict[str, Any], now_dt: Optional[datetime] = None) -> Tuple[bool, str]:
    if not algo.get("schedule_enabled"):
        return True, "24/7"
    dt = now_dt or _ist_now()
    hr = dt.hour
    s = int(algo.get("ist_start_hour") or 0)
    e = int(algo.get("ist_end_hour") if algo.get("ist_end_hour") is not None else 23)
    if s <= e:
        ok = (s <= hr <= e)
    else:
        # Overnight wrap-around window, e.g. 20:00 -> 04:00 IST
        ok = (hr >= s or hr <= e)
    if ok:
        return True, f"Within IST {s:02d}:00–{e:02d}:59"
    return False, f"Outside IST active window ({s:02d}:00–{e:02d}:59; now {hr:02d}:00 IST)"


class RiskGuard:
    def __init__(self, ledger: PaperAccountLedger, engine: PaperExecutionEngine):
        self.ledger = ledger
        self.engine = engine

    def refresh_portfolio_watermarks(self, equity: float) -> Dict[str, Any]:
        """Updates portfolio peak equity and IST daily start equity cleanly."""
        prs = self.ledger.get_portfolio_risk_state()
        today = _ist_now().date().isoformat()
        updates: Dict[str, Any] = {}
        if equity > float(prs["peak_equity"]):
            updates["peak_equity"] = round(equity, 4)
        if prs.get("day_start_ist") != today:
            updates["day_start_ist"] = today
            updates["day_start_equity"] = round(equity, 4)
        if updates:
            return self.ledger.update_portfolio_risk_state(updates)
        return prs

    def evaluate_algo_circuit_breakers(self, algo: Dict[str, Any], acct_equity: float) -> Tuple[bool, str]:
        """
        Checks if an individual algorithm has breached its:
          - Daily Loss % limit (default 3%)
          - Consecutive Losing Trades limit (default 4)
          - Strategy Drawdown % limit (default 10% of account equity)
        Returns (tripped: bool, reason: str).
        """
        aid = algo["algo_id"]
        today = _ist_now().date().isoformat()
        trades = self.ledger.get_journal_entries(limit=2000, algo_id=aid)
        ref_eq = max(float(acct_equity), 1.0)

        # 1. Daily realized net PnL for this algo
        today_pnl = sum(float(t["net_pnl"]) for t in trades if _ist_date(int(t["close_ts_ms"])) == today)
        max_dl = float(algo.get("max_daily_loss_pct") or 3.0)
        if today_pnl < 0 and (abs(today_pnl) / ref_eq * 100.0) >= max_dl:
            return True, f"Algo daily loss {-today_pnl:.2f} USDT ({abs(today_pnl)/ref_eq*100:.2f}%) hit -{max_dl}% limit"

        # 2. Consecutive losses
        consec = int(algo.get("consec_losses") or 0)
        max_cl = int(algo.get("max_consec_losses") or 4)
        if consec >= max_cl:
            return True, f"Algo hit {consec} consecutive losses (limit {max_cl})"

        # 3. Strategy drawdown from peak cumulative PnL
        cum_pnl = sum(float(t["net_pnl"]) for t in trades)
        peak_pnl = max(float(algo.get("peak_cum_pnl") or 0.0), cum_pnl)
        dd_usd = max(0.0, peak_pnl - cum_pnl)
        max_dd = float(algo.get("max_dd_pct") or 10.0)
        if (dd_usd / ref_eq * 100.0) >= max_dd:
            return True, f"Algo drawdown -{dd_usd:.2f} USDT ({dd_usd/ref_eq*100:.2f}%) hit -{max_dd}% limit"

        return False, "OK"

    def evaluate_portfolio_circuit_breakers(self, acct_snap: Dict[str, Any]) -> Tuple[bool, str]:
        """Checks portfolio-wide Daily Loss % (default 5%) and Portfolio Drawdown % (default 15%)."""
        eq = float(acct_snap["equity"])
        prs = self.refresh_portfolio_watermarks(eq)

        day_start = max(float(prs.get("day_start_equity") or eq), 1.0)
        day_loss_pct = ((day_start - eq) / day_start) * 100.0
        max_p_dl = float(prs.get("max_daily_loss_pct") or 5.0)
        if day_loss_pct >= max_p_dl:
            return True, f"Portfolio daily loss -{day_loss_pct:.2f}% hit -{max_p_dl}% limit"

        peak = max(float(prs.get("peak_equity") or eq), 1.0)
        dd_pct = ((peak - eq) / peak) * 100.0
        max_p_dd = float(prs.get("max_dd_pct") or 15.0)
        if dd_pct >= max_p_dd:
            return True, f"Portfolio drawdown -{dd_pct:.2f}% hit -{max_p_dd}% limit"

        return False, "OK"

    def validate_entry(
        self,
        algo: Dict[str, Any],
        symbol: str,
        side: str,
        qty: float,
        entry_px: float,
        signal_close_px: float,
        spread_pct: float,
        now_dt: Optional[datetime] = None,
    ) -> Tuple[bool, str, bool]:
        """
        Full 9-point pre-trade gate.
        Returns: (allowed: bool, reason: str, should_auto_pause_algo: bool)
        """
        sym = symbol.upper()
        s = side.upper()
        aid = algo["algo_id"]

        # 1. Global STOP ALL check
        prs = self.ledger.get_portfolio_risk_state()
        if prs.get("stop_all_active"):
            return False, f"Global STOP ALL active: {prs.get('stop_all_reason') or 'Emergency freeze'}", False

        acct_snap = self.engine.get_account_summary()
        equity = max(float(acct_snap["equity"]), 1.0)
        positions = acct_snap.get("positions") or []

        # 2. Portfolio circuit breakers
        if prs.get("portfolio_paused"):
            return False, f"Portfolio paused: {prs.get('portfolio_pause_reason')}", False
        p_tripped, p_reason = self.evaluate_portfolio_circuit_breakers(acct_snap)
        if p_tripped:
            self.ledger.update_portfolio_risk_state({"portfolio_paused": 1, "portfolio_pause_reason": p_reason})
            return False, p_reason, False

        # 3. Per-Algo circuit breakers
        a_tripped, a_reason = self.evaluate_algo_circuit_breakers(algo, equity)
        if a_tripped:
            return False, a_reason, True

        # 4. IST Active Hours schedule check
        sched_ok, sched_msg = is_within_ist_schedule(algo, now_dt=now_dt)
        if not sched_ok:
            return False, sched_msg, False

        # 5. Live Spread & Signal-Close Price Drift Guard
        max_sp = float(algo.get("max_spread_pct") or 0.05)
        if spread_pct > max_sp:
            return False, f"Live spread {spread_pct:.4f}% > max {max_sp:.4f}%", False

        if signal_close_px > 0:
            drift_pct = abs(entry_px - signal_close_px) / signal_close_px * 100.0
            max_dr = float(algo.get("max_drift_pct") or 0.30)
            if drift_pct > max_dr:
                return False, f"Price drifted {drift_pct:.3f}% from signal close (max {max_dr:.3f}%)", False

        # 6. Simultaneous Position Caps (Per-Algo & Portfolio-Wide)
        algo_positions = [p for p in positions if str(p.get("algo_id")) == aid]
        if len(algo_positions) >= int(algo.get("max_open_positions") or 3):
            return False, f"Algo max simultaneous positions reached ({len(algo_positions)}/{algo.get('max_open_positions')})", False

        max_tot = int(prs.get("max_total_positions") or 6)
        if len(positions) >= max_tot:
            return False, f"Portfolio max simultaneous positions reached ({len(positions)}/{max_tot})", False

        # 7. Single-Coin Concentration & Total Portfolio Exposure Limits
        lev = float(algo.get("leverage") or 3.0)
        new_notional = qty * entry_px
        new_im = initial_margin(qty, entry_px, lev, s, float(acct_snap["taker_fee_rate"]))

        existing_coin_margin = sum(
            float(p.get("isolated_margin") if p.get("margin_mode") == "ISOLATED" else p.get("initial_margin") or 0.0)
            for p in positions if p["symbol"].upper() == sym
        )
        max_coin_pct = float(prs.get("max_coin_exposure_pct") or 30.0)
        coin_margin_pct = ((existing_coin_margin + new_im) / equity) * 100.0
        if coin_margin_pct > max_coin_pct + 1e-6:
            return False, f"Coin {sym} margin concentration {coin_margin_pct:.1f}% > max {max_coin_pct:.1f}% of equity", False

        total_notional = sum(float(p.get("position_value") or 0.0) for p in positions) + new_notional
        max_port_x = float(prs.get("max_portfolio_exposure_x") or 5.0)
        if (total_notional / equity) > max_port_x + 1e-6:
            return False, f"Portfolio exposure {total_notional/equity:.2f}x > max {max_port_x:.2f}x equity", False

        # 8. Correlation-Aware Same-Direction Exposure Cap
        same_dir_count = sum(1 for p in positions if str(p.get("side")).upper() == s)
        max_same_dir = int(prs.get("max_same_dir_positions") or 4)
        if same_dir_count >= max_same_dir:
            return False, f"Correlation guard: already {same_dir_count}/{max_same_dir} open {s} positions across correlated pairs", False

        # 9. Pre-Trade L2 Slippage Cap & Available Margin Check
        order_mode = str(algo.get("order_mode") or "MARKET").upper()
        if order_mode == "MARKET":
            est = self.engine.estimate_l2_slippage(sym, s, qty)
            max_slip = float(algo.get("max_slippage_bps") or 15.0)
            if est["filled_qty"] <= 0:
                return False, f"Zero L2 liquidity available for {sym}", False
            if est["slippage_bps"] > max_slip:
                return False, f"Pre-trade L2 slippage {est['slippage_bps']:.2f} bps > max {max_slip:.2f} bps", False

        fee_rate = float(acct_snap["maker_fee_rate"] if order_mode == "LIMIT" else acct_snap["taker_fee_rate"])
        est_fee = calc_fee(qty, entry_px, fee_rate)
        if (new_im + est_fee) > float(acct_snap["available_balance"]) + 1e-6:
            return False, f"Insufficient available margin ({acct_snap['available_balance']:.2f} USDT < {new_im + est_fee:.2f} USDT)", False

        return True, "OK", False
