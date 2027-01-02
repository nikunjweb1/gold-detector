"""
Automated Algorithmic Trading Control Center Orchestrator (`AlgoManager`).

Coordinates:
  - Existing `BYBIT_MARKET` WebSocket -> `AutomatedMarketScanner` -> `RiskGuard`
    -> Existing `PaperExecutionEngine` -> Permanent External SQLite Ledger
  - Independent strategy lifecycle: Start, Pause, Resume, Stop, Create, Update, Delete
  - One-click promotion from `/orderflow` Backtest / Optimizer results (including baseline metrics)
  - Safe Emergency `STOP ALL` (halts new entries & cancels pending entry orders while keeping
    active SL/TP/+1.2R BE/+1.8R ATR Trail intact) + explicit `Flatten All Positions`
  - Deterministic `signal_id` deduplication (immune to WS bursts & server restarts)
  - Max 1 transient SQLite lock retry (zero retries on risk/stale/slippage rejections)
  - Background housekeeping thread (limit timeouts, max-hold expirations, WS monitoring, daily backups)
"""

import sqlite3
import threading
import time
from typing import Any, Dict, List, Optional

from bybit_paper.account_ledger import PaperAccountLedger
from bybit_paper.algo.backup_service import LedgerBackupService
from bybit_paper.algo.market_scanner import AutomatedMarketScanner
from bybit_paper.algo.risk_guard import RiskGuard
from bybit_paper.algo.strategy_registry import SignalCandidate, list_strategies, validate_algo_config
from bybit_paper.execution_engine import PaperExecutionEngine
from bybit_paper.market_adapter import BybitMarketAdapter
from bybit_paper.risk_math import get_spec, round_to_step


def _now_ms() -> int:
    return int(time.time() * 1000)


class AlgoManager:
    def __init__(
        self,
        ledger: PaperAccountLedger,
        market: BybitMarketAdapter,
        engine: PaperExecutionEngine,
        backup_service: Optional[LedgerBackupService] = None,
    ):
        self.ledger = ledger
        self.market = market
        self.engine = engine
        self.scanner = AutomatedMarketScanner(market)
        self.risk_guard = RiskGuard(ledger, engine)
        self.backup = backup_service or LedgerBackupService(ledger.db_path)

        self._lock = threading.RLock()
        self._last_exit_bar_ts: Dict[str, int] = {}  # f"{algo_id}:{symbol}" -> bar_ts
        self._last_ws_state: Optional[bool] = None
        self._stop_bg = threading.Event()
        self._bg_started = False

        # Wire into live market data & execution lifecycle events
        self.market.add_callback(self._on_market_event)
        self.engine.add_event_listener(self._on_engine_event)

    def start_background_services(self):
        """Starts housekeeping daemon & auto-recovers all persisted RUNNING algos after restart."""
        with self._lock:
            if self._bg_started:
                return
            self._bg_started = True
            self._stop_bg.clear()

        # Auto-recover RUNNING algos asynchronously (warm up their footprint aggregators)
        def _recover():
            try:
                running = [a for a in self.ledger.get_algo_configs() if a["status"] == "RUNNING"]
                for a in running:
                    for sym in a.get("symbols") or []:
                        self.scanner.get_or_init_aggregator(sym, int(a["tf_min"]))
                if running:
                    self.ledger.log_algo_event(
                        "SYSTEM_RECOVERY",
                        f"Auto-recovered {len(running)} RUNNING algorithm(s) after server startup.",
                        severity="OK",
                    )
            except Exception as exc:
                self.ledger.log_algo_event("SYSTEM_ERROR", f"Recovery warning: {exc}", severity="WARN")

        threading.Thread(target=_recover, daemon=True, name="algo-auto-recover").start()
        threading.Thread(target=self._housekeeping_loop, daemon=True, name="algo-housekeeping").start()

    def stop_background_services(self):
        self._stop_bg.set()
        with self._lock:
            self._bg_started = False

    def _housekeeping_loop(self):
        last_backup_check = 0.0
        while not self._stop_bg.is_set():
            try:
                # 1. Monitor WebSocket connection transitions
                cur_ws = bool(self.market.ws_connected)
                if self._last_ws_state is not None and cur_ws != self._last_ws_state:
                    if not cur_ws:
                        self.ledger.log_algo_event(
                            "DATA_CONNECTION_LOST",
                            f"Bybit WebSocket disconnected ({self.market.ws_last_error or self.market.ws_mode}). New algo entries paused.",
                            severity="ERROR",
                        )
                    else:
                        self.ledger.log_algo_event(
                            "DATA_CONNECTION_RESTORED",
                            "Bybit WebSocket reconnected cleanly. Scanning resumed.",
                            severity="OK",
                        )
                self._last_ws_state = cur_ws

                # 2. Enforce limit entry timeouts & max-hold exits
                self.engine.check_housekeeping_expirations()

                # 3. Daily automatic online SQLite backup (every 24h)
                now_s = time.time()
                if now_s - last_backup_check >= 86400.0:
                    last_backup_check = now_s
                    try:
                        self.backup.run_backup(upload_cloud=True)
                    except Exception:
                        pass
            except Exception:
                pass
            self._stop_bg.wait(5.0)

    # --- Lifecycle & Configuration Management ---

    def create_or_update_algo(self, cfg: Dict[str, Any]) -> Dict[str, Any]:
        clean = validate_algo_config(cfg)
        existing = self.ledger.get_algo_config(clean["algo_id"]) if clean.get("algo_id") else None
        if not existing and "status" not in cfg:
            clean["status"] = "PAUSED"
        algo = self.ledger.upsert_algo_config(clean)
        action = "ALGO_UPDATED" if existing else "ALGO_CREATED"
        self.ledger.log_algo_event(
            action,
            f"{algo['name']} ({algo['strategy_key']} | {algo['tf_min']}m | {','.join(algo['symbols'])})",
            algo_id=algo["algo_id"], algo_name=algo["name"], severity="INFO",
        )
        if algo["status"] == "RUNNING":
            self._warm_algo_async(algo)
        return algo

    def deploy_from_backtest(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """One-click promotion from `/orderflow` Optimizer or Leaderboard carrying exact params & baseline."""
        sym = str(payload.get("symbol") or "BTCUSDT").upper()
        skey = str(payload.get("strategy_key") or "mtf_ignition")
        tf_min = int(payload.get("tf_min") or 15)
        tf_lbl = f"{tf_min//60}H" if tf_min >= 60 else f"{tf_min}m"
        name = str(payload.get("name") or f"{skey} • {sym} {tf_lbl} (BT Promoted)")
        baseline = payload.get("backtest_baseline") or {}
        auto_start = bool(payload.get("auto_start", False))

        cfg = {
            "name": name,
            "description": str(payload.get("description") or f"Promoted from /orderflow {payload.get('source','tick')} backtest"),
            "strategy_key": skey,
            "status": "RUNNING" if auto_start else "PAUSED",
            "symbols": payload.get("symbols") or [sym],
            "tf_min": tf_min,
            "entry_mode": str(payload.get("entry_mode") or "CANDLE_CLOSE").upper(),
            "order_mode": str(payload.get("order_mode") or "MARKET").upper(),
            "direction": str(payload.get("direction") or "BOTH").upper(),
            "sl_mult": float(payload.get("sl_mult") or 1.0),
            "tp_mult": float(payload.get("tp_mult") or 1.8),
            "vol_mult": float(payload.get("vol_mult") or 1.6),
            "cooldown": int(payload.get("cooldown") if payload.get("cooldown") is not None else 4),
            "hold_bars": int(payload.get("hold_bars") or {"raw_ignition": 16, "raw_rdelta": 16, "mtf_ignition": 24, "mtf_vpin": 24}.get(skey, 20)),
            "sig_thresh": payload.get("sig_thresh"),
            "use_be_trail": bool(payload.get("use_be_trail", True)),
            "risk_pct": float(payload.get("risk_pct") or 1.0),
            "leverage": float(payload.get("leverage") or 3.0),
            "margin_mode": str(payload.get("margin_mode") or "ISOLATED").upper(),
            "backtest_baseline": baseline,
        }
        algo = self.create_or_update_algo(cfg)
        self.ledger.log_algo_event(
            "BACKTEST_PROMOTED",
            f"Promoted {skey} ({sym} {tf_lbl}) from backtest with baseline WR={baseline.get('win_rate','-')}%.",
            algo_id=algo["algo_id"], algo_name=algo["name"], symbol=sym, severity="OK",
        )
        return algo

    def _warm_algo_async(self, algo: Dict[str, Any]):
        # Only spawn background network/cache warmup threads when background services are active
        if not self._bg_started or self._stop_bg.is_set():
            return
        def _w():
            for sym in algo.get("symbols") or []:
                if self._stop_bg.is_set():
                    return
                try:
                    self.scanner.get_or_init_aggregator(sym, int(algo["tf_min"]))
                except Exception:
                    pass
        threading.Thread(target=_w, daemon=True, name=f"algo-warm-{algo.get('algo_id','')[:8]}").start()

    def start_algo(self, algo_id: str) -> Dict[str, Any]:
        prs = self.ledger.get_portfolio_risk_state()
        if prs.get("stop_all_active"):
            raise ValueError("Cannot start algorithm while Emergency STOP ALL is active. Clear STOP ALL first.")
        # Reset consecutive losses & pause reason on explicit user start/resume
        algo = self.ledger.set_algo_status(algo_id, "RUNNING", pause_reason="")
        if not algo:
            raise ValueError(f"Algo {algo_id} not found.")
        self.ledger.update_algo_runtime_stats(algo_id, consec_losses=0)
        self._warm_algo_async(algo)
        self.ledger.log_algo_event("STRATEGY_STARTED", f"Started {algo['name']}", algo_id=algo_id, algo_name=algo["name"], severity="OK")
        return self.ledger.get_algo_config(algo_id)

    def pause_algo(self, algo_id: str, reason: str = "Paused by user") -> Dict[str, Any]:
        algo = self.ledger.set_algo_status(algo_id, "PAUSED", pause_reason=reason)
        if not algo:
            raise ValueError(f"Algo {algo_id} not found.")
        self.ledger.log_algo_event("STRATEGY_PAUSED", f"{algo['name']}: {reason}", algo_id=algo_id, algo_name=algo["name"], severity="WARN")
        return algo

    def stop_algo(self, algo_id: str, cancel_pending: bool = True) -> Dict[str, Any]:
        algo = self.ledger.set_algo_status(algo_id, "STOPPED", pause_reason="Stopped by user")
        if not algo:
            raise ValueError(f"Algo {algo_id} not found.")
        cancelled = 0
        if cancel_pending:
            cancelled = self.engine.cancel_all_orders(algo_id=algo_id, only_entry_orders=True)
        self.ledger.log_algo_event(
            "STRATEGY_STOPPED",
            f"Stopped {algo['name']} (cancelled {cancelled} pending entry orders; active SL/TP kept intact).",
            algo_id=algo_id, algo_name=algo["name"], severity="WARN",
        )
        return algo

    def delete_algo(self, algo_id: str) -> bool:
        open_pos = self.ledger.get_positions(algo_id=algo_id)
        if open_pos:
            raise ValueError(f"Close {len(open_pos)} open sub-position(s) for this algorithm before deleting it.")
        self.engine.cancel_all_orders(algo_id=algo_id)
        ok = self.ledger.delete_algo_config(algo_id)
        if ok:
            self.ledger.log_algo_event("ALGO_DELETED", f"Deleted algorithm {algo_id}", algo_id=algo_id, severity="INFO")
        return ok

    def emergency_stop_all(self, reason: str = "Manual Emergency STOP ALL (Safe Freeze)") -> Dict[str, Any]:
        """
        Safe Freeze Shutdown Policy:
          1. Sets global `stop_all_active = 1` blocking all new strategy entries immediately.
          2. Transitions all RUNNING algorithms to PAUSED.
          3. Cancels all pending non-reduce-only entry orders across algorithms.
          4. Keeps existing open positions and their active SL / TP / +1.2R BE / +1.8R ATR Trail intact!
        """
        with self._lock:
            self.ledger.update_portfolio_risk_state({"stop_all_active": 1, "stop_all_reason": reason})
            paused_cnt = 0
            for a in self.ledger.get_algo_configs():
                if a["status"] == "RUNNING":
                    self.ledger.set_algo_status(a["algo_id"], "PAUSED", pause_reason=reason)
                    paused_cnt += 1
            cancelled = self.engine.cancel_all_orders(only_entry_orders=True)
            self.ledger.log_algo_event(
                "EMERGENCY_STOP_ALL",
                f"SAFE FREEZE activated: paused {paused_cnt} algos, cancelled {cancelled} pending entry orders. Open positions retain active SL/TP/Trail.",
                severity="ERROR",
            )
            return {
                "stop_all_active": True,
                "paused_algos": paused_cnt,
                "cancelled_entry_orders": cancelled,
                "open_positions_preserved": len(self.ledger.get_positions()),
            }

    def clear_stop_all(self) -> Dict[str, Any]:
        prs = self.ledger.update_portfolio_risk_state({
            "stop_all_active": 0, "stop_all_reason": "",
            "portfolio_paused": 0, "portfolio_pause_reason": "",
        })
        self.ledger.log_algo_event("STOP_ALL_CLEARED", "Global STOP ALL & portfolio pause cleared. Algos remain PAUSED until manually resumed.", severity="OK")
        return prs

    def flatten_all_positions(self, note: str = "Manual Emergency Flatten All") -> Dict[str, Any]:
        """Explicit user action to market-close ALL open positions across all algos & manual."""
        closed = []
        errors = []
        for p in self.ledger.get_positions():
            try:
                res = self.engine.close_position_market(
                    p["symbol"], algo_id=p["algo_id"], note=note, exit_reason="FLATTEN_ALL",
                )
                closed.append({"algo_id": p["algo_id"], "symbol": p["symbol"], "status": res["status"]})
            except Exception as exc:
                errors.append({"algo_id": p["algo_id"], "symbol": p["symbol"], "error": str(exc)})
        self.ledger.log_algo_event(
            "FLATTEN_ALL",
            f"Explicit flatten requested: closed {len(closed)} position(s), {len(errors)} error(s).",
            severity="WARN" if not errors else "ERROR",
        )
        return {"closed": closed, "errors": errors}

    # --- Market & Engine Event Handlers ---

    def _on_market_event(self, ev_type: str, symbol: str, payload: Dict[str, Any]):
        if ev_type != "trade":
            return
        prs = self.ledger.get_portfolio_risk_state()
        if prs.get("stop_all_active") or prs.get("portfolio_paused"):
            return
        running = [a for a in self.ledger.get_algo_configs() if a["status"] == "RUNNING"]
        if not running:
            return

        candidates = self.scanner.ingest_trade(symbol, payload, running)
        for cand in candidates:
            algo = self.ledger.get_algo_config(cand.algo_id)
            if algo and algo["status"] == "RUNNING":
                self.process_signal_candidate(algo, cand)

    def process_signal_candidate(self, algo: Dict[str, Any], cand: SignalCandidate) -> Dict[str, Any]:
        """
        Executes a single validated, ranked signal through:
          Deduplication -> Cooldown -> Opposite-Signal Exit -> 9-Point RiskGuard -> PaperExecutionEngine
        """
        with self._lock:
            aid = algo["algo_id"]
            sym = cand.symbol.upper()

            # 1. Deterministic Signal Deduplication (prevents duplicate execution across WS updates & restarts!)
            if self.ledger.signal_exists(cand.signal_id):
                return {"status": "DUPLICATE_IGNORED", "signal_id": cand.signal_id}

            self.ledger.record_signal(
                signal_id=cand.signal_id, algo_id=aid, symbol=sym, side=cand.side,
                bar_ts=cand.bar_ts, status="ACCEPTED", reason=cand.reason, score=cand.score,
            )
            self.ledger.update_algo_runtime_stats(aid, inc_signals=1, last_signal_text=f"{cand.side} {sym} (score {cand.score})")
            self.ledger.log_algo_event(
                "NEW_SIGNAL",
                f"{cand.side} {sym} ({cand.tf_min}m, score={cand.score}): {cand.reason}",
                algo_id=aid, algo_name=algo["name"], symbol=sym, severity="INFO",
            )

            # 2. Check existing sub-position for THIS algo on THIS symbol
            existing_pos = self.ledger.get_position(sym, algo_id=aid)
            if existing_pos and existing_pos["qty"] > 1e-12:
                if existing_pos["side"] != cand.side and algo.get("exit_on_opposite"):
                    try:
                        self.engine.close_position_market(
                            sym, algo_id=aid,
                            note=f"Opposite signal ({cand.side}) exit", exit_reason="OPPOSITE_SIGNAL",
                        )
                        self.ledger.log_algo_event(
                            "OPPOSITE_SIGNAL_EXIT",
                            f"Closed {existing_pos['side']} {sym} on opposite {cand.side} signal.",
                            algo_id=aid, algo_name=algo["name"], symbol=sym, severity="INFO",
                        )
                    except Exception as exc:
                        self._reject_signal(algo, cand, f"Opposite exit failed: {exc}")
                        return {"status": "REJECTED", "reason": str(exc)}
                else:
                    self._reject_signal(algo, cand, f"Already holding {existing_pos['side']} sub-position in {sym}")
                    return {"status": "REJECTED", "reason": "Already holding sub-position"}

            # 3. Cooldown check (bars since last exit on this (algo_id, symbol))
            tf_sec = int(algo["tf_min"]) * 60
            cd_sec = int(algo.get("cooldown") or 0) * tf_sec
            last_ex_ts = self._last_exit_bar_ts.get(f"{aid}:{sym}", 0)
            if cd_sec > 0 and last_ex_ts > 0 and (cand.bar_ts - last_ex_ts) < cd_sec:
                self._reject_signal(algo, cand, f"Cooldown active ({algo['cooldown']} bars)")
                return {"status": "REJECTED", "reason": "Cooldown active"}

            # 4. Suitability & live BBO snapshot
            ok_suit, suit_reason, meta = self.scanner.check_symbol_suitability(sym, algo)
            if not ok_suit:
                self._reject_signal(algo, cand, suit_reason)
                return {"status": "REJECTED", "reason": suit_reason}

            bb, ba = meta["best_bid"], meta["best_ask"]
            spread_pct = meta["spread_pct"]
            order_mode = str(algo.get("order_mode") or "MARKET").upper()
            ent_px = (ba if cand.side == "LONG" else bb) if order_mode == "MARKET" else (bb if cand.side == "LONG" else ba)
            if ent_px <= 0:
                self._reject_signal(algo, cand, "Invalid live BBO price")
                return {"status": "REJECTED", "reason": "Invalid live BBO price"}

            # 5. Exact Backtest SL / TP / Position Sizing Math
            acc = self.ledger.get_account()
            acct_snap = self.engine.get_account_summary()
            spec = get_spec(sym, self.market.specs)
            fee_rt = float(acc["taker_fee_rate"]) * 2.0
            min_sl_pct = max(0.0035, fee_rt * 3.0)
            atr = cand.atr if cand.atr > 0 else (ent_px * 0.005)

            if cand.custom_sl is not None and ((cand.side_int == 1 and cand.custom_sl < ent_px) or (cand.side_int == -1 and cand.custom_sl > ent_px)):
                sl_dist = max(min(abs(ent_px - cand.custom_sl), max(atr * max(cand.sl_mult_eff * 1.35, 1.5), ent_px * min_sl_pct)), ent_px * min_sl_pct)
            else:
                sl_dist = max(atr * cand.sl_mult_eff, ent_px * min_sl_pct)
            sl_dist = min(sl_dist, ent_px * 0.025)
            tp_dist = min(max(atr * cand.tp_mult_eff, sl_dist * 1.25), sl_dist * 3.0)
            if fee_rt > 0 and tp_dist / ent_px < fee_rt * 5.0:
                self._reject_signal(algo, cand, "Target too small to cover fees")
                return {"status": "REJECTED", "reason": "Target too small to cover fees"}

            sl_px = round_to_step(ent_px - cand.side_int * sl_dist, spec.tick_size, mode="nearest")
            tp_px = round_to_step(ent_px + cand.side_int * tp_dist, spec.tick_size, mode="nearest")

            risk_usd = float(acct_snap["equity"]) * (float(algo["risk_pct"]) / 100.0)
            eff_risk_pct = (sl_dist / ent_px) + fee_rt
            max_notional = float(acct_snap["equity"]) * float(algo["leverage"])
            notional = min(risk_usd / max(eff_risk_pct, 1e-6), max_notional)
            qty = round_to_step(notional / ent_px, spec.qty_step, mode="down")
            if qty < spec.min_order_qty:
                self._reject_signal(algo, cand, f"Computed qty {qty} < min_order_qty {spec.min_order_qty}")
                return {"status": "REJECTED", "reason": "Below minimum order qty"}

            # 6. 9-Point RiskGuard Validation
            allowed, rg_reason, auto_pause = self.risk_guard.validate_entry(
                algo=algo, symbol=sym, side=cand.side, qty=qty, entry_px=ent_px,
                signal_close_px=cand.signal_close_px, spread_pct=spread_pct,
            )
            if not allowed:
                self._reject_signal(algo, cand, rg_reason)
                if auto_pause:
                    self.pause_algo(aid, reason=f"Auto-paused by RiskGuard: {rg_reason}")
                    self.ledger.log_algo_event("RISK_LIMIT_REACHED", rg_reason, algo_id=aid, algo_name=algo["name"], symbol=sym, severity="ERROR")
                return {"status": "REJECTED", "reason": rg_reason}

            # 7. Submit Simulated Order via Existing Verified PaperExecutionEngine (max 1 transient lock retry)
            max_hold_ms = _now_ms() + int(cand.hold_bars) * tf_sec * 1000
            expire_ms = (_now_ms() + int(algo.get("limit_timeout_sec") or 90) * 1000) if order_mode == "LIMIT" else None
            order_req = {
                "algo_id": aid,
                "signal_id": cand.signal_id,
                "symbol": sym,
                "side": "BUY" if cand.side == "LONG" else "SELL",
                "order_type": order_mode,
                "qty": qty,
                "price": ent_px if order_mode == "LIMIT" else None,
                "post_only": True if order_mode == "LIMIT" else False,
                "leverage": float(algo["leverage"]),
                "margin_mode": str(algo.get("margin_mode") or "ISOLATED"),
                "sl_price": sl_px,
                "tp_price": tp_px,
                "init_sl_dist": sl_dist,
                "entry_atr": atr,
                "use_be_trail": bool(algo.get("use_be_trail", True)),
                "max_hold_ts_ms": max_hold_ms,
                "partial_tp_r": float(algo["partial_tp_r"]) if algo.get("partial_tp_enabled") else None,
                "partial_tp_pct": float(algo.get("partial_tp_pct") or 0.5),
                "max_slippage_bps": float(algo.get("max_slippage_bps") or 15.0),
                "expire_ts_ms": expire_ms,
                "strategy_key": algo["strategy_key"],
                "note": f"[{algo['name']} {cand.tf_min}m] {cand.reason}",
            }

            self.ledger.log_algo_event(
                "ORDER_SUBMITTED",
                f"Submitting {order_mode} {cand.side} {qty} {sym} @ ~{ent_px} (SL {sl_px} / TP {tp_px})",
                algo_id=aid, algo_name=algo["name"], symbol=sym, severity="INFO",
            )

            order_res = None
            for attempt in range(2):
                try:
                    order_res = self.engine.place_order(order_req)
                    break
                except sqlite3.OperationalError as db_err:
                    if "locked" in str(db_err).lower() and attempt == 0:
                        time.sleep(0.15)
                        continue
                    self._reject_signal(algo, cand, f"DB error: {db_err}")
                    return {"status": "REJECTED", "reason": str(db_err)}

            if order_res["status"] == "REJECTED":
                self._reject_signal(algo, cand, order_res.get("reject_reason") or "Order rejected by execution engine")
                return order_res

            self.ledger.update_signal_status(cand.signal_id, "EXECUTED", reason=order_res["status"], order_id=order_res["order_id"])
            exec_txt = f"{cand.side} {qty} {sym} ({order_res['status']} @ {order_res.get('avg_fill_price') or ent_px})"
            self.ledger.update_algo_runtime_stats(aid, last_exec_text=exec_txt)
            return order_res

    def _reject_signal(self, algo: Dict[str, Any], cand: SignalCandidate, reason: str):
        self.ledger.update_signal_status(cand.signal_id, "REJECTED", reason=reason)
        self.ledger.log_algo_event(
            "SIGNAL_REJECTED",
            f"{cand.side} {cand.symbol}: {reason}",
            algo_id=algo["algo_id"], algo_name=algo["name"], symbol=cand.symbol, severity="WARN",
        )

    def _on_engine_event(self, ev_type: str, payload: Dict[str, Any]):
        """Logs real-time fills/exits to Activity Feed & updates per-algo risk circuit breakers."""
        aid = str(payload.get("algo_id") or "")
        if not aid or aid == "MANUAL":
            return
        algo = self.ledger.get_algo_config(aid)
        aname = algo["name"] if algo else aid
        sym = str(payload.get("symbol") or "")

        if ev_type == "order_filled":
            self.ledger.log_algo_event(
                "ORDER_FILLED",
                f"Filled {payload.get('side')} {payload.get('filled_qty')} {sym} @ {payload.get('avg_fill_price')}",
                algo_id=aid, algo_name=aname, symbol=sym, severity="OK",
            )
        elif ev_type == "order_partial_fill":
            self.ledger.log_algo_event(
                "ORDER_PARTIALLY_FILLED",
                f"Partial fill {payload.get('side')} {payload.get('filled_qty')}/{payload.get('qty')} {sym} @ {payload.get('avg_fill_price')}",
                algo_id=aid, algo_name=aname, symbol=sym, severity="INFO",
            )
        elif ev_type == "be_moved":
            self.ledger.log_algo_event(
                "BREAKEVEN_MOVED",
                f"+1.2R reached on {sym} -> SL moved to Breakeven ({payload.get('new_sl')})",
                algo_id=aid, algo_name=aname, symbol=sym, severity="OK",
            )
        elif ev_type == "trail_activated":
            self.ledger.log_algo_event(
                "TRAILING_ACTIVATED",
                f"+1.8R reached on {sym} -> Continuous 1.4x ATR Trailing Stop active (peak {payload.get('peak')})",
                algo_id=aid, algo_name=aname, symbol=sym, severity="OK",
            )
        elif ev_type == "partial_tp":
            self.ledger.log_algo_event(
                "PARTIAL_PROFIT_BOOKED",
                f"Booked partial profit ({payload.get('qty')} {sym}) at +{payload.get('r_target')}R",
                algo_id=aid, algo_name=aname, symbol=sym, severity="OK",
            )
        elif ev_type == "position_closed":
            net_pnl = float(payload.get("net_pnl") or 0.0)
            ex_reason = str(payload.get("exit_reason") or "CLOSED")
            self.ledger.log_algo_event(
                "POSITION_CLOSED",
                f"Closed {payload.get('side')} {payload.get('qty')} {sym} ({ex_reason}) | Net PnL: {net_pnl:+.2f} USDT",
                algo_id=aid, algo_name=aname, symbol=sym, severity="OK" if net_pnl >= 0 else "WARN",
            )
            if not payload.get("partial") and algo:
                # Record exit timestamp for cooldown
                self._last_exit_bar_ts[f"{aid}:{sym}"] = int(time.time())
                # Update consecutive losses & peak cumulative PnL
                cur_cl = 0 if net_pnl > 0 else (int(algo.get("consec_losses") or 0) + 1)
                trades = self.ledger.get_journal_entries(limit=2000, algo_id=aid)
                cum_pnl = sum(float(t["net_pnl"]) for t in trades)
                new_peak = max(float(algo.get("peak_cum_pnl") or 0.0), cum_pnl)
                self.ledger.update_algo_runtime_stats(
                    aid, inc_trades=1, consec_losses=cur_cl, peak_cum_pnl=round(new_peak, 4),
                    last_exec_text=f"Closed {sym} ({ex_reason}): {net_pnl:+.2f} USDT",
                )
                # Evaluate circuit breakers right after trade closes
                updated_algo = self.ledger.get_algo_config(aid)
                acct_snap = self.engine.get_account_summary()
                if updated_algo and updated_algo["status"] == "RUNNING":
                    tripped, reason = self.risk_guard.evaluate_algo_circuit_breakers(updated_algo, acct_snap["equity"])
                    if tripped:
                        self.pause_algo(aid, reason=f"Auto-paused by RiskGuard: {reason}")
                        self.ledger.log_algo_event("RISK_LIMIT_REACHED", reason, algo_id=aid, algo_name=aname, symbol=sym, severity="ERROR")
                p_tripped, p_reason = self.risk_guard.evaluate_portfolio_circuit_breakers(acct_snap)
                if p_tripped:
                    self.ledger.update_portfolio_risk_state({"portfolio_paused": 1, "portfolio_pause_reason": p_reason})
                    self.ledger.log_algo_event("PORTFOLIO_RISK_LIMIT", p_reason, severity="ERROR")
