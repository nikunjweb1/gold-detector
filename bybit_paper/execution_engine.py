"""
Realistic Bybit USDT Perpetual Paper Trading Execution Engine.

Features:
  - Order Types: MARKET, LIMIT, STOP_MARKET, STOP_LIMIT, TAKE_PROFIT, STOP_LOSS, TRAILING_STOP
  - Flags: reduce_only, post_only, trigger_by (MARK | LAST), attached sl_price / tp_price
  - Order Management: place, modify, cancel, cancel-all, reject tracking
  - Realistic Execution Simulation:
      * Market/Stop/Liquidation walks live L2 orderbook liquidity level-by-level
        (real spread, depth-based VWAP fill, slippage bps, impact model beyond visible depth)
      * Resting Limit Orders use a real queue-ahead & trade-depletion model (no instant
        touch-fills; supports partial fills across multiple trades)
  - Accurate Bybit Position Lifecycle:
      * Scale-ins (weighted average entry), partial exits, full closes, seamless reversals
      * Continuous Mark-Price Isolated & Cross Margin Liquidation
      * Exact Per-Instrument Funding Payments (SQLite idempotency prevents double funding)
      * Automatic Trade Journal recording on position close
  - Strict Staleness Guard: blocks execution when WS is disconnected or quotes/book are stale.
"""

import math
import sqlite3
import threading
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

from bybit_paper.account_ledger import PaperAccountLedger
from bybit_paper.market_adapter import BybitMarketAdapter
from bybit_paper.risk_math import (
    calc_fee,
    cross_account_risk,
    fee_to_close,
    funding_payment,
    get_spec,
    initial_margin,
    isolated_liquidation_price,
    realized_pnl_on_close,
    round_to_step,
    select_risk_tier,
    weighted_avg_entry,
)

VALID_ORDER_TYPES = {
    "MARKET", "LIMIT", "STOP_MARKET", "STOP_LIMIT",
    "TAKE_PROFIT", "STOP_LOSS", "TRAILING_STOP",
}


def _now_ms() -> int:
    return int(time.time() * 1000)


class PaperExecutionEngine:
    def __init__(self, ledger: PaperAccountLedger, market: BybitMarketAdapter):
        self.ledger = ledger
        self.market = market
        self._exec_lock = threading.RLock()
        self._last_funding_check_ms: Dict[str, int] = {}
        self._event_listeners: List[Any] = []
        # Register for real-time Bybit WS events
        self.market.add_callback(self._on_market_event)

    def add_event_listener(self, cb):
        with self._exec_lock:
            if cb not in self._event_listeners:
                self._event_listeners.append(cb)

    def _notify(self, ev_type: str, payload: Dict[str, Any]):
        with self._exec_lock:
            listeners = list(self._event_listeners)
        for fn in listeners:
            try:
                fn(ev_type, payload)
            except Exception:
                pass

    # --- Portfolio / Account Risk Snapshot ---

    def get_account_summary(self) -> Dict[str, Any]:
        acc = self.ledger.get_account()
        positions = self.ledger.get_positions()
        open_orders = self.ledger.get_open_orders()
        open_order_im = sum(float(o.get("locked_margin") or 0.0) for o in open_orders)
        marks = self.market.get_mark_prices()

        risk = cross_account_risk(
            wallet_balance=acc["wallet_balance"],
            positions=positions,
            mark_prices=marks,
            spec_registry=self.market.specs,
            open_order_im=open_order_im,
            taker_rate=acc["taker_fee_rate"],
        )

        # Merge live risk fields into each position row
        enriched_positions = []
        for p in positions:
            sym = p["symbol"].upper()
            pd = risk["positions"].get(sym) or {}
            mark = pd.get("mark_price", p["avg_entry_price"])
            upnl = pd.get("unrealized_pnl", 0.0)
            im = pd.get("initial_margin", 0.0)
            roi_pct = (upnl / im * 100.0) if im > 0 else 0.0
            enriched_positions.append({
                **p,
                "mark_price": round(mark, 6),
                "position_value": round(pd.get("position_value", 0.0), 4),
                "unrealized_pnl": round(upnl, 4),
                "roi_pct": round(roi_pct, 2),
                "initial_margin": round(im, 4),
                "maintenance_margin": round(pd.get("maintenance_margin", 0.0), 4),
                "mmr_pct": round(pd.get("mmr", 0.005) * 100.0, 4),
                "liq_price": pd.get("liq_price", 0.0),
                "is_liquidated": pd.get("is_liquidated", False),
            })

        net_funding = acc["total_funding_received"] - acc["total_funding_paid"]
        net_pnl = risk["equity"] - acc["initial_balance"]

        return {
            "paper_trading": True,
            "mode_label": "PAPER TRADING — SIMULATED FUNDS",
            "execution_provenance": "SIMULATED_PAPER_EXECUTION",
            "account_id": acc["account_id"],
            "name": acc["name"],
            "initial_balance": round(acc["initial_balance"], 4),
            "wallet_balance": round(risk["wallet_balance"], 4),
            "equity": round(risk["equity"], 4),
            "available_balance": round(risk["available_balance"], 4),
            "used_margin": round(risk["used_margin"], 4),
            "iso_locked_margin": round(risk["iso_locked_margin"], 4),
            "cross_margin_balance": round(risk["cross_margin_balance"], 4),
            "unrealized_pnl": round(risk["unrealized_pnl"], 4),
            "realized_pnl": round(acc["total_realized_pnl"], 4),
            "total_fees_paid": round(acc["total_fees_paid"], 4),
            "funding_received": round(acc["total_funding_received"], 4),
            "funding_paid": round(acc["total_funding_paid"], 4),
            "net_funding": round(net_funding, 4),
            "net_pnl": round(net_pnl, 4),
            "net_pnl_pct": round((net_pnl / acc["initial_balance"] * 100.0) if acc["initial_balance"] > 0 else 0.0, 2),
            "margin_ratio_pct": round(risk["margin_ratio_pct"], 2),
            "maker_fee_rate": acc["maker_fee_rate"],
            "taker_fee_rate": acc["taker_fee_rate"],
            "positions": enriched_positions,
            "open_orders_count": len(open_orders),
        }

    # --- Realistic L2 Orderbook Liquidity Walk ---

    def _simulate_book_sweep(
        self,
        symbol: str,
        side: str,
        qty: float,
        price_cap: Optional[float] = None,
    ) -> Tuple[float, float, float, float, float]:
        """
        Walks the live Bybit L2 orderbook to compute realistic fill quantity & VWAP price.
        Returns: (filled_qty, vwap_price, slippage_bps, best_bid, best_ask)
        - BUY walks `asks` ascending.
        - SELL walks `bids` descending.
        - If `price_cap` is provided (marketable limit), stops walking once price crosses `price_cap`.
        - If `price_cap` is None (market order) and order exceeds visible L2 depth, fills residual
          with progressive impact slippage (+15 bps per extra book-depth multiple).
        """
        sym = symbol.upper()
        with self.market._lock:
            ob = self.market.books[sym]
            bids = ob.sorted_bids(50)
            asks = ob.sorted_asks(50)
            spec = get_spec(sym, self.market.specs)

        best_bid = bids[0][0] if bids else 0.0
        best_ask = asks[0][0] if asks else 0.0
        levels = asks if side == "BUY" else bids
        ref_px = best_ask if side == "BUY" else best_bid
        if not levels or ref_px <= 0:
            return 0.0, 0.0, 0.0, best_bid, best_ask

        rem = float(qty)
        filled = 0.0
        cost = 0.0
        total_vis_depth = sum(q for _, q in levels)

        for lvl_px, lvl_qty in levels:
            if rem <= 1e-12:
                break
            if price_cap is not None:
                if side == "BUY" and lvl_px > price_cap + 1e-12:
                    break
                if side == "SELL" and lvl_px < price_cap - 1e-12:
                    break
            take = min(rem, lvl_qty)
            filled += take
            cost += take * lvl_px
            rem -= take

        # Market orders exceeding entire visible top-50 L2 depth incur conservative impact slippage
        if rem > 1e-12 and price_cap is None:
            last_lvl_px = levels[-1][0]
            depth_ratio = rem / max(total_vis_depth, 1e-9)
            impact_pct = min(0.03, 0.0015 * (1.0 + depth_ratio))  # 15 bps base + proportional depth impact
            impact_px = last_lvl_px * (1.0 + impact_pct) if side == "BUY" else last_lvl_px * (1.0 - impact_pct)
            impact_px = max(spec.tick_size, round_to_step(impact_px, spec.tick_size, mode="nearest"))
            filled += rem
            cost += rem * impact_px
            rem = 0.0

        if filled <= 0:
            return 0.0, 0.0, 0.0, best_bid, best_ask

        vwap = cost / filled
        if side == "BUY":
            slip_bps = max(0.0, ((vwap - ref_px) / ref_px) * 10000.0)
        else:
            slip_bps = max(0.0, ((ref_px - vwap) / ref_px) * 10000.0)
        return filled, vwap, round(slip_bps, 3), best_bid, best_ask

    # --- Core Atomic Fill Settlement (Scale-in, Partial Exit, Full Close, Reversal) ---

    def _apply_fill_tx(
        self,
        c: sqlite3.Connection,
        order: Dict[str, Any],
        fill_qty: float,
        fill_price: float,
        liquidity: str,
        exec_type: str = "TRADE",
        slippage_bps: float = 0.0,
        best_bid: float = 0.0,
        best_ask: float = 0.0,
        exit_reason: str = "",
    ) -> Dict[str, Any]:
        """
        Executes a full or partial fill inside an open SQLite transaction.
        Updates orders, executions, positions, accounts, ledger_entries, and journal_entries atomically.
        """
        now = _now_ms()
        acct_id = self.ledger.account_id
        sym = order["symbol"].upper()
        side = order["side"].upper()          # BUY | SELL
        pos_side_for_order = "LONG" if side == "BUY" else "SHORT"
        qty = float(fill_qty)
        px = float(fill_price)
        spec = get_spec(sym, self.market.specs)

        acc = dict(c.execute("SELECT * FROM accounts WHERE account_id = ?", (acct_id,)).fetchone())
        fee_rate = acc["maker_fee_rate"] if liquidity == "MAKER" else acc["taker_fee_rate"]
        fee = calc_fee(qty, px, fee_rate)
        notional = qty * px

        pos_row = c.execute(
            "SELECT * FROM positions WHERE account_id = ? AND symbol = ?",
            (acct_id, sym),
        ).fetchone()
        pos = dict(pos_row) if pos_row else None

        realized_pnl_total = 0.0
        eff_fee = fee
        wb = float(acc["wallet_balance"])
        tot_rpnl = float(acc["total_realized_pnl"])
        tot_fees = float(acc["total_fees_paid"])

        # Case 1: No existing position -> OPEN new position
        if pos is None or pos["qty"] <= 1e-12:
            lev = float(order["leverage"])
            mode = str(order["margin_mode"]).upper()
            im = initial_margin(qty, px, lev, pos_side_for_order, acc["taker_fee_rate"])
            iso_m = im if mode == "ISOLATED" else 0.0
            wb = max(0.0, wb - eff_fee)
            tot_fees += eff_fee
            c.execute(
                """
                INSERT OR REPLACE INTO positions (
                    account_id, symbol, side, qty, avg_entry_price, leverage,
                    margin_mode, isolated_margin, realized_pnl, funding_pnl, fees_paid,
                    sl_price, tp_price, trail_callback_pct, trail_peak_price,
                    strategy_key, entry_reason, open_ts_ms, updated_ts_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0.0, 0.0, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    acct_id, sym, pos_side_for_order, qty, px, lev,
                    mode, round(iso_m, 8), round(eff_fee, 8),
                    order.get("sl_price"), order.get("tp_price"),
                    order.get("trail_callback_pct"), px if order.get("trail_callback_pct") else None,
                    order.get("strategy_key") or "MANUAL",
                    order.get("note") or "",
                    now, now,
                ),
            )

        # Case 2: Same direction -> SCALE IN (weighted average entry price)
        elif pos["side"] == pos_side_for_order:
            new_qty = pos["qty"] + qty
            new_avg = weighted_avg_entry(pos["qty"], pos["avg_entry_price"], qty, px)
            lev = float(pos["leverage"])
            mode = pos["margin_mode"]
            added_im = initial_margin(qty, px, lev, pos_side_for_order, acc["taker_fee_rate"])
            new_iso = (float(pos["isolated_margin"]) + added_im) if mode == "ISOLATED" else 0.0
            new_fees = float(pos["fees_paid"]) + eff_fee
            sl_p = order.get("sl_price") if order.get("sl_price") is not None else pos.get("sl_price")
            tp_p = order.get("tp_price") if order.get("tp_price") is not None else pos.get("tp_price")
            wb = max(0.0, wb - eff_fee)
            tot_fees += eff_fee
            c.execute(
                """
                UPDATE positions
                SET qty = ?, avg_entry_price = ?, isolated_margin = ?, fees_paid = ?,
                    sl_price = ?, tp_price = ?, updated_ts_ms = ?
                WHERE account_id = ? AND symbol = ?
                """,
                (round(new_qty, 8), round(new_avg, 8), round(new_iso, 8), round(new_fees, 8), sl_p, tp_p, now, acct_id, sym),
            )

        # Case 3: Opposite direction -> PARTIAL EXIT, FULL CLOSE, or POSITION REVERSAL
        else:
            existing_qty = float(pos["qty"])
            close_qty = min(existing_qty, qty)
            reverse_qty = max(0.0, qty - existing_qty)
            close_frac = close_qty / existing_qty if existing_qty > 0 else 1.0

            raw_rpnl = realized_pnl_on_close(pos["side"], close_qty, pos["avg_entry_price"], px)
            close_fee = calc_fee(close_qty, px, fee_rate)
            rev_fee = calc_fee(reverse_qty, px, fee_rate) if reverse_qty > 1e-12 else 0.0

            # Bybit Isolated Liquidation Cap: loss on liquidated isolated position cannot exceed its isolated margin
            if exec_type == "LIQUIDATION" and pos["margin_mode"] == "ISOLATED":
                iso_cap = float(pos["isolated_margin"])
                if (raw_rpnl - close_fee) < -iso_cap:
                    raw_rpnl = -(iso_cap - close_fee)

            realized_pnl_total = raw_rpnl
            eff_fee = close_fee + rev_fee
            wb = max(0.0, wb + realized_pnl_total - eff_fee)
            tot_rpnl += realized_pnl_total
            tot_fees += eff_fee

            # Proportional fees & funding attributed to the closed slice for trade journal
            slice_open_fees = float(pos["fees_paid"]) * close_frac
            slice_funding = float(pos["funding_pnl"]) * close_frac
            slice_total_fees = slice_open_fees + close_fee
            slice_net = realized_pnl_total - slice_total_fees + slice_funding

            # Record Trade Journal row on close (or partial close)
            self.ledger.add_journal_entry_tx(c, {
                "symbol": sym,
                "side": pos["side"],
                "strategy_key": pos.get("strategy_key") or order.get("strategy_key") or "MANUAL",
                "qty": round(close_qty, 8),
                "entry_price": round(float(pos["avg_entry_price"]), spec.price_scale + 2),
                "exit_price": round(px, spec.price_scale + 2),
                "gross_pnl": round(realized_pnl_total, 6),
                "fees": round(slice_total_fees, 6),
                "funding": round(slice_funding, 6),
                "net_pnl": round(slice_net, 6),
                "entry_reason": pos.get("entry_reason") or "",
                "exit_reason": exit_reason or (exec_type if exec_type == "LIQUIDATION" else order["order_type"]),
                "open_ts_ms": pos["open_ts_ms"],
                "close_ts_ms": now,
            })

            rem_existing = existing_qty - close_qty
            if rem_existing > 1e-12:
                # Partial close: reduce qty, isolated margin, accumulated fees/funding proportionally
                rem_frac = rem_existing / existing_qty
                new_iso = float(pos["isolated_margin"]) * rem_frac if pos["margin_mode"] == "ISOLATED" else 0.0
                c.execute(
                    """
                    UPDATE positions
                    SET qty = ?, isolated_margin = ?, realized_pnl = realized_pnl + ?,
                        fees_paid = ?, funding_pnl = ?, updated_ts_ms = ?
                    WHERE account_id = ? AND symbol = ?
                    """,
                    (
                        round(rem_existing, 8), round(new_iso, 8), round(realized_pnl_total, 8),
                        round(float(pos["fees_paid"]) * rem_frac, 8),
                        round(float(pos["funding_pnl"]) * rem_frac, 8),
                        now, acct_id, sym,
                    ),
                )
            elif reverse_qty > 1e-12 and not order.get("reduce_only"):
                # Full close + REVERSAL into opposite side with `reverse_qty`
                lev = float(order["leverage"])
                mode = str(order["margin_mode"]).upper()
                new_im = initial_margin(reverse_qty, px, lev, pos_side_for_order, acc["taker_fee_rate"])
                new_iso = new_im if mode == "ISOLATED" else 0.0
                c.execute(
                    """
                    UPDATE positions
                    SET side = ?, qty = ?, avg_entry_price = ?, leverage = ?, margin_mode = ?,
                        isolated_margin = ?, realized_pnl = 0.0, funding_pnl = 0.0, fees_paid = ?,
                        sl_price = ?, tp_price = ?, trail_callback_pct = ?, trail_peak_price = ?,
                        strategy_key = ?, entry_reason = ?, open_ts_ms = ?, updated_ts_ms = ?
                    WHERE account_id = ? AND symbol = ?
                    """,
                    (
                        pos_side_for_order, round(reverse_qty, 8), round(px, 8), lev, mode,
                        round(new_iso, 8), round(rev_fee, 8),
                        order.get("sl_price"), order.get("tp_price"),
                        order.get("trail_callback_pct"), px if order.get("trail_callback_pct") else None,
                        order.get("strategy_key") or "MANUAL",
                        order.get("note") or "Position reversal",
                        now, now, acct_id, sym,
                    ),
                )
            else:
                # Full close -> delete position & cancel orphaned reduce-only orders for this symbol
                c.execute("DELETE FROM positions WHERE account_id = ? AND symbol = ?", (acct_id, sym))
                c.execute(
                    """
                    UPDATE orders
                    SET status = 'CANCELLED', reject_reason = 'Position closed', locked_margin = 0.0, updated_ts_ms = ?
                    WHERE account_id = ? AND symbol = ? AND reduce_only = 1
                      AND order_id != ?
                      AND status IN ('NEW', 'UNTRIGGERED', 'PARTIALLY_FILLED')
                    """,
                    (now, acct_id, sym, order["order_id"]),
                )

        # Update account totals
        c.execute(
            """
            UPDATE accounts
            SET wallet_balance = ?, total_realized_pnl = ?, total_fees_paid = ?, updated_ts_ms = ?
            WHERE account_id = ?
            """,
            (round(wb, 8), round(tot_rpnl, 8), round(tot_fees, 8), now, acct_id),
        )

        # Insert execution record
        exec_id = f"ex_{uuid.uuid4().hex[:14]}"
        c.execute(
            """
            INSERT INTO executions (
                exec_id, order_id, account_id, symbol, side, exec_type, liquidity,
                qty, price, notional, fee, fee_rate, realized_pnl, slippage_bps,
                best_bid, best_ask, strategy_key, ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                exec_id, order["order_id"], acct_id, sym, side, exec_type, liquidity,
                round(qty, 8), round(px, 8), round(notional, 8),
                round(eff_fee, 8), fee_rate, round(realized_pnl_total, 8),
                round(slippage_bps, 4), round(best_bid, 8), round(best_ask, 8),
                order.get("strategy_key") or "MANUAL", now,
            ),
        )

        # Double-entry ledger audit rows (reconcile strictly to wallet_balance!)
        wb_after_rpnl = float(acc["wallet_balance"]) + realized_pnl_total
        if abs(realized_pnl_total) > 1e-12:
            self.ledger._insert_ledger_tx(
                c,
                kind="REALIZED_PNL",
                amount=realized_pnl_total,
                balance_after=max(0.0, wb_after_rpnl),
                symbol=sym,
                ref_id=exec_id,
                note=f"{exec_type} {side} {qty} {sym} @ {px:.4f}",
                idempotency_key=f"rpnl:{exec_id}",
                ts_ms=now,
            )
        if eff_fee > 1e-12:
            self.ledger._insert_ledger_tx(
                c,
                kind="LIQUIDATION_FEE" if exec_type == "LIQUIDATION" else "TRADING_FEE",
                amount=-eff_fee,
                balance_after=wb,
                symbol=sym,
                ref_id=exec_id,
                note=f"{liquidity} fee ({fee_rate*100:.4f}%) on {qty} {sym} @ {px:.4f}",
                idempotency_key=f"fee:{exec_id}",
                ts_ms=now,
            )

        # Update order fill state
        prev_filled = float(order.get("filled_qty") or 0.0)
        prev_avg = float(order.get("avg_fill_price") or 0.0)
        new_filled = prev_filled + qty
        new_avg_fill = ((prev_filled * prev_avg) + (qty * px)) / new_filled if new_filled > 0 else px
        new_rem = max(0.0, float(order["qty"]) - new_filled)
        new_status = "FILLED" if new_rem <= 1e-10 else "PARTIALLY_FILLED"
        rem_ratio = (new_rem / float(order["qty"])) if float(order["qty"]) > 0 else 0.0
        new_locked = 0.0 if new_status == "FILLED" else float(order.get("locked_margin") or 0.0) * rem_ratio

        c.execute(
            """
            UPDATE orders
            SET filled_qty = ?, remaining_qty = ?, avg_fill_price = ?,
                locked_margin = ?, status = ?, updated_ts_ms = ?
            WHERE order_id = ?
            """,
            (
                round(new_filled, 8), round(new_rem, 8), round(new_avg_fill, 8),
                round(new_locked, 8), new_status, now, order["order_id"],
            ),
        )

        return {
            "exec_id": exec_id,
            "order_id": order["order_id"],
            "symbol": sym,
            "side": side,
            "exec_type": exec_type,
            "liquidity": liquidity,
            "qty": round(qty, 8),
            "price": round(px, 8),
            "fee": round(eff_fee, 6),
            "realized_pnl": round(realized_pnl_total, 6),
            "slippage_bps": slippage_bps,
            "order_status": new_status,
            "ts_ms": now,
        }

    def _persist_rejected_order(self, order: Dict[str, Any], reason: str) -> Dict[str, Any]:
        now = _now_ms()
        order["status"] = "REJECTED"
        order["reject_reason"] = reason
        order["locked_margin"] = 0.0
        order["updated_ts_ms"] = now
        with self.ledger.transaction() as c:
            c.execute(
                """
                INSERT INTO orders (
                    order_id, client_order_id, account_id, symbol, side, order_type,
                    qty, filled_qty, remaining_qty, price, trigger_price, trigger_by,
                    avg_fill_price, leverage, margin_mode, reduce_only, post_only,
                    sl_price, tp_price, trail_callback_pct, trail_peak_price,
                    queue_ahead, locked_margin, status, reject_reason, strategy_key,
                    note, created_ts_ms, updated_ts_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 'REJECTED', ?, ?, ?, ?, ?)
                """,
                (
                    order["order_id"], order.get("client_order_id"), self.ledger.account_id,
                    order["symbol"], order["side"], order["order_type"],
                    order["qty"], order["qty"], order.get("price"), order.get("trigger_price"),
                    order.get("trigger_by", "MARK"), order["leverage"], order["margin_mode"],
                    1 if order.get("reduce_only") else 0, 1 if order.get("post_only") else 0,
                    order.get("sl_price"), order.get("tp_price"),
                    order.get("trail_callback_pct"), order.get("trail_peak_price"),
                    reason, order.get("strategy_key") or "MANUAL", order.get("note") or "",
                    now, now,
                ),
            )
        return order

    # --- Public Order Management API ---

    def place_order(self, req: Dict[str, Any]) -> Dict[str, Any]:
        """Places a simulated Bybit order with full validation, staleness guard & realistic execution."""
        with self._exec_lock:
            now = _now_ms()
            sym = str(req.get("symbol") or "BTCUSDT").upper()
            self.market.ensure_symbol(sym)
            spec = get_spec(sym, self.market.specs)

            side = str(req.get("side") or "BUY").upper()
            if side in ("LONG",):
                side = "BUY"
            elif side in ("SHORT",):
                side = "SELL"
            order_type = str(req.get("order_type") or "MARKET").upper()
            margin_mode = str(req.get("margin_mode") or "ISOLATED").upper()
            if margin_mode not in ("ISOLATED", "CROSS"):
                margin_mode = "ISOLATED"

            raw_qty = float(req.get("qty") or 0.0)
            qty = round_to_step(raw_qty, spec.qty_step, mode="down")
            price = float(req["price"]) if req.get("price") not in (None, "", 0, "0") else None
            if price is not None:
                price = round_to_step(price, spec.tick_size, mode="nearest")
            trigger_price = float(req["trigger_price"]) if req.get("trigger_price") not in (None, "", 0, "0") else None
            if trigger_price is not None:
                trigger_price = round_to_step(trigger_price, spec.tick_size, mode="nearest")
            trigger_by = str(req.get("trigger_by") or "MARK").upper()
            if trigger_by not in ("MARK", "LAST"):
                trigger_by = "MARK"

            sl_price = float(req["sl_price"]) if req.get("sl_price") not in (None, "", 0, "0") else None
            tp_price = float(req["tp_price"]) if req.get("tp_price") not in (None, "", 0, "0") else None
            trail_pct = float(req["trail_callback_pct"]) if req.get("trail_callback_pct") not in (None, "", 0, "0") else None
            reduce_only = bool(req.get("reduce_only", False))
            post_only = bool(req.get("post_only", False))
            leverage = max(1.0, min(float(req.get("leverage") or 10.0), spec.max_leverage))

            order = {
                "order_id": f"ord_{uuid.uuid4().hex[:14]}",
                "client_order_id": req.get("client_order_id"),
                "account_id": self.ledger.account_id,
                "symbol": sym,
                "side": side,
                "order_type": order_type,
                "qty": qty,
                "filled_qty": 0.0,
                "remaining_qty": qty,
                "price": price,
                "trigger_price": trigger_price,
                "trigger_by": trigger_by,
                "avg_fill_price": 0.0,
                "leverage": leverage,
                "margin_mode": margin_mode,
                "reduce_only": 1 if reduce_only else 0,
                "post_only": 1 if post_only else 0,
                "sl_price": sl_price,
                "tp_price": tp_price,
                "trail_callback_pct": trail_pct,
                "trail_peak_price": None,
                "queue_ahead": 0.0,
                "locked_margin": 0.0,
                "status": "NEW",
                "reject_reason": "",
                "strategy_key": str(req.get("strategy_key") or "MANUAL"),
                "note": str(req.get("note") or ""),
                "created_ts_ms": now,
                "updated_ts_ms": now,
            }

            # 1. Basic parameter validation
            if side not in ("BUY", "SELL"):
                return self._persist_rejected_order(order, f"Invalid side: {side}")
            if order_type not in VALID_ORDER_TYPES:
                return self._persist_rejected_order(order, f"Unsupported order type: {order_type}")
            if qty < spec.min_order_qty:
                return self._persist_rejected_order(order, f"Quantity {qty} below minimum {spec.min_order_qty} for {sym}.")
            if qty > spec.max_order_qty:
                return self._persist_rejected_order(order, f"Quantity {qty} exceeds maximum {spec.max_order_qty} for {sym}.")
            if order_type in ("LIMIT", "STOP_LIMIT") and (price is None or price <= 0):
                return self._persist_rejected_order(order, f"{order_type} requires a valid positive limit price.")
            if order_type in ("STOP_MARKET", "STOP_LIMIT", "TAKE_PROFIT", "STOP_LOSS") and (trigger_price is None or trigger_price <= 0):
                return self._persist_rejected_order(order, f"{order_type} requires a valid trigger_price.")
            if order_type == "TRAILING_STOP" and (trail_pct is None or trail_pct <= 0 or trail_pct >= 50):
                return self._persist_rejected_order(order, "TRAILING_STOP requires trail_callback_pct between 0.05 and 50.")

            # 2. Strict live market freshness guard (NEVER silently execute on stale/disconnected data!)
            fresh, f_reason = self.market.is_market_fresh(sym, require_book=True)
            if not fresh:
                return self._persist_rejected_order(order, f"Blocked by stale-data guard: {f_reason}")

            with self.market._lock:
                tk = self.market.tickers[sym]
                ob = self.market.books[sym]
                best_bid = ob.best_bid()
                best_ask = ob.best_ask()
                mark_px = tk.mark_price or tk.last_price
                last_px = tk.last_price or mark_px

            # 3. Reduce-Only validation
            pos = self.ledger.get_position(sym)
            pos_side_for_order = "LONG" if side == "BUY" else "SHORT"
            if reduce_only:
                if not pos or pos["qty"] <= 1e-12 or pos["side"] == pos_side_for_order:
                    return self._persist_rejected_order(order, f"Reduce-Only rejected: no opposite open position in {sym}.")
                if qty > pos["qty"]:
                    qty = round_to_step(pos["qty"], spec.qty_step, mode="down")
                    order["qty"] = qty
                    order["remaining_qty"] = qty

            # 4. Post-Only validation
            if post_only:
                if order_type != "LIMIT":
                    return self._persist_rejected_order(order, "Post-Only flag is only valid for LIMIT orders.")
                if (side == "BUY" and price >= best_ask) or (side == "SELL" and price <= best_bid):
                    return self._persist_rejected_order(
                        order,
                        f"Post-Only rejected: {side} limit {price} would cross BBO (bid={best_bid}, ask={best_ask}).",
                    )

            # 5. Risk-tier leverage check & Available Margin check
            est_px = price if price else (best_ask if side == "BUY" else best_bid)
            existing_same_notional = (pos["qty"] * pos["avg_entry_price"]) if (pos and pos["side"] == pos_side_for_order) else 0.0
            # Effective additional opening qty (subtracting any opposite position being closed)
            closing_qty = min(pos["qty"], qty) if (pos and pos["side"] != pos_side_for_order) else 0.0
            opening_qty = max(0.0, qty - closing_qty)

            tier = select_risk_tier(existing_same_notional + opening_qty * est_px, spec)
            if leverage > tier.max_leverage:
                return self._persist_rejected_order(
                    order,
                    f"Leverage {leverage}x exceeds Bybit Tier {tier.tier_id} max leverage ({tier.max_leverage}x) for position value.",
                )

            acc = self.ledger.get_account()
            acct_snap = self.get_account_summary()
            req_margin = 0.0
            if opening_qty > 1e-12:
                req_margin = initial_margin(opening_qty, est_px, leverage, pos_side_for_order, acc["taker_fee_rate"])
                est_fee = calc_fee(opening_qty, est_px, acc["maker_fee_rate"] if order_type == "LIMIT" else acc["taker_fee_rate"])
                if (req_margin + est_fee) > acct_snap["available_balance"] + 1e-6:
                    return self._persist_rejected_order(
                        order,
                        f"Insufficient available margin: need {req_margin + est_fee:.2f} USDT, available {acct_snap['available_balance']:.2f} USDT.",
                    )

            # 6. Persist & Execute by Order Type
            is_conditional = order_type in ("STOP_MARKET", "STOP_LIMIT", "TAKE_PROFIT", "STOP_LOSS", "TRAILING_STOP")
            if is_conditional:
                order["status"] = "UNTRIGGERED"
                order["locked_margin"] = round(req_margin, 6) if not reduce_only else 0.0
                if order_type == "TRAILING_STOP":
                    order["trail_peak_price"] = mark_px if trigger_by == "MARK" else last_px
                self._insert_order(order)
                self._notify("order_created", order)
                return order

            if order_type == "MARKET":
                filled_qty, vwap_px, slip_bps, bb, ba = self._simulate_book_sweep(sym, side, qty, price_cap=None)
                if filled_qty <= 0 or vwap_px <= 0:
                    return self._persist_rejected_order(order, f"Zero orderbook liquidity available for {sym}.")
                self._insert_order(order)
                with self.ledger.transaction() as c:
                    exec_res = self._apply_fill_tx(
                        c, order, filled_qty, vwap_px, liquidity="TAKER",
                        exec_type="TRADE", slippage_bps=slip_bps, best_bid=bb, best_ask=ba,
                        exit_reason="MARKET",
                    )
                self._snapshot_equity_now(force=True)
                final_order = self.ledger.get_order(order["order_id"]) or order
                final_order["execution"] = exec_res
                self._notify("order_filled", final_order)
                return final_order

            # LIMIT Order: Check if immediately marketable vs. resting in queue
            marketable = (side == "BUY" and price >= best_ask) or (side == "SELL" and price <= best_bid)
            if marketable:
                filled_qty, vwap_px, slip_bps, bb, ba = self._simulate_book_sweep(sym, side, qty, price_cap=price)
                rem_after = max(0.0, qty - filled_qty)
                order["locked_margin"] = round(req_margin, 6) if not reduce_only else 0.0
                order["queue_ahead"] = 0.0  # If remainder rests, we are at top of book
                self._insert_order(order)
                exec_res = None
                if filled_qty > 1e-10:
                    with self.ledger.transaction() as c:
                        exec_res = self._apply_fill_tx(
                            c, order, filled_qty, vwap_px, liquidity="TAKER",
                            exec_type="TRADE", slippage_bps=slip_bps, best_bid=bb, best_ask=ba,
                            exit_reason="LIMIT_TAKER",
                        )
                    self._snapshot_equity_now(force=True)
                final_order = self.ledger.get_order(order["order_id"]) or order
                if exec_res:
                    final_order["execution"] = exec_res
                self._notify("order_updated", final_order)
                return final_order
            else:
                # Resting LIMIT Order: initialize realistic queue_ahead from live L2 depth at exact limit price
                with self.market._lock:
                    q_ahead = self.market.books[sym].size_at_price(side, price, tol=spec.tick_size * 0.25)
                order["queue_ahead"] = round(q_ahead, 8)
                order["locked_margin"] = round(req_margin, 6) if not reduce_only else 0.0
                order["status"] = "NEW"
                self._insert_order(order)
                self._notify("order_created", order)
                return order

    def _insert_order(self, o: Dict[str, Any]):
        with self.ledger.transaction() as c:
            c.execute(
                """
                INSERT INTO orders (
                    order_id, client_order_id, account_id, symbol, side, order_type,
                    qty, filled_qty, remaining_qty, price, trigger_price, trigger_by,
                    avg_fill_price, leverage, margin_mode, reduce_only, post_only,
                    sl_price, tp_price, trail_callback_pct, trail_peak_price,
                    queue_ahead, locked_margin, status, reject_reason, strategy_key,
                    note, created_ts_ms, updated_ts_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    o["order_id"], o.get("client_order_id"), self.ledger.account_id,
                    o["symbol"], o["side"], o["order_type"],
                    o["qty"], o["filled_qty"], o["remaining_qty"], o.get("price"),
                    o.get("trigger_price"), o.get("trigger_by", "MARK"),
                    o["avg_fill_price"], o["leverage"], o["margin_mode"],
                    o["reduce_only"], o["post_only"],
                    o.get("sl_price"), o.get("tp_price"),
                    o.get("trail_callback_pct"), o.get("trail_peak_price"),
                    o["queue_ahead"], o["locked_margin"], o["status"],
                    o["reject_reason"], o["strategy_key"], o["note"],
                    o["created_ts_ms"], o["updated_ts_ms"],
                ),
            )

    def modify_order(self, order_id: str, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self._exec_lock:
            o = self.ledger.get_order(order_id)
            if not o:
                raise ValueError(f"Order {order_id} not found.")
            if o["status"] not in ("NEW", "UNTRIGGERED", "PARTIALLY_FILLED"):
                raise ValueError(f"Order {order_id} cannot be modified in status {o['status']}.")

            spec = get_spec(o["symbol"], self.market.specs)
            new_price = float(updates["price"]) if updates.get("price") not in (None, "") else o["price"]
            if new_price is not None:
                new_price = round_to_step(new_price, spec.tick_size, mode="nearest")
            new_trig = float(updates["trigger_price"]) if updates.get("trigger_price") not in (None, "") else o["trigger_price"]
            if new_trig is not None:
                new_trig = round_to_step(new_trig, spec.tick_size, mode="nearest")
            new_qty = float(updates["qty"]) if updates.get("qty") not in (None, "") else o["qty"]
            new_qty = round_to_step(new_qty, spec.qty_step, mode="down")
            if new_qty <= float(o["filled_qty"]):
                raise ValueError(f"New qty ({new_qty}) must exceed already filled qty ({o['filled_qty']}).")
            new_rem = round(new_qty - float(o["filled_qty"]), 8)

            # Price change resets queue priority to back of book at new price (realistic exchange rule!)
            new_queue = o["queue_ahead"]
            if new_price != o["price"] and new_price is not None and o["order_type"] == "LIMIT":
                with self.market._lock:
                    new_queue = self.market.books[o["symbol"]].size_at_price(o["side"], new_price, tol=spec.tick_size * 0.25)

            sl_p = float(updates["sl_price"]) if updates.get("sl_price") not in (None, "") else o["sl_price"]
            tp_p = float(updates["tp_price"]) if updates.get("tp_price") not in (None, "") else o["tp_price"]

            with self.ledger.transaction() as c:
                c.execute(
                    """
                    UPDATE orders
                    SET price = ?, trigger_price = ?, qty = ?, remaining_qty = ?,
                        sl_price = ?, tp_price = ?, queue_ahead = ?, updated_ts_ms = ?
                    WHERE order_id = ?
                    """,
                    (new_price, new_trig, new_qty, new_rem, sl_p, tp_p, round(new_queue, 8), _now_ms(), order_id),
                )
            updated = self.ledger.get_order(order_id)
            self._notify("order_updated", updated)
            return updated

    def cancel_order(self, order_id: str) -> Dict[str, Any]:
        with self._exec_lock:
            o = self.ledger.get_order(order_id)
            if not o:
                raise ValueError(f"Order {order_id} not found.")
            if o["status"] not in ("NEW", "UNTRIGGERED", "PARTIALLY_FILLED"):
                raise ValueError(f"Order {order_id} is already {o['status']}.")
            with self.ledger.transaction() as c:
                c.execute(
                    "UPDATE orders SET status = 'CANCELLED', locked_margin = 0.0, updated_ts_ms = ? WHERE order_id = ?",
                    (_now_ms(), order_id),
                )
            res = self.ledger.get_order(order_id)
            self._notify("order_cancelled", res)
            return res

    def cancel_all_orders(self, symbol: Optional[str] = None) -> int:
        with self._exec_lock:
            now = _now_ms()
            with self.ledger.transaction() as c:
                if symbol:
                    cur = c.execute(
                        """
                        UPDATE orders SET status = 'CANCELLED', locked_margin = 0.0, updated_ts_ms = ?
                        WHERE account_id = ? AND symbol = ? AND status IN ('NEW', 'UNTRIGGERED', 'PARTIALLY_FILLED')
                        """,
                        (now, self.ledger.account_id, symbol.upper()),
                    )
                else:
                    cur = c.execute(
                        """
                        UPDATE orders SET status = 'CANCELLED', locked_margin = 0.0, updated_ts_ms = ?
                        WHERE account_id = ? AND status IN ('NEW', 'UNTRIGGERED', 'PARTIALLY_FILLED')
                        """,
                        (now, self.ledger.account_id),
                    )
                return cur.rowcount

    def update_position_tpsl(
        self,
        symbol: str,
        sl_price: Optional[float] = None,
        tp_price: Optional[float] = None,
        trail_callback_pct: Optional[float] = None,
    ) -> Dict[str, Any]:
        with self._exec_lock:
            sym = symbol.upper()
            pos = self.ledger.get_position(sym)
            if not pos:
                raise ValueError(f"No open position for {sym}.")
            mark = self.market.get_mark_prices().get(sym, pos["avg_entry_price"])
            peak = mark if trail_callback_pct else None
            with self.ledger.transaction() as c:
                c.execute(
                    """
                    UPDATE positions
                    SET sl_price = ?, tp_price = ?, trail_callback_pct = ?, trail_peak_price = ?, updated_ts_ms = ?
                    WHERE account_id = ? AND symbol = ?
                    """,
                    (sl_price, tp_price, trail_callback_pct, peak, _now_ms(), self.ledger.account_id, sym),
                )
            return self.ledger.get_position(sym)

    def adjust_isolated_margin(self, symbol: str, delta_usdt: float) -> Dict[str, Any]:
        """Add or remove extra Isolated Margin on an open position (shifts liquidation price accurately)."""
        with self._exec_lock:
            sym = symbol.upper()
            pos = self.ledger.get_position(sym)
            if not pos or pos["margin_mode"] != "ISOLATED":
                raise ValueError(f"No open ISOLATED position for {sym}.")
            delta = float(delta_usdt)
            snap = self.get_account_summary()
            acc = self.ledger.get_account()
            if delta > 0 and delta > snap["available_balance"] + 1e-6:
                raise ValueError(f"Insufficient available balance ({snap['available_balance']:.2f}) to add {delta:.2f} margin.")
            base_min = initial_margin(pos["qty"], pos["avg_entry_price"], pos["leverage"], pos["side"], acc["taker_fee_rate"])
            new_iso = float(pos["isolated_margin"]) + delta
            if new_iso < base_min - 1e-6:
                raise ValueError(f"Cannot reduce isolated margin below minimum required IM ({base_min:.2f} USDT).")
            with self.ledger.transaction() as c:
                c.execute(
                    "UPDATE positions SET isolated_margin = ?, updated_ts_ms = ? WHERE account_id = ? AND symbol = ?",
                    (round(new_iso, 8), _now_ms(), self.ledger.account_id, sym),
                )
            return self.ledger.get_position(sym)

    def close_position_market(self, symbol: str, qty: Optional[float] = None, note: str = "Manual Market Close") -> Dict[str, Any]:
        sym = symbol.upper()
        pos = self.ledger.get_position(sym)
        if not pos or pos["qty"] <= 0:
            raise ValueError(f"No open position for {sym}.")
        close_side = "SELL" if pos["side"] == "LONG" else "BUY"
        close_qty = float(qty) if (qty and qty > 0) else float(pos["qty"])
        return self.place_order({
            "symbol": sym,
            "side": close_side,
            "order_type": "MARKET",
            "qty": min(close_qty, float(pos["qty"])),
            "leverage": pos["leverage"],
            "margin_mode": pos["margin_mode"],
            "reduce_only": True,
            "strategy_key": pos.get("strategy_key") or "MANUAL",
            "note": note,
        })

    # --- Real-Time Event Processing (Queue Limit Fills, Stops, TP/SL, Funding, Liquidation) ---

    def _on_market_event(self, ev_type: str, symbol: str, payload: Dict[str, Any]):
        if ev_type == "trade":
            self.process_trade_event(symbol, payload)
        elif ev_type == "orderbook":
            self.process_book_event(symbol, payload)
        elif ev_type == "ticker":
            self.process_ticker_event(symbol, payload)

    def process_trade_event(self, symbol: str, trade: Dict[str, Any]):
        """Queue-based resting limit fills + LAST-price conditional triggers."""
        sym = symbol.upper()
        fresh, _ = self.market.is_market_fresh(sym, require_book=True)
        if not fresh:
            return
        t_px = float(trade["price"])
        t_sz = float(trade["size"])
        t_side = str(trade["side"]).upper()

        with self._exec_lock:
            open_orders = self.ledger.get_open_orders(sym)
            if not open_orders:
                return
            with self.market._lock:
                ob = self.market.books[sym]
                bb, ba = ob.best_bid(), ob.best_ask()
                spec = get_spec(sym, self.market.specs)

            for o in open_orders:
                if o["status"] in ("NEW", "PARTIALLY_FILLED") and o["order_type"] == "LIMIT":
                    lp = float(o["price"])
                    rem = float(o["remaining_qty"])
                    if rem <= 1e-10:
                        continue
                    q_ahead = float(o["queue_ahead"])
                    fill_qty = 0.0

                    if o["side"] == "BUY":
                        if t_px < lp - spec.tick_size * 0.25:
                            # Market traded strictly THROUGH our bid -> fills available size (realistic crossing)
                            fill_qty = min(rem, max(t_sz, rem * 0.5))
                            q_ahead = 0.0
                        elif abs(t_px - lp) <= spec.tick_size * 0.25 and t_side == "SELL":
                            # Aggressive sell hitting our bid level -> deplete queue first!
                            if q_ahead >= t_sz:
                                q_ahead -= t_sz
                            else:
                                excess = t_sz - q_ahead
                                q_ahead = 0.0
                                fill_qty = min(rem, excess)
                    else:  # SELL limit
                        if t_px > lp + spec.tick_size * 0.25:
                            fill_qty = min(rem, max(t_sz, rem * 0.5))
                            q_ahead = 0.0
                        elif abs(t_px - lp) <= spec.tick_size * 0.25 and t_side == "BUY":
                            if q_ahead >= t_sz:
                                q_ahead -= t_sz
                            else:
                                excess = t_sz - q_ahead
                                q_ahead = 0.0
                                fill_qty = min(rem, excess)

                    if fill_qty > 1e-10:
                        fill_qty = round_to_step(fill_qty, spec.qty_step, mode="down")
                        if fill_qty <= 0 and rem < spec.qty_step * 1.5:
                            fill_qty = rem
                    if fill_qty > 1e-10:
                        with self.ledger.transaction() as c:
                            c.execute("UPDATE orders SET queue_ahead = ? WHERE order_id = ?", (round(q_ahead, 8), o["order_id"]))
                            self._apply_fill_tx(
                                c, o, fill_qty, lp, liquidity="MAKER", exec_type="TRADE",
                                slippage_bps=0.0, best_bid=bb, best_ask=ba, exit_reason="LIMIT_MAKER",
                            )
                        self._snapshot_equity_now(force=True)
                    elif abs(q_ahead - float(o["queue_ahead"])) > 1e-12:
                        with self.ledger.transaction() as c:
                            c.execute("UPDATE orders SET queue_ahead = ?, updated_ts_ms = ? WHERE order_id = ?", (round(q_ahead, 8), _now_ms(), o["order_id"]))

                elif o["status"] == "UNTRIGGERED" and o.get("trigger_by") == "LAST":
                    self._check_conditional_order(o, t_px)

    def process_book_event(self, symbol: str, _book_ev: Dict[str, Any]):
        """Conservatively updates resting limit queue_ahead if visible book liquidity shrinks."""
        sym = symbol.upper()
        fresh, _ = self.market.is_market_fresh(sym, require_book=True)
        if not fresh:
            return
        with self._exec_lock:
            open_orders = [
                o for o in self.ledger.get_open_orders(sym)
                if o["order_type"] == "LIMIT" and o["status"] in ("NEW", "PARTIALLY_FILLED")
            ]
            if not open_orders:
                return
            with self.market._lock:
                ob = self.market.books[sym]
                spec = get_spec(sym, self.market.specs)
            for o in open_orders:
                cur_lvl = ob.size_at_price(o["side"], float(o["price"]), tol=spec.tick_size * 0.25)
                qa = float(o["queue_ahead"])
                if cur_lvl < qa:
                    # Conservative pro-rata reduction (assume half of cancellations happened ahead of us)
                    new_qa = max(0.0, cur_lvl + 0.5 * (qa - cur_lvl))
                    if cur_lvl == 0:
                        new_qa = min(qa, 0.0)
                    with self.ledger.transaction() as c:
                        c.execute("UPDATE orders SET queue_ahead = ? WHERE order_id = ?", (round(new_qa, 8), o["order_id"]))

    def process_ticker_event(self, symbol: str, ticker: Dict[str, Any]):
        """Evaluates Mark-Price Liquidations, Funding Payments, Position TP/SL/Trail, and Conditional Orders."""
        sym = symbol.upper()
        fresh, _ = self.market.is_market_fresh(sym, require_book=False)
        if not fresh:
            return
        mark_px = float(ticker.get("mark_price") or ticker.get("last_price") or 0.0)
        if mark_px <= 0:
            return

        with self._exec_lock:
            # 1. Funding Settlement (per-instrument interval, exact timestamp idempotency)
            next_ft = int(ticker.get("next_funding_time_ms") or 0)
            f_rate = float(ticker.get("funding_rate") or 0.0)
            now = _now_ms()
            if next_ft > 0 and now >= next_ft:
                self.process_funding_event(sym, funding_ts_ms=next_ft, funding_rate=f_rate, mark_price=mark_px)

            # 2. Check Isolated & Cross Liquidation on live Mark Price
            self._check_liquidations()

            # 3. Check Attached Position SL / TP / Trailing Stop
            pos = self.ledger.get_position(sym)
            if pos and pos["qty"] > 1e-12:
                self._check_position_tpsl_trail(pos, mark_px)

            # 4. Check MARK-triggered conditional orders
            for o in self.ledger.get_open_orders(sym):
                if o["status"] == "UNTRIGGERED" and o.get("trigger_by", "MARK") == "MARK":
                    self._check_conditional_order(o, mark_px)

            # 5. Periodic equity curve snapshot (every 30s)
            self._snapshot_equity_now(force=False)

    def _check_conditional_order(self, o: Dict[str, Any], ref_px: float):
        ot = o["order_type"]
        side = o["side"]
        trig = float(o["trigger_price"] or 0.0)
        triggered = False

        if ot == "TRAILING_STOP":
            cb_pct = float(o.get("trail_callback_pct") or 0.0) / 100.0
            peak = float(o.get("trail_peak_price") or ref_px)
            if side == "SELL":  # Closing a LONG -> track highest price
                if ref_px > peak:
                    peak = ref_px
                    with self.ledger.transaction() as c:
                        c.execute("UPDATE orders SET trail_peak_price = ?, updated_ts_ms = ? WHERE order_id = ?", (peak, _now_ms(), o["order_id"]))
                stop_lvl = peak * (1.0 - cb_pct)
                triggered = ref_px <= stop_lvl
            else:  # BUY closing a SHORT -> track lowest price
                if ref_px < peak:
                    peak = ref_px
                    with self.ledger.transaction() as c:
                        c.execute("UPDATE orders SET trail_peak_price = ?, updated_ts_ms = ? WHERE order_id = ?", (peak, _now_ms(), o["order_id"]))
                stop_lvl = peak * (1.0 + cb_pct)
                triggered = ref_px >= stop_lvl
        elif ot in ("STOP_MARKET", "STOP_LIMIT", "STOP_LOSS"):
            # Stop BUY triggers on upward break >= trig; Stop SELL triggers on downward break <= trig
            triggered = (ref_px >= trig) if side == "BUY" else (ref_px <= trig)
        elif ot == "TAKE_PROFIT":
            # Take-Profit SELL (for LONG) triggers >= trig; Take-Profit BUY (for SHORT) triggers <= trig
            triggered = (ref_px >= trig) if side == "SELL" else (ref_px <= trig)

        if not triggered:
            return

        sym = o["symbol"]
        fresh, _ = self.market.is_market_fresh(sym, require_book=True)
        if not fresh:
            return

        if ot == "STOP_LIMIT":
            # Converts into active resting LIMIT order
            spec = get_spec(sym, self.market.specs)
            with self.market._lock:
                qa = self.market.books[sym].size_at_price(side, float(o["price"]), tol=spec.tick_size * 0.25)
            with self.ledger.transaction() as c:
                c.execute(
                    "UPDATE orders SET order_type = 'LIMIT', status = 'NEW', queue_ahead = ?, updated_ts_ms = ? WHERE order_id = ?",
                    (round(qa, 8), _now_ms(), o["order_id"]),
                )
        else:
            # Market execution via L2 orderbook sweep
            filled_qty, vwap_px, slip_bps, bb, ba = self._simulate_book_sweep(sym, side, float(o["remaining_qty"]), price_cap=None)
            if filled_qty <= 0 or vwap_px <= 0:
                return
            with self.ledger.transaction() as c:
                self._apply_fill_tx(
                    c, o, filled_qty, vwap_px, liquidity="TAKER", exec_type="TRADE",
                    slippage_bps=slip_bps, best_bid=bb, best_ask=ba, exit_reason=ot,
                )
            self._snapshot_equity_now(force=True)

    def _check_position_tpsl_trail(self, pos: Dict[str, Any], mark_px: float):
        sym = pos["symbol"]
        side = pos["side"]
        sl = pos.get("sl_price")
        tp = pos.get("tp_price")
        cb = pos.get("trail_callback_pct")
        reason = None

        if sl is not None and float(sl) > 0:
            if (side == "LONG" and mark_px <= float(sl)) or (side == "SHORT" and mark_px >= float(sl)):
                reason = "STOP_LOSS"
        if reason is None and tp is not None and float(tp) > 0:
            if (side == "LONG" and mark_px >= float(tp)) or (side == "SHORT" and mark_px <= float(tp)):
                reason = "TAKE_PROFIT"
        if reason is None and cb is not None and float(cb) > 0:
            peak = float(pos.get("trail_peak_price") or mark_px)
            cb_frac = float(cb) / 100.0
            if side == "LONG":
                if mark_px > peak:
                    peak = mark_px
                    with self.ledger.transaction() as c:
                        c.execute("UPDATE positions SET trail_peak_price = ? WHERE account_id = ? AND symbol = ?", (peak, self.ledger.account_id, sym))
                if mark_px <= peak * (1.0 - cb_frac):
                    reason = "TRAILING_STOP"
            else:
                if mark_px < peak:
                    peak = mark_px
                    with self.ledger.transaction() as c:
                        c.execute("UPDATE positions SET trail_peak_price = ? WHERE account_id = ? AND symbol = ?", (peak, self.ledger.account_id, sym))
                if mark_px >= peak * (1.0 + cb_frac):
                    reason = "TRAILING_STOP"

        if reason:
            fresh, _ = self.market.is_market_fresh(sym, require_book=True)
            if not fresh:
                return
            self.close_position_market(sym, note=f"Auto {reason} triggered at Mark {mark_px:.4f}")

    def _check_liquidations(self):
        """Checks Isolated (per-position) & Cross (Account MMR >= 100%) Liquidations on live Mark Prices."""
        positions = self.ledger.get_positions()
        if not positions:
            return
        acc = self.ledger.get_account()
        marks = self.market.get_mark_prices()
        risk = cross_account_risk(
            wallet_balance=acc["wallet_balance"],
            positions=positions,
            mark_prices=marks,
            spec_registry=self.market.specs,
            open_order_im=0.0,
            taker_rate=acc["taker_fee_rate"],
        )

        to_liquidate: List[Tuple[Dict[str, Any], str]] = []
        for p in positions:
            sym = p["symbol"].upper()
            pd = risk["positions"].get(sym)
            if not pd:
                continue
            if p["margin_mode"] == "ISOLATED" and pd["is_liquidated"]:
                to_liquidate.append((p, f"ISOLATED LIQUIDATION (Mark {pd['mark_price']} crossed Liq {pd['liq_price']})"))
            elif p["margin_mode"] == "CROSS" and risk["cross_liquidated"]:
                to_liquidate.append((p, f"CROSS LIQUIDATION (Account MMR {risk['margin_ratio_pct']:.2f}% >= 100%)"))

        for pos, liq_reason in to_liquidate:
            sym = pos["symbol"].upper()
            close_side = "SELL" if pos["side"] == "LONG" else "BUY"
            qty = float(pos["qty"])
            filled_qty, vwap_px, slip_bps, bb, ba = self._simulate_book_sweep(sym, close_side, qty, price_cap=None)
            exec_px = vwap_px if vwap_px > 0 else float(marks.get(sym) or pos["avg_entry_price"])
            liq_order = {
                "order_id": f"liq_{uuid.uuid4().hex[:14]}",
                "client_order_id": None,
                "account_id": self.ledger.account_id,
                "symbol": sym,
                "side": close_side,
                "order_type": "MARKET",
                "qty": qty,
                "filled_qty": 0.0,
                "remaining_qty": qty,
                "price": exec_px,
                "trigger_price": None,
                "trigger_by": "MARK",
                "avg_fill_price": 0.0,
                "leverage": pos["leverage"],
                "margin_mode": pos["margin_mode"],
                "reduce_only": 1,
                "post_only": 0,
                "sl_price": None,
                "tp_price": None,
                "trail_callback_pct": None,
                "trail_peak_price": None,
                "queue_ahead": 0.0,
                "locked_margin": 0.0,
                "status": "NEW",
                "reject_reason": "",
                "strategy_key": pos.get("strategy_key") or "MANUAL",
                "note": liq_reason,
                "created_ts_ms": _now_ms(),
                "updated_ts_ms": _now_ms(),
            }
            self._insert_order(liq_order)
            with self.ledger.transaction() as c:
                self._apply_fill_tx(
                    c, liq_order, qty, exec_px, liquidity="TAKER",
                    exec_type="LIQUIDATION", slippage_bps=slip_bps,
                    best_bid=bb, best_ask=ba, exit_reason=liq_reason,
                )
            self._snapshot_equity_now(force=True)
            self._notify("liquidation", {"symbol": sym, "reason": liq_reason, "exec_px": exec_px})

    def process_funding_event(self, symbol: str, funding_ts_ms: int, funding_rate: float, mark_price: float) -> Optional[Dict[str, Any]]:
        """
        Applies exact Bybit USDT Perpetual Funding Payment to an open position.
        Idempotent via SQLite UNIQUE(account_id, symbol, funding_ts_ms) — impossible to double-charge!
        """
        sym = symbol.upper()
        with self._exec_lock:
            pos = self.ledger.get_position(sym)
            if not pos or pos["qty"] <= 1e-12:
                return None

            spec = get_spec(sym, self.market.specs)
            interval_ms = max(60_000, int(spec.funding_interval_min) * 60_000)
            # Align funding_ts_ms cleanly to instrument's funding interval boundary
            aligned_ts = (int(funding_ts_ms) // interval_ms) * interval_ms
            if aligned_ts <= 0:
                aligned_ts = int(funding_ts_ms)

            payment = funding_payment(pos["side"], pos["qty"], mark_price, funding_rate)
            now = _now_ms()

            with self.ledger.transaction() as c:
                # Check uniqueness inside transaction first
                exists = c.execute(
                    "SELECT 1 FROM funding_payments WHERE account_id = ? AND symbol = ? AND funding_ts_ms = ?",
                    (self.ledger.account_id, sym, aligned_ts),
                ).fetchone()
                if exists:
                    return None

                acc = dict(c.execute("SELECT * FROM accounts WHERE account_id = ?", (self.ledger.account_id,)).fetchone())
                wb = float(acc["wallet_balance"])
                new_wb = max(0.0, wb + payment)
                rec = float(acc["total_funding_received"]) + (payment if payment > 0 else 0.0)
                paid = float(acc["total_funding_paid"]) + (abs(payment) if payment < 0 else 0.0)

                # If paying funding in Isolated mode and wallet free balance is tight, deduct from isolated_margin (Bybit rule)
                new_iso = float(pos["isolated_margin"])
                if payment < 0 and pos["margin_mode"] == "ISOLATED":
                    # Check if free wallet balance covers funding; if not, shift shortfall from isolated margin
                    free_wb = wb - new_iso
                    if free_wb < abs(payment):
                        shortfall = abs(payment) - max(0.0, free_wb)
                        new_iso = max(0.0, new_iso - shortfall)

                c.execute(
                    """
                    INSERT INTO funding_payments (
                        account_id, symbol, side, qty, mark_price, funding_rate,
                        payment_usd, funding_ts_ms, created_ts_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        self.ledger.account_id, sym, pos["side"], pos["qty"],
                        round(mark_price, 6), funding_rate, round(payment, 8), aligned_ts, now,
                    ),
                )
                c.execute(
                    """
                    UPDATE positions
                    SET funding_pnl = funding_pnl + ?, isolated_margin = ?, updated_ts_ms = ?
                    WHERE account_id = ? AND symbol = ?
                    """,
                    (round(payment, 8), round(new_iso, 8), now, self.ledger.account_id, sym),
                )
                c.execute(
                    """
                    UPDATE accounts
                    SET wallet_balance = ?, total_funding_received = ?, total_funding_paid = ?, updated_ts_ms = ?
                    WHERE account_id = ?
                    """,
                    (round(new_wb, 8), round(rec, 8), round(paid, 8), now, self.ledger.account_id),
                )
                self.ledger._insert_ledger_tx(
                    c,
                    kind="FUNDING_RECEIVED" if payment >= 0 else "FUNDING_PAID",
                    amount=payment,
                    balance_after=new_wb,
                    symbol=sym,
                    ref_id=f"fund:{sym}:{aligned_ts}",
                    note=f"Funding ({funding_rate*100:+.4f}% / {spec.funding_interval_min//60}h) on {pos['side']} {pos['qty']} {sym} @ Mark {mark_price:.2f}",
                    idempotency_key=f"fund:{self.ledger.account_id}:{sym}:{aligned_ts}",
                    ts_ms=now,
                )

            self._snapshot_equity_now(force=True)
            res = {
                "symbol": sym,
                "side": pos["side"],
                "qty": pos["qty"],
                "mark_price": mark_price,
                "funding_rate": funding_rate,
                "payment_usd": round(payment, 6),
                "funding_ts_ms": aligned_ts,
            }
            self._notify("funding", res)
            return res

    def _snapshot_equity_now(self, force: bool = False):
        try:
            snap = self.get_account_summary()
            self.ledger.record_equity_snapshot(
                wallet_balance=snap["wallet_balance"],
                unrealized_pnl=snap["unrealized_pnl"],
                equity=snap["equity"],
                available_balance=snap["available_balance"],
                used_margin=snap["used_margin"],
                mmr_pct=snap["margin_ratio_pct"],
                force=force,
            )
        except Exception:
            pass
