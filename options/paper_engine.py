"""
Options Paper Trading Engine:
- ₹1 Crore default capital (25% Delta / 75% Shark-Bybit)
- Preserves existing paper_ledger.json (automatic legacy migration, never wipes)
- + Add Virtual Money without resetting trades
- MARK vs WORST_CASE MTM toggle
- 10% spot margin model + 2-stage 1:30 PM / 5:30 PM IST auto-decay
- 5-minute trade & portfolio equity history for interactive crosshair graphs
"""

import csv
from datetime import datetime
import io
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
import uuid

from config import atomic_save_json, ist_now, ist_str, load_json, safe_float
from options.scanner import compute_arbitrage_rows, compute_naked_short_margin_usd, compute_real_option_leg_fee, compute_trade_breakdown, get_cached_options_maps


class OptionsPaperEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.filename = "paper_ledger.json"
        self._load_or_init()

    def _default_config(self) -> Dict[str, Any]:
        return {
            "assets": "ALL",
            "min_return_pct": 50.0,
            "max_open_trades": 5,
            "liquidity_usage_pct": 50.0,
            "min_qty": 0.01,
            "max_alloc_pct": 20.0,
            "delta_rate": 85.0,
            "shark_rate": 102.0,
            "fee_per_leg_usd": 1.5,  # Legacy fallback only
            "delta_fee_pct": 0.015,
            "delta_cap_pct": 10.0,
            "delta_gst_pct": 18.0,
            "shark_fee_pct": 0.020,
            "shark_cap_pct": 12.5,
            "shark_gst_pct": 0.0,
            "zero_fee_on_expiry": True,
            "mtm_mode": "MARK",  # MARK or WORST_CASE
        }

    def _load_or_init(self) -> None:
        saved = load_json(self.filename, None)
        if isinstance(saved, dict) and ("open_positions" in saved or "closed_trades" in saved):
            self.algo_enabled = bool(saved.get("algo_enabled", False))
            self.starting_capital_inr = safe_float(saved.get("starting_capital_inr"), 10000000.0)
            self.delta_cash_inr = safe_float(saved.get("delta_cash_inr"), self.starting_capital_inr * 0.25)
            self.shark_cash_inr = safe_float(saved.get("shark_cash_inr"), self.starting_capital_inr * 0.75)
            cfg = self._default_config()
            if isinstance(saved.get("config"), dict):
                cfg.update(saved["config"])
            self.config = cfg
            self.open_positions: List[Dict[str, Any]] = saved.get("open_positions") or []
            self.closed_trades: List[Dict[str, Any]] = saved.get("closed_trades") or []
            self.equity_history: List[Dict[str, Any]] = saved.get("equity_history") or []
            base_ep = int(time.time()) - (len(self.equity_history) * 300)
            for idx, pt in enumerate(self.equity_history):
                if "ts_epoch" not in pt:
                    pt["ts_epoch"] = base_ep + idx * 300
                if "net_pnl_inr" not in pt:
                    pt["net_pnl_inr"] = round(safe_float(pt.get("equity_inr"), self.starting_capital_inr) - self.starting_capital_inr, 2)
            for pos in self.open_positions + self.closed_trades:
                hist = pos.get("history") or []
                h_base = int(time.time()) - (len(hist) * 300)
                for idx, pt in enumerate(hist):
                    if "ts_epoch" not in pt:
                        pt["ts_epoch"] = h_base + idx * 300
            self.last_graph_ts = safe_float(saved.get("last_graph_ts"), 0.0)
            return

        self.reset(starting_capital_inr=10000000.0)

    def _save_locked(self) -> None:
        atomic_save_json(
            self.filename,
            {
                "algo_enabled": self.algo_enabled,
                "starting_capital_inr": self.starting_capital_inr,
                "delta_cash_inr": self.delta_cash_inr,
                "shark_cash_inr": self.shark_cash_inr,
                "config": self.config,
                "open_positions": self.open_positions,
                "closed_trades": self.closed_trades,
                "equity_history": self.equity_history,
                "last_graph_ts": self.last_graph_ts,
            },
        )


    def _record_equity_point_locked(self, now_ts: Optional[float] = None) -> None:
        ts_ep = int(now_ts or time.time())
        now_ist = ist_now()
        locked_total = sum(p["buy_cost_inr"] + p["margin_locked_inr"] for p in self.open_positions)
        unrealized = sum(p["mtm_inr"] for p in self.open_positions)
        eq = round(self.delta_cash_inr + self.shark_cash_inr + locked_total + unrealized, 2)
        self.equity_history.append({
            "ts": now_ist.strftime("%d-%b %H:%M"),
            "ts_epoch": ts_ep,
            "equity_inr": eq,
            "unrealized_inr": round(unrealized, 2),
            "net_pnl_inr": round(eq - self.starting_capital_inr, 2),
        })
        self.last_graph_ts = float(ts_ep)

    def reset(self, starting_capital_inr: float = 10000000.0) -> None:
        with self.lock:
            self.algo_enabled = False
            self.starting_capital_inr = round(starting_capital_inr, 2)
            self.delta_cash_inr = round(starting_capital_inr * 0.25, 2)
            self.shark_cash_inr = round(starting_capital_inr * 0.75, 2)
            self.config = self._default_config()
            self.open_positions = []
            self.closed_trades = []
            self.equity_history = []
            self.last_graph_ts = 0.0
            self._save_locked()

    def add_funds(self, amount_inr: float, target: str = "SPLIT") -> Dict[str, Any]:
        amt = max(0.0, float(amount_inr))
        if amt <= 0:
            return self.snapshot()
        t = target.upper()
        with self.lock:
            self.starting_capital_inr = round(self.starting_capital_inr + amt, 2)
            if t == "DELTA":
                self.delta_cash_inr = round(self.delta_cash_inr + amt, 2)
            elif t in ("SHARK", "BYBIT"):
                self.shark_cash_inr = round(self.shark_cash_inr + amt, 2)
            else:
                self.delta_cash_inr = round(self.delta_cash_inr + amt * 0.25, 2)
                self.shark_cash_inr = round(self.shark_cash_inr + amt * 0.75, 2)
            self._save_locked()
        return self.snapshot()

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for k in (
                "assets", "min_return_pct", "max_open_trades", "liquidity_usage_pct",
                "min_qty", "max_alloc_pct", "delta_rate", "shark_rate", "fee_per_leg_usd",
                "delta_fee_pct", "delta_cap_pct", "delta_gst_pct",
                "shark_fee_pct", "shark_cap_pct", "shark_gst_pct",
                "zero_fee_on_expiry", "mtm_mode",
            ):
                if k in updates and updates[k] is not None:
                    if k == "assets":
                        self.config[k] = str(updates[k]).upper()
                    elif k == "mtm_mode":
                        val = str(updates[k]).upper()
                        self.config[k] = val if val in ("MARK", "WORST_CASE") else "MARK"
                    elif k == "max_open_trades":
                        self.config[k] = max(1, int(updates[k]))
                    elif k == "zero_fee_on_expiry":
                        self.config[k] = bool(updates[k])
                    else:
                        self.config[k] = float(updates[k])
            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])
            self._save_locked()
            return dict(self.config)

    def _leg_exit_fees(self, pos: Dict[str, Any], cur_d: float, cur_b: float, is_expiry: bool = False) -> Tuple[float, float, float, float]:
        if is_expiry and pos.get("zero_fee_on_expiry", self.config.get("zero_fee_on_expiry", True)):
            return 0.0, 0.0, 0.0, 0.0
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        spot_usd = safe_float(pos.get("spot_usd"), 0.0)
        if spot_usd > 0 or "delta_fee_pct" in pos:
            df_usd = compute_real_option_leg_fee(
                qty, cur_d, spot_usd,
                safe_float(pos.get("delta_fee_pct"), self.config.get("delta_fee_pct", 0.015)),
                safe_float(pos.get("delta_cap_pct"), self.config.get("delta_cap_pct", 10.0)),
                safe_float(pos.get("delta_gst_pct"), self.config.get("delta_gst_pct", 18.0)),
            )["total_fee_usd"]
            sf_usd = compute_real_option_leg_fee(
                qty, cur_b, spot_usd,
                safe_float(pos.get("shark_fee_pct"), self.config.get("shark_fee_pct", 0.020)),
                safe_float(pos.get("shark_cap_pct"), self.config.get("shark_cap_pct", 12.5)),
                safe_float(pos.get("shark_gst_pct"), self.config.get("shark_gst_pct", 0.0)),
            )["total_fee_usd"]
        else:
            legacy = safe_float(pos.get("fee_per_leg_usd"), 1.5) * qty
            df_usd = legacy
            sf_usd = legacy
        return round(df_usd, 4), round(sf_usd, 4), round(df_usd * d_rate, 2), round(sf_usd * s_rate, 2)

    def _compute_mtm(
        self, pos: Dict[str, Any], cur_d_bid: float, cur_b_ask: float, d_mark: float = 0.0, b_mark: float = 0.0
    ) -> Tuple[float, float, float, float]:
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        mode = self.config.get("mtm_mode", "MARK")

        if mode == "MARK" and d_mark > 0 and b_mark > 0:
            d_val = d_mark
            b_val = b_mark
        else:
            d_val = cur_d_bid if cur_d_bid > 0 else pos["entry_buy_usd"]
            b_val = cur_b_ask if cur_b_ask > 0 else pos["entry_sell_usd"]

        ex_d_usd, ex_s_usd, ex_d_inr, ex_s_inr = self._leg_exit_fees(pos, d_val, b_val, is_expiry=False)
        est_exit_fee_inr = round(ex_d_inr + ex_s_inr, 2)
        est_exit_fee_usd = round(ex_d_usd + ex_s_usd, 4)
        pos["est_exit_fee_inr"] = est_exit_fee_inr
        pos["est_exit_fee_usd"] = est_exit_fee_usd
        pos["est_exit_fee_delta_inr"] = ex_d_inr
        pos["est_exit_fee_shark_inr"] = ex_s_inr

        delta_mtm_inr = (d_val * qty * d_rate) - pos["buy_cost_inr"] - ex_d_inr
        shark_mtm_inr = pos["sell_credit_inr"] - (b_val * qty * s_rate) - ex_s_inr
        mtm_inr = delta_mtm_inr + shark_mtm_inr

        entry_fees_usd = safe_float(pos.get("entry_fees_usd"), safe_float(pos.get("fee_per_leg_usd"), 1.5) * 2 * qty)
        mtm_usd = (
            (d_val - pos["entry_buy_usd"]) * qty
            + (pos["entry_sell_usd"] - b_val) * qty
            - entry_fees_usd
            - est_exit_fee_usd
        )
        return round(mtm_inr, 2), round(mtm_usd, 2), round(d_val, 2), round(b_val, 2)

    def _open_trade_locked(self, row: Dict[str, Any], qty: float, source_mode: str = "AUTO") -> Optional[Dict[str, Any]]:
        if qty <= 0:
            return None
        d_rate = float(self.config["delta_rate"])
        s_rate = float(self.config["shark_rate"])
        spot_usd = safe_float(row.get("spot"), row["sell_price"] * 10)
        d_fee_pct = float(self.config.get("delta_fee_pct", 0.015))
        d_cap_pct = float(self.config.get("delta_cap_pct", 10.0))
        d_gst_pct = float(self.config.get("delta_gst_pct", 18.0))
        s_fee_pct = float(self.config.get("shark_fee_pct", 0.020))
        s_cap_pct = float(self.config.get("shark_cap_pct", 12.5))
        s_gst_pct = float(self.config.get("shark_gst_pct", 0.0))
        zero_exp = bool(self.config.get("zero_fee_on_expiry", True))

        breakdown = compute_trade_breakdown(
            qty=qty,
            buy_price_usd=row["buy_price"],
            sell_price_usd=row["sell_price"],
            delta_rate=d_rate,
            shark_rate=s_rate,
            spot_usd=spot_usd,
            delta_fee_pct=d_fee_pct,
            delta_cap_pct=d_cap_pct,
            delta_gst_pct=d_gst_pct,
            shark_fee_pct=s_fee_pct,
            shark_cap_pct=s_cap_pct,
            shark_gst_pct=s_gst_pct,
        )
        buy_cost_inr = breakdown["buy_total_inr"]
        # Real exchange short margin formula (or Delta fetched margin if Delta is sell side)
        margin_info = compute_naked_short_margin_usd(
            asset=row["asset"],
            opt_type=row["type"],
            strike=safe_float(row.get("strike")),
            spot_usd=spot_usd,
            sell_price_usd=row["sell_price"],
            qty=qty,
            sell_exchange=str(row.get("sell_exchange") or "CoinSwitch / Bybit"),
        )
        margin_lock_inr = round(margin_info["total_im_usd"] * s_rate, 2)

        if self.delta_cash_inr < buy_cost_inr or self.shark_cash_inr < margin_lock_inr:
            return None

        self.delta_cash_inr = round(self.delta_cash_inr - buy_cost_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr - margin_lock_inr, 2)

        now_label = ist_str()
        pos = {
            "id": str(uuid.uuid4())[:8],
            "asset": row["asset"],
            "type": row["type"],
            "strike": row["strike"],
            "expiry": row["expiry"],
            "delta_symbol": row["delta_symbol"],
            "bybit_symbol": row["bybit_symbol"],
            "spot_usd": round(spot_usd, 2),
            "qty": round(qty, 2),
            "entry_buy_usd": row["buy_price"],
            "entry_sell_usd": row["sell_price"],
            "entry_return_pct": row["return_pct"],
            "delta_rate": d_rate,
            "shark_rate": s_rate,
            "delta_fee_pct": d_fee_pct,
            "delta_cap_pct": d_cap_pct,
            "delta_gst_pct": d_gst_pct,
            "shark_fee_pct": s_fee_pct,
            "shark_cap_pct": s_cap_pct,
            "shark_gst_pct": s_gst_pct,
            "zero_fee_on_expiry": zero_exp,
            "entry_fee_delta_usd": breakdown["fee_delta_usd"],
            "entry_fee_shark_usd": breakdown["fee_shark_usd"],
            "entry_fee_delta_inr": breakdown["fee_delta_inr"],
            "entry_fee_shark_inr": breakdown["fee_shark_inr"],
            "entry_fees_usd": breakdown["total_fees_usd"],
            "entry_fees_inr": breakdown["total_fees_inr"],
            "delta_fee_detail": breakdown["delta_fee_detail"],
            "shark_fee_detail": breakdown["shark_fee_detail"],
            "buy_gross_inr": breakdown["buy_gross_inr"],
            "sell_gross_inr": breakdown["sell_gross_inr"],
            "buy_cost_inr": buy_cost_inr,
            "sell_credit_inr": breakdown["sell_net_inr"],
            "margin_locked_inr": margin_lock_inr,
            "expected_profit_inr": breakdown["net_profit_inr"],
            "expected_profit_usd": breakdown["net_profit_usd"],
            "est_exit_fee_inr": 0.0,
            "mtm_inr": round(-breakdown["total_fees_inr"], 2),
            "mtm_usd": round(-breakdown["total_fees_usd"], 2),
            "cur_d_price": row["buy_price"],
            "cur_b_price": row["sell_price"],
            "stage_130_settled": False,
            "source_mode": source_mode,
            "opened_at": now_label,
            "history": [
                {
                    "ts": ist_now().strftime("%d-%b %H:%M"),
                    "ts_epoch": int(time.time()),
                    "mtm_inr": round(-breakdown["total_fees_inr"], 2),
                    "mtm_usd": round(-breakdown["total_fees_usd"], 2),
                    "d_price": row["buy_price"],
                    "b_price": row["sell_price"],
                }
            ],
        }
        self.open_positions.append(pos)
        self._record_equity_point_locked()
        self._save_locked()
        return pos

    def open_manual(self, row: Dict[str, Any], qty: Optional[float] = None) -> Optional[Dict[str, Any]]:
        with self.lock:
            q = safe_float(qty, row.get("suggested_qty", 0.0))
            if q <= 0:
                q = max(float(self.config["min_qty"]), 0.01)
            return self._open_trade_locked(row, q, source_mode="MANUAL")

    def _close_position_locked(self, idx: int, reason: str, cur_d: float, cur_b: float) -> Dict[str, Any]:
        pos = self.open_positions.pop(idx)
        qty = pos["qty"]
        d_rate = pos["delta_rate"]
        s_rate = pos["shark_rate"]
        is_expiry = reason.startswith("EXPIRY_")

        ex_d_usd, ex_s_usd, ex_d_inr, ex_s_inr = self._leg_exit_fees(pos, cur_d, cur_b, is_expiry=is_expiry)
        exit_fees_inr = round(ex_d_inr + ex_s_inr, 2)
        exit_fees_usd = round(ex_d_usd + ex_s_usd, 4)

        exit_d_inr = max(0.0, (cur_d * qty * d_rate) - ex_d_inr)
        exit_b_inr = max(0.0, (cur_b * qty * s_rate) + ex_s_inr)

        self.delta_cash_inr = round(self.delta_cash_inr + exit_d_inr, 2)
        self.shark_cash_inr = round(self.shark_cash_inr + pos["margin_locked_inr"] + pos["sell_credit_inr"] - exit_b_inr, 2)

        realized_inr = round((exit_d_inr - pos["buy_cost_inr"]) + (pos["sell_credit_inr"] - exit_b_inr), 2)
        entry_fees_usd = safe_float(pos.get("entry_fees_usd"), safe_float(pos.get("fee_per_leg_usd"), 1.5) * 2 * qty)
        entry_fees_inr = safe_float(pos.get("entry_fees_inr"), entry_fees_usd * ((d_rate + s_rate) / 2.0))
        realized_usd = round(
            (cur_d - pos["entry_buy_usd"]) * qty + (pos["entry_sell_usd"] - cur_b) * qty - entry_fees_usd - exit_fees_usd,
            2,
        )

        closed = {
            **pos,
            "exit_d_usd": round(cur_d, 2),
            "exit_b_usd": round(cur_b, 2),
            "exit_fee_delta_inr": ex_d_inr,
            "exit_fee_shark_inr": ex_s_inr,
            "exit_fees_inr": exit_fees_inr,
            "total_fees_inr": round(entry_fees_inr + exit_fees_inr, 2),
            "realized_inr": realized_inr,
            "realized_usd": realized_usd,
            "close_reason": reason,
            "closed_at": ist_str(),
        }
        closed.setdefault("history", []).append({
            "ts": ist_now().strftime("%d-%b %H:%M"),
            "ts_epoch": int(time.time()),
            "mtm_inr": closed["realized_inr"],
            "mtm_usd": closed["realized_usd"],
            "d_price": round(cur_d, 2),
            "b_price": round(cur_b, 2),
        })
        self.closed_trades.insert(0, closed)
        if len(self.closed_trades) > 200:
            self.closed_trades = self.closed_trades[:200]
        self._record_equity_point_locked()
        self._save_locked()
        return closed

    def close_by_id(self, trade_id: str, reason: str = "MANUAL_CLOSE") -> Optional[Dict[str, Any]]:
        with self.lock:
            for i, pos in enumerate(self.open_positions):
                if pos["id"] == trade_id:
                    return self._close_position_locked(i, reason, pos.get("cur_d_price", pos["entry_buy_usd"]), pos.get("cur_b_price", pos["entry_sell_usd"]))
        return None

    def tick(self) -> Dict[str, Any]:
        delta_map, bybit_map, warnings, _, _ = get_cached_options_maps()
        d_by_sym = {v["symbol"]: v for v in delta_map.values()}
        b_by_sym = {v["symbol"]: v for v in bybit_map.values()}

        now_ist = ist_now()
        today_iso = now_ist.strftime("%Y-%m-%d")
        hhmm = now_ist.hour * 100 + now_ist.minute
        now_ts = time.time()

        with self.lock:
            record_graph = (now_ts - self.last_graph_ts) >= 300.0
            to_close: List[Tuple[int, str, float, float]] = []

            for i, pos in enumerate(self.open_positions):
                dv = d_by_sym.get(pos["delta_symbol"]) or {}
                bv = b_by_sym.get(pos["bybit_symbol"]) or {}
                cur_d_bid = safe_float(dv.get("bid"), pos.get("cur_d_price", pos["entry_buy_usd"]))
                cur_b_ask = safe_float(bv.get("ask"), pos.get("cur_b_price", pos["entry_sell_usd"]))
                d_mark = safe_float(dv.get("mark"))
                b_mark = safe_float(bv.get("mark"))

                # 2-Stage IST Auto-Decay on Expiry Day
                if pos["expiry"] == today_iso:
                    if hhmm >= 1330 and not pos.get("stage_130_settled"):
                        pos["stage_130_settled"] = True
                        spot = safe_float(bv.get("spot"), safe_float(dv.get("spot")))
                        if spot > 0:
                            intrinsic = max(0.0, spot - pos["strike"]) if pos["type"] == "CALL" else max(0.0, pos["strike"] - spot)
                            cur_b_ask = intrinsic
                    if hhmm >= 1730:
                        spot = safe_float(dv.get("spot"), safe_float(bv.get("spot")))
                        intrinsic = 0.0
                        if spot > 0:
                            intrinsic = max(0.0, spot - pos["strike"]) if pos["type"] == "CALL" else max(0.0, pos["strike"] - spot)
                        to_close.append((i, "EXPIRY_530_IST", intrinsic, cur_b_ask))
                        continue

                mtm_inr, mtm_usd, dp, bp = self._compute_mtm(pos, cur_d_bid, cur_b_ask, d_mark, b_mark)
                pos["mtm_inr"] = mtm_inr
                pos["mtm_usd"] = mtm_usd
                pos["cur_d_price"] = dp
                pos["cur_b_price"] = bp

                if record_graph:
                    hist = pos.setdefault("history", [])
                    hist.append({
                        "ts": now_ist.strftime("%d-%b %H:%M"),
                        "ts_epoch": int(now_ts),
                        "mtm_inr": mtm_inr,
                        "mtm_usd": mtm_usd,
                        "d_price": dp,
                        "b_price": bp,
                    })

            for idx, reason, cd, cb in reversed(to_close):
                self._close_position_locked(idx, reason, cd, cb)

            if self.algo_enabled and len(self.open_positions) < int(self.config["max_open_trades"]):
                total_equity = self.delta_cash_inr + self.shark_cash_inr + sum(p["margin_locked_inr"] + p["buy_cost_inr"] + p["mtm_inr"] for p in self.open_positions)
                max_trade_inr = total_equity * (float(self.config["max_alloc_pct"]) / 100.0)
                rows = compute_arbitrage_rows(
                    delta_map=delta_map,
                    bybit_map=bybit_map,
                    asset_filter=self.config["assets"],
                    min_return_pct=float(self.config["min_return_pct"]),
                    only_liquid=True,
                    liquidity_usage_pct=float(self.config["liquidity_usage_pct"]),
                    min_qty=float(self.config["min_qty"]),
                    max_trade_inr=max_trade_inr,
                    delta_rate=float(self.config["delta_rate"]),
                    shark_rate=float(self.config["shark_rate"]),
                    fee_per_leg_usd=float(self.config["fee_per_leg_usd"]),
                )
                open_syms = {(p["delta_symbol"], p["bybit_symbol"]) for p in self.open_positions}
                for r in rows:
                    if len(self.open_positions) >= int(self.config["max_open_trades"]):
                        break
                    if (r["delta_symbol"], r["bybit_symbol"]) in open_syms:
                        continue
                    if r["suggested_qty"] >= float(self.config["min_qty"]):
                        opened = self._open_trade_locked(r, r["suggested_qty"], source_mode="AUTO")
                        if opened:
                            open_syms.add((r["delta_symbol"], r["bybit_symbol"]))

            if record_graph or not self.equity_history:
                self._record_equity_point_locked(now_ts)

            self._save_locked()

        snap = self.snapshot()
        snap["warnings"] = warnings
        return snap

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            locked_total = sum(p["buy_cost_inr"] + p["margin_locked_inr"] for p in self.open_positions)
            unrealized_inr = round(sum(p["mtm_inr"] for p in self.open_positions), 2)
            realized_inr = round(sum(t["realized_inr"] for t in self.closed_trades), 2)
            total_equity = round(self.delta_cash_inr + self.shark_cash_inr + locked_total + unrealized_inr, 2)
            roi_pct = round(((total_equity - self.starting_capital_inr) / self.starting_capital_inr) * 100.0, 2) if self.starting_capital_inr > 0 else 0.0

            return {
                "timestamp": ist_str(),
                "algo_enabled": self.algo_enabled,
                "starting_capital_inr": self.starting_capital_inr,
                "delta_cash_inr": self.delta_cash_inr,
                "shark_cash_inr": self.shark_cash_inr,
                "locked_margin_inr": round(locked_total, 2),
                "unrealized_pnl_inr": unrealized_inr,
                "realized_pnl_inr": realized_inr,
                "total_equity_inr": total_equity,
                "total_roi_pct": roi_pct,
                "config": dict(self.config),
                "open_positions": list(self.open_positions),
                "closed_trades": list(self.closed_trades),
                "equity_history": list(self.equity_history),
            }

    def export_csv(self) -> str:
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow([
            "Status", "ID", "Asset", "Type", "Strike", "Expiry", "Qty",
            "Entry Buy ($)", "Entry Sell ($)", "Realized/MTM (INR)", "Mode", "Opened At", "Closed At", "Reason",
        ])
        with self.lock:
            for p in self.open_positions:
                writer.writerow([
                    "OPEN", p["id"], p["asset"], p["type"], p["strike"], p["expiry"], p["qty"],
                    p["entry_buy_usd"], p["entry_sell_usd"], p["mtm_inr"], p["source_mode"], p["opened_at"], "", "",
                ])
            for t in self.closed_trades:
                writer.writerow([
                    "CLOSED", t["id"], t["asset"], t["type"], t["strike"], t["expiry"], t["qty"],
                    t["entry_buy_usd"], t["entry_sell_usd"], t["realized_inr"], t["source_mode"], t["opened_at"], t["closed_at"], t["close_reason"],
                ])
        return buf.getvalue()


PAPER_ENGINE = OptionsPaperEngine()
