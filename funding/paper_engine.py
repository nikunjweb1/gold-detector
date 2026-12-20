"""
Funding Rate Paper Trading Engine:
- ₹10,00,000 default capital (₹5L Delta @ ₹85 + ₹5L Bybit @ ₹102)
- + Add Virtual Money without resetting trades
- 4 configurable strategies with individual ON/OFF toggles & parameters
- Strategy Name tracked on every open & closed trade
- Accurate per-exchange INR conversion (Delta ₹85 / Bybit ₹102)
- Full-history equity & per-trade curves (no 288-point truncation) with ts_epoch
- Live Liquidation Distance % & Auto-Alert + Individual Settlement History Log
"""

import csv
import io
import threading
import time
from typing import Any, Dict, List, Optional
import uuid

from config import atomic_save_json, ist_now, ist_str, load_json, safe_float
from funding.scanner import (
    MAKER_ROUND_TRIP_PCT,
    TAKER_ROUND_TRIP_PCT,
    get_funding_scan,
)

# Per-exchange one-way fee percentages (matching funding/scanner.py)
DELTA_MAKER_PCT = 0.0236   # 0.02% + 18% GST
DELTA_TAKER_PCT = 0.0590   # 0.05% + 18% GST
BYBIT_MAKER_PCT = 0.0200
BYBIT_TAKER_PCT = 0.0550

DEFAULT_STRATEGIES: Dict[str, Dict[str, Any]] = {
    "SNIPER": {
        "name": "Sniper (Quick Exit)",
        "enabled": True,
        "description": "Enters 5s–300s before funding settlement on extreme spreads using limit orders, collects payout, and exits right after.",
        "risk_note": "High leverage amplifies basis/slippage risk on exit. Keep leverage ≤ 8x on altcoins.",
        "min_spread_8h": 0.50,
        "leverage": 5.0,
        "max_trades": 2,
        "alloc_pct": 15.0,
        "entry_window_sec": 300,
        "min_vol_usd": 1000000.0,
        "fee_mode": "MAKER",
    },
    "LONG_TERM_CARRY": {
        "name": "Long-Term Carry",
        "enabled": False,
        "description": "Holds steady positive funding spreads across multiple 8h settlements to minimize entry/exit fees.",
        "risk_note": "Moderate 3x leverage protects against sudden 20%+ overnight pumps.",
        "min_spread_8h": 0.03,
        "leverage": 3.0,
        "max_trades": 4,
        "alloc_pct": 20.0,
        "min_breakeven_exit": True,
        "min_vol_usd": 2000000.0,
        "fee_mode": "MAKER",
    },
    "BASIS_ADJUSTED": {
        "name": "Basis-Adjusted Entry",
        "enabled": False,
        "description": "Requires both positive funding spread and favorable entry price basis (Short Bid > Long Ask) so Day-0 price edge pays fees.",
        "risk_note": "Avoids negative basis drag on volatile pairs.",
        "min_spread_8h": 0.04,
        "min_basis_pct": 0.05,
        "leverage": 3.0,
        "max_trades": 3,
        "alloc_pct": 15.0,
        "min_vol_usd": 1500000.0,
        "fee_mode": "MAKER",
    },
    "FAST_COMPOUND": {
        "name": "1h / 4h Compound",
        "enabled": True,
        "description": "Targets fast-settling 1h or 4h perpetual contracts that compound 6x–24x per day.",
        "risk_note": "Fast intervals can flip quickly; auto-exits if spread turns negative.",
        "min_spread_8h": 0.06,
        "max_interval_hr": 4,
        "leverage": 4.0,
        "max_trades": 3,
        "alloc_pct": 15.0,
        "min_vol_usd": 1000000.0,
        "fee_mode": "MAKER",
    },
}


def _clone_default_strategies() -> Dict[str, Dict[str, Any]]:
    return {k: dict(v) for k, v in DEFAULT_STRATEGIES.items()}


def _leg_fee_pct(exchange_name: str, fee_mode: str) -> float:
    is_taker = str(fee_mode).upper() == "TAKER"
    if str(exchange_name).strip().lower() == "delta":
        return DELTA_TAKER_PCT if is_taker else DELTA_MAKER_PCT
    return BYBIT_TAKER_PCT if is_taker else BYBIT_MAKER_PCT


def _compute_liq_metrics(pos: Dict[str, Any]) -> None:
    lev = max(1.0, safe_float(pos.get("leverage"), 3.0))
    # Approximate maintenance margin buffer (~90% of initial margin move)
    liq_move = (1.0 / lev) * 0.90
    entry_l = safe_float(pos.get("entry_long_price"), 0.0)
    entry_s = safe_float(pos.get("entry_short_price"), 0.0)
    cur_l = safe_float(pos.get("cur_long_price"), entry_l)
    cur_s = safe_float(pos.get("cur_short_price"), entry_s)

    long_liq_p = round(entry_l * (1.0 - liq_move), 6) if entry_l > 0 else 0.0
    short_liq_p = round(entry_s * (1.0 + liq_move), 6) if entry_s > 0 else 0.0

    long_dist = ((cur_l - long_liq_p) / cur_l) * 100.0 if cur_l > 0 and long_liq_p > 0 else 100.0
    short_dist = ((short_liq_p - cur_s) / cur_s) * 100.0 if cur_s > 0 and short_liq_p > 0 else 100.0
    min_dist = min(long_dist, short_dist)

    pos["long_liq_price"] = long_liq_p
    pos["short_liq_price"] = short_liq_p
    pos["long_liq_dist_pct"] = round(long_dist, 2)
    pos["short_liq_dist_pct"] = round(short_dist, 2)
    pos["min_liq_dist_pct"] = round(min_dist, 2)
    pos["liq_alert"] = bool(min_dist <= 10.0)


class FundingPaperEngine:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.filename = "funding_ledger.json"
        self._load_or_init()

    def _default_config(self) -> Dict[str, Any]:
        return {
            "delta_rate": 85.0,
            "bybit_rate": 102.0,
            "flip_exit_enabled": True,
            "liq_guard_pct": 75.0,
            "book_liq_usage_pct": 50.0,
            "max_spread_slip_pct": 0.25,
        }

    def _migrate_trade_fields(self, tr: Dict[str, Any]) -> Dict[str, Any]:
        d_rate = safe_float(tr.get("delta_rate"), safe_float(self.config.get("delta_rate"), 85.0))
        b_rate = safe_float(tr.get("bybit_rate"), safe_float(self.config.get("bybit_rate"), 102.0))
        tr.setdefault("delta_rate", d_rate)
        tr.setdefault("bybit_rate", b_rate)
        long_ex = tr.get("long_ex", "Delta")
        short_ex = tr.get("short_ex", "Bybit")
        long_rate = d_rate if long_ex == "Delta" else b_rate
        short_rate = b_rate if short_ex != "Delta" else d_rate
        notional_usd = safe_float(tr.get("notional_usd"), 0.0)
        tr.setdefault("long_rate", long_rate)
        tr.setdefault("short_rate", short_rate)
        tr.setdefault("notional_long_inr", round(notional_usd * long_rate, 2))
        tr.setdefault("notional_short_inr", round(notional_usd * short_rate, 2))
        tr.setdefault("long_basis_inr", round(safe_float(tr.get("basis_pnl_inr"), 0.0) / 2.0, 2))
        tr.setdefault("short_basis_inr", round(safe_float(tr.get("basis_pnl_inr"), 0.0) / 2.0, 2))
        tr.setdefault("long_funding_inr", round(safe_float(tr.get("funding_collected_inr"), 0.0) / 2.0, 2))
        tr.setdefault("short_funding_inr", round(safe_float(tr.get("funding_collected_inr"), 0.0) / 2.0, 2))
        fmode = tr.get("fee_mode", "MAKER")
        tr.setdefault("long_fee_pct", _leg_fee_pct(long_ex, fmode))
        tr.setdefault("short_fee_pct", _leg_fee_pct(short_ex, fmode))
        tr.setdefault("entry_fee_long_inr", round(tr["notional_long_inr"] * (tr["long_fee_pct"] / 100.0), 2))
        tr.setdefault("entry_fee_short_inr", round(tr["notional_short_inr"] * (tr["short_fee_pct"] / 100.0), 2))
        tr.setdefault("est_exit_fee_inr", round(tr["entry_fee_long_inr"] + tr["entry_fee_short_inr"], 2))
        tr.setdefault("settlement_log", [])
        hist = tr.get("history") or []
        now_ep = int(safe_float(tr.get("opened_ts"), time.time()))
        for idx, pt in enumerate(hist):
            if "ts_epoch" not in pt:
                pt["ts_epoch"] = now_ep + (idx * 300)
            if "ts_full" not in pt:
                pt["ts_full"] = str(pt.get("ts") or "")
        _compute_liq_metrics(tr)
        return tr

    def _load_or_init(self) -> None:
        saved = load_json(self.filename, None)
        if isinstance(saved, dict) and ("open_positions" in saved or "closed_trades" in saved):
            self.algo_enabled = bool(saved.get("algo_enabled", False))
            self.starting_capital_inr = safe_float(saved.get("starting_capital_inr"), 1000000.0)
            self.delta_cash_inr = safe_float(saved.get("delta_cash_inr"), self.starting_capital_inr * 0.5)
            self.bybit_cash_inr = safe_float(saved.get("bybit_cash_inr"), self.starting_capital_inr * 0.5)
            cfg = self._default_config()
            if isinstance(saved.get("config"), dict):
                cfg.update(saved["config"])
            self.config = cfg

            strats = _clone_default_strategies()
            if isinstance(saved.get("strategies"), dict):
                for sk, sv in saved["strategies"].items():
                    if sk in strats and isinstance(sv, dict):
                        strats[sk].update(sv)
            self.strategies = strats

            self.open_positions: List[Dict[str, Any]] = [
                self._migrate_trade_fields(dict(p)) for p in (saved.get("open_positions") or [])
            ]
            self.closed_trades: List[Dict[str, Any]] = [
                self._migrate_trade_fields(dict(t)) for t in (saved.get("closed_trades") or [])
            ]
            self.equity_history: List[Dict[str, Any]] = saved.get("equity_history") or []
            base_ep = int(time.time()) - (len(self.equity_history) * 300)
            for idx, pt in enumerate(self.equity_history):
                if "ts_epoch" not in pt:
                    pt["ts_epoch"] = base_ep + (idx * 300)
                if "ts_full" not in pt:
                    pt["ts_full"] = str(pt.get("ts") or "")
            self.last_graph_ts = safe_float(saved.get("last_graph_ts"), 0.0)
            return

        self.reset(starting_capital_inr=1000000.0)

    def _save_locked(self) -> None:
        atomic_save_json(
            self.filename,
            {
                "algo_enabled": self.algo_enabled,
                "starting_capital_inr": self.starting_capital_inr,
                "delta_cash_inr": self.delta_cash_inr,
                "bybit_cash_inr": self.bybit_cash_inr,
                "config": self.config,
                "strategies": self.strategies,
                "open_positions": self.open_positions,
                "closed_trades": self.closed_trades,
                "equity_history": self.equity_history,
                "last_graph_ts": self.last_graph_ts,
            },
        )

    def reset(self, starting_capital_inr: float = 1000000.0) -> None:
        with self.lock:
            self.algo_enabled = False
            self.starting_capital_inr = round(starting_capital_inr, 2)
            self.delta_cash_inr = round(starting_capital_inr * 0.5, 2)
            self.bybit_cash_inr = round(starting_capital_inr * 0.5, 2)
            self.config = self._default_config()
            self.strategies = _clone_default_strategies()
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
            elif t in ("BYBIT", "SHARK"):
                self.bybit_cash_inr = round(self.bybit_cash_inr + amt, 2)
            else:
                half = round(amt / 2.0, 2)
                self.delta_cash_inr = round(self.delta_cash_inr + half, 2)
                self.bybit_cash_inr = round(self.bybit_cash_inr + (amt - half), 2)
            self._save_locked()
        return self.snapshot()

    def update_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            if "algo_enabled" in updates:
                self.algo_enabled = bool(updates["algo_enabled"])
            for k in ("delta_rate", "bybit_rate", "liq_guard_pct", "book_liq_usage_pct", "max_spread_slip_pct"):
                if k in updates and updates[k] is not None:
                    self.config[k] = float(updates[k])
            if "flip_exit_enabled" in updates:
                self.config["flip_exit_enabled"] = bool(updates["flip_exit_enabled"])
            if isinstance(updates.get("strategies"), dict):
                for sk, sv in updates["strategies"].items():
                    if sk in self.strategies and isinstance(sv, dict):
                        for pk, pv in sv.items():
                            if pk == "enabled":
                                self.strategies[sk]["enabled"] = bool(pv)
                            elif pk == "fee_mode":
                                self.strategies[sk]["fee_mode"] = "TAKER" if str(pv).upper() == "TAKER" else "MAKER"
                            elif pk in ("max_trades", "entry_window_sec", "max_interval_hr"):
                                self.strategies[sk][pk] = int(pv)
                            elif pk in ("min_spread_8h", "leverage", "alloc_pct", "min_vol_usd", "min_basis_pct"):
                                self.strategies[sk][pk] = float(pv)
            self._save_locked()
        return self.snapshot()

    def _record_equity_point_locked(self) -> None:
        now_ts = time.time()
        now_ist = ist_now()
        eq = self._total_equity_locked()
        total_funding = round(
            sum(p["funding_collected_inr"] for p in self.open_positions)
            + sum(t["funding_collected_inr"] for t in self.closed_trades),
            2,
        )
        self.equity_history.append({
            "ts": now_ist.strftime("%H:%M"),
            "ts_full": now_ist.strftime("%d-%b %H:%M"),
            "ts_epoch": int(now_ts),
            "equity_inr": eq,
            "funding_inr": total_funding,
            "net_pnl_inr": round(eq - self.starting_capital_inr, 2),
        })

    def _open_trade_locked(
        self,
        row: Dict[str, Any],
        strategy_key: str,
        strategy_name: str,
        leverage: float,
        alloc_pct: float,
        fee_mode: str,
        source_mode: str = "AUTO",
    ) -> Optional[Dict[str, Any]]:
        total_eq = self._total_equity_locked()
        margin_total_inr = total_eq * (max(1.0, min(50.0, alloc_pct)) / 100.0)
        margin_per_leg_inr = round(margin_total_inr / 2.0, 2)

        if margin_per_leg_inr < 500.0:
            return None
        if self.delta_cash_inr < margin_per_leg_inr or self.bybit_cash_inr < margin_per_leg_inr:
            return None

        d_rate = float(self.config["delta_rate"])
        b_rate = float(self.config["bybit_rate"])
        lev = max(1.0, min(20.0, float(leverage)))

        long_ex = row["long_ex"]
        short_ex = row["short_ex"]
        long_rate = d_rate if long_ex == "Delta" else b_rate
        short_rate = b_rate if short_ex != "Delta" else d_rate

        notional_delta_usd = (margin_per_leg_inr * lev) / d_rate
        notional_bybit_usd = (margin_per_leg_inr * lev) / b_rate
        notional_usd = round(min(notional_delta_usd, notional_bybit_usd), 2)

        # Liquidity-aware cap to avoid orderbook slippage
        book_liq_usd = safe_float(row.get("book_liq_usd"), 0.0)
        liq_usage_pct = max(5.0, min(100.0, safe_float(self.config.get("book_liq_usage_pct"), 50.0)))
        if book_liq_usd > 0:
            max_liq_notional = round(book_liq_usd * (liq_usage_pct / 100.0), 2)
            if max_liq_notional < notional_usd:
                notional_usd = max_liq_notional
                margin_per_leg_inr = round((notional_usd * max(d_rate, b_rate)) / lev, 2)
                if margin_per_leg_inr < 500.0 or notional_usd <= 0:
                    return None

        notional_long_inr = round(notional_usd * long_rate, 2)
        notional_short_inr = round(notional_usd * short_rate, 2)
        notional_inr = round((notional_long_inr + notional_short_inr) / 2.0, 2)

        fmode = fee_mode.upper()
        if fmode == "MAKER" and safe_float(row.get("long_bid")) > 0 and safe_float(row.get("short_ask")) > 0:
            entry_long_p = safe_float(row.get("long_bid"))
            entry_short_p = safe_float(row.get("short_ask"))
        else:
            entry_long_p = safe_float(row.get("long_ask"))
            entry_short_p = safe_float(row.get("short_bid"))
        long_fee_pct = _leg_fee_pct(long_ex, fmode)
        short_fee_pct = _leg_fee_pct(short_ex, fmode)
        entry_fee_long_inr = round(notional_long_inr * (long_fee_pct / 100.0), 2)
        entry_fee_short_inr = round(notional_short_inr * (short_fee_pct / 100.0), 2)
        entry_fee_inr = round(entry_fee_long_inr + entry_fee_short_inr, 2)

        self.delta_cash_inr = round(self.delta_cash_inr - margin_per_leg_inr, 2)
        self.bybit_cash_inr = round(self.bybit_cash_inr - margin_per_leg_inr, 2)

        now_ts = time.time()
        now_ist = ist_now()
        pos = {
            "id": str(uuid.uuid4())[:8],
            "coin": row["coin"],
            "strategy_key": strategy_key,
            "strategy_name": strategy_name,
            "source_mode": source_mode,
            "long_ex": long_ex,
            "short_ex": short_ex,
            "long_symbol": row["long_symbol"],
            "short_symbol": row["short_symbol"],
            "leverage": lev,
            "fee_mode": fmode,
            "order_type": "LIMIT (MAKER)" if fmode == "MAKER" else "MARKET (TAKER)",
            "book_liq_usd": round(book_liq_usd, 2),
            "delta_rate": d_rate,
            "bybit_rate": b_rate,
            "long_rate": long_rate,
            "short_rate": short_rate,
            "long_fee_pct": long_fee_pct,
            "short_fee_pct": short_fee_pct,
            "margin_delta_inr": margin_per_leg_inr,
            "margin_bybit_inr": margin_per_leg_inr,
            "margin_total_inr": round(margin_per_leg_inr * 2.0, 2),
            "notional_usd": notional_usd,
            "notional_inr": notional_inr,
            "notional_long_inr": notional_long_inr,
            "notional_short_inr": notional_short_inr,
            "entry_long_price": entry_long_p,
            "entry_short_price": entry_short_p,
            "cur_long_price": entry_long_p,
            "cur_short_price": entry_short_p,
            "entry_spread_8h": row["net_8h"],
            "cur_spread_8h": row["net_8h"],
            "entry_basis_pct": row["basis_pct"],
            "long_iv": row["long_iv"],
            "short_iv": row["short_iv"],
            "next_long_settle_ts": now_ts + min(row["next_sec"], row["long_iv"] * 3600),
            "next_short_settle_ts": now_ts + min(row["next_sec"], row["short_iv"] * 3600),
            "settlements": 0,
            "long_funding_inr": 0.0,
            "short_funding_inr": 0.0,
            "funding_collected_inr": 0.0,
            "long_basis_inr": 0.0,
            "short_basis_inr": 0.0,
            "basis_pnl_inr": 0.0,
            "entry_fee_long_inr": entry_fee_long_inr,
            "entry_fee_short_inr": entry_fee_short_inr,
            "fees_paid_inr": entry_fee_inr,
            "est_exit_fee_inr": entry_fee_inr,
            "net_pnl_inr": round(-entry_fee_inr, 2),
            "roi_pct": round((-entry_fee_inr / (margin_per_leg_inr * 2.0)) * 100.0, 2),
            "opened_at": ist_str(),
            "opened_ts": now_ts,
            "settlement_log": [],
            "history": [
                {
                    "ts": now_ist.strftime("%H:%M"),
                    "ts_full": now_ist.strftime("%d-%b %H:%M"),
                    "ts_epoch": int(now_ts),
                    "net_pnl_inr": round(-entry_fee_inr, 2),
                    "funding_inr": 0.0,
                    "basis_inr": 0.0,
                }
            ],
        }
        _compute_liq_metrics(pos)
        self.open_positions.append(pos)
        self._record_equity_point_locked()
        self._save_locked()
        return pos

    def open_manual(self, row: Dict[str, Any], strategy_key: str = "MANUAL", leverage: float = 3.0, alloc_pct: float = 15.0, fee_mode: Optional[str] = None) -> Optional[Dict[str, Any]]:
        with self.lock:
            strat = self.strategies.get(strategy_key)
            sname = strat["name"] if strat else "Manual Trade"
            fmode = str(fee_mode).upper() if fee_mode else (strat["fee_mode"] if strat else "MAKER")
            return self._open_trade_locked(
                row=row,
                strategy_key=strategy_key,
                strategy_name=sname,
                leverage=leverage,
                alloc_pct=alloc_pct,
                fee_mode=fmode,
                source_mode="MANUAL",
            )

    def _close_position_locked(self, idx: int, reason: str) -> Dict[str, Any]:
        pos = self.open_positions.pop(idx)
        n_long_inr = safe_float(pos.get("notional_long_inr"), pos.get("notional_inr", 0.0))
        n_short_inr = safe_float(pos.get("notional_short_inr"), pos.get("notional_inr", 0.0))
        l_fee_pct = safe_float(pos.get("long_fee_pct"), _leg_fee_pct(pos.get("long_ex", "Delta"), pos.get("fee_mode", "MAKER")))
        s_fee_pct = safe_float(pos.get("short_fee_pct"), _leg_fee_pct(pos.get("short_ex", "Bybit"), pos.get("fee_mode", "MAKER")))
        exit_fee_long = round(n_long_inr * (l_fee_pct / 100.0), 2)
        exit_fee_short = round(n_short_inr * (s_fee_pct / 100.0), 2)
        exit_fee_inr = round(exit_fee_long + exit_fee_short, 2)

        pos["fees_paid_inr"] = round(pos["fees_paid_inr"] + exit_fee_inr, 2)
        pos["est_exit_fee_inr"] = exit_fee_inr
        pos["net_pnl_inr"] = round(pos["funding_collected_inr"] + pos["basis_pnl_inr"] - pos["fees_paid_inr"], 2)
        pos["roi_pct"] = round((pos["net_pnl_inr"] / pos["margin_total_inr"]) * 100.0, 2)

        now_ts = time.time()
        now_ist = ist_now()
        pos.setdefault("history", []).append({
            "ts": now_ist.strftime("%H:%M"),
            "ts_full": now_ist.strftime("%d-%b %H:%M"),
            "ts_epoch": int(now_ts),
            "net_pnl_inr": pos["net_pnl_inr"],
            "funding_inr": pos["funding_collected_inr"],
            "basis_inr": pos["basis_pnl_inr"],
        })

        # Return margin + leg-specific net P&L (fallback to 50/50 if migrated)
        long_net = safe_float(pos.get("long_funding_inr"), pos["funding_collected_inr"] / 2.0) + safe_float(pos.get("long_basis_inr"), pos["basis_pnl_inr"] / 2.0) - (safe_float(pos.get("entry_fee_long_inr"), exit_fee_long) + exit_fee_long)
        short_net = safe_float(pos.get("short_funding_inr"), pos["funding_collected_inr"] / 2.0) + safe_float(pos.get("short_basis_inr"), pos["basis_pnl_inr"] / 2.0) - (safe_float(pos.get("entry_fee_short_inr"), exit_fee_short) + exit_fee_short)
        if pos.get("long_ex") == "Delta":
            self.delta_cash_inr = round(max(0.0, self.delta_cash_inr + pos["margin_delta_inr"] + long_net), 2)
            self.bybit_cash_inr = round(max(0.0, self.bybit_cash_inr + pos["margin_bybit_inr"] + short_net), 2)
        else:
            self.bybit_cash_inr = round(max(0.0, self.bybit_cash_inr + pos["margin_bybit_inr"] + long_net), 2)
            self.delta_cash_inr = round(max(0.0, self.delta_cash_inr + pos["margin_delta_inr"] + short_net), 2)

        closed = {
            **pos,
            "close_reason": reason,
            "closed_at": ist_str(),
        }
        self.closed_trades.insert(0, closed)
        if len(self.closed_trades) > 500:
            self.closed_trades = self.closed_trades[:500]
        self._record_equity_point_locked()
        self._save_locked()
        return closed

    def close_by_id(self, trade_id: str, reason: str = "MANUAL_CLOSE") -> Optional[Dict[str, Any]]:
        with self.lock:
            for i, p in enumerate(self.open_positions):
                if p["id"] == trade_id:
                    return self._close_position_locked(i, reason)
        return None

    def _total_equity_locked(self) -> float:
        locked_margin = sum(p["margin_total_inr"] for p in self.open_positions)
        unrealized = sum(p["net_pnl_inr"] for p in self.open_positions)
        return round(self.delta_cash_inr + self.bybit_cash_inr + locked_margin + unrealized, 2)

    def tick(self, scan_data: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        if scan_data is None:
            scan_data = get_funding_scan(top_n=50, bg_interval=5)
        rows = scan_data.get("rows") or []
        by_coin = {r["coin"]: r for r in rows}

        now_ts = time.time()
        now_ist = ist_now()

        with self.lock:
            record_graph = (now_ts - self.last_graph_ts) >= 300.0
            to_close: List[tuple] = []
            any_settled = False

            for i, pos in enumerate(self.open_positions):
                live = by_coin.get(pos["coin"])
                settled_now = False
                if live:
                    cur_long = live["long_bid"] if live["long_ex"] == pos["long_ex"] else live["short_bid"]
                    cur_short = live["short_ask"] if live["short_ex"] == pos["short_ex"] else live["long_ask"]
                    pos["cur_long_price"] = cur_long
                    pos["cur_short_price"] = cur_short

                    if live["long_ex"] == pos["long_ex"]:
                        pos["cur_spread_8h"] = live["net_8h"]
                    else:
                        pos["cur_spread_8h"] = round(-live["net_8h"], 4)

                    long_rate_pct = live["delta_fr"] if pos["long_ex"] == "Delta" else live["bybit_fr"]
                    short_rate_pct = live["bybit_fr"] if pos["short_ex"] != "Delta" else live["delta_fr"]
                    n_long_inr = safe_float(pos.get("notional_long_inr"), pos["notional_inr"])
                    n_short_inr = safe_float(pos.get("notional_short_inr"), pos["notional_inr"])

                    if now_ts >= pos["next_long_settle_ts"]:
                        payout = round(n_long_inr * (-long_rate_pct / 100.0), 2)
                        pos["long_funding_inr"] = round(safe_float(pos.get("long_funding_inr"), 0.0) + payout, 2)
                        pos["funding_collected_inr"] = round(pos["funding_collected_inr"] + payout, 2)
                        pos["next_long_settle_ts"] = now_ts + (pos["long_iv"] * 3600.0)
                        pos["settlements"] += 1
                        pos.setdefault("settlement_log", []).append({
                            "ts": now_ist.strftime("%d-%b %H:%M:%S IST"),
                            "ts_epoch": int(now_ts),
                            "leg": "LONG",
                            "exchange": pos["long_ex"],
                            "rate_pct": round(long_rate_pct, 4),
                            "payout_inr": payout,
                        })
                        if len(pos["settlement_log"]) > 500:
                            pos["settlement_log"] = pos["settlement_log"][-500:]
                        settled_now = True
                        any_settled = True

                    if now_ts >= pos["next_short_settle_ts"]:
                        payout = round(n_short_inr * (short_rate_pct / 100.0), 2)
                        pos["short_funding_inr"] = round(safe_float(pos.get("short_funding_inr"), 0.0) + payout, 2)
                        pos["funding_collected_inr"] = round(pos["funding_collected_inr"] + payout, 2)
                        pos["next_short_settle_ts"] = now_ts + (pos["short_iv"] * 3600.0)
                        pos["settlements"] += 1
                        pos.setdefault("settlement_log", []).append({
                            "ts": now_ist.strftime("%d-%b %H:%M:%S IST"),
                            "ts_epoch": int(now_ts),
                            "leg": "SHORT",
                            "exchange": pos["short_ex"],
                            "rate_pct": round(short_rate_pct, 4),
                            "payout_inr": payout,
                        })
                        if len(pos["settlement_log"]) > 500:
                            pos["settlement_log"] = pos["settlement_log"][-500:]
                        settled_now = True
                        any_settled = True

                    long_ret = (cur_long - pos["entry_long_price"]) / pos["entry_long_price"] if pos["entry_long_price"] > 0 else 0.0
                    short_ret = (pos["entry_short_price"] - cur_short) / pos["entry_short_price"] if pos["entry_short_price"] > 0 else 0.0
                    pos["long_basis_inr"] = round(n_long_inr * long_ret, 2)
                    pos["short_basis_inr"] = round(n_short_inr * short_ret, 2)
                    pos["basis_pnl_inr"] = round(pos["long_basis_inr"] + pos["short_basis_inr"], 2)

                    pos["net_pnl_inr"] = round(pos["funding_collected_inr"] + pos["basis_pnl_inr"] - pos["fees_paid_inr"], 2)
                    pos["roi_pct"] = round((pos["net_pnl_inr"] / pos["margin_total_inr"]) * 100.0, 2)
                    _compute_liq_metrics(pos)

                    if pos["strategy_key"] == "SNIPER" and settled_now and pos["settlements"] >= 1:
                        to_close.append((i, "SNIPER_POST_SETTLEMENT"))
                        continue

                    if self.config.get("flip_exit_enabled") and pos["cur_spread_8h"] < -0.02 and (now_ts - pos["opened_ts"]) > 120:
                        to_close.append((i, "SPREAD_FLIP_GUARD"))
                        continue

                    move_pct = max(abs(long_ret), abs(short_ret)) * 100.0
                    liq_threshold = (100.0 / pos["leverage"]) * (float(self.config.get("liq_guard_pct", 75.0)) / 100.0)
                    if move_pct >= liq_threshold:
                        to_close.append((i, "LIQUIDATION_GUARD"))
                        continue

                if record_graph or settled_now:
                    hist = pos.setdefault("history", [])
                    hist.append({
                        "ts": now_ist.strftime("%H:%M"),
                        "ts_full": now_ist.strftime("%d-%b %H:%M"),
                        "ts_epoch": int(now_ts),
                        "net_pnl_inr": pos["net_pnl_inr"],
                        "funding_inr": pos["funding_collected_inr"],
                        "basis_inr": pos["basis_pnl_inr"],
                    })

            for idx, reason in reversed(to_close):
                self._close_position_locked(idx, reason)

            if self.algo_enabled:
                open_coins = {p["coin"] for p in self.open_positions}
                for sk, strat in self.strategies.items():
                    if not strat.get("enabled"):
                        continue
                    active_for_strat = sum(1 for p in self.open_positions if p["strategy_key"] == sk)
                    if active_for_strat >= int(strat.get("max_trades", 2)):
                        continue

                    for r in rows:
                        if active_for_strat >= int(strat.get("max_trades", 2)):
                            break
                        if r["coin"] in open_coins:
                            continue
                        if r["min_vol_24h"] < float(strat.get("min_vol_usd", 0)):
                            continue
                        max_slip = float(self.config.get("max_spread_slip_pct", 0.25))
                        if safe_float(r.get("max_spread_slip_pct"), 0.0) > max_slip:
                            continue
                        if r["net_8h"] < float(strat.get("min_spread_8h", 0.05)):
                            continue

                        if sk == "SNIPER":
                            if r["next_sec"] > int(strat.get("entry_window_sec", 300)):
                                continue
                        elif sk == "BASIS_ADJUSTED":
                            if r["basis_pct"] < float(strat.get("min_basis_pct", 0.05)):
                                continue
                        elif sk == "FAST_COMPOUND":
                            max_iv = int(strat.get("max_interval_hr", 4))
                            if min(r["long_iv"], r["short_iv"]) > max_iv:
                                continue

                        opened = self._open_trade_locked(
                            row=r,
                            strategy_key=sk,
                            strategy_name=strat["name"],
                            leverage=float(strat.get("leverage", 3.0)),
                            alloc_pct=float(strat.get("alloc_pct", 15.0)),
                            fee_mode=strat.get("fee_mode", "MAKER"),
                            source_mode="AUTO",
                        )
                        if opened:
                            open_coins.add(r["coin"])
                            active_for_strat += 1

            if record_graph or any_settled or not self.equity_history:
                self.last_graph_ts = now_ts
                self._record_equity_point_locked()

            self._save_locked()

        return self.snapshot()

    def _strategy_performance_locked(self) -> List[Dict[str, Any]]:
        stats: Dict[str, Dict[str, Any]] = {}
        for sk, sv in self.strategies.items():
            stats[sk] = {
                "strategy_key": sk,
                "strategy_name": sv["name"],
                "enabled": sv["enabled"],
                "open_count": 0,
                "closed_count": 0,
                "wins": 0,
                "funding_inr": 0.0,
                "net_pnl_inr": 0.0,
            }
        for p in self.open_positions:
            sk = p.get("strategy_key", "MANUAL")
            st = stats.setdefault(sk, {"strategy_key": sk, "strategy_name": p.get("strategy_name", sk), "enabled": True, "open_count": 0, "closed_count": 0, "wins": 0, "funding_inr": 0.0, "net_pnl_inr": 0.0})
            st["open_count"] += 1
            st["funding_inr"] = round(st["funding_inr"] + p["funding_collected_inr"], 2)
            st["net_pnl_inr"] = round(st["net_pnl_inr"] + p["net_pnl_inr"], 2)
        for t in self.closed_trades:
            sk = t.get("strategy_key", "MANUAL")
            st = stats.setdefault(sk, {"strategy_key": sk, "strategy_name": t.get("strategy_name", sk), "enabled": True, "open_count": 0, "closed_count": 0, "wins": 0, "funding_inr": 0.0, "net_pnl_inr": 0.0})
            st["closed_count"] += 1
            if t["net_pnl_inr"] >= 0:
                st["wins"] += 1
            st["funding_inr"] = round(st["funding_inr"] + t["funding_collected_inr"], 2)
            st["net_pnl_inr"] = round(st["net_pnl_inr"] + t["net_pnl_inr"], 2)
        out = []
        for v in stats.values():
            v["win_rate_pct"] = round((v["wins"] / v["closed_count"]) * 100.0, 1) if v["closed_count"] > 0 else 0.0
            out.append(v)
        return out

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            locked_margin = round(sum(p["margin_total_inr"] for p in self.open_positions), 2)
            unrealized = round(sum(p["net_pnl_inr"] for p in self.open_positions), 2)
            realized = round(sum(t["net_pnl_inr"] for t in self.closed_trades), 2)
            total_funding = round(
                sum(p["funding_collected_inr"] for p in self.open_positions)
                + sum(t["funding_collected_inr"] for t in self.closed_trades),
                2,
            )
            total_eq = round(self.delta_cash_inr + self.bybit_cash_inr + locked_margin + unrealized, 2)
            roi_pct = round(((total_eq - self.starting_capital_inr) / self.starting_capital_inr) * 100.0, 2) if self.starting_capital_inr > 0 else 0.0

            return {
                "timestamp": ist_str(),
                "algo_enabled": self.algo_enabled,
                "starting_capital_inr": self.starting_capital_inr,
                "delta_cash_inr": self.delta_cash_inr,
                "bybit_cash_inr": self.bybit_cash_inr,
                "locked_margin_inr": locked_margin,
                "total_funding_inr": total_funding,
                "unrealized_pnl_inr": unrealized,
                "realized_pnl_inr": realized,
                "total_equity_inr": total_eq,
                "total_roi_pct": roi_pct,
                "config": dict(self.config),
                "strategies": {k: dict(v) for k, v in self.strategies.items()},
                "strategy_performance": self._strategy_performance_locked(),
                "open_positions": list(self.open_positions),
                "closed_trades": list(self.closed_trades),
                "equity_history": list(self.equity_history),
            }

    def export_csv(self) -> str:
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow([
            "Status", "ID", "Coin", "Strategy", "Direction", "Leverage", "Margin (INR)",
            "Settlements", "Funding (INR)", "Basis (INR)", "Fees (INR)", "Net P&L (INR)", "ROI %",
            "Opened At", "Closed At", "Reason",
        ])
        with self.lock:
            for p in self.open_positions:
                writer.writerow([
                    "OPEN", p["id"], p["coin"], p["strategy_name"], f"LONG {p['long_ex']} / SHORT {p['short_ex']}",
                    p["leverage"], p["margin_total_inr"], p["settlements"], p["funding_collected_inr"],
                    p["basis_pnl_inr"], p["fees_paid_inr"], p["net_pnl_inr"], p["roi_pct"],
                    p["opened_at"], "", "",
                ])
            for t in self.closed_trades:
                writer.writerow([
                    "CLOSED", t["id"], t["coin"], t["strategy_name"], f"LONG {t['long_ex']} / SHORT {t['short_ex']}",
                    t["leverage"], t["margin_total_inr"], t["settlements"], t["funding_collected_inr"],
                    t["basis_pnl_inr"], t["fees_paid_inr"], t["net_pnl_inr"], t["roi_pct"],
                    t["opened_at"], t["closed_at"], t["close_reason"],
                ])
        return buf.getvalue()


FUNDING_PAPER_ENGINE = FundingPaperEngine()
