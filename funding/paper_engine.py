"""
Funding Rate Paper Trading Engine:
- ₹10,00,000 default capital (₹5L Delta @ ₹85 + ₹5L Bybit @ ₹102)
- + Add Virtual Money without resetting trades
- 4 configurable strategies with individual ON/OFF toggles & parameters
- Strategy Name tracked on every open & closed trade
- 1h / 4h / 8h funding settlement simulator + flip-guard auto-exit
- 5-min Portfolio Equity & Funding Curve + Strategy Performance Comparison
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

DEFAULT_STRATEGIES: Dict[str, Dict[str, Any]] = {
    "SNIPER": {
        "name": "Sniper (Quick Exit)",
        "enabled": True,
        "description": "Enters 5s–300s before funding settlement on extreme spreads, collects payout, and exits right after.",
        "risk_note": "High leverage amplifies basis/slippage risk on exit. Keep leverage ≤ 8x on altcoins.",
        "min_spread_8h": 0.50,
        "leverage": 5.0,
        "max_trades": 2,
        "alloc_pct": 15.0,
        "entry_window_sec": 300,
        "min_vol_usd": 1000000.0,
        "fee_mode": "TAKER",
    },
    "LONG_TERM_CARRY": {
        "name": "Long-Term Carry",
        "enabled": True,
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
        "enabled": True,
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
        }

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

            self.open_positions: List[Dict[str, Any]] = saved.get("open_positions") or []
            self.closed_trades: List[Dict[str, Any]] = saved.get("closed_trades") or []
            self.equity_history: List[Dict[str, Any]] = saved.get("equity_history") or []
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
                "equity_history": self.equity_history[-400:],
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
            for k in ("delta_rate", "bybit_rate", "liq_guard_pct"):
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

        notional_delta_usd = (margin_per_leg_inr * lev) / d_rate
        notional_bybit_usd = (margin_per_leg_inr * lev) / b_rate
        notional_usd = round(min(notional_delta_usd, notional_bybit_usd), 2)
        notional_inr = round(notional_usd * ((d_rate + b_rate) / 2.0), 2)

        rt_fee_pct = TAKER_ROUND_TRIP_PCT if fee_mode.upper() == "TAKER" else MAKER_ROUND_TRIP_PCT
        entry_fee_inr = round(notional_inr * (rt_fee_pct / 200.0), 2)

        self.delta_cash_inr = round(self.delta_cash_inr - margin_per_leg_inr, 2)
        self.bybit_cash_inr = round(self.bybit_cash_inr - margin_per_leg_inr, 2)

        now_ts = time.time()
        pos = {
            "id": str(uuid.uuid4())[:8],
            "coin": row["coin"],
            "strategy_key": strategy_key,
            "strategy_name": strategy_name,
            "source_mode": source_mode,
            "long_ex": row["long_ex"],
            "short_ex": row["short_ex"],
            "long_symbol": row["long_symbol"],
            "short_symbol": row["short_symbol"],
            "leverage": lev,
            "fee_mode": fee_mode.upper(),
            "margin_delta_inr": margin_per_leg_inr,
            "margin_bybit_inr": margin_per_leg_inr,
            "margin_total_inr": round(margin_per_leg_inr * 2.0, 2),
            "notional_usd": notional_usd,
            "notional_inr": notional_inr,
            "entry_long_price": row["long_ask"],
            "entry_short_price": row["short_bid"],
            "cur_long_price": row["long_ask"],
            "cur_short_price": row["short_bid"],
            "entry_spread_8h": row["net_8h"],
            "cur_spread_8h": row["net_8h"],
            "entry_basis_pct": row["basis_pct"],
            "long_iv": row["long_iv"],
            "short_iv": row["short_iv"],
            "next_long_settle_ts": now_ts + min(row["next_sec"], row["long_iv"] * 3600),
            "next_short_settle_ts": now_ts + min(row["next_sec"], row["short_iv"] * 3600),
            "settlements": 0,
            "funding_collected_inr": 0.0,
            "basis_pnl_inr": 0.0,
            "fees_paid_inr": entry_fee_inr,
            "net_pnl_inr": round(-entry_fee_inr, 2),
            "roi_pct": round((-entry_fee_inr / (margin_per_leg_inr * 2.0)) * 100.0, 2),
            "opened_at": ist_str(),
            "opened_ts": now_ts,
            "history": [
                {
                    "ts": ist_now().strftime("%H:%M"),
                    "net_pnl_inr": round(-entry_fee_inr, 2),
                    "funding_inr": 0.0,
                    "basis_inr": 0.0,
                }
            ],
        }
        self.open_positions.append(pos)
        self._save_locked()
        return pos

    def open_manual(self, row: Dict[str, Any], strategy_key: str = "MANUAL", leverage: float = 3.0, alloc_pct: float = 15.0) -> Optional[Dict[str, Any]]:
        with self.lock:
            strat = self.strategies.get(strategy_key)
            sname = strat["name"] if strat else "Manual Trade"
            fmode = strat["fee_mode"] if strat else "MAKER"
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
        rt_fee_pct = TAKER_ROUND_TRIP_PCT if pos["fee_mode"] == "TAKER" else MAKER_ROUND_TRIP_PCT
        exit_fee_inr = round(pos["notional_inr"] * (rt_fee_pct / 200.0), 2)
        pos["fees_paid_inr"] = round(pos["fees_paid_inr"] + exit_fee_inr, 2)
        pos["net_pnl_inr"] = round(pos["funding_collected_inr"] + pos["basis_pnl_inr"] - pos["fees_paid_inr"], 2)
        pos["roi_pct"] = round((pos["net_pnl_inr"] / pos["margin_total_inr"]) * 100.0, 2)

        # Return margin + half net P&L to each leg
        pnl_half = pos["net_pnl_inr"] / 2.0
        self.delta_cash_inr = round(max(0.0, self.delta_cash_inr + pos["margin_delta_inr"] + pnl_half), 2)
        self.bybit_cash_inr = round(max(0.0, self.bybit_cash_inr + pos["margin_bybit_inr"] + pnl_half), 2)

        closed = {
            **pos,
            "close_reason": reason,
            "closed_at": ist_str(),
        }
        self.closed_trades.insert(0, closed)
        if len(self.closed_trades) > 300:
            self.closed_trades = self.closed_trades[:300]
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

            for i, pos in enumerate(self.open_positions):
                live = by_coin.get(pos["coin"])
                if live:
                    cur_long = live["long_bid"] if live["long_ex"] == pos["long_ex"] else live["short_bid"]
                    cur_short = live["short_ask"] if live["short_ex"] == pos["short_ex"] else live["long_ask"]
                    pos["cur_long_price"] = cur_long
                    pos["cur_short_price"] = cur_short

                    # Match current 8h spread in the SAME trade direction
                    if live["long_ex"] == pos["long_ex"]:
                        pos["cur_spread_8h"] = live["net_8h"]
                    else:
                        pos["cur_spread_8h"] = round(-live["net_8h"], 4)

                    # Simulate Funding Settlements
                    long_rate_pct = live["delta_fr"] if pos["long_ex"] == "Delta" else live["bybit_fr"]
                    short_rate_pct = live["bybit_fr"] if pos["short_ex"] == "Bybit" else live["delta_fr"]

                    settled_now = False
                    if now_ts >= pos["next_long_settle_ts"]:
                        # Long pays positive funding, receives negative funding
                        payout = pos["notional_inr"] * (-long_rate_pct / 100.0)
                        pos["funding_collected_inr"] = round(pos["funding_collected_inr"] + payout, 2)
                        pos["next_long_settle_ts"] = now_ts + (pos["long_iv"] * 3600.0)
                        pos["settlements"] += 1
                        settled_now = True
                    if now_ts >= pos["next_short_settle_ts"]:
                        # Short receives positive funding, pays negative funding
                        payout = pos["notional_inr"] * (short_rate_pct / 100.0)
                        pos["funding_collected_inr"] = round(pos["funding_collected_inr"] + payout, 2)
                        pos["next_short_settle_ts"] = now_ts + (pos["short_iv"] * 3600.0)
                        pos["settlements"] += 1
                        settled_now = True

                    # Basis P&L = (cur_long - entry_long)/entry_long + (entry_short - cur_short)/entry_short
                    long_ret = (cur_long - pos["entry_long_price"]) / pos["entry_long_price"] if pos["entry_long_price"] > 0 else 0.0
                    short_ret = (pos["entry_short_price"] - cur_short) / pos["entry_short_price"] if pos["entry_short_price"] > 0 else 0.0
                    pos["basis_pnl_inr"] = round(pos["notional_inr"] * (long_ret + short_ret), 2)

                    pos["net_pnl_inr"] = round(pos["funding_collected_inr"] + pos["basis_pnl_inr"] - pos["fees_paid_inr"], 2)
                    pos["roi_pct"] = round((pos["net_pnl_inr"] / pos["margin_total_inr"]) * 100.0, 2)

                    # Sniper quick exit after collecting settlement
                    if pos["strategy_key"] == "SNIPER" and settled_now and pos["settlements"] >= 1:
                        to_close.append((i, "SNIPER_POST_SETTLEMENT"))
                        continue

                    # Flip guard exit for non-sniper strategies
                    if self.config.get("flip_exit_enabled") and pos["cur_spread_8h"] < -0.02 and (now_ts - pos["opened_ts"]) > 120:
                        to_close.append((i, "SPREAD_FLIP_GUARD"))
                        continue

                    # Liquidation / price-move guard
                    move_pct = max(abs(long_ret), abs(short_ret)) * 100.0
                    liq_threshold = (100.0 / pos["leverage"]) * (float(self.config.get("liq_guard_pct", 75.0)) / 100.0)
                    if move_pct >= liq_threshold:
                        to_close.append((i, "LIQUIDATION_GUARD"))
                        continue

                if record_graph:
                    hist = pos.setdefault("history", [])
                    hist.append({
                        "ts": now_ist.strftime("%H:%M"),
                        "net_pnl_inr": pos["net_pnl_inr"],
                        "funding_inr": pos["funding_collected_inr"],
                        "basis_inr": pos["basis_pnl_inr"],
                    })
                    if len(hist) > 288:
                        pos["history"] = hist[-288:]

            for idx, reason in reversed(to_close):
                self._close_position_locked(idx, reason)

            # Auto-Entry across enabled strategies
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

            if record_graph or not self.equity_history:
                self.last_graph_ts = now_ts
                eq = self._total_equity_locked()
                total_funding = round(
                    sum(p["funding_collected_inr"] for p in self.open_positions)
                    + sum(t["funding_collected_inr"] for t in self.closed_trades),
                    2,
                )
                self.equity_history.append({
                    "ts": now_ist.strftime("%H:%M"),
                    "equity_inr": eq,
                    "funding_inr": total_funding,
                    "net_pnl_inr": round(eq - self.starting_capital_inr, 2),
                })
                if len(self.equity_history) > 288:
                    self.equity_history = self.equity_history[-288:]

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
                "win_rate_pct": 0.0,
            }
        for p in self.open_positions:
            sk = p.get("strategy_key", "MANUAL")
            if sk not in stats:
                stats[sk] = {
                    "strategy_key": sk,
                    "strategy_name": p.get("strategy_name", sk),
                    "enabled": True,
                    "open_count": 0,
                    "closed_count": 0,
                    "wins": 0,
                    "funding_inr": 0.0,
                    "net_pnl_inr": 0.0,
                    "win_rate_pct": 0.0,
                }
            stats[sk]["open_count"] += 1
            stats[sk]["funding_inr"] = round(stats[sk]["funding_inr"] + p["funding_collected_inr"], 2)
            stats[sk]["net_pnl_inr"] = round(stats[sk]["net_pnl_inr"] + p["net_pnl_inr"], 2)

        for t in self.closed_trades:
            sk = t.get("strategy_key", "MANUAL")
            if sk not in stats:
                stats[sk] = {
                    "strategy_key": sk,
                    "strategy_name": t.get("strategy_name", sk),
                    "enabled": True,
                    "open_count": 0,
                    "closed_count": 0,
                    "wins": 0,
                    "funding_inr": 0.0,
                    "net_pnl_inr": 0.0,
                    "win_rate_pct": 0.0,
                }
            stats[sk]["closed_count"] += 1
            if t["net_pnl_inr"] > 0:
                stats[sk]["wins"] += 1
            stats[sk]["funding_inr"] = round(stats[sk]["funding_inr"] + t["funding_collected_inr"], 2)
            stats[sk]["net_pnl_inr"] = round(stats[sk]["net_pnl_inr"] + t["net_pnl_inr"], 2)

        for s in stats.values():
            if s["closed_count"] > 0:
                s["win_rate_pct"] = round((s["wins"] / s["closed_count"]) * 100.0, 1)
        return list(stats.values())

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
                "unrealized_pnl_inr": unrealized,
                "realized_pnl_inr": realized,
                "total_funding_inr": total_funding,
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
            "Status", "ID", "Coin", "Strategy", "Long Ex", "Short Ex", "Lev",
            "Margin (INR)", "Settlements", "Funding (INR)", "Basis P&L (INR)", "Fees (INR)", "Net P&L (INR)", "ROI %",
            "Opened At", "Closed At", "Reason",
        ])
        with self.lock:
            for p in self.open_positions:
                writer.writerow([
                    "OPEN", p["id"], p["coin"], p["strategy_name"], p["long_ex"], p["short_ex"], p["leverage"],
                    p["margin_total_inr"], p["settlements"], p["funding_collected_inr"], p["basis_pnl_inr"], p["fees_paid_inr"], p["net_pnl_inr"], p["roi_pct"],
                    p["opened_at"], "", "",
                ])
            for t in self.closed_trades:
                writer.writerow([
                    "CLOSED", t["id"], t["coin"], t["strategy_name"], t["long_ex"], t["short_ex"], t["leverage"],
                    t["margin_total_inr"], t["settlements"], t["funding_collected_inr"], t["basis_pnl_inr"], t["fees_paid_inr"], t["net_pnl_inr"], t["roi_pct"],
                    t["opened_at"], t["closed_at"], t["close_reason"],
                ])
        return buf.getvalue()


FUNDING_PAPER_ENGINE = FundingPaperEngine()
