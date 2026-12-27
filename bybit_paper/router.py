"""
FastAPI Router for Bybit Realistic Paper Trading & Automated Algo Control Center (`/bybit-paper`).
"""

import asyncio
import os
from typing import Any, Dict, Optional

from fastapi import APIRouter, Body, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse

from bybit_paper.account_ledger import PaperAccountLedger
from bybit_paper.algo.algo_manager import AlgoManager
from bybit_paper.algo.backup_service import LedgerBackupService
from bybit_paper.algo.strategy_registry import list_strategies
from bybit_paper.analytics import (
    build_bt_vs_fwd_comparison,
    compute_algo_performance,
    compute_performance_dashboard,
)
from bybit_paper.execution_engine import PaperExecutionEngine
from bybit_paper.market_adapter import BybitMarketAdapter
from bybit_paper.risk_math import estimate_order_preview, risk_size_calculator
from bybit_paper.strategy_runner import ForwardStrategyRunner

router = APIRouter()
TEMPLATES_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "templates")

# Singleton runtime instances (strictly air-gapped from live_vault.py; DB stored OUTSIDE Git!)
PAPER_LEDGER = PaperAccountLedger()
BYBIT_MARKET = BybitMarketAdapter()
PAPER_ENGINE = PaperExecutionEngine(PAPER_LEDGER, BYBIT_MARKET)
BACKUP_SERVICE = LedgerBackupService(PAPER_LEDGER.db_path)
ALGO_MANAGER = AlgoManager(PAPER_LEDGER, BYBIT_MARKET, PAPER_ENGINE, backup_service=BACKUP_SERVICE)
STRATEGY_RUNNER = ForwardStrategyRunner(PAPER_LEDGER, BYBIT_MARKET, PAPER_ENGINE)


def _ensure_started():
    BYBIT_MARKET.start()
    ALGO_MANAGER.start_background_services()


@router.on_event("startup")
def _startup_paper_feed():
    _ensure_started()


@router.get("/bybit-paper", response_class=HTMLResponse)
def bybit_paper_page() -> HTMLResponse:
    _ensure_started()
    path = os.path.join(TEMPLATES_DIR, "bybit_paper.html")
    with open(path, "r", encoding="utf-8") as fh:
        return HTMLResponse(fh.read())


def _build_algo_dashboard_payload() -> Dict[str, Any]:
    acct = PAPER_ENGINE.get_account_summary()
    perf = compute_performance_dashboard(PAPER_LEDGER, PAPER_ENGINE)
    algos = PAPER_LEDGER.get_algo_configs()
    prs = PAPER_LEDGER.get_portfolio_risk_state()

    cards = []
    running_cnt = paused_cnt = stopped_cnt = 0
    total_signals = total_algo_trades = 0
    for a in algos:
        st = a["status"]
        if st == "RUNNING":
            running_cnt += 1
        elif st == "PAUSED":
            paused_cnt += 1
        else:
            stopped_cnt += 1
        total_signals += int(a.get("signals_count") or 0)
        ap = compute_algo_performance(PAPER_LEDGER, PAPER_ENGINE, a["algo_id"])
        s = ap["summary"]
        total_algo_trades += int(s["total_trades"])
        cards.append({
            **a,
            "metrics": s,
            "open_positions": ap["open_positions"],
        })

    running_algos = [a for a in algos if a["status"] == "RUNNING"]
    return {
        "kpis": {
            "total_algos": len(algos),
            "running_algos": running_cnt,
            "paused_algos": paused_cnt,
            "stopped_algos": stopped_cnt,
            "total_signals": total_signals,
            "total_executed_trades": total_algo_trades,
            "open_positions": len(acct.get("positions") or []),
            "today_realized_pnl": perf["summary"]["daily_pnl"],
            "today_unrealized_pnl": acct["unrealized_pnl"],
            "total_net_pnl": perf["summary"]["net_pnl"],
            "win_rate_pct": perf["summary"]["win_rate_pct"],
            "profit_factor": perf["summary"]["profit_factor"],
            "max_drawdown_pct": perf["summary"]["max_drawdown_pct"],
            "equity": acct["equity"],
        },
        "portfolio_risk": prs,
        "cards": cards,
        "available_strategies": list_strategies(),
        "scanner": ALGO_MANAGER.scanner.get_scanner_overview(running_algos),
        "events": PAPER_LEDGER.get_algo_events(limit=120),
        "presets": PAPER_LEDGER.get_presets(),
        "bt_vs_fwd": build_bt_vs_fwd_comparison(PAPER_LEDGER, PAPER_ENGINE),
        "backup": BACKUP_SERVICE.list_backups(),
    }


@router.get("/api/bybit-paper/state")
def paper_state(symbol: str = Query("BTCUSDT")) -> JSONResponse:
    _ensure_started()
    sym = symbol.upper()
    return JSONResponse({
        "health": BYBIT_MARKET.get_health(),
        "watchlist": BYBIT_MARKET.get_watchlist_snapshot(),
        "favorites": PAPER_LEDGER.get_favorites(),
        "market": BYBIT_MARKET.get_symbol_snapshot(sym, depth=18),
        "account": PAPER_ENGINE.get_account_summary(),
        "open_orders": PAPER_LEDGER.get_open_orders(),
        "order_history": PAPER_LEDGER.get_order_history(limit=120),
        "executions": PAPER_LEDGER.get_executions(limit=150),
        "funding_history": PAPER_LEDGER.get_funding_history(limit=100),
        "ledger": PAPER_LEDGER.get_ledger_entries(limit=100),
        "bots": STRATEGY_RUNNER.get_status(),
        "db_path": PAPER_LEDGER.db_path,
    })


@router.get("/api/bybit-paper/klines")
def paper_klines(
    symbol: str = Query("BTCUSDT"),
    tf_min: int = Query(15),
    limit: int = Query(300),
) -> JSONResponse:
    _ensure_started()
    bars = BYBIT_MARKET.fetch_klines_rest(symbol.upper(), tf_min=tf_min, limit=limit)
    return JSONResponse({"symbol": symbol.upper(), "tf_min": tf_min, "candles": bars})


@router.post("/api/bybit-paper/order/preview")
def paper_order_preview(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    _ensure_started()
    try:
        sym = str(payload.get("symbol") or "BTCUSDT").upper()
        side = str(payload.get("side") or "LONG").upper()
        if side == "BUY":
            side = "LONG"
        elif side == "SELL":
            side = "SHORT"
        acc = PAPER_LEDGER.get_account()
        snap = BYBIT_MARKET.get_symbol_snapshot(sym, depth=3)
        px = float(payload.get("price") or 0.0)
        if px <= 0:
            px = snap["best_ask"] if side == "LONG" else snap["best_bid"]
            if px <= 0:
                px = float((snap.get("ticker") or {}).get("last_price") or 0.0)
        if px <= 0:
            return JSONResponse(status_code=400, content={"detail": f"Waiting for live price on {sym}."})
        res = estimate_order_preview(
            symbol=sym, side=side, order_type=str(payload.get("order_type") or "MARKET"),
            qty=float(payload.get("qty") or 0.0), price=px,
            leverage=float(payload.get("leverage") or 10.0),
            margin_mode=str(payload.get("margin_mode") or "ISOLATED"),
            sl_price=float(payload["sl_price"]) if payload.get("sl_price") not in (None, "", 0, "0") else None,
            tp_price=float(payload["tp_price"]) if payload.get("tp_price") not in (None, "", 0, "0") else None,
            maker_rate=acc["maker_fee_rate"], taker_rate=acc["taker_fee_rate"],
            spec_registry=BYBIT_MARKET.specs,
        )
        return JSONResponse(res)
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/order")
def paper_place_order(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    _ensure_started()
    try:
        res = PAPER_ENGINE.place_order(payload)
        return JSONResponse({"order": res, "account": PAPER_ENGINE.get_account_summary()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/order/{order_id}/modify")
def paper_modify_order(order_id: str, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        res = PAPER_ENGINE.modify_order(order_id, payload)
        return JSONResponse({"order": res, "open_orders": PAPER_LEDGER.get_open_orders()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/order/{order_id}/cancel")
def paper_cancel_order(order_id: str) -> JSONResponse:
    try:
        res = PAPER_ENGINE.cancel_order(order_id)
        return JSONResponse({"order": res, "open_orders": PAPER_LEDGER.get_open_orders()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/orders/cancel-all")
def paper_cancel_all(payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    n = PAPER_ENGINE.cancel_all_orders(symbol=payload.get("symbol"), algo_id=payload.get("algo_id"))
    return JSONResponse({"cancelled": n, "open_orders": PAPER_LEDGER.get_open_orders()})


@router.post("/api/bybit-paper/position/close")
def paper_close_position(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        sym = str(payload.get("symbol") or "").upper()
        aid = str(payload.get("algo_id") or "MANUAL")
        qty = float(payload["qty"]) if payload.get("qty") not in (None, "", 0, "0") else None
        res = PAPER_ENGINE.close_position_market(sym, qty=qty, algo_id=aid, note=str(payload.get("note") or "Manual Market Close"))
        return JSONResponse({"order": res, "account": PAPER_ENGINE.get_account_summary()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/position/tpsl")
def paper_position_tpsl(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        sym = str(payload.get("symbol") or "").upper()
        aid = str(payload.get("algo_id") or "MANUAL")
        sl = float(payload["sl_price"]) if payload.get("sl_price") not in (None, "", 0, "0") else None
        tp = float(payload["tp_price"]) if payload.get("tp_price") not in (None, "", 0, "0") else None
        tr = float(payload["trail_callback_pct"]) if payload.get("trail_callback_pct") not in (None, "", 0, "0") else None
        pos = PAPER_ENGINE.update_position_tpsl(sym, sl_price=sl, tp_price=tp, trail_callback_pct=tr, algo_id=aid)
        return JSONResponse({"position": pos, "account": PAPER_ENGINE.get_account_summary()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/position/margin")
def paper_position_margin(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        sym = str(payload.get("symbol") or "").upper()
        aid = str(payload.get("algo_id") or "MANUAL")
        delta = float(payload.get("delta_usdt") or 0.0)
        pos = PAPER_ENGINE.adjust_isolated_margin(sym, delta, algo_id=aid)
        return JSONResponse({"position": pos, "account": PAPER_ENGINE.get_account_summary()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/account/deposit")
def paper_deposit(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        amt = float(payload.get("amount") or 0.0)
        PAPER_LEDGER.deposit_funds(amt, note=str(payload.get("note") or "Virtual deposit (PAPER TRADING)"))
        PAPER_ENGINE._snapshot_equity_now(force=True)
        return JSONResponse({"account": PAPER_ENGINE.get_account_summary()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/account/withdraw")
def paper_withdraw(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        amt = float(payload.get("amount") or 0.0)
        snap = PAPER_ENGINE.get_account_summary()
        PAPER_LEDGER.withdraw_funds(amt, available_balance=snap["available_balance"])
        PAPER_ENGINE._snapshot_equity_now(force=True)
        return JSONResponse({"account": PAPER_ENGINE.get_account_summary()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/account/reset")
def paper_reset(payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    try:
        bal = float(payload.get("initial_balance") or 100000.0)
        PAPER_LEDGER.reset_account(initial_balance=bal)
        return JSONResponse({"account": PAPER_ENGINE.get_account_summary()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/account/fees")
def paper_update_fees(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        mk = float(payload.get("maker_fee_rate", 0.0002))
        tk = float(payload.get("taker_fee_rate", 0.00055))
        PAPER_LEDGER.update_fee_rates(mk, tk)
        return JSONResponse({"account": PAPER_ENGINE.get_account_summary()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.get("/api/bybit-paper/account/audit")
def paper_audit() -> JSONResponse:
    return JSONResponse(PAPER_LEDGER.verify_ledger_reconciliation())


@router.get("/api/bybit-paper/performance")
def paper_performance() -> JSONResponse:
    _ensure_started()
    return JSONResponse(compute_performance_dashboard(PAPER_LEDGER, PAPER_ENGINE))


@router.post("/api/bybit-paper/calc/position")
def paper_calc_position(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        acc = PAPER_LEDGER.get_account()
        res = estimate_order_preview(
            symbol=str(payload.get("symbol") or "BTCUSDT").upper(),
            side=str(payload.get("side") or "LONG").upper(),
            order_type=str(payload.get("order_type") or "MARKET").upper(),
            qty=float(payload.get("qty") or 0.0),
            price=float(payload.get("entry_price") or 0.0),
            leverage=float(payload.get("leverage") or 10.0),
            margin_mode=str(payload.get("margin_mode") or "ISOLATED").upper(),
            sl_price=float(payload["sl_price"]) if payload.get("sl_price") not in (None, "", 0, "0") else None,
            tp_price=float(payload["tp_price"]) if payload.get("tp_price") not in (None, "", 0, "0") else None,
            maker_rate=acc["maker_fee_rate"], taker_rate=acc["taker_fee_rate"],
            spec_registry=BYBIT_MARKET.specs,
        )
        return JSONResponse(res)
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/calc/risk")
def paper_calc_risk(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        acc = PAPER_LEDGER.get_account()
        snap = PAPER_ENGINE.get_account_summary()
        existing_notional = sum(float(p["position_value"]) for p in snap["positions"])
        eq = float(payload.get("account_equity") or snap["equity"])
        res = risk_size_calculator(
            symbol=str(payload.get("symbol") or "BTCUSDT").upper(),
            side=str(payload.get("side") or "LONG").upper(),
            account_equity=eq,
            risk_pct=float(payload.get("risk_pct") or 1.0),
            entry_price=float(payload.get("entry_price") or 0.0),
            sl_price=float(payload.get("sl_price") or 0.0),
            leverage=float(payload.get("leverage") or 10.0),
            tp_price=float(payload["tp_price"]) if payload.get("tp_price") not in (None, "", 0, "0") else None,
            existing_notional=existing_notional,
            maker_rate=acc["maker_fee_rate"], taker_rate=acc["taker_fee_rate"],
            spec_registry=BYBIT_MARKET.specs,
        )
        return JSONResponse(res)
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.get("/api/bybit-paper/journal")
def paper_journal_list(algo_id: Optional[str] = Query(None)) -> JSONResponse:
    return JSONResponse({"entries": PAPER_LEDGER.get_journal_entries(limit=300, algo_id=algo_id)})


@router.post("/api/bybit-paper/journal/{journal_id}")
def paper_journal_update(journal_id: str, payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    row = PAPER_LEDGER.update_journal_entry(journal_id, payload)
    if not row:
        return JSONResponse(status_code=404, content={"detail": "Journal entry not found."})
    return JSONResponse({"entry": row})


@router.post("/api/bybit-paper/watchlist/favorites")
def paper_favorites(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    favs = PAPER_LEDGER.set_favorites(payload.get("favorites") or [])
    return JSONResponse({"favorites": favs})


# --- Legacy /bots endpoints preserved ---

@router.get("/api/bybit-paper/bots")
def paper_bots_list() -> JSONResponse:
    _ensure_started()
    return JSONResponse(STRATEGY_RUNNER.get_status())


@router.post("/api/bybit-paper/bots")
def paper_bots_upsert(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    _ensure_started()
    try:
        bot = PAPER_LEDGER.upsert_strategy_bot(payload)
        if bot["enabled"]:
            STRATEGY_RUNNER._get_or_init_aggregator(bot["symbol"], int(bot["tf_min"]))
        return JSONResponse({"bot": bot, **STRATEGY_RUNNER.get_status()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.delete("/api/bybit-paper/bots/{bot_id}")
def paper_bots_delete(bot_id: str) -> JSONResponse:
    ok = PAPER_LEDGER.delete_strategy_bot(bot_id)
    return JSONResponse({"deleted": ok, **STRATEGY_RUNNER.get_status()})


# ==================== NEW v10 ALGO CONTROL CENTER API ====================

@router.get("/api/bybit-paper/algo/dashboard")
def algo_dashboard() -> JSONResponse:
    _ensure_started()
    return JSONResponse(_build_algo_dashboard_payload())


@router.post("/api/bybit-paper/algo/create")
def algo_create_or_update(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    _ensure_started()
    try:
        algo = ALGO_MANAGER.create_or_update_algo(payload)
        return JSONResponse({"algo": algo, "dashboard": _build_algo_dashboard_payload()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/algo/deploy-from-backtest")
def algo_deploy_from_bt(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    _ensure_started()
    try:
        algo = ALGO_MANAGER.deploy_from_backtest(payload)
        return JSONResponse({"ok": True, "algo": algo})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/algo/{algo_id}/start")
def algo_start(algo_id: str) -> JSONResponse:
    _ensure_started()
    try:
        algo = ALGO_MANAGER.start_algo(algo_id)
        return JSONResponse({"algo": algo, "dashboard": _build_algo_dashboard_payload()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/algo/{algo_id}/pause")
def algo_pause(algo_id: str, payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    try:
        algo = ALGO_MANAGER.pause_algo(algo_id, reason=str(payload.get("reason") or "Paused by user"))
        return JSONResponse({"algo": algo, "dashboard": _build_algo_dashboard_payload()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/bybit-paper/algo/{algo_id}/resume")
def algo_resume(algo_id: str) -> JSONResponse:
    return algo_start(algo_id)


@router.post("/api/bybit-paper/algo/{algo_id}/stop")
def algo_stop(algo_id: str) -> JSONResponse:
    try:
        algo = ALGO_MANAGER.stop_algo(algo_id)
        return JSONResponse({"algo": algo, "dashboard": _build_algo_dashboard_payload()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.delete("/api/bybit-paper/algo/{algo_id}")
def algo_delete(algo_id: str) -> JSONResponse:
    try:
        ok = ALGO_MANAGER.delete_algo(algo_id)
        return JSONResponse({"deleted": ok, "dashboard": _build_algo_dashboard_payload()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.get("/api/bybit-paper/algo/{algo_id}/performance")
def algo_perf(algo_id: str) -> JSONResponse:
    _ensure_started()
    return JSONResponse(compute_algo_performance(PAPER_LEDGER, PAPER_ENGINE, algo_id))


@router.get("/api/bybit-paper/algo/{algo_id}/events")
def algo_events_for_one(algo_id: str, limit: int = Query(150)) -> JSONResponse:
    return JSONResponse({"events": PAPER_LEDGER.get_algo_events(limit=limit, algo_id=algo_id)})


@router.get("/api/bybit-paper/algo/events")
def algo_events_all(limit: int = Query(150), algo_id: Optional[str] = Query(None), event_type: Optional[str] = Query(None)) -> JSONResponse:
    return JSONResponse({"events": PAPER_LEDGER.get_algo_events(limit=limit, algo_id=algo_id, event_type=event_type)})


@router.post("/api/bybit-paper/algo/stop-all")
def algo_stop_all(payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    res = ALGO_MANAGER.emergency_stop_all(reason=str(payload.get("reason") or "Manual Emergency STOP ALL (Safe Freeze)"))
    return JSONResponse({**res, "dashboard": _build_algo_dashboard_payload()})


@router.post("/api/bybit-paper/algo/clear-stop-all")
def algo_clear_stop_all() -> JSONResponse:
    prs = ALGO_MANAGER.clear_stop_all()
    return JSONResponse({"portfolio_risk": prs, "dashboard": _build_algo_dashboard_payload()})


@router.post("/api/bybit-paper/algo/flatten-all")
def algo_flatten_all() -> JSONResponse:
    res = ALGO_MANAGER.flatten_all_positions()
    return JSONResponse({**res, "dashboard": _build_algo_dashboard_payload()})


@router.post("/api/bybit-paper/algo/portfolio-risk")
def algo_update_portfolio_risk(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        clean = {}
        for k, lo, hi, cast in (
            ("max_total_positions", 1, 30, int),
            ("max_coin_exposure_pct", 5.0, 100.0, float),
            ("max_portfolio_exposure_x", 1.0, 20.0, float),
            ("max_same_dir_positions", 1, 20, int),
            ("max_daily_loss_pct", 0.5, 50.0, float),
            ("max_dd_pct", 1.0, 80.0, float),
        ):
            if k in payload and payload[k] not in (None, ""):
                v = cast(payload[k])
                if not (lo <= v <= hi):
                    raise ValueError(f"{k} must be between {lo} and {hi}")
                clean[k] = v
        prs = PAPER_LEDGER.update_portfolio_risk_state(clean)
        return JSONResponse({"portfolio_risk": prs})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.get("/api/bybit-paper/algo/presets")
def algo_presets_list() -> JSONResponse:
    return JSONResponse({"presets": PAPER_LEDGER.get_presets()})


@router.post("/api/bybit-paper/algo/presets")
def algo_presets_save(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        p = PAPER_LEDGER.save_preset(
            name=str(payload.get("name") or ""),
            strategy_key=str(payload.get("strategy_key") or "mtf_ignition"),
            config=payload.get("config") or {},
            description=str(payload.get("description") or ""),
        )
        return JSONResponse({"preset": p, "presets": PAPER_LEDGER.get_presets()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.delete("/api/bybit-paper/algo/presets/{preset_id}")
def algo_presets_delete(preset_id: str) -> JSONResponse:
    ok = PAPER_LEDGER.delete_preset(preset_id)
    return JSONResponse({"deleted": ok, "presets": PAPER_LEDGER.get_presets()})


@router.post("/api/bybit-paper/backup/now")
def paper_backup_now(payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    try:
        res = BACKUP_SERVICE.run_backup(upload_cloud=bool(payload.get("upload_cloud", True)))
        return JSONResponse(res)
    except Exception as exc:
        return JSONResponse(status_code=500, content={"detail": str(exc)})


@router.get("/api/bybit-paper/backup/status")
def paper_backup_status() -> JSONResponse:
    return JSONResponse(BACKUP_SERVICE.list_backups())


@router.websocket("/ws/bybit-paper")
async def paper_ui_ws(websocket: WebSocket, symbol: str = "BTCUSDT"):
    _ensure_started()
    await websocket.accept()
    active_sym = symbol.upper()
    try:
        while True:
            try:
                msg = await asyncio.wait_for(websocket.receive_json(), timeout=0.6)
                if isinstance(msg, dict) and msg.get("symbol"):
                    active_sym = str(msg["symbol"]).upper()
            except asyncio.TimeoutError:
                pass
            await websocket.send_json({
                "health": BYBIT_MARKET.get_health(),
                "watchlist": BYBIT_MARKET.get_watchlist_snapshot(),
                "market": BYBIT_MARKET.get_symbol_snapshot(active_sym, depth=15),
                "account": PAPER_ENGINE.get_account_summary(),
                "open_orders": PAPER_LEDGER.get_open_orders(),
                "algo_events": PAPER_LEDGER.get_algo_events(limit=35),
                "portfolio_risk": PAPER_LEDGER.get_portfolio_risk_state(),
            })
    except WebSocketDisconnect:
        return
    except Exception:
        return
