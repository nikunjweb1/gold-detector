import os
import re
from typing import Any, Dict

from fastapi import APIRouter, Body, Query
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse

from orderflow.backtest_engine import clear_bars_cache, get_trade_window, trades_to_csv
from orderflow.data_audit import audit_symbol
from orderflow.data_builder import BIN_MAP, get_cached_summary, start_sync
from orderflow.funding_history import get_all_funding_status, sync_funding_history
from orderflow.optimizer import cancel_optimization, get_opt_status, start_optimization
from orderflow.tick_engine import (
    cancel_unified_backtest,
    clear_local_ticks,
    get_local_ticks_status,
    get_unified_backtest_status,
    run_tick_backtest_sync,
    start_local_tick_sync,
    start_unified_backtest,
)

router = APIRouter()
TEMPLATES_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "templates")
_LAST_RUN: Dict[str, Any] = {}


def inject_orderflow_nav(html: str) -> str:
    """Safely injects '6. Order Flow Backtest' and '7. Bybit Paper Trading' next to '/live'."""
    if 'href="/orderflow"' in html or "href='/orderflow'" in html:
        return html
    m = re.search(r'(<a\b[^>]*href=["\']/live["\'][^>]*>)(.*?)(</a>)', html, flags=re.S | re.I)
    if not m:
        return html
    open_tag, label, close_tag = m.groups()
    new_open = re.sub(r'href=["\']/live["\']', 'href="/orderflow"', open_tag, flags=re.I)
    new_open = re.sub(r'\b(active|act|nav-active)\b', '', new_open)
    new_open = re.sub(r'class="\s+"', 'class=""', new_open)
    new_label = "6. Order Flow Backtest" if re.search(r'5\.', label) else "Order Flow Backtest"
    new_tag = f"{new_open}{new_label}{close_tag}"
    bp_open = re.sub(r'href=["\']/live["\']', 'href="/bybit-paper"', open_tag, flags=re.I)
    bp_open = re.sub(r'\b(active|act|nav-active)\b', '', bp_open)
    bp_open = re.sub(r'class="\s+"', 'class=""', bp_open)
    bp_label = "7. Bybit Paper Trading" if re.search(r'5\.', label) else "Bybit Paper Trading"
    bp_tag = f"{bp_open}{bp_label}{close_tag}"
    return html[:m.end()] + "\n      " + new_tag + "\n      " + bp_tag + html[m.end():]


@router.get("/orderflow", response_class=HTMLResponse)
def orderflow_page() -> HTMLResponse:
    path = os.path.join(TEMPLATES_DIR, "orderflow_backtest.html")
    with open(path, "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())


@router.get("/api/orderflow/status")
def orderflow_status() -> JSONResponse:
    base = get_cached_summary()
    base["funding"] = get_all_funding_status()
    return JSONResponse(base)


@router.post("/api/orderflow/sync")
def orderflow_sync(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    sym = str(payload.get("symbol") or "BTCUSDT").upper()
    days = int(payload.get("days") or 365)
    clear_bars_cache()
    # Sync Bybit real historical funding alongside tick footprints
    try:
        sync_funding_history(sym, days=max(days + 30, 400))
    except Exception:
        pass
    started = start_sync(sym, days, source="tick")
    out = get_cached_summary()
    out["funding"] = get_all_funding_status()
    return JSONResponse({"started": started, **out})


@router.post("/api/orderflow/funding/sync")
def orderflow_funding_sync(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    sym = str(payload.get("symbol") or "ALL").upper()
    days = int(payload.get("days") or 400)
    try:
        if sym == "ALL":
            res = [sync_funding_history(s, days=days) for s in BIN_MAP]
            return JSONResponse({"ok": True, "synced": res, "funding": get_all_funding_status()})
        r = sync_funding_history(sym, days=days)
        return JSONResponse({"ok": True, "result": r, "funding": get_all_funding_status()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.get("/api/orderflow/funding/status")
def orderflow_funding_status() -> JSONResponse:
    return JSONResponse({"funding": get_all_funding_status()})


@router.get("/api/orderflow/data-audit")
def orderflow_data_audit(symbol: str = Query("BTCUSDT"), spot_check: bool = Query(False)) -> JSONResponse:
    try:
        sym = symbol.upper()
        if sym == "ALL":
            return JSONResponse({"ok": True, "results": [audit_symbol(s, spot_check_bybit=False) for s in BIN_MAP]})
        return JSONResponse({"ok": True, "results": [audit_symbol(sym, spot_check_bybit=spot_check)]})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


# --- Unified Engine 1: Normal Backtester (Always True Tick-by-Tick!) ---

@router.post("/api/orderflow/run")
def orderflow_run(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    """Async true millisecond tick-by-tick backtest powering Normal Backtester."""
    started = start_unified_backtest(payload)
    return JSONResponse({"started": started, **get_unified_backtest_status()})


@router.get("/api/orderflow/run/status")
def orderflow_run_status() -> JSONResponse:
    st = get_unified_backtest_status()
    if st.get("result") and st["result"].get("ok"):
        _LAST_RUN["data"] = st["result"]
    return JSONResponse(st)


@router.post("/api/orderflow/run/cancel")
def orderflow_run_cancel() -> JSONResponse:
    stopped = cancel_unified_backtest()
    return JSONResponse({"stopped": stopped, **get_unified_backtest_status()})


# --- Unified Engine 2: Autonomous Discovery Engine (Zero-Leakage + Tick-Verified!) ---

@router.post("/api/orderflow/optimize")
def orderflow_optimize(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    started = start_optimization(payload)
    return JSONResponse({"started": started, **get_opt_status()})


@router.post("/api/orderflow/optimize/cancel")
def orderflow_optimize_cancel() -> JSONResponse:
    stopped = cancel_optimization()
    return JSONResponse({"stopped": stopped, **get_opt_status()})


@router.get("/api/orderflow/optimize/status")
def orderflow_optimize_status() -> JSONResponse:
    return JSONResponse(get_opt_status())


@router.get("/api/orderflow/trade-chart")
def orderflow_trade_chart(
    symbol: str = Query("BTCUSDT"),
    entry_ts: int = Query(...),
    exit_ts: int = Query(...),
    tf_min: int = Query(60),
) -> JSONResponse:
    return JSONResponse(get_trade_window(symbol, entry_ts, exit_ts, tf_min=tf_min, source="tick"))


@router.get("/api/orderflow/export")
def orderflow_export(strategy: str = Query("mtf_ignition")) -> PlainTextResponse:
    strats = (_LAST_RUN.get("data") or {}).get("strategies") or {}
    trades = (strats.get(strategy) or {}).get("trades") or []
    return PlainTextResponse(
        trades_to_csv(trades),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=orderflow_{strategy}_tick_trades.csv"},
    )


@router.get("/api/orderflow/ticks/status")
def orderflow_ticks_status() -> JSONResponse:
    return JSONResponse(get_local_ticks_status())


@router.post("/api/orderflow/ticks/sync")
def orderflow_ticks_sync(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    sym = str(payload.get("symbol") or "BTCUSDT").upper()
    remote = str(payload.get("remote") or "gdrive5tb")
    try:
        started = start_local_tick_sync(sym, remote=remote)
        return JSONResponse({"started": started, **get_local_ticks_status()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/orderflow/ticks/clear")
def orderflow_ticks_clear(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    sym = str(payload.get("symbol") or "BTCUSDT").upper()
    try:
        return JSONResponse(clear_local_ticks(sym))
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})
