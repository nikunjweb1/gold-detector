import os
import re
from typing import Any, Dict

from fastapi import APIRouter, Body, Query
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse

from orderflow.backtest_engine import clear_bars_cache, get_trade_window, run_all_backtests, trades_to_csv
from orderflow.data_builder import get_cached_summary, start_sync
from orderflow.optimizer import cancel_optimization, get_opt_status, start_optimization
from orderflow.tick_engine import (
    cancel_tick_backtest,
    clear_local_ticks,
    get_local_ticks_status,
    get_tick_backtest_status,
    start_local_tick_sync,
    start_tick_backtest,
)

router = APIRouter()
TEMPLATES_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "templates")
_LAST_RUN: Dict[str, Any] = {}


def inject_orderflow_nav(html: str) -> str:
    """Safely injects '6. Order Flow Backtest' next to '5. Live Algo Trading' on existing pages without modifying template files."""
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
    return JSONResponse(get_cached_summary())


@router.post("/api/orderflow/sync")
def orderflow_sync(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    sym = str(payload.get("symbol") or "BTCUSDT").upper()
    days = int(payload.get("days") or 365)
    source = str(payload.get("source") or "fast_1m")
    clear_bars_cache()
    started = start_sync(sym, days, source=source)
    return JSONResponse({"started": started, **get_cached_summary()})


@router.post("/api/orderflow/run")
def orderflow_run(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    sym = str(payload.get("symbol") or "BTCUSDT").upper()
    days = int(payload.get("days") or 365)
    cfg = {
        "source": str(payload.get("source") or "fast_1m"),
        "tf_min": int(payload.get("tf_min") or 60),
        "capital": float(payload.get("capital") or 100000),
        "risk_pct": float(payload.get("risk_pct") or 1.0),
        "leverage": float(payload.get("leverage") or 2.0),
        "fee_rt": float(payload.get("fee_rt") if payload.get("fee_rt") is not None else 0.00075),
        "sl_mult": float(payload.get("sl_mult") or 1.0),
        "tp_mult": float(payload.get("tp_mult") or 1.8),
        "vol_mult": float(payload.get("vol_mult") or 1.6),
        "cooldown": int(payload.get("cooldown") if payload.get("cooldown") is not None else 4),
        "use_trail": bool(payload.get("use_trail", True)),
        "direction": str(payload.get("direction") or "BOTH").upper(),
        "sig_thresh": float(payload["sig_thresh"]) if payload.get("sig_thresh") not in (None, "") else None,
    }
    res = run_all_backtests(sym, days, cfg)
    if res.get("ok"):
        _LAST_RUN["data"] = res
    return JSONResponse(res)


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
    source: str = Query("fast_1m"),
) -> JSONResponse:
    return JSONResponse(get_trade_window(symbol, entry_ts, exit_ts, tf_min=tf_min, source=source))


@router.get("/api/orderflow/export")
def orderflow_export(strategy: str = Query("mtf_ignition")) -> PlainTextResponse:
    strats = (_LAST_RUN.get("data") or {}).get("strategies") or {}
    trades = (strats.get(strategy) or {}).get("trades") or []
    return PlainTextResponse(
        trades_to_csv(trades),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=orderflow_{strategy}_trades.csv"},
    )


@router.get("/api/orderflow/ticks/status")
def orderflow_ticks_status() -> JSONResponse:
    return JSONResponse(get_local_ticks_status())


@router.post("/api/orderflow/ticks/sync")
def orderflow_ticks_sync(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    sym = str(payload.get("symbol") or "ETHUSDT").upper()
    remote = str(payload.get("remote") or "gdrive5tb")
    try:
        started = start_local_tick_sync(sym, remote=remote)
        return JSONResponse({"started": started, **get_local_ticks_status()})
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/orderflow/ticks/clear")
def orderflow_ticks_clear(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    sym = str(payload.get("symbol") or "ETHUSDT").upper()
    try:
        return JSONResponse(clear_local_ticks(sym))
    except Exception as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@router.post("/api/orderflow/tick-backtest")
def orderflow_tick_backtest(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    started = start_tick_backtest(payload)
    return JSONResponse({"started": started, **get_tick_backtest_status()})


@router.post("/api/orderflow/tick-backtest/cancel")
def orderflow_tick_backtest_cancel() -> JSONResponse:
    stopped = cancel_tick_backtest()
    return JSONResponse({"stopped": stopped, **get_tick_backtest_status()})


@router.get("/api/orderflow/tick-backtest/status")
def orderflow_tick_backtest_status() -> JSONResponse:
    st = get_tick_backtest_status()
    if st.get("result") and st["result"].get("ok"):
        _LAST_RUN["data"] = st["result"]
    return JSONResponse(st)
