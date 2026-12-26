import os
from typing import Any, Dict

from fastapi import APIRouter, Body, Query
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse

from orderflow.backtest_engine import get_trade_window, run_all_backtests, trades_to_csv
from orderflow.data_builder import get_cached_summary, start_sync
from orderflow.optimizer import get_opt_status, start_optimization

router = APIRouter()
TEMPLATES_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "templates")
_LAST_RUN: Dict[str, Any] = {}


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
    started = start_sync(sym, days, source=source)
    return JSONResponse({"started": started, **get_cached_summary()})


@router.post("/api/orderflow/run")
def orderflow_run(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    sym = str(payload.get("symbol") or "BTCUSDT").upper()
    days = int(payload.get("days") or 365)
    cfg = {
        "source": str(payload.get("source") or "fast_1m"),
        "tf_min": int(payload.get("tf_min") or 15),
        "capital": float(payload.get("capital") or 100000),
        "risk_pct": float(payload.get("risk_pct") or 1.0),
        "leverage": float(payload.get("leverage") or 2.0),
        "fee_rt": float(payload.get("fee_rt") if payload.get("fee_rt") is not None else 0.00075),
        "sl_mult": float(payload.get("sl_mult") or 1.0),
        "tp_mult": float(payload.get("tp_mult") or 1.0),
        "vol_mult": float(payload.get("vol_mult") or 1.6),
        "cooldown": int(payload.get("cooldown") if payload.get("cooldown") is not None else 4),
        "use_trail": bool(payload.get("use_trail", True)),
    }
    res = run_all_backtests(sym, days, cfg)
    if res.get("ok"):
        _LAST_RUN["data"] = res
    return JSONResponse(res)


@router.post("/api/orderflow/optimize")
def orderflow_optimize(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    started = start_optimization(payload)
    return JSONResponse({"started": started, **get_opt_status()})


@router.get("/api/orderflow/optimize/status")
def orderflow_optimize_status() -> JSONResponse:
    return JSONResponse(get_opt_status())


@router.get("/api/orderflow/trade-chart")
def orderflow_trade_chart(
    symbol: str = Query("BTCUSDT"),
    entry_ts: int = Query(...),
    exit_ts: int = Query(...),
    tf_min: int = Query(15),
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
