"""
Gold Detector v7 — Modular Multi-Exchange Arbitrage Platform
Pages:
    /          -> Live Options Arbitrage Scanner + 24h IST ROI Session Tracker
    /paper     -> Options Paper Trading Algo (1Cr, MARK/WORST_CASE, 5-min Graph)
    /funding   -> Funding Rate Arbitrage Scanner & Paper Algo (4 Strategies, 10L)
    /orderflow -> Order Flow Backtest Studio (6 Strategies, Real Tick Footprints)
    /live      -> PIN-Protected Live Algo Trading Vault
"""

import os
from typing import Any, Dict

from fastapi import Body, FastAPI, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
import uvicorn

from config import get_bybit_worker_base, set_bybit_worker_base
from funding.paper_engine import FUNDING_PAPER_ENGINE
from funding.scanner import get_funding_scan
from live_vault import LIVE_VAULT
from options.paper_engine import PAPER_ENGINE
from options.scanner import run_market_fetch
from orderflow.router import inject_orderflow_nav, router as orderflow_router
from bybit_paper.router import router as bybit_paper_router

app = FastAPI(title="Gold Detector v7 — Modular Arbitrage Platform")
app.include_router(orderflow_router)
app.include_router(bybit_paper_router)
TEMPLATES_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "templates")


def _render_html(filename: str) -> HTMLResponse:
    path = os.path.join(TEMPLATES_DIR, filename)
    with open(path, "r", encoding="utf-8") as f:
        return HTMLResponse(inject_orderflow_nav(f.read()))


@app.exception_handler(Exception)
async def global_json_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    return JSONResponse(status_code=500, content={"detail": str(exc), "path": str(request.url.path)})


@app.get("/healthz")
def healthz() -> JSONResponse:
    return JSONResponse({"ok": True})


@app.get("/", response_class=HTMLResponse)
def index_page() -> HTMLResponse:
    return _render_html("scanner.html")


@app.get("/paper", response_class=HTMLResponse)
def paper_page() -> HTMLResponse:
    return _render_html("paper.html")


@app.get("/funding", response_class=HTMLResponse)
def funding_page() -> HTMLResponse:
    return _render_html("funding.html")


@app.get("/funding-paper", response_class=HTMLResponse)
def funding_paper_page() -> HTMLResponse:
    return _render_html("funding_paper.html")


@app.get("/live", response_class=HTMLResponse)
def live_page() -> HTMLResponse:
    return _render_html("live.html")


@app.get("/api/config/proxy")
def get_proxy_cfg() -> JSONResponse:
    return JSONResponse({"bybit_worker_url": get_bybit_worker_base()})


@app.post("/api/config/proxy")
def set_proxy_cfg(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        url = set_bybit_worker_base(str(payload.get("bybit_worker_url") or ""))
    except ValueError as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})
    return JSONResponse({"bybit_worker_url": url})


@app.get("/api/scan")
def scan_market(
    asset: str = Query("ALL"),
    min_return: float = Query(0.0),
    option_type: str = Query("ALL"),
    direction: str = Query("SELL_COINSWITCH_BUY_DELTA"),
    only_liquid: bool = Query(True),
) -> JSONResponse:
    data = run_market_fetch(
        asset_upper=asset.upper(),
        min_return=min_return,
        option_type=option_type.upper(),
        direction=direction.upper(),
        only_liquid=only_liquid,
    )
    return JSONResponse(data)


@app.get("/api/paper/tick")
def paper_tick() -> JSONResponse:
    return JSONResponse({"paper": PAPER_ENGINE.tick()})


@app.post("/api/paper/config")
def update_paper_config(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    PAPER_ENGINE.update_config(payload)
    return JSONResponse({"paper": PAPER_ENGINE.snapshot()})


@app.post("/api/paper/manual")
def open_paper_manual(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    row = payload.get("row") or {}
    qty = payload.get("qty")
    pos = PAPER_ENGINE.open_manual(row, qty=qty)
    return JSONResponse({"opened": pos is not None, "position": pos, "paper": PAPER_ENGINE.snapshot()})


@app.post("/api/paper/close/{trade_id}")
def close_paper_trade(trade_id: str) -> JSONResponse:
    closed = PAPER_ENGINE.close_by_id(trade_id)
    return JSONResponse({"closed": closed is not None, "paper": PAPER_ENGINE.snapshot()})


@app.post("/api/paper/add-funds")
def add_paper_funds(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    amt = float(payload.get("amount_inr") or 0)
    tgt = str(payload.get("target") or "SPLIT")
    return JSONResponse({"paper": PAPER_ENGINE.add_funds(amt, target=tgt)})


@app.post("/api/paper/reset")
def reset_paper_account(payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    cap = float(payload.get("starting_capital_inr") or 10000000.0)
    PAPER_ENGINE.reset(starting_capital_inr=cap)
    return JSONResponse({"paper": PAPER_ENGINE.snapshot()})


@app.get("/api/paper/export")
def export_paper_csv() -> PlainTextResponse:
    return PlainTextResponse(
        PAPER_ENGINE.export_csv(),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=options_paper_trades.csv"},
    )


@app.get("/api/funding/tick")
def funding_tick(
    top_n: int = Query(10),
    bg_interval: int = Query(5),
    min_spread: float = Query(0.0),
    min_vol: float = Query(0.0),
    fee_mode: str = Query("MAKER"),
) -> JSONResponse:
    scan_data = get_funding_scan(
        top_n=top_n,
        bg_interval=bg_interval,
        min_spread_8h=min_spread,
        min_vol_usd=min_vol,
        fee_mode=fee_mode,
    )
    paper_snap = FUNDING_PAPER_ENGINE.tick(scan_data=scan_data)
    return JSONResponse({"scan": scan_data, "paper": paper_snap})


@app.post("/api/funding/config")
def update_funding_config(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    return JSONResponse({"paper": FUNDING_PAPER_ENGINE.update_config(payload)})


@app.post("/api/funding/manual")
def open_funding_manual(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    row = payload.get("row") or {}
    sk = str(payload.get("strategy_key") or "LONG_TERM_CARRY")
    lev = float(payload.get("leverage") or 3.0)
    alloc = float(payload.get("alloc_pct") or 15.0)
    fmode = payload.get("fee_mode")
    pos = FUNDING_PAPER_ENGINE.open_manual(row, strategy_key=sk, leverage=lev, alloc_pct=alloc, fee_mode=fmode)
    return JSONResponse({"opened": pos is not None, "position": pos, "paper": FUNDING_PAPER_ENGINE.snapshot()})


@app.post("/api/funding/close/{trade_id}")
def close_funding_trade(trade_id: str) -> JSONResponse:
    closed = FUNDING_PAPER_ENGINE.close_by_id(trade_id)
    return JSONResponse({"closed": closed is not None, "paper": FUNDING_PAPER_ENGINE.snapshot()})


@app.post("/api/funding/add-funds")
def add_funding_funds(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    amt = float(payload.get("amount_inr") or 0)
    tgt = str(payload.get("target") or "SPLIT")
    return JSONResponse({"paper": FUNDING_PAPER_ENGINE.add_funds(amt, target=tgt)})


@app.post("/api/funding/reset")
def reset_funding_account(payload: Dict[str, Any] = Body(default={})) -> JSONResponse:
    cap = float(payload.get("starting_capital_inr") or 1000000.0)
    FUNDING_PAPER_ENGINE.reset(starting_capital_inr=cap)
    return JSONResponse({"paper": FUNDING_PAPER_ENGINE.snapshot()})


@app.get("/api/funding/export")
def export_funding_csv() -> PlainTextResponse:
    return PlainTextResponse(
        FUNDING_PAPER_ENGINE.export_csv(),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=funding_paper_trades.csv"},
    )


@app.get("/api/live/status")
def live_status() -> JSONResponse:
    return JSONResponse({"vault": LIVE_VAULT.snapshot()})


@app.post("/api/live/keys")
def live_save_keys(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        v = LIVE_VAULT.update_keys(str(payload.get("pin") or ""), payload)
        return JSONResponse({"vault": v})
    except PermissionError as exc:
        return JSONResponse(status_code=403, content={"detail": str(exc)})
    except ValueError as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@app.post("/api/live/toggle")
def live_toggle(payload: Dict[str, Any] = Body(...)) -> JSONResponse:
    try:
        v = LIVE_VAULT.set_live_toggles(
            pin=str(payload.get("pin") or ""),
            options_live=payload.get("options_live_enabled"),
            funding_live=payload.get("funding_live_enabled"),
        )
        return JSONResponse({"vault": v})
    except PermissionError as exc:
        return JSONResponse(status_code=403, content={"detail": str(exc)})
    except ValueError as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})


@app.post("/api/live/kill")
def live_kill() -> JSONResponse:
    return JSONResponse({"vault": LIVE_VAULT.emergency_kill()})


if __name__ == "__main__":
    host = os.environ.get("GD_HOST", "0.0.0.0")
    port = int(os.environ.get("GD_PORT", "8000"))
    print(f"Starting Gold Detector v7 Modular Server on http://{host}:{port} ...")
    uvicorn.run(app, host=host, port=port)
