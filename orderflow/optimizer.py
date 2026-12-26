import threading
import time
from typing import Any, Dict, List

from orderflow.backtest_engine import load_bars, simulate_strategy
from orderflow.strategies import STRATEGY_META

_OPT_LOCK = threading.Lock()
OPT_STATE: Dict[str, Any] = {
    "running": False,
    "done": 0,
    "total": 0,
    "msg": "Idle",
    "error": "",
    "result": None,
}


def get_opt_status() -> Dict[str, Any]:
    return {
        "running": OPT_STATE["running"],
        "done": OPT_STATE["done"],
        "total": OPT_STATE["total"],
        "msg": OPT_STATE["msg"],
        "error": OPT_STATE["error"],
        "has_result": OPT_STATE["result"] is not None,
        "result": OPT_STATE["result"],
    }


def _clamp(val: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, float(val)))


def _score_candidate(m: dict, objective: str, oos_m: dict | None = None) -> float:
    sh = _clamp(m["sharpe"], -4.0, 6.0)
    cal = _clamp(m["calmar"], -4.0, 8.0)
    cagr = _clamp(m["cagr_pct"], -100.0, 300.0)
    dd = _clamp(m["max_dd_pct"], 0.0, 100.0)
    pf = _clamp(m["profit_factor"], 0.0, 4.0)

    if objective == "sharpe":
        base = sh * 10.0 + cal * 1.5 + pf * 1.0 - dd * 0.15
    elif objective == "calmar":
        base = cal * 10.0 + sh * 1.5 + pf * 1.0 - dd * 0.15
    elif objective == "cagr":
        base = cagr * 0.22 + cal * 2.5 + sh * 2.0 - dd * 0.35
    elif objective == "low_dd":
        base = (sh * 4.0 + cal * 3.0 + pf * 1.5) - dd * 1.2 + (cagr * 0.05)
    else:
        # Balanced high-ROI + stability score across CAGR, MaxDD, Sharpe & Calmar
        base = (
            0.32 * sh
            + 0.32 * cal
            + 0.22 * (cagr / 35.0)
            + 0.06 * pf
            - 0.12 * (dd / 10.0)
        ) * 10.0

    # Reward consistency on unseen 30% Out-of-Sample data
    if oos_m and oos_m.get("trades", 0) >= 2:
        oos_sh = _clamp(oos_m["sharpe"], -3.0, 4.0)
        oos_bonus = 2.0 * oos_sh + (1.8 if oos_m["net_pnl"] > 0 else -3.0)
        base += oos_bonus
    return round(base, 3)


def _check_constraints(m: dict, rules: dict) -> List[str]:
    fails = []
    if m["trades"] < rules["min_trades"]:
        fails.append(f"Trades<{rules['min_trades']}")
    if m["cagr_pct"] < rules["min_cagr"]:
        fails.append(f"CAGR<{rules['min_cagr']}%")
    if m["max_dd_pct"] > rules["max_dd"]:
        fails.append(f"DD>{rules['max_dd']}%")
    if m["sharpe"] < rules["min_sharpe"]:
        fails.append(f"Sharpe<{rules['min_sharpe']}")
    if m["calmar"] < rules["min_calmar"]:
        fails.append(f"Calmar<{rules['min_calmar']}")
    return fails


def _compact_metrics(m: dict) -> dict:
    return {
        "trades": m["trades"],
        "win_rate": m["win_rate"],
        "profit_factor": m["profit_factor"],
        "gross_pnl": m["gross_pnl"],
        "total_fees": m["total_fees"],
        "net_pnl": m["net_pnl"],
        "net_ret_pct": m["net_ret_pct"],
        "cagr_pct": m["cagr_pct"],
        "max_dd_pct": m["max_dd_pct"],
        "sharpe": m["sharpe"],
        "sortino": m["sortino"],
        "calmar": m["calmar"],
        "rr_ratio": m["rr_ratio"],
        "expectancy": m["expectancy"],
    }


def _build_grid(mode: str, days: int) -> List[dict]:
    # On long windows (180d+), emphasize 15m/30m/60m so optimization stays fast & low-noise
    tfs = [15, 30, 60] if days >= 120 else [5, 15, 30, 60]
    if mode == "deep":
        sl_vals = [0.8, 1.0, 1.3]
        tp_vals = [1.0, 1.4, 1.8]
        vol_vals = [1.3, 1.6, 2.0]
        cd_vals = [2, 5]
        trail_vals = [True, False]
    else:
        sl_vals = [0.9, 1.2]
        tp_vals = [1.0, 1.4, 1.8]
        vol_vals = [1.3, 1.6, 2.0]
        cd_vals = [3, 6]
        trail_vals = [True, False]

    grid = []
    for tf in tfs:
        for sl in sl_vals:
            for tp in tp_vals:
                for vol in vol_vals:
                    for cd in cd_vals:
                        for tr in trail_vals:
                            grid.append({
                                "tf_min": tf,
                                "sl_mult": sl,
                                "tp_mult": tp,
                                "vol_mult": vol,
                                "cooldown": cd,
                                "use_trail": tr,
                            })
    return grid


def run_optimization_sync(payload: Dict[str, Any]) -> Dict[str, Any]:
    t0 = time.time()
    sym = str(payload.get("symbol") or "BTCUSDT").upper()
    source = "tick" if str(payload.get("source") or "fast_1m").lower() == "tick" else "fast_1m"
    days = int(payload.get("days") or 365)
    mode = str(payload.get("mode") or "fast").lower()
    objective = str(payload.get("objective") or "balanced").lower()
    use_wfo = bool(payload.get("use_wfo", True))

    base_cfg = {
        "source": source,
        "capital": float(payload.get("capital") or 100000),
        "risk_pct": float(payload.get("risk_pct") or 1.0),
        "leverage": float(payload.get("leverage") or 2.0),
        "fee_rt": float(payload.get("fee_rt") if payload.get("fee_rt") is not None else 0.00075),
    }

    rules = {
        "min_cagr": float(payload.get("min_cagr") if payload.get("min_cagr") is not None else 15.0),
        "max_dd": float(payload.get("max_dd") if payload.get("max_dd") is not None else 15.0),
        "min_sharpe": float(payload.get("min_sharpe") if payload.get("min_sharpe") is not None else 1.0),
        "min_calmar": float(payload.get("min_calmar") if payload.get("min_calmar") is not None else 1.0),
        "min_trades": int(payload.get("min_trades") if payload.get("min_trades") is not None else 15),
    }

    grid = _build_grid(mode, days)
    tfs_needed = sorted({g["tf_min"] for g in grid})

    OPT_STATE["msg"] = f"Loading {sym} ({days}d, {source}) bars for TFs {tfs_needed}..."
    bars_by_tf: Dict[int, list] = {}
    for tf in tfs_needed:
        b = load_bars(sym, days=days, tf_min=tf, source=source)
        if len(b) >= max(40, (240 // tf) + 10):
            bars_by_tf[tf] = b

    if not bars_by_tf:
        raise ValueError(f"No cached {source} data for {sym}. Click '1. Sync Data' first.")

    splits_by_tf: Dict[int, tuple] = {}
    for tf, blist in bars_by_tf.items():
        cut = int(len(blist) * 0.70)
        warmup = max(25, (240 // tf) + 1)
        train_bars = blist[:cut]
        oos_bars = blist[max(0, cut - warmup):]
        splits_by_tf[tf] = (train_bars, oos_bars)

    valid_grid = [g for g in grid if g["tf_min"] in bars_by_tf]
    total_evals = len(valid_grid) * len(STRATEGY_META)
    OPT_STATE["total"] = total_evals
    OPT_STATE["done"] = 0

    best_per_strategy = []
    done_cnt = 0

    for meta in STRATEGY_META:
        skey = meta["key"]
        OPT_STATE["msg"] = f"Optimizing {meta['name']}..."
        passing: List[dict] = []
        fallback: List[dict] = []

        for g in valid_grid:
            tf = g["tf_min"]
            cfg = {**base_cfg, **g}
            fm = simulate_strategy(bars_by_tf[tf], skey, cfg)["metrics"]

            oos_m = None
            train_m = None
            wfo_status = "Skipped"
            if use_wfo and fm["trades"] >= max(4, rules["min_trades"] // 2) and fm["net_pnl"] > 0:
                tr_b, oos_b = splits_by_tf[tf]
                train_m = simulate_strategy(tr_b, skey, cfg)["metrics"]
                oos_m = simulate_strategy(oos_b, skey, cfg)["metrics"]
                if train_m["net_pnl"] > 0 and oos_m["net_pnl"] > 0 and oos_m["sharpe"] > 0:
                    wfo_status = "OOS Verified"
                elif train_m["net_pnl"] > 0 and oos_m["net_pnl"] <= 0:
                    wfo_status = "Overfit Risk"
                else:
                    wfo_status = "Weak OOS"

            fails = _check_constraints(fm, rules)
            score = _score_candidate(fm, objective, oos_m if use_wfo else None)
            entry = {
                "params": g,
                "metrics": _compact_metrics(fm),
                "train_metrics": _compact_metrics(train_m) if train_m else None,
                "oos_metrics": _compact_metrics(oos_m) if oos_m else None,
                "wfo_status": wfo_status,
                "score": score,
                "passed": len(fails) == 0,
                "fails": fails,
            }
            if len(fails) == 0:
                passing.append(entry)
            else:
                fallback.append(entry)

            done_cnt += 1
            if done_cnt % 12 == 0 or done_cnt == total_evals:
                OPT_STATE["done"] = done_cnt

        passing.sort(key=lambda x: x["score"], reverse=True)
        fallback.sort(key=lambda x: (len(x["fails"]), -x["score"]))

        best = passing[0] if passing else (fallback[0] if fallback else None)
        top_alternatives = (passing[1:4] if len(passing) > 1 else fallback[1:4])

        if best is None:
            status_lbl, status_col = "No Data", "muted"
        elif best["passed"] and best["wfo_status"] == "OOS Verified":
            status_lbl, status_col = "Passed + OOS Verified", "green"
        elif best["passed"]:
            status_lbl, status_col = "Passed Conditions", "blue"
        elif best["metrics"]["net_pnl"] > 0:
            status_lbl, status_col = "Partial Match (Profitable)", "amber"
        else:
            status_lbl, status_col = "No Passing Setup", "red"

        best_per_strategy.append({
            "key": skey,
            "name": meta["name"],
            "group": meta["group"],
            "style": meta["style"],
            "tested_setups": len(valid_grid),
            "passing_count": len(passing),
            "status": status_lbl,
            "status_color": status_col,
            "best": best,
            "alternatives": top_alternatives,
        })

    best_per_strategy.sort(
        key=lambda r: (
            1 if (r["best"] and r["best"]["passed"]) else 0,
            1 if (r["best"] and r["best"]["wfo_status"] == "OOS Verified") else 0,
            r["best"]["score"] if r["best"] else -9999.0,
        ),
        reverse=True,
    )

    elapsed = round(time.time() - t0, 2)
    return {
        "ok": True,
        "symbol": sym,
        "source": source,
        "days": days,
        "mode": mode,
        "objective": objective,
        "use_wfo": use_wfo,
        "rules": rules,
        "base_cfg": base_cfg,
        "total_evals": total_evals,
        "elapsed_sec": elapsed,
        "strategies": best_per_strategy,
    }


def start_optimization(payload: Dict[str, Any]) -> bool:
    if not _OPT_LOCK.acquire(blocking=False):
        return False
    OPT_STATE.update({
        "running": True,
        "done": 0,
        "total": 1,
        "msg": "Starting per-strategy optimization...",
        "error": "",
    })

    def _worker():
        try:
            res = run_optimization_sync(payload)
            OPT_STATE["result"] = res
            OPT_STATE["msg"] = f"Completed {res['total_evals']} backtests in {res['elapsed_sec']}s"
        except Exception as e:
            OPT_STATE["error"] = str(e)
            OPT_STATE["msg"] = f"Error: {e}"
        finally:
            OPT_STATE["running"] = False
            _OPT_LOCK.release()

    threading.Thread(target=_worker, daemon=True).start()
    return True
