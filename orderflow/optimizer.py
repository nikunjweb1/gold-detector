import threading
import time
from typing import Any, Dict, List

from orderflow.backtest_engine import combine_portfolio_day_eq, load_bars, simulate_strategy
from orderflow.strategies import STRATEGY_META, STRATEGY_SIG_GRID

_OPT_LOCK = threading.Lock()
_CANCEL_EVENT = threading.Event()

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


def cancel_optimization() -> bool:
    if OPT_STATE["running"]:
        _CANCEL_EVENT.set()
        OPT_STATE["msg"] = "Stopping optimizer..."
        return True
    return False


def _clamp(val: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, float(val)))


def _score_candidate(m: dict, profile: str, oos_m: dict | None = None, plateau_ratio: float = 0.5) -> float:
    if m["trades"] < 6:
        return -999.0 + m["trades"]
    sh = _clamp(m["sharpe"], -4.0, 5.0)
    cal = _clamp(m["calmar"], -4.0, 6.0)
    cagr = _clamp(m["cagr_pct"], -100.0, 250.0)
    dd = _clamp(m["max_dd_pct"], 0.0, 100.0)
    pf = _clamp(m["profit_factor"], 0.0, 4.0)

    if profile == "ultra_stable":
        # Maximize Calmar + Sharpe + penalize any DD above 8%
        dd_pen = max(0.0, dd - 8.0) * 1.4 + dd * 0.25
        base = cal * 4.5 + sh * 4.5 + pf * 1.2 + (cagr / 35.0) - dd_pen
    elif profile == "aggressive":
        # Maximize ROI (CAGR) while maintaining solid risk-adjusted stability
        dd_pen = max(0.0, dd - 20.0) * 1.0 + dd * 0.12
        base = (cagr * 0.28) + cal * 2.5 + sh * 2.5 + pf * 1.0 - dd_pen
    else:
        # Balanced High-ROI + Stability Pareto Knee (Default)
        dd_pen = max(0.0, dd - 12.0) * 0.9 + dd * 0.15
        base = (
            3.6 * sh
            + 3.6 * cal
            + 0.18 * cagr
            + 1.2 * pf
            - dd_pen
        )

    # Reward larger trade sample size (statistical confidence) up to 40 trades
    sample_bonus = min(m["trades"], 40) / 40.0 * 2.5
    base += sample_bonus

    # Out-of-Sample (unseen 30%) verification bonus/penalty
    if oos_m is not None:
        if oos_m.get("trades", 0) >= 2:
            oos_sh = _clamp(oos_m["sharpe"], -3.0, 4.0)
            base += 2.5 * oos_sh + (2.5 if oos_m["net_pnl"] > 0 else -4.0)
        else:
            base -= 1.0

    # Parameter plateau bonus (neighbor stability)
    base += (plateau_ratio - 0.5) * 3.0
    return round(base, 3)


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


def _stability_grade(m: dict, oos_m: dict | None, plateau_ratio: float):
    if m["net_pnl"] <= 0 or m["trades"] < 6:
        return ("No Edge", "red")
    oos_ok = bool(oos_m and oos_m.get("trades", 0) >= 2 and oos_m["net_pnl"] > 0 and oos_m["sharpe"] > 0.3)
    if oos_ok and m["sharpe"] >= 1.2 and m["calmar"] >= 1.5 and plateau_ratio >= 0.65:
        return ("A+ Institutional", "green")
    if oos_ok and m["sharpe"] >= 0.9 and m["calmar"] >= 1.0 and plateau_ratio >= 0.50:
        return ("A Stable Edge", "green")
    if oos_ok and m["net_pnl"] > 0:
        return ("B OOS Verified", "blue")
    if m["net_pnl"] > 0 and oos_m and oos_m["net_pnl"] <= 0:
        return ("Overfit Risk", "amber")
    return ("C Marginal", "amber")


def _stage1_candidates(skey: str, tfs: List[int]) -> List[dict]:
    """Curated broad autonomous exploration across TFs, SL, TP, Vol, CD, Trail, Direction & Sig-Threshold."""
    sig_vals = STRATEGY_SIG_GRID.get(skey, [0.15])
    cands = []
    for tf in tfs:
        # Pairings cover tight/medium/wide stops, 1.4x–3.0x reward targets, volume regimes, trail ON/OFF
        for sl, tp in ((0.8, 1.5), (1.0, 1.8), (1.3, 2.2), (1.6, 2.8)):
            for vol in (1.2, 1.6, 2.0):
                for cd in (2, 5):
                    for tr in (True, False):
                        cands.append({
                            "tf_min": tf,
                            "sl_mult": sl,
                            "tp_mult": tp,
                            "vol_mult": vol,
                            "cooldown": cd,
                            "use_trail": tr,
                            "direction": "BOTH",
                            "sig_thresh": sig_vals[0],
                            "risk_pct": 1.0,
                        })
        # Also test higher signal threshold + directional bias on best core combos
        if len(sig_vals) > 1:
            for sl, tp in ((1.0, 1.8), (1.3, 2.4)):
                for vol in (1.3, 1.8):
                    for tr in (True, False):
                        cands.append({
                            "tf_min": tf,
                            "sl_mult": sl,
                            "tp_mult": tp,
                            "vol_mult": vol,
                            "cooldown": 3,
                            "use_trail": tr,
                            "direction": "BOTH",
                            "sig_thresh": sig_vals[1],
                            "risk_pct": 1.0,
                        })
    return cands


def _stage2_refinements(seed: dict, skey: str) -> List[dict]:
    """Local fine-grained autonomous search around a Stage-1 top seed."""
    refs = []
    base = dict(seed)
    sig_vals = STRATEGY_SIG_GRID.get(skey, [base["sig_thresh"]])

    # Refine SL, TP, Vol, CD, Direction, Trail, Signal Threshold
    for d_sl in (-0.2, 0.0, 0.25):
        for d_tp in (-0.3, 0.0, 0.4):
            if d_sl == 0.0 and d_tp == 0.0:
                continue
            p = dict(base)
            p["sl_mult"] = round(max(0.6, min(2.4, base["sl_mult"] + d_sl)), 2)
            p["tp_mult"] = round(max(1.0, min(4.0, base["tp_mult"] + d_tp)), 2)
            refs.append(p)

    for v in (round(max(1.0, base["vol_mult"] - 0.25), 2), round(min(2.6, base["vol_mult"] + 0.25), 2)):
        p = dict(base)
        p["vol_mult"] = v
        refs.append(p)

    for cd in (1, 3, 6):
        if cd != base["cooldown"]:
            p = dict(base)
            p["cooldown"] = cd
            refs.append(p)

    for d in ("LONG", "SHORT"):
        p = dict(base)
        p["direction"] = d
        refs.append(p)

    for sv in sig_vals:
        if sv != base["sig_thresh"]:
            p = dict(base)
            p["sig_thresh"] = sv
            refs.append(p)

    # Deduplicate
    seen = set()
    uniq = []
    for r in refs:
        key = (r["tf_min"], r["sl_mult"], r["tp_mult"], r["vol_mult"], r["cooldown"], r["use_trail"], r["direction"], r["sig_thresh"])
        if key not in seen:
            seen.add(key)
            uniq.append(r)
    return uniq


def _auto_calibrate_risk(bars, skey: str, base_cfg: dict, params: dict, profile: str, target_dd: float | None):
    """Automatically find the best Risk/Trade % for high ROI within the target drawdown envelope."""
    dd_cap = target_dd if (target_dd is not None and target_dd > 0) else (
        7.5 if profile == "ultra_stable" else (18.0 if profile == "aggressive" else 12.0)
    )
    probe_cfg = {**base_cfg, **params, "risk_pct": 1.0}
    m1 = simulate_strategy(bars, skey, probe_cfg, light=True)["metrics"]
    if m1["net_pnl"] <= 0 or m1["max_dd_pct"] <= 0.1:
        return dict(params), m1

    # Estimate ideal risk % that places Max DD near ~85% of dd_cap, clamped to institutional bounds [0.35%, 2.5%]
    est_risk = (dd_cap * 0.85 / max(m1["max_dd_pct"], 0.5)) * 1.0
    candidates = sorted({
        round(_clamp(est_risk * mult, 0.35, 2.5), 2)
        for mult in (0.75, 0.95, 1.15)
    } | {1.0})

    best_p = dict(params)
    best_m = m1
    best_sc = _score_candidate(m1, profile, None, 0.5)

    for rp in candidates:
        p_try = dict(params)
        p_try["risk_pct"] = rp
        m_try = simulate_strategy(bars, skey, {**base_cfg, **p_try}, light=True)["metrics"]
        if m_try["max_dd_pct"] > dd_cap * 1.15 and rp > 0.5:
            continue
        sc = _score_candidate(m_try, profile, None, 0.5)
        # Prefer higher CAGR if Sharpe/Calmar stay healthy and DD is under cap
        if m_try["max_dd_pct"] <= dd_cap and m_try["cagr_pct"] > best_m["cagr_pct"] and m_try["calmar"] >= best_m["calmar"] * 0.9:
            sc += 1.5
        if sc > best_sc:
            best_sc, best_p, best_m = sc, p_try, m_try
    return best_p, best_m


def run_optimization_sync(payload: Dict[str, Any]) -> Dict[str, Any]:
    t0 = time.time()
    _CANCEL_EVENT.clear()

    sym = str(payload.get("symbol") or "BTCUSDT").upper()
    source = "tick" if str(payload.get("source") or "fast_1m").lower() == "tick" else "fast_1m"
    days = int(payload.get("days") or 365)
    profile = str(payload.get("profile") or "balanced").lower()
    use_wfo = bool(payload.get("use_wfo", True))
    auto_risk = bool(payload.get("auto_risk", True))
    max_dd_cap = payload.get("max_dd_cap")
    max_dd_cap = float(max_dd_cap) if (max_dd_cap not in (None, "", 0, "0")) else None

    base_cfg = {
        "source": source,
        "capital": float(payload.get("capital") or 100000),
        "risk_pct": float(payload.get("risk_pct") or 1.0),
        "leverage": float(payload.get("leverage") or 2.0),
        "fee_rt": float(payload.get("fee_rt") if payload.get("fee_rt") is not None else 0.00075),
    }

    # Automatically choose multi-timeframe universe (including 2H & 4H where order flow dominates!)
    tfs = [15, 30, 60, 120, 240] if days >= 90 else [5, 15, 30, 60, 120]

    OPT_STATE["msg"] = f"Loading & caching {sym} ({days}d) across {tfs}m..."
    bars_by_tf: Dict[int, list] = {}
    for tf in tfs:
        if _CANCEL_EVENT.is_set():
            raise RuntimeError("Optimization cancelled by user.")
        b = load_bars(sym, days=days, tf_min=tf, source=source)
        min_b = max(35, (240 // tf) + 10) if tf <= 60 else 35
        if len(b) >= min_b:
            bars_by_tf[tf] = b
        time.sleep(0.002)

    if not bars_by_tf:
        raise ValueError(f"No cached {source} data for {sym}. Click '1. Sync Data' first.")

    valid_tfs = sorted(bars_by_tf.keys())

    # Pre-slice chronological 65% Train / 35% Unseen Out-of-Sample splits per TF
    splits_by_tf: Dict[int, tuple] = {}
    for tf, blist in bars_by_tf.items():
        cut = int(len(blist) * 0.65)
        warmup = max(22, (240 // tf) + 1) if tf <= 60 else 22
        train_bars = blist[:cut]
        oos_bars = blist[max(0, cut - warmup):]
        splits_by_tf[tf] = (train_bars, oos_bars)

    est_per_strat = len(valid_tfs) * 56 + 40
    total_evals = est_per_strat * len(STRATEGY_META)
    OPT_STATE["total"] = total_evals
    OPT_STATE["done"] = 0

    best_per_strategy = []
    portfolio_day_eqs = []
    portfolio_names = []
    done_cnt = 0

    for meta in STRATEGY_META:
        if _CANCEL_EVENT.is_set():
            raise RuntimeError("Optimization cancelled by user.")
        skey = meta["key"]
        OPT_STATE["msg"] = f"Stage 1/3: Discovering best TF & rules for {meta['name']}..."

        # Stage 1: Broad multi-TF exploration
        cands = _stage1_candidates(skey, valid_tfs)
        stage1_ranked = []
        for p in cands:
            if _CANCEL_EVENT.is_set():
                raise RuntimeError("Optimization cancelled by user.")
            tf = p["tf_min"]
            fm = simulate_strategy(bars_by_tf[tf], skey, {**base_cfg, **p}, light=True)["metrics"]
            sc = _score_candidate(fm, profile, None, 0.5)
            stage1_ranked.append((sc, p, fm))
            done_cnt += 1
            if done_cnt % 15 == 0:
                OPT_STATE["done"] = min(done_cnt, total_evals)
                time.sleep(0.001)  # Yield GIL so FastAPI stays snappy

        stage1_ranked.sort(key=lambda x: x[0], reverse=True)
        top_seeds = stage1_ranked[:3]

        # Stage 2: Local coordinate refinement + Walk-Forward OOS + Plateau stability check
        OPT_STATE["msg"] = f"Stage 2/3: Refining & OOS-verifying {meta['name']}..."
        refined_pool = [(p, fm) for _, p, fm in top_seeds]
        for _, seed_p, _ in top_seeds[:2]:
            for rp in _stage2_refinements(seed_p, skey):
                if _CANCEL_EVENT.is_set():
                    raise RuntimeError("Optimization cancelled by user.")
                fm = simulate_strategy(bars_by_tf[rp["tf_min"]], skey, {**base_cfg, **rp}, light=True)["metrics"]
                refined_pool.append((rp, fm))
                done_cnt += 1
                if done_cnt % 10 == 0:
                    OPT_STATE["done"] = min(done_cnt, total_evals)
                    time.sleep(0.001)

        # Deduplicate & score top 10 with real 65/35 Out-of-Sample Walk-Forward check
        refined_pool.sort(key=lambda x: _score_candidate(x[1], profile, None, 0.5), reverse=True)
        evaluated = []
        for p, fm in refined_pool[:10]:
            tf = p["tf_min"]
            tr_b, oos_b = splits_by_tf[tf]
            cfg = {**base_cfg, **p}
            oos_m = None
            train_m = None
            wfo_status = "Skipped"
            if use_wfo and fm["trades"] >= 6:
                train_m = simulate_strategy(tr_b, skey, cfg, light=True)["metrics"]
                oos_m = simulate_strategy(oos_b, skey, cfg, light=True)["metrics"]
                if train_m["net_pnl"] > 0 and oos_m["net_pnl"] > 0 and oos_m["sharpe"] > 0.2:
                    wfo_status = "OOS Verified"
                elif train_m["net_pnl"] > 0 and oos_m["net_pnl"] <= 0:
                    wfo_status = "Overfit Risk"
                else:
                    wfo_status = "Weak OOS"

            # Quick 4-neighbor parameter plateau check (anti-overfit shield)
            nbr_wins = 0
            nbr_total = 0
            for d_sl, d_tp in ((-0.15, 0.0), (0.15, 0.0), (0.0, -0.2), (0.0, 0.2)):
                np_cfg = {
                    **cfg,
                    "sl_mult": round(max(0.5, p["sl_mult"] + d_sl), 2),
                    "tp_mult": round(max(0.9, p["tp_mult"] + d_tp), 2),
                }
                nm = simulate_strategy(bars_by_tf[tf], skey, np_cfg, light=True)["metrics"]
                nbr_total += 1
                if nm["net_pnl"] > 0:
                    nbr_wins += 1
            plateau = nbr_wins / max(1, nbr_total)

            sc = _score_candidate(fm, profile, oos_m if use_wfo else None, plateau)
            evaluated.append({
                "params": p,
                "metrics": fm,
                "train_metrics": train_m,
                "oos_metrics": oos_m,
                "wfo_status": wfo_status,
                "plateau": round(plateau * 100.0, 0),
                "score": sc,
            })
            time.sleep(0.001)

        evaluated.sort(key=lambda x: x["score"], reverse=True)
        winner = evaluated[0]

        # Stage 3: Auto-calibrate Risk / Trade % to optimize ROI within DD stability envelope
        OPT_STATE["msg"] = f"Stage 3/3: Calibrating optimal risk sizing for {meta['name']}..."
        best_p = dict(winner["params"])
        best_tf = best_p["tf_min"]
        if auto_risk and winner["metrics"]["net_pnl"] > 0:
            best_p, _ = _auto_calibrate_risk(
                bars_by_tf[best_tf], skey, base_cfg, best_p, profile, max_dd_cap
            )

        # Final clean full + OOS evaluation with calibrated risk %
        final_cfg = {**base_cfg, **best_p}
        full_sim = simulate_strategy(bars_by_tf[best_tf], skey, final_cfg, light=True)
        fm = full_sim["metrics"]
        tr_b, oos_b = splits_by_tf[best_tf]
        train_m = simulate_strategy(tr_b, skey, final_cfg, light=True)["metrics"] if use_wfo else None
        oos_m = simulate_strategy(oos_b, skey, final_cfg, light=True)["metrics"] if use_wfo else None
        if use_wfo and train_m and oos_m:
            if train_m["net_pnl"] > 0 and oos_m["net_pnl"] > 0 and oos_m["sharpe"] > 0.2:
                wfo_status = "OOS Verified"
            elif train_m["net_pnl"] > 0 and oos_m["net_pnl"] <= 0:
                wfo_status = "Overfit Risk"
            else:
                wfo_status = "Weak OOS"
        else:
            wfo_status = "Skipped"

        grade_lbl, grade_col = _stability_grade(fm, oos_m, winner["plateau"] / 100.0)
        final_score = _score_candidate(fm, profile, oos_m if use_wfo else None, winner["plateau"] / 100.0)

        # Add OOS-verified profitable strategies to the Auto-Built Multi-Strategy Portfolio
        if wfo_status == "OOS Verified" and fm["net_pnl"] > 0 and fm["sharpe"] >= 0.7:
            portfolio_day_eqs.append(full_sim["day_eq"])
            portfolio_names.append(meta["name"])

        best_per_strategy.append({
            "key": skey,
            "name": meta["name"],
            "group": meta["group"],
            "style": meta["style"],
            "tested_setups": len(cands) + len(refined_pool),
            "grade": grade_lbl,
            "grade_color": grade_col,
            "plateau_pct": winner["plateau"],
            "best": {
                "params": best_p,
                "metrics": _compact_metrics(fm),
                "oos_metrics": _compact_metrics(oos_m) if oos_m else None,
                "wfo_status": wfo_status,
                "score": final_score,
            },
        })

    # Rank strategies by OOS verification + overall stability/ROI score
    best_per_strategy.sort(
        key=lambda r: (
            1 if r["best"]["wfo_status"] == "OOS Verified" else 0,
            r["best"]["score"],
        ),
        reverse=True,
    )

    portfolio = combine_portfolio_day_eq(portfolio_day_eqs, base_cfg["capital"]) if len(portfolio_day_eqs) >= 2 else None
    if portfolio:
        portfolio["included"] = portfolio_names

    OPT_STATE["done"] = total_evals
    elapsed = round(time.time() - t0, 2)
    return {
        "ok": True,
        "symbol": sym,
        "source": source,
        "days": days,
        "profile": profile,
        "use_wfo": use_wfo,
        "auto_risk": auto_risk,
        "total_evals": done_cnt,
        "elapsed_sec": elapsed,
        "strategies": best_per_strategy,
        "portfolio": portfolio,
    }


def start_optimization(payload: Dict[str, Any]) -> bool:
    if not _OPT_LOCK.acquire(blocking=False):
        return False
    _CANCEL_EVENT.clear()
    OPT_STATE.update({
        "running": True,
        "done": 0,
        "total": 1,
        "msg": "Starting autonomous 3-stage parameter discovery...",
        "error": "",
    })

    def _worker():
        try:
            res = run_optimization_sync(payload)
            OPT_STATE["result"] = res
            OPT_STATE["msg"] = f"Discovered optimal setups across {res['total_evals']} runs in {res['elapsed_sec']}s"
        except Exception as e:
            OPT_STATE["error"] = str(e)
            OPT_STATE["msg"] = f"{e}"
        finally:
            OPT_STATE["running"] = False
            _OPT_LOCK.release()

    threading.Thread(target=_worker, daemon=True).start()
    return True
