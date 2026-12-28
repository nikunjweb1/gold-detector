"""
Gold Detector — Zero-Leakage True-Tick Autonomous Discovery Engine (v11.1)

Institutional 4-Stage Pipeline (ALL final decisions & displayed metrics on REAL BYBIT TICKS):
  1. Stage 1/4 (Fast Screen on Train 80% Tick-Derived Footprints):
       Explores 15m–4H, SL, TP, Vol, CD, Trail & signal threshold STRICTLY inside Train (0..80% minus embargo).
  2. Stage 2/4 (Purged Inner WFO & 8-Neighbor Full-Dimensional Plateau on Train 80%):
       Refines top seeds, checks inner purged validation fold, and perturbs SL, TP, Vol & CD.
  3. Stage 3/4 (Train-Only Risk Calibration + Top-3 Finalists True Tick-by-Tick Tournament):
       Calibrates risk % strictly on Train (80%), then replays the TOP 3 distinct finalists per
       strategy DIRECTLY on `ticks_merged/{SYM}.parquet` (Train 80% window ONLY — zero holdout leakage!)
       so REAL MILLISECOND TICK REPLAY selects the winning setup (eliminates bar-level illusions!).
  4. Stage 4/4 (Untouched Final 20% Holdout + Full 100% Tick-Verified Evaluation):
       Evaluates the tick-selected winner ONCE on the strictly disjoint last 20% Holdout ticks
       and full tick window, computing exact Bailey & Lopez de Prado DSR across all evaluated
       trials and 1,000-run Monte Carlo 95% DD stress testing.
"""

import glob
import os
import threading
import time
from typing import Any, Dict, List, Optional

from orderflow.backtest_engine import (
    combine_portfolio_day_eq,
    get_default_spread_bps,
    load_bars,
    simulate_strategy,
)
from orderflow.data_builder import MERGED_TICKS_DIR, TICKS_DIR
from orderflow.funding_history import load_funding_history
from orderflow.stats_utils import return_moments
from orderflow.strategies import STRATEGY_META, STRATEGY_SIG_GRID
from orderflow.tick_compactor import pull_and_merge_symbol
from orderflow.tick_engine import clear_local_ticks, get_available_tick_dates, run_tick_backtest_sync

_OPT_LOCK = threading.Lock()
_CANCEL_EVENT = threading.Event()

OPT_STATE: Dict[str, Any] = {
    "running": False, "done": 0, "total": 0,
    "msg": "Idle", "error": "", "result": None,
}


def get_opt_status() -> Dict[str, Any]:
    return {
        "running": OPT_STATE["running"], "done": OPT_STATE["done"], "total": OPT_STATE["total"],
        "msg": OPT_STATE["msg"], "error": OPT_STATE["error"],
        "has_result": OPT_STATE["result"] is not None, "result": OPT_STATE["result"],
    }


def cancel_optimization() -> bool:
    if OPT_STATE["running"]:
        _CANCEL_EVENT.set()
        OPT_STATE["msg"] = "Stopping optimizer..."
        return True
    return False


def _clamp(val: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, float(val)))


def _score_candidate(m: dict, profile: str, val_m: Optional[dict] = None, plateau_ratio: float = 0.5) -> float:
    if m["trades"] < 10:
        return -999.0 + m["trades"]
    sh = _clamp(m["sharpe"], -4.0, 5.0)
    cal = _clamp(m["calmar"], -4.0, 6.0)
    cagr = _clamp(m["cagr_pct"], -100.0, 250.0)
    dd = _clamp(m["max_dd_pct"], 0.0, 100.0)
    pf = _clamp(m["profit_factor"], 0.0, 4.0)

    if profile == "ultra_stable":
        base = cal * 4.5 + sh * 4.5 + pf * 1.2 + (cagr / 35.0) - (max(0.0, dd - 8.0) * 1.4 + dd * 0.25)
    elif profile == "aggressive":
        base = (cagr * 0.28) + cal * 2.5 + sh * 2.5 + pf * 1.0 - (max(0.0, dd - 20.0) * 1.0 + dd * 0.12)
    else:
        base = 3.6 * sh + 3.6 * cal + 0.18 * cagr + 1.2 * pf - (max(0.0, dd - 12.0) * 0.9 + dd * 0.15)

    base += (min(m["trades"], 50) / 50.0) * 3.5

    if val_m is not None:
        if val_m.get("trades", 0) >= 4:
            base += 2.5 * _clamp(val_m["sharpe"], -3.0, 4.0) + (2.5 if val_m["net_pnl"] > 0 else -4.0)
        else:
            base -= 1.5

    base += (plateau_ratio - 0.5) * 3.5
    return round(base, 3)


def _compact_metrics(m: dict) -> dict:
    return {
        "trades": m["trades"], "win_rate": m["win_rate"], "profit_factor": m["profit_factor"],
        "gross_pnl": m["gross_pnl"], "total_fees": m["total_fees"],
        "total_funding": m.get("total_funding", 0.0),
        "stop_slippage_usd": m.get("stop_slippage_usd", 0.0),
        "net_pnl": m["net_pnl"], "net_ret_pct": m["net_ret_pct"],
        "cagr_pct": m["cagr_pct"], "max_dd_pct": m["max_dd_pct"],
        "mc_dd_95": m.get("mc_dd_95", 0.0),
        "sharpe": m["sharpe"], "sortino": m["sortino"], "calmar": m["calmar"],
        "dsr": m.get("dsr", 0.0), "dsr_pct": m.get("dsr_pct", 0.0), "dsr_label": m.get("dsr_label", ""),
        "rr_ratio": m["rr_ratio"], "expectancy": m["expectancy"],
        "avg_hold_min": m.get("avg_hold_min", 0.0),
    }


def _stability_grade(m: dict, holdout_m: Optional[dict], plateau_ratio: float, dsr_val: float):
    if m["trades"] < 15:
        return ("Low Sample (<15)", "muted")
    if m["net_pnl"] <= 0:
        return ("No Edge", "red")
    if m["trades"] < 25:
        return ("Low Sample (<25)", "amber")

    ho_ok = bool(holdout_m and holdout_m.get("trades", 0) >= 5 and holdout_m["net_pnl"] > 0 and holdout_m["sharpe"] > 0.25)
    if ho_ok and m["sharpe"] >= 1.2 and m["calmar"] >= 1.4 and plateau_ratio >= 0.65 and dsr_val >= 0.80:
        return ("A+ Tick Verified", "green")
    if ho_ok and m["sharpe"] >= 0.85 and m["calmar"] >= 0.9 and plateau_ratio >= 0.50:
        return ("A Stable Edge", "green")
    if ho_ok and m["net_pnl"] > 0:
        return ("B Holdout Verified", "blue")
    if m["net_pnl"] > 0 and holdout_m and holdout_m["net_pnl"] <= 0:
        return ("Overfit Risk", "amber")
    return ("C Marginal", "amber")


def _stage1_candidates(skey: str, tfs: List[int]) -> List[dict]:
    sig_vals = STRATEGY_SIG_GRID.get(skey, [0.15])
    cands = []
    for tf in tfs:
        for sl, tp in ((0.8, 1.5), (1.0, 1.8), (1.3, 2.2), (1.6, 2.8)):
            for vol in (1.2, 1.6, 2.0):
                for cd in (2, 5):
                    for tr in (True, False):
                        cands.append({
                            "tf_min": tf, "sl_mult": sl, "tp_mult": tp, "vol_mult": vol,
                            "cooldown": cd, "use_trail": tr, "direction": "BOTH",
                            "sig_thresh": sig_vals[0], "risk_pct": 1.0,
                        })
        if len(sig_vals) > 1:
            for sl, tp in ((1.0, 1.8), (1.3, 2.4)):
                for vol in (1.3, 1.8):
                    for tr in (True, False):
                        cands.append({
                            "tf_min": tf, "sl_mult": sl, "tp_mult": tp, "vol_mult": vol,
                            "cooldown": 3, "use_trail": tr, "direction": "BOTH",
                            "sig_thresh": sig_vals[1], "risk_pct": 1.0,
                        })
    return cands


def _stage2_refinements(seed: dict, skey: str) -> List[dict]:
    refs = []
    base = dict(seed)
    sig_vals = STRATEGY_SIG_GRID.get(skey, [base["sig_thresh"]])
    for d_sl in (-0.2, 0.0, 0.25):
        for d_tp in (-0.3, 0.0, 0.4):
            if d_sl == 0.0 and d_tp == 0.0:
                continue
            p = dict(base)
            p["sl_mult"] = round(max(0.6, min(2.4, base["sl_mult"] + d_sl)), 2)
            p["tp_mult"] = round(max(1.0, min(4.0, base["tp_mult"] + d_tp)), 2)
            refs.append(p)
    for v in (round(max(1.0, base["vol_mult"] - 0.25), 2), round(min(2.6, base["vol_mult"] + 0.25), 2)):
        p = dict(base); p["vol_mult"] = v; refs.append(p)
    for cd in (1, 3, 6):
        if cd != base["cooldown"]:
            p = dict(base); p["cooldown"] = cd; refs.append(p)
    for d in ("LONG", "SHORT"):
        p = dict(base); p["direction"] = d; refs.append(p)
    for sv in sig_vals:
        if sv != base["sig_thresh"]:
            p = dict(base); p["sig_thresh"] = sv; refs.append(p)
    seen, uniq = set(), []
    for r in refs:
        k = (r["tf_min"], r["sl_mult"], r["tp_mult"], r["vol_mult"], r["cooldown"], r["use_trail"], r["direction"], r["sig_thresh"])
        if k not in seen:
            seen.add(k); uniq.append(r)
    return uniq


def _auto_calibrate_risk_on_train_only(train_bars, skey, base_cfg, params, profile, target_dd, f_ts, f_rt):
    """STRICTLY uses Train (80%) — zero leakage into Final Holdout (20%)!"""
    dd_cap = target_dd if (target_dd is not None and target_dd > 0) else (
        7.5 if profile == "ultra_stable" else (18.0 if profile == "aggressive" else 12.0)
    )
    m1 = simulate_strategy(train_bars, skey, {**base_cfg, **params, "risk_pct": 1.0}, light=True, funding_ts=f_ts, funding_rates=f_rt)["metrics"]
    if m1["net_pnl"] <= 0 or m1["max_dd_pct"] <= 0.1:
        return dict(params)
    est_risk = (dd_cap * 0.85 / max(m1["max_dd_pct"], 0.5))
    cands = sorted({round(_clamp(est_risk * mult, 0.35, 2.5), 2) for mult in (0.75, 0.95, 1.15)} | {1.0})
    best_p, best_m, best_sc = dict(params), m1, _score_candidate(m1, profile, None, 0.5)
    for rp in cands:
        pt = {**params, "risk_pct": rp}
        mt = simulate_strategy(train_bars, skey, {**base_cfg, **pt}, light=True, funding_ts=f_ts, funding_rates=f_rt)["metrics"]
        if mt["max_dd_pct"] > dd_cap * 1.15 and rp > 0.5:
            continue
        sc = _score_candidate(mt, profile, None, 0.5)
        if mt["max_dd_pct"] <= dd_cap and mt["cagr_pct"] > best_m["cagr_pct"] and mt["calmar"] >= best_m["calmar"] * 0.9:
            sc += 1.5
        if sc > best_sc:
            best_sc, best_p, best_m = sc, pt, mt
    return best_p


def _compute_disjoint_day_splits(tick_dates: List[str], embargo_days: int = 3) -> Dict[str, str]:
    """
    Day-exact disjoint chronological split aligned with `ticks_merged/{SYM}.parquet`:
      - Train:   tick_dates[0] .. train_end_day (~first 80%, minus embargo_days gap)
      - Embargo: `embargo_days` gap so open Train trades cannot overlap into Final Holdout
      - Holdout: holdout_start_day .. tick_dates[-1] (untouched final ~20%)
    """
    n = len(tick_dates)
    ho_idx = max(1, min(n - 1, int(round(n * 0.80))))
    tr_end_idx = max(0, ho_idx - embargo_days - 1)
    if tr_end_idx < 10:
        tr_end_idx = max(0, ho_idx - 1)
    return {
        "full_start": tick_dates[0],
        "full_end": tick_dates[-1],
        "train_end": tick_dates[tr_end_idx],
        "holdout_start": tick_dates[ho_idx],
        "holdout_days": n - ho_idx,
    }


def _dedupe_top_finalists(evaluated: List[Dict[str, Any]], max_n: int = 3) -> List[Dict[str, Any]]:
    """Selects top `max_n` distinct parameter configurations for true tick-by-tick tournament."""
    picked = []
    seen = set()
    for ev in evaluated:
        p = ev["params"]
        sig = (p["tf_min"], p["sl_mult"], p["tp_mult"], p["vol_mult"], p["cooldown"], p["use_trail"], p["direction"], p["sig_thresh"])
        if sig in seen:
            continue
        seen.add(sig)
        picked.append(ev)
        if len(picked) >= max_n:
            break
    return picked


def run_optimization_sync(payload: Dict[str, Any]) -> Dict[str, Any]:
    t0 = time.time()
    _CANCEL_EVENT.clear()

    sym = str(payload.get("symbol") or "BTCUSDT").upper()
    days = int(payload.get("days") or 365)
    profile = str(payload.get("profile") or "balanced").lower()
    use_wfo = bool(payload.get("use_wfo", True))
    auto_risk = bool(payload.get("auto_risk", True))
    max_dd_cap = payload.get("max_dd_cap")
    max_dd_cap = float(max_dd_cap) if (max_dd_cap not in (None, "", 0, "0")) else None

    fee_rt = float(payload.get("fee_rt") if payload.get("fee_rt") is not None else 0.0011)
    latency_ms = max(0, min(5000, int(payload.get("latency_ms") if payload.get("latency_ms") is not None else 250)))
    spread_bps = max(0.0, min(50.0, float(payload.get("spread_bps") if payload.get("spread_bps") is not None else get_default_spread_bps(sym))))
    tp_through_ticks = max(0, min(10, int(payload.get("tp_through_ticks") if payload.get("tp_through_ticks") is not None else 1)))
    use_funding = bool(payload.get("use_funding", True))
    auto_fetch_cleanup = bool(payload.get("auto_fetch_cleanup", False))
    remote_name = str(payload.get("remote") or "gdrive5tb")

    base_cfg = {
        "symbol": sym,
        "source": "tick",
        "capital": float(payload.get("capital") or 100000),
        "risk_pct": float(payload.get("risk_pct") or 1.0),
        "leverage": float(payload.get("leverage") or 2.0),
        "fee_rt": fee_rt,
        "spread_bps": spread_bps,
        "latency_ms": latency_ms,
        "tp_through_ticks": tp_through_ticks,
        "use_funding": use_funding,
    }

    # Pull tick archive ONCE before discovery if Zero-SSD mode is active & coin isn't local yet
    fetched_ephemerally = False
    merged_check = os.path.join(MERGED_TICKS_DIR, f"{sym}.parquet")
    daily_check = glob.glob(os.path.join(TICKS_DIR, sym, f"{sym}_*_ticks.parquet"))
    if auto_fetch_cleanup and (not os.path.exists(merged_check)) and (not daily_check):
        OPT_STATE["msg"] = f"Zero-SSD Mode: pulling {sym} lossless archive from {remote_name}: (once for all 6 strategies)..."
        pull_and_merge_symbol(sym, remote=remote_name, cleanup_daily=True)
        fetched_ephemerally = True

    try:
        # Align discovery strictly to the exact date span available inside the local tick vault!
        tick_start, tick_end, tick_dates = get_available_tick_dates(sym, days=days)
        day_splits = _compute_disjoint_day_splits(tick_dates, embargo_days=3)
        train_end_day = day_splits["train_end"]
        holdout_start_day = day_splits["holdout_start"]

        funding_ts, funding_rates, fund_meta = ([], [], {"synced": False, "count": 0})
        if use_funding:
            funding_ts, funding_rates, fund_meta = load_funding_history(sym)

        tfs = [15, 30, 60, 120, 240] if len(tick_dates) >= 90 else [5, 15, 30, 60, 120]
        OPT_STATE["msg"] = f"Loading exact Bybit tick footprints for {sym} ({tick_start} -> {tick_end})..."
        bars_by_tf: Dict[int, list] = {}
        for tf in tfs:
            if _CANCEL_EVENT.is_set():
                raise RuntimeError("Optimization cancelled by user.")
            b = load_bars(sym, days=max(len(tick_dates) + 15, 45), tf_min=tf, source="tick")
            # Clamp end-date strictly to tick_end (fixes mismatch if bars_compact has newer catch-up days!)
            b = [x for x in b if x["day"] <= tick_end]
            min_b = max(45, (240 // tf) + 15) if tf <= 60 else 45
            if len(b) >= min_b:
                bars_by_tf[tf] = b

        if not bars_by_tf:
            raise ValueError(f"No Bybit tick footprints cached for {sym}. Click 'Sync Footprints + Funding' first.")

        valid_tfs = sorted(bars_by_tf.keys())
        splits_by_tf: Dict[int, tuple] = {}
        for tf, blist in bars_by_tf.items():
            warmup = max(22, (240 // tf) + 1) if tf <= 60 else 22
            embargo_bars = 40
            train_all = [b for b in blist if b["day"] <= train_end_day]
            if len(train_all) <= warmup + 15:
                continue
            val_cut = int(len(train_all) * 0.70)
            inner_val = train_all[max(0, val_cut - warmup):]
            splits_by_tf[tf] = (train_all, inner_val)

        valid_tfs = sorted(splits_by_tf.keys())
        if not valid_tfs:
            raise ValueError(f"Not enough history in Train window ({tick_start} -> {train_end_day}) for {sym}.")

        est_per_strat = len(valid_tfs) * 56 + 42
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
            OPT_STATE["msg"] = f"Stage 1/4: Screening Train ({tick_start}->{train_end_day}) for {meta['name']}..."

            trial_srs: List[float] = []
            cands = _stage1_candidates(skey, valid_tfs)
            stage1_ranked = []
            for p in cands:
                if _CANCEL_EVENT.is_set():
                    raise RuntimeError("Optimization cancelled by user.")
                tr_all = splits_by_tf[p["tf_min"]][0]
                fm = simulate_strategy(tr_all, skey, {**base_cfg, **p}, light=True, funding_ts=funding_ts, funding_rates=funding_rates)["metrics"]
                if fm["trades"] >= 5:
                    trial_srs.append(float(fm.get("sr_daily") or 0.0))
                sc = _score_candidate(fm, profile, None, 0.5)
                stage1_ranked.append((sc, p, fm))
                done_cnt += 1
                if done_cnt % 15 == 0:
                    OPT_STATE["done"] = min(done_cnt, total_evals)
                    time.sleep(0.001)

            stage1_ranked.sort(key=lambda x: x[0], reverse=True)
            top_seeds = stage1_ranked[:3]

            OPT_STATE["msg"] = f"Stage 2/4: Purged WFO & 8-Neighbor Plateau for {meta['name']}..."
            refined_pool = [(p, fm) for _, p, fm in top_seeds]
            for _, seed_p, _ in top_seeds[:2]:
                for rp in _stage2_refinements(seed_p, skey):
                    if _CANCEL_EVENT.is_set():
                        raise RuntimeError("Optimization cancelled by user.")
                    tr_all = splits_by_tf[rp["tf_min"]][0]
                    fm = simulate_strategy(tr_all, skey, {**base_cfg, **rp}, light=True, funding_ts=funding_ts, funding_rates=funding_rates)["metrics"]
                    if fm["trades"] >= 5:
                        trial_srs.append(float(fm.get("sr_daily") or 0.0))
                    refined_pool.append((rp, fm))
                    done_cnt += 1
                    if done_cnt % 10 == 0:
                        OPT_STATE["done"] = min(done_cnt, total_evals)
                        time.sleep(0.001)

            refined_pool.sort(key=lambda x: _score_candidate(x[1], profile, None, 0.5), reverse=True)
            evaluated = []
            for p, fm in refined_pool[:10]:
                tf = p["tf_min"]
                tr_all, inner_val = splits_by_tf[tf]
                cfg_try = {**base_cfg, **p}
                val_m = simulate_strategy(inner_val, skey, cfg_try, light=True, funding_ts=funding_ts, funding_rates=funding_rates)["metrics"] if (use_wfo and fm["trades"] >= 8) else None

                nbr_wins = nbr_total = 0
                for d_sl, d_tp, d_vol, d_cd in (
                    (-0.15, 0.0, 0.0, 0), (0.15, 0.0, 0.0, 0),
                    (0.0, -0.2, 0.0, 0), (0.0, 0.2, 0.0, 0),
                    (0.0, 0.0, -0.2, 0), (0.0, 0.0, 0.2, 0),
                    (0.0, 0.0, 0.0, -1), (0.0, 0.0, 0.0, 1),
                ):
                    np_cfg = {
                        **cfg_try,
                        "sl_mult": round(max(0.5, p["sl_mult"] + d_sl), 2),
                        "tp_mult": round(max(0.9, p["tp_mult"] + d_tp), 2),
                        "vol_mult": round(max(0.8, p["vol_mult"] + d_vol), 2),
                        "cooldown": max(0, int(p["cooldown"] + d_cd)),
                    }
                    nm = simulate_strategy(tr_all, skey, np_cfg, light=True, funding_ts=funding_ts, funding_rates=funding_rates)["metrics"]
                    nbr_total += 1
                    if nm["net_pnl"] > 0:
                        nbr_wins += 1
                plateau = nbr_wins / max(1, nbr_total)
                sc = _score_candidate(fm, profile, val_m if use_wfo else None, plateau)
                evaluated.append({"params": p, "train_metrics": fm, "val_metrics": val_m, "plateau": round(plateau * 100.0, 0), "score": sc})

            evaluated.sort(key=lambda x: x["score"], reverse=True)
            finalists = _dedupe_top_finalists(evaluated, max_n=3)

            # Stage 3: Train-only Risk Sizing + True Millisecond Tick-by-Tick Tournament on TRAIN (80%) ONLY!
            trial_sr_std = return_moments(trial_srs)["std"] if len(trial_srs) >= 3 else 0.05
            n_trials_eff = max(1, len(trial_srs))

            best_tourney = None
            for f_idx, cand_ev in enumerate(finalists, 1):
                if _CANCEL_EVENT.is_set():
                    raise RuntimeError("Optimization cancelled by user.")
                OPT_STATE["msg"] = f"Stage 3/4: True-Tick Tournament ({f_idx}/{len(finalists)}) on Train(80%) for {meta['name']}..."
                fp_cfg = dict(cand_ev["params"])
                ftf = fp_cfg["tf_min"]
                tr_all, _ = splits_by_tf[ftf]
                if auto_risk and cand_ev["train_metrics"]["net_pnl"] > 0:
                    fp_cfg = _auto_calibrate_risk_on_train_only(
                        tr_all, skey, base_cfg, fp_cfg, profile, max_dd_cap, funding_ts, funding_rates
                    )

                tr_tick = run_tick_backtest_sync(
                    {**base_cfg, **fp_cfg, "symbol": sym, "days": days, "strategy": skey, "auto_fetch_cleanup": False},
                    bars_override=bars_by_tf[ftf],
                    n_trials_override=n_trials_eff,
                    trial_sr_std_override=trial_sr_std,
                    start_day=tick_start,
                    end_day=train_end_day,
                    cancel_event=_CANCEL_EVENT,
                    progress_cb=lambda _: None,
                )
                tr_m = tr_tick["strategies"][skey]["metrics"]
                if tr_m["trades"] >= 5:
                    trial_srs.append(float(tr_m.get("sr_daily") or 0.0))
                tr_sc = _score_candidate(tr_m, profile, cand_ev["val_metrics"] if use_wfo else None, cand_ev["plateau"] / 100.0)
                if best_tourney is None or tr_sc > best_tourney["score"]:
                    best_tourney = {"params": fp_cfg, "tf": ftf, "plateau": cand_ev["plateau"], "score": tr_sc, "train_tick_m": tr_m}

            best_p = best_tourney["params"]
            best_tf = best_tourney["tf"]
            best_plateau = best_tourney["plateau"]
            trial_sr_std = return_moments(trial_srs)["std"] if len(trial_srs) >= 3 else 0.05
            n_trials_eff = max(1, len(trial_srs))

            # Stage 4: Disjoint Untouched Final 20% Holdout + Full 100% Tick-Verified Evaluation
            OPT_STATE["msg"] = f"Stage 4/4: Untouched Holdout ({holdout_start_day}->{tick_end}) + Full Tick Audit for {meta['name']}..."
            tick_payload = {**base_cfg, **best_p, "symbol": sym, "days": days, "strategy": skey, "auto_fetch_cleanup": False}
            full_tick = run_tick_backtest_sync(
                tick_payload,
                bars_override=bars_by_tf[best_tf],
                n_trials_override=n_trials_eff,
                trial_sr_std_override=trial_sr_std,
                start_day=tick_start,
                end_day=tick_end,
                cancel_event=_CANCEL_EVENT,
                progress_cb=lambda _: None,
            )
            t_strat = full_tick["strategies"][skey]
            fm = t_strat["metrics"]

            ho_tick = run_tick_backtest_sync(
                tick_payload,
                bars_override=bars_by_tf[best_tf],
                n_trials_override=1,
                start_day=holdout_start_day,
                end_day=tick_end,
                cancel_event=_CANCEL_EVENT,
                progress_cb=lambda _: None,
            )
            ho_m = ho_tick["strategies"][skey]["metrics"]

            if use_wfo:
                if ho_m["trades"] >= 5 and ho_m["net_pnl"] > 0 and ho_m["sharpe"] > 0.25:
                    wfo_status = "Holdout Verified"
                elif ho_m["trades"] < 5:
                    wfo_status = "Low HO Sample"
                elif fm["net_pnl"] > 0 and ho_m["net_pnl"] <= 0:
                    wfo_status = "Overfit Risk"
                else:
                    wfo_status = "Weak Holdout"
            else:
                wfo_status = "Skipped"

            grade_lbl, grade_col = _stability_grade(fm, ho_m, best_plateau / 100.0, fm.get("dsr", 0.0))
            final_score = _score_candidate(fm, profile, ho_m if use_wfo else None, best_plateau / 100.0)

            if wfo_status == "Holdout Verified" and fm["trades"] >= 25 and fm["net_pnl"] > 0 and fm["sharpe"] >= 0.7:
                portfolio_day_eqs.append(t_strat["day_eq"])
                portfolio_names.append(meta["name"])

            best_per_strategy.append({
                "key": skey, "name": meta["name"], "group": meta["group"], "style": meta["style"],
                "tested_setups": n_trials_eff,
                "finalists_tick_tested": len(finalists),
                "grade": grade_lbl, "grade_color": grade_col,
                "plateau_pct": best_plateau,
                "tick_verified": True,
                "best": {
                    "params": best_p,
                    "metrics": _compact_metrics(fm),
                    "oos_metrics": _compact_metrics(ho_m),
                    "wfo_status": wfo_status,
                    "score": final_score,
                },
            })

        best_per_strategy.sort(
            key=lambda r: (1 if r["best"]["wfo_status"] == "Holdout Verified" else 0, r["best"]["score"]),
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
            "source": "tick",
            "tick_verified": True,
            "days": len(tick_dates),
            "train_window": f"{tick_start} -> {train_end_day}",
            "holdout_window": f"{holdout_start_day} -> {tick_end}",
            "profile": profile,
            "use_wfo": use_wfo,
            "auto_risk": auto_risk,
            "fee_rt": fee_rt,
            "latency_ms": latency_ms,
            "spread_bps": spread_bps,
            "tp_through_ticks": tp_through_ticks,
            "funding_applied": bool(use_funding and fund_meta.get("synced")),
            "total_evals": done_cnt,
            "elapsed_sec": elapsed,
            "strategies": best_per_strategy,
            "portfolio": portfolio,
        }
    finally:
        if fetched_ephemerally:
            try:
                clear_local_ticks(sym)
            except Exception:
                pass


def start_optimization(payload: Dict[str, Any]) -> bool:
    if not _OPT_LOCK.acquire(blocking=False):
        return False
    _CANCEL_EVENT.clear()
    OPT_STATE.update({
        "running": True, "done": 0, "total": 1,
        "msg": "Starting 4-stage zero-leakage true-tick discovery...", "error": "",
    })

    def _worker():
        try:
            res = run_optimization_sync(payload)
            OPT_STATE["result"] = res
            OPT_STATE["msg"] = f"Tick-tournament verified across {res['total_evals']} trials ({res['train_window']} | HO {res['holdout_window']}) in {res['elapsed_sec']}s"
        except Exception as exc:
            OPT_STATE["error"] = str(exc)
            OPT_STATE["msg"] = f"{exc}"
        finally:
            OPT_STATE["running"] = False
            _OPT_LOCK.release()

    threading.Thread(target=_worker, daemon=True).start()
    return True
