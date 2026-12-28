"""
Institutional Statistical Validation Utilities for Backtesting & Discovery (v11).

1. Deflated Sharpe Ratio (DSR) — Bailey & Lopez de Prado (2014):
   Corrects headline Sharpe Ratio for BOTH:
     - Multiple-testing selection bias (N trials & cross-sectional trial Sharpe variance)
     - Non-Normal return distribution (skewness & raw Pearson kurtosis, Gaussian = 3.0)
   CRITICAL: All Sharpe inputs inside PSR/DSR use UNANNUALIZED per-period frequency!

2. Monte Carlo Stress Test:
   Reshuffles realized trade returns (with optional cost stress multiplier) across
   1,000 simulated equity paths to measure realistic 95th-percentile worst drawdown
   and probability of finishing negative.
"""

import math
import random
from typing import Any, Dict, List, Optional

EULER_GAMMA = 0.5772156649015329


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _norm_ppf(p: float) -> float:
    """Acklam's rational approximation for standard normal inverse CDF (accurate to ~1.15e-9)."""
    if p <= 0.0:
        return -8.0
    if p >= 1.0:
        return 8.0
    a = (-3.969683028665376e01, 2.209460984245205e02, -2.759285104469687e02,
         1.383577518672690e02, -3.066479806614716e01, 2.506628277459239e00)
    b = (-5.447609879822406e01, 1.615858368580409e02, -1.556989798598866e02,
         6.680131188771972e01, -1.328068155288572e01)
    c = (-7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e00,
         -2.549732539343734e00, 4.374664141464968e00, 2.938163982698783e00)
    d = (7.784695709041462e-03, 3.224671290700398e-01, 2.445134137142996e00,
         3.754408661907416e00)
    plow, phigh = 0.02425, 1.0 - 0.02425
    if p < plow:
        q = math.sqrt(-2.0 * math.log(p))
        return (((((c[0]*q + c[1])*q + c[2])*q + c[3])*q + c[4])*q + c[5]) / \
               ((((d[0]*q + d[1])*q + d[2])*q + d[3])*q + 1.0)
    if p <= phigh:
        q = p - 0.5
        r = q * q
        return (((((a[0]*r + a[1])*r + a[2])*r + a[3])*r + a[4])*r + a[5]) * q / \
               (((((b[0]*r + b[1])*r + b[2])*r + b[3])*r + b[4])*r + 1.0)
    q = math.sqrt(-2.0 * math.log(1.0 - p))
    return -(((((c[0]*q + c[1])*q + c[2])*q + c[3])*q + c[4])*q + c[5]) / \
            ((((d[0]*q + d[1])*q + d[2])*q + d[3])*q + 1.0)


def return_moments(returns: List[float]) -> Dict[str, float]:
    """Computes sample mean, std, unannualized Sharpe, skewness, and RAW Pearson kurtosis (Gaussian = 3)."""
    n = len(returns)
    if n < 2:
        return {"n": n, "mean": 0.0, "std": 0.0, "sr_per_period": 0.0, "skew": 0.0, "pearson_kurt": 3.0}
    mu = sum(returns) / n
    m2 = sum((r - mu) ** 2 for r in returns) / n
    var_s = sum((r - mu) ** 2 for r in returns) / (n - 1)
    sd_s = math.sqrt(var_s)
    sr = (mu / sd_s) if sd_s > 1e-12 else 0.0
    if m2 <= 1e-24:
        return {"n": n, "mean": mu, "std": sd_s, "sr_per_period": sr, "skew": 0.0, "pearson_kurt": 3.0}
    m3 = sum((r - mu) ** 3 for r in returns) / n
    m4 = sum((r - mu) ** 4 for r in returns) / n
    skew = m3 / (m2 ** 1.5)
    kurt = m4 / (m2 ** 2.0)  # Raw Pearson kurtosis (3.0 for normal)
    return {
        "n": n,
        "mean": mu,
        "std": sd_s,
        "sr_per_period": sr,
        "skew": max(-10.0, min(10.0, skew)),
        "pearson_kurt": max(1.0, min(50.0, kurt)),
    }


def compute_deflated_sharpe_ratio(
    sr_per_period: float,
    t_obs: int,
    skew: float = 0.0,
    pearson_kurt: float = 3.0,
    n_trials: int = 1,
    trial_sr_std: Optional[float] = None,
    annualization_factor: float = 365.0,
) -> Dict[str, Any]:
    """
    Bailey & Lopez de Prado (2014) Deflated Sharpe Ratio (DSR).
    Returns probability in [0, 1] that observed strategy Sharpe exceeds the
    multiple-testing selection hurdle SR0 under non-normal returns.
    """
    if t_obs < 3:
        return {"dsr": 0.0, "dsr_pct": 0.0, "sr0_per_period": 0.0, "sr0_annualized": 0.0, "z_score": 0.0, "n_trials": max(1, int(n_trials)), "label": "Too Short"}

    eff_n = max(1, int(n_trials))
    if eff_n <= 1:
        sr0 = 0.0
    else:
        std_sr = float(trial_sr_std) if (trial_sr_std is not None and trial_sr_std > 0) else 0.05
        bracket = (1.0 - EULER_GAMMA) * _norm_ppf(1.0 - 1.0 / eff_n) + EULER_GAMMA * _norm_ppf(1.0 - 1.0 / (eff_n * math.e))
        sr0 = std_sr * max(0.0, bracket)

    denom_sq = 1.0 - float(skew) * float(sr_per_period) + ((float(pearson_kurt) - 1.0) / 4.0) * (float(sr_per_period) ** 2)
    denom = math.sqrt(max(1e-6, denom_sq))
    z = ((float(sr_per_period) - sr0) * math.sqrt(float(t_obs - 1))) / denom
    dsr = _norm_cdf(z)
    if dsr >= 0.95:
        lbl = "Strong Edge (>95%)"
    elif dsr >= 0.80:
        lbl = "Probable (80–95%)"
    elif dsr >= 0.50:
        lbl = "Borderline (50–80%)"
    else:
        lbl = "Likely Noise (<50%)"
    return {
        "dsr": round(dsr, 4),
        "dsr_pct": round(dsr * 100.0, 1),
        "sr0_per_period": round(sr0, 5),
        "sr0_annualized": round(sr0 * math.sqrt(annualization_factor), 2),
        "z_score": round(z, 3),
        "n_trials": eff_n,
        "label": lbl,
    }


def monte_carlo_stress_test(
    trade_ret_pcts: List[float],
    n_sims: int = 1000,
    fee_drag_extra_pct: float = 0.0,
    seed: int = 42,
) -> Dict[str, Any]:
    """
    Reshuffles trade return sequence `n_sims` times (with optional extra cost stress
    per trade expressed in % of equity) to estimate realistic 95th-percentile worst
    Drawdown % and probability of ending negative.
    """
    n = len(trade_ret_pcts)
    if n < 3:
        return {"sims": 0, "mc_dd_50": 0.0, "mc_dd_95": 0.0, "mc_dd_99": 0.0, "prob_loss_pct": 0.0, "median_ret_pct": 0.0}

    rng = random.Random(seed)
    base = [float(r) / 100.0 - float(fee_drag_extra_pct) / 100.0 for r in trade_ret_pcts]
    dds: List[float] = []
    finals: List[float] = []
    loss_cnt = 0

    for _ in range(int(n_sims)):
        seq = list(base)
        rng.shuffle(seq)
        eq = 1.0
        pk = 1.0
        max_dd = 0.0
        for r in seq:
            eq = max(0.01, eq * (1.0 + r))
            if eq > pk:
                pk = eq
            dd = (pk - eq) / pk
            if dd > max_dd:
                max_dd = dd
        dds.append(max_dd * 100.0)
        tot_ret = (eq - 1.0) * 100.0
        finals.append(tot_ret)
        if tot_ret <= 0:
            loss_cnt += 1

    dds.sort()
    finals.sort()

    def _pct(arr: List[float], q: float) -> float:
        idx = min(len(arr) - 1, max(0, int(q * (len(arr) - 1))))
        return round(arr[idx], 2)

    return {
        "sims": int(n_sims),
        "mc_dd_50": _pct(dds, 0.50),
        "mc_dd_95": _pct(dds, 0.95),
        "mc_dd_99": _pct(dds, 0.99),
        "median_ret_pct": _pct(finals, 0.50),
        "prob_loss_pct": round(100.0 * loss_cnt / n_sims, 1),
    }
