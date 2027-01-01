STRATEGY_META = [
    {
        "key": "raw_ignition",
        "name": "1. Raw Ignition (ST-1–4)",
        "group": "Webinar Raw",
        "style": "Momentum",
        "summary": "Intraday breakout on stacked 300% footprint / aggressive volume imbalance aligned with net delta (anti-chase guarded).",
    },
    {
        "key": "raw_rdelta",
        "name": "2. Raw R-Delta (ST-5–8)",
        "group": "Webinar Raw",
        "style": "Reversal",
        "summary": "Mean-reversion when extreme aggressive delta is absorbed into an opposite-colored candle close (tight structural stop).",
    },
    {
        "key": "mtf_ignition",
        "name": "3. MTF Institutional Ignition",
        "group": "MTF Institutional",
        "style": "Momentum",
        "summary": "HTF trend + Prior VAH/VAL breakout + VWAP proximity + CVD slope + stacked footprint imbalance.",
    },
    {
        "key": "mtf_absorption",
        "name": "4. MTF Institutional Absorption",
        "group": "MTF Institutional",
        "style": "Reversal",
        "summary": "Passive limit wall absorption at Prior VAH/VAL/Hi/Lo or VWAP ±1.8σ bands with tight structural stop & anti-chase guard.",
    },
    {
        "key": "mtf_liqsweep",
        "name": "5. MTF Liquidity Sweep (ST-9–10)",
        "group": "MTF Institutional",
        "style": "Sweep",
        "summary": "Sweeps swing high/low liquidity pool, rejects back inside with footprint/delta flip, tight structural stop & anti-chase guard.",
    },
    {
        "key": "mtf_vpin",
        "name": "6. MTF VPIN + VWAP Pullback",
        "group": "MTF Institutional",
        "style": "Trend Pullback",
        "summary": "Detects institutional flow via VPIN + HTF trend + CVD alignment and enters on VWAP pullback resumption.",
    },
]


def _delta_ratio(b):
    return abs(b["delta"]) / b["vol"] if b["vol"] > 0 else 0.0


def _allow_dir(side: int, cfg: dict) -> bool:
    d = str(cfg.get("direction") or "BOTH").upper()
    if d == "LONG":
        return side == 1
    if d == "SHORT":
        return side == -1
    return True


def _sl_tp(cfg: dict):
    """1:1 literal SL/TP ATR multipliers (no hidden 1.7x/3.6x multiplier stacking)."""
    sl_m = max(0.4, min(2.0, float(cfg.get("sl_mult") or 1.0)))
    tp_m = max(0.8, min(3.0, float(cfg.get("tp_mult") or 1.6)))
    return sl_m, tp_m


def _is_overextended(b, max_range_atr: float = 2.2) -> bool:
    """Anti-chase guard: skip entries on exhausted blowout bars."""
    atr = float(b.get("atr") or 0.0)
    if atr <= 0:
        return False
    return (b["h"] - b["l"]) > max_range_atr * atr


def _chase_dist_exceeded(b, ref_px: float, max_chase_atr: float = 1.25) -> bool:
    """Anti-chase guard: skip if price already traveled too far from sweep/absorption extreme."""
    atr = float(b.get("atr") or 0.0)
    if atr <= 0:
        return False
    return abs(b["c"] - ref_px) > max_chase_atr * atr


def _raw_ignition(bars, i, cfg):
    b = bars[i]
    if b["vol"] < cfg["vol_mult"] * b["vma"] or _is_overextended(b, 2.2):
        return None
    min_dr = float(cfg.get("sig_thresh") or 0.10)
    hold = int(cfg.get("hold_bars") or 16)
    sl_m, tp_m = _sl_tp(cfg)
    if _allow_dir(1, cfg) and (b["sb"] or b["bi"] >= 2) and b["delta"] > 0 and b["c"] > b["o"] and _delta_ratio(b) >= min_dr:
        return (
            1, sl_m, tp_m, hold, None,
            f"Stacked buy imbalance + {b['vol']/max(b['vma'],1e-9):.1f}x vol + {_delta_ratio(b)*100:.0f}% buy delta ({b['delta']:+.1f}).",
        )
    if _allow_dir(-1, cfg) and (b["ss"] or b["si"] >= 2) and b["delta"] < 0 and b["c"] < b["o"] and _delta_ratio(b) >= min_dr:
        return (
            -1, sl_m, tp_m, hold, None,
            f"Stacked sell imbalance + {b['vol']/max(b['vma'],1e-9):.1f}x vol + {_delta_ratio(b)*100:.0f}% sell delta ({b['delta']:+.1f}).",
        )
    return None


def _raw_rdelta(bars, i, cfg):
    b = bars[i]
    if b["vol"] < cfg["vol_mult"] * b["vma"] or b["dabs"] <= 0 or _is_overextended(b, 2.2):
        return None
    d_mult = float(cfg.get("sig_thresh") or 2.0)
    hold = int(cfg.get("hold_bars") or 16)
    sl_m, tp_m = _sl_tp(cfg)
    atr = float(b.get("atr") or 0.0)
    if _allow_dir(-1, cfg) and b["delta"] > d_mult * b["dabs"] and b["c"] < b["o"] and not _chase_dist_exceeded(b, b["h"], 1.25):
        sl_px = b["h"] + 0.20 * atr if atr > 0 else None
        return (
            -1, sl_m, tp_m, hold, sl_px,
            f"Trapped buyers: {b['delta']/b['dabs']:.1f}x avg buy delta ({b['delta']:+.1f}) absorbed into red close.",
        )
    if _allow_dir(1, cfg) and b["delta"] < -d_mult * b["dabs"] and b["c"] > b["o"] and not _chase_dist_exceeded(b, b["l"], 1.25):
        sl_px = b["l"] - 0.20 * atr if atr > 0 else None
        return (
            1, sl_m, tp_m, hold, sl_px,
            f"Trapped sellers: {abs(b['delta'])/b['dabs']:.1f}x avg sell delta ({b['delta']:+.1f}) absorbed into green close.",
        )
    return None


def _mtf_ignition(bars, i, cfg):
    b, vp = bars[i], bars[i]["pvp"]
    if not vp or b["vol"] < cfg["vol_mult"] * b["vma"] or b["ema_fast"] is None or b["ema_slow"] is None:
        return None
    if _is_overextended(b, 2.2):
        return None
    min_dr = float(cfg.get("sig_thresh") or 0.14)
    hold = int(cfg.get("hold_bars") or 24)
    sl_m, tp_m = _sl_tp(cfg)
    dr = _delta_ratio(b)
    if dr < min_dr:
        return None
    up_trend = b["c"] > b["ema_fast"] and b["ema_fast"] >= b["ema_slow"]
    dn_trend = b["c"] < b["ema_fast"] and b["ema_fast"] <= b["ema_slow"]
    vwap_dist = abs(b["c"] - b["vwap"])
    if b["atr"] > 0 and vwap_dist > 2.0 * b["atr"]:
        return None

    if _allow_dir(1, cfg) and up_trend and b["c"] > vp["vah"] and b["c"] > b["vwap"] and b["cvd_slope"] > 0 and (b["sb"] or b["bi"] >= 2) and b["delta"] > 0 and b["c"] > b["o"]:
        return (
            1, sl_m, tp_m, hold, None,
            f"HTF uptrend + above pVAH ({vp['vah']:.1f}) & VWAP ({b['vwap']:.1f}), rising CVD, {dr*100:.0f}% buy delta.",
        )
    if _allow_dir(-1, cfg) and dn_trend and b["c"] < vp["val"] and b["c"] < b["vwap"] and b["cvd_slope"] < 0 and (b["ss"] or b["si"] >= 2) and b["delta"] < 0 and b["c"] < b["o"]:
        return (
            -1, sl_m, tp_m, hold, None,
            f"HTF downtrend + below pVAL ({vp['val']:.1f}) & VWAP ({b['vwap']:.1f}), falling CVD, {dr*100:.0f}% sell delta.",
        )
    return None


def _mtf_absorption(bars, i, cfg):
    b, vp = bars[i], bars[i]["pvp"]
    if not vp or b["vol"] < cfg["vol_mult"] * b["vma"] or b["dabs"] <= 0 or _is_overextended(b, 2.2):
        return None
    wick_min = float(cfg.get("sig_thresh") or 0.25)
    hold = int(cfg.get("hold_bars") or 20)
    sl_m, tp_m = _sl_tp(cfg)
    atr = float(b.get("atr") or 0.0)
    rng = max(b["h"] - b["l"], 1e-9)
    up_wick = (b["h"] - max(b["o"], b["c"])) / rng
    dn_wick = (min(b["o"], b["c"]) - b["l"]) / rng

    tol = max(atr * 0.65, b["c"] * 0.0025)
    at_hi = (
        abs(b["h"] - vp["vah"]) <= tol
        or abs(b["h"] - vp["hi"]) <= tol
        or (b["vwap_up"] is not None and b["h"] >= b["vwap_up"])
    )
    at_lo = (
        abs(b["l"] - vp["val"]) <= tol
        or abs(b["l"] - vp["lo"]) <= tol
        or (b["vwap_dn"] is not None and b["l"] <= b["vwap_dn"])
    )

    if _allow_dir(-1, cfg) and at_hi and b["delta"] > 1.25 * b["dabs"] and b["c"] < b["o"] and up_wick >= wick_min and not _chase_dist_exceeded(b, b["h"], 1.25):
        sl_px = b["h"] + 0.20 * atr
        return (
            -1, sl_m, tp_m, hold, sl_px,
            f"Passive seller wall absorbed +{b['delta']:.1f} buy delta at resistance/band with {up_wick*100:.0f}% upper wick.",
        )
    if _allow_dir(1, cfg) and at_lo and b["delta"] < -1.25 * b["dabs"] and b["c"] > b["o"] and dn_wick >= wick_min and not _chase_dist_exceeded(b, b["l"], 1.25):
        sl_px = b["l"] - 0.20 * atr
        return (
            1, sl_m, tp_m, hold, sl_px,
            f"Passive buyer wall absorbed {b['delta']:.1f} sell delta at support/band with {dn_wick*100:.0f}% lower wick.",
        )
    return None


def _mtf_liqsweep(bars, i, cfg):
    b = bars[i]
    if b["hi_sw"] is None or b["vol"] < cfg["vol_mult"] * b["vma"] or _is_overextended(b, 2.2):
        return None
    wick_min = float(cfg.get("sig_thresh") or 0.30)
    hold = int(cfg.get("hold_bars") or 20)
    sl_m, tp_m = _sl_tp(cfg)
    atr = float(b.get("atr") or 0.0)
    dr = _delta_ratio(b)
    rng = max(b["h"] - b["l"], 1e-9)
    up_wick = (b["h"] - max(b["o"], b["c"])) / rng
    dn_wick = (min(b["o"], b["c"]) - b["l"]) / rng

    sell_flow_ok = b["delta"] < 0 and dr >= 0.06 and (b["ss"] or b["si"] >= 1 or dr >= 0.12)
    buy_flow_ok = b["delta"] > 0 and dr >= 0.06 and (b["sb"] or b["bi"] >= 1 or dr >= 0.12)

    if _allow_dir(-1, cfg) and b["h"] > b["hi_sw"] and b["c"] < b["hi_sw"] and b["c"] < b["o"] and sell_flow_ok and up_wick >= wick_min and not _chase_dist_exceeded(b, b["h"], 1.25):
        sl_px = b["h"] + 0.20 * atr
        return (
            -1, sl_m, tp_m, hold, sl_px,
            f"Swept swing high ({b['hi_sw']:.2f}), {up_wick*100:.0f}% rejection wick + {dr*100:.0f}% sell delta ({b['delta']:+.1f}).",
        )
    if _allow_dir(1, cfg) and b["l"] < b["lo_sw"] and b["c"] > b["lo_sw"] and b["c"] > b["o"] and buy_flow_ok and dn_wick >= wick_min and not _chase_dist_exceeded(b, b["l"], 1.25):
        sl_px = b["l"] - 0.20 * atr
        return (
            1, sl_m, tp_m, hold, sl_px,
            f"Swept swing low ({b['lo_sw']:.2f}), {dn_wick*100:.0f}% rejection wick + {dr*100:.0f}% buy delta ({b['delta']:+.1f}).",
        )
    return None


def _mtf_vpin(bars, i, cfg):
    b = bars[i]
    vpin_min = float(cfg.get("sig_thresh") or 0.20)
    hold = int(cfg.get("hold_bars") or 24)
    sl_m, tp_m = _sl_tp(cfg)
    if b["ema_fast"] is None or b["ema_slow"] is None or b["vpin"] < vpin_min or b["vol"] < max(1.0, cfg["vol_mult"] * 0.75) * b["vma"]:
        return None
    if _is_overextended(b, 2.2):
        return None
    near_vwap_up = (b["l"] <= b["vwap"] + 0.55 * b["atr"]) and (b["c"] > b["vwap"])
    near_vwap_dn = (b["h"] >= b["vwap"] - 0.55 * b["atr"]) and (b["c"] < b["vwap"])

    if _allow_dir(1, cfg) and b["ema_fast"] > b["ema_slow"] and near_vwap_up and b["cvd_slope"] > 0 and b["delta"] > 0 and b["c"] > b["o"]:
        return (
            1, sl_m, tp_m, hold, None,
            f"Active flow (VPIN {b['vpin']:.2f}) + HTF uptrend: pullback tested VWAP ({b['vwap']:.2f}) and resumed with buy delta ({b['delta']:+.1f}).",
        )
    if _allow_dir(-1, cfg) and b["ema_fast"] < b["ema_slow"] and near_vwap_dn and b["cvd_slope"] < 0 and b["delta"] < 0 and b["c"] < b["o"]:
        return (
            -1, sl_m, tp_m, hold, None,
            f"Active flow (VPIN {b['vpin']:.2f}) + HTF downtrend: pullback tested VWAP ({b['vwap']:.2f}) and resumed with sell delta ({b['delta']:+.1f}).",
        )
    return None


STRATEGY_FUNCS = {
    "raw_ignition": _raw_ignition,
    "raw_rdelta": _raw_rdelta,
    "mtf_ignition": _mtf_ignition,
    "mtf_absorption": _mtf_absorption,
    "mtf_liqsweep": _mtf_liqsweep,
    "mtf_vpin": _mtf_vpin,
}

# Strategy-specific internal parameter search values for the Autonomous Discovery Engine
STRATEGY_SIG_GRID = {
    "raw_ignition": [0.08, 0.14],
    "raw_rdelta": [1.7, 2.3],
    "mtf_ignition": [0.10, 0.16],
    "mtf_absorption": [0.20, 0.35],
    "mtf_liqsweep": [0.25, 0.38],
    "mtf_vpin": [0.16, 0.24],
}
