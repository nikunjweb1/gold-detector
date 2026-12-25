STRATEGY_META = [
    {
        "key": "raw_ignition",
        "name": "1. Raw Ignition (ST-1–4)",
        "group": "Webinar Raw",
        "style": "Momentum",
        "summary": "Baseline single-TF breakout: stacked 300% footprint imbalance + high volume + aligned delta.",
    },
    {
        "key": "raw_rdelta",
        "name": "2. Raw R-Delta (ST-5–8)",
        "group": "Webinar Raw",
        "style": "Reversal",
        "summary": "Baseline single-TF reversal: extreme aggressive delta absorbed into an opposite-colored close.",
    },
    {
        "key": "mtf_ignition",
        "name": "3. MTF Institutional Ignition",
        "group": "MTF Institutional",
        "style": "Momentum",
        "summary": "1H trend + Prior VAH/VAL breakout + VWAP + CVD momentum + stacked footprint imbalance (with cooldown & trailing).",
    },
    {
        "key": "mtf_absorption",
        "name": "4. MTF Institutional Absorption",
        "group": "MTF Institutional",
        "style": "Reversal",
        "summary": "Passive wall absorption at Prior VAH/VAL/Hi/Lo or VWAP ±1.8σ bands with rejection wick & CVD divergence.",
    },
    {
        "key": "mtf_liqsweep",
        "name": "5. MTF Liquidity Sweep (ST-9–10)",
        "group": "MTF Institutional",
        "style": "Sweep",
        "summary": "Sweeps 6H/Prior-Day swing high/low, prints ≥35% rejection wick back inside range with aggressive delta flip.",
    },
    {
        "key": "mtf_vpin",
        "name": "6. MTF VPIN + VWAP Pullback",
        "group": "MTF Institutional",
        "style": "Trend Pullback",
        "summary": "Uses elevated VPIN + 1H trend + CVD bias to detect institutional flow, then enters on VWAP pullback resumption.",
    },
]


def _delta_ratio(b):
    return abs(b["delta"]) / b["vol"] if b["vol"] > 0 else 0.0


def _raw_ignition(bars, i, cfg):
    b = bars[i]
    if b["vol"] < cfg["vol_mult"] * b["vma"]:
        return None
    if b["sb"] and b["delta"] > 0 and b["c"] > b["o"] and _delta_ratio(b) >= 0.10:
        return (
            1, 1.5 * cfg["sl_mult"], 2.8 * cfg["tp_mult"], 24, None,
            f"Stacked 300% buy imbalance + {b['vol']/max(b['vma'],1e-9):.1f}x vol + buy delta ({b['delta']:+.1f}).",
        )
    if b["ss"] and b["delta"] < 0 and b["c"] < b["o"] and _delta_ratio(b) >= 0.10:
        return (
            -1, 1.5 * cfg["sl_mult"], 2.8 * cfg["tp_mult"], 24, None,
            f"Stacked 300% sell imbalance + {b['vol']/max(b['vma'],1e-9):.1f}x vol + sell delta ({b['delta']:+.1f}).",
        )
    return None


def _raw_rdelta(bars, i, cfg):
    b = bars[i]
    if b["vol"] < (cfg["vol_mult"] + 0.2) * b["vma"] or b["dabs"] <= 0:
        return None
    if b["delta"] > 2.0 * b["dabs"] and b["c"] < b["o"]:
        return (
            -1, 1.5 * cfg["sl_mult"], 2.8 * cfg["tp_mult"], 24, None,
            f"Trapped buyers: heavy buy delta ({b['delta']:+.1f}) absorbed into red close.",
        )
    if b["delta"] < -2.0 * b["dabs"] and b["c"] > b["o"]:
        return (
            1, 1.5 * cfg["sl_mult"], 2.8 * cfg["tp_mult"], 24, None,
            f"Trapped sellers: heavy sell delta ({b['delta']:+.1f}) absorbed into green close.",
        )
    return None


def _mtf_ignition(bars, i, cfg):
    b, vp = bars[i], bars[i]["pvp"]
    if not vp or b["vol"] < cfg["vol_mult"] * b["vma"] or b["ema_fast"] is None or b["ema_slow"] is None:
        return None
    # Require fresh momentum + 1H trend alignment + strong net delta ratio
    dr = _delta_ratio(b)
    if dr < 0.14:
        return None
    up_trend = b["c"] > b["ema_fast"] and b["ema_fast"] >= b["ema_slow"]
    dn_trend = b["c"] < b["ema_fast"] and b["ema_fast"] <= b["ema_slow"]
    # Avoid chasing overly extended candles (>2.5 ATR away from VWAP)
    vwap_dist = abs(b["c"] - b["vwap"])
    if b["atr"] > 0 and vwap_dist > 3.0 * b["atr"]:
        return None

    if up_trend and b["c"] > vp["vah"] and b["c"] > b["vwap"] and b["cvd_slope"] > 0 and (b["sb"] or b["bi"] >= 3) and b["delta"] > 0 and b["c"] > b["o"]:
        return (
            1, 1.8 * cfg["sl_mult"], 3.8 * cfg["tp_mult"], 36, None,
            f"1H uptrend + above pVAH ({vp['vah']:.1f}) & VWAP ({b['vwap']:.1f}), rising CVD, {dr*100:.0f}% buy delta + stacked imbalance.",
        )
    if dn_trend and b["c"] < vp["val"] and b["c"] < b["vwap"] and b["cvd_slope"] < 0 and (b["ss"] or b["si"] >= 3) and b["delta"] < 0 and b["c"] < b["o"]:
        return (
            -1, 1.8 * cfg["sl_mult"], 3.8 * cfg["tp_mult"], 36, None,
            f"1H downtrend + below pVAL ({vp['val']:.1f}) & VWAP ({b['vwap']:.1f}), falling CVD, {dr*100:.0f}% sell delta + stacked imbalance.",
        )
    return None


def _mtf_absorption(bars, i, cfg):
    b, vp = bars[i], bars[i]["pvp"]
    if not vp or b["vol"] < cfg["vol_mult"] * b["vma"] or b["dabs"] <= 0:
        return None
    rng = max(b["h"] - b["l"], 1e-9)
    up_wick = (b["h"] - max(b["o"], b["c"])) / rng
    dn_wick = (min(b["o"], b["c"]) - b["l"]) / rng

    tol = max(b["atr"] * 0.6, b["c"] * 0.0025)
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

    if at_hi and b["delta"] > 1.3 * b["dabs"] and b["c"] < b["o"] and up_wick >= 0.25:
        sl_px = b["h"] + 0.5 * b["atr"] * cfg["sl_mult"]
        return (
            -1, 1.6 * cfg["sl_mult"], 3.2 * cfg["tp_mult"], 32, sl_px,
            f"Passive seller wall absorbed +{b['delta']:.1f} buy delta at resistance/band with {up_wick*100:.0f}% upper wick.",
        )
    if at_lo and b["delta"] < -1.3 * b["dabs"] and b["c"] > b["o"] and dn_wick >= 0.25:
        sl_px = b["l"] - 0.5 * b["atr"] * cfg["sl_mult"]
        return (
            1, 1.6 * cfg["sl_mult"], 3.2 * cfg["tp_mult"], 32, sl_px,
            f"Passive buyer wall absorbed {b['delta']:.1f} sell delta at support/band with {dn_wick*100:.0f}% lower wick.",
        )
    return None


def _mtf_liqsweep(bars, i, cfg):
    b = bars[i]
    if b["hi_sw"] is None or b["vol"] < cfg["vol_mult"] * b["vma"]:
        return None
    rng = max(b["h"] - b["l"], 1e-9)
    up_wick = (b["h"] - max(b["o"], b["c"])) / rng
    dn_wick = (min(b["o"], b["c"]) - b["l"]) / rng

    if b["h"] > b["hi_sw"] and b["c"] < b["hi_sw"] and b["c"] < b["o"] and b["delta"] < 0 and up_wick >= 0.35:
        sl_px = b["h"] + 0.5 * b["atr"] * cfg["sl_mult"]
        return (
            -1, 1.7 * cfg["sl_mult"], 3.4 * cfg["tp_mult"], 32, sl_px,
            f"Swept 6H high ({b['hi_sw']:.1f}), printed {up_wick*100:.0f}% rejection wick back inside with sell delta ({b['delta']:+.1f}).",
        )
    if b["l"] < b["lo_sw"] and b["c"] > b["lo_sw"] and b["c"] > b["o"] and b["delta"] > 0 and dn_wick >= 0.35:
        sl_px = b["l"] - 0.5 * b["atr"] * cfg["sl_mult"]
        return (
            1, 1.7 * cfg["sl_mult"], 3.4 * cfg["tp_mult"], 32, sl_px,
            f"Swept 6H low ({b['lo_sw']:.1f}), printed {dn_wick*100:.0f}% rejection wick back inside with buy delta ({b['delta']:+.1f}).",
        )
    return None


def _mtf_vpin(bars, i, cfg):
    b = bars[i]
    if b["ema_fast"] is None or b["ema_slow"] is None or b["vpin"] < 0.22 or b["vol"] < max(1.1, cfg["vol_mult"] * 0.7) * b["vma"]:
        return None
    # Institutional regime = elevated VPIN + 1H trend + CVD aligned, entry on VWAP pullback resumption
    near_vwap_up = (b["l"] <= b["vwap"] + 0.5 * b["atr"]) and (b["c"] > b["vwap"])
    near_vwap_dn = (b["h"] >= b["vwap"] - 0.5 * b["atr"]) and (b["c"] < b["vwap"])

    if b["ema_fast"] > b["ema_slow"] and near_vwap_up and b["cvd_slope"] > 0 and b["delta"] > 0 and b["c"] > b["o"]:
        return (
            1, 1.8 * cfg["sl_mult"], 3.6 * cfg["tp_mult"], 40, None,
            f"Active flow (VPIN {b['vpin']:.2f}) + 1H uptrend: pullback tested VWAP ({b['vwap']:.1f}) and resumed with buy delta ({b['delta']:+.1f}).",
        )
    if b["ema_fast"] < b["ema_slow"] and near_vwap_dn and b["cvd_slope"] < 0 and b["delta"] < 0 and b["c"] < b["o"]:
        return (
            -1, 1.8 * cfg["sl_mult"], 3.6 * cfg["tp_mult"], 40, None,
            f"Active flow (VPIN {b['vpin']:.2f}) + 1H downtrend: pullback tested VWAP ({b['vwap']:.1f}) and resumed with sell delta ({b['delta']:+.1f}).",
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
