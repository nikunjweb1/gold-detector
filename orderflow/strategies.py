STRATEGY_META = [
    {
        "key": "raw_ignition",
        "name": "1. Raw Ignition (ST-1–4)",
        "group": "Webinar Raw",
        "style": "Momentum",
        "summary": "Single-TF breakout: enters when 3+ stacked 300% footprint imbalances fire with high volume.",
    },
    {
        "key": "raw_rdelta",
        "name": "2. Raw R-Delta (ST-5–8)",
        "group": "Webinar Raw",
        "style": "Reversal",
        "summary": "Single-TF reversal: fades extreme aggressive delta that fails to push price in its direction.",
    },
    {
        "key": "mtf_ignition",
        "name": "3. MTF Institutional Ignition",
        "group": "MTF Institutional",
        "style": "Momentum",
        "summary": "Prior-day VAH/VAL breakout + VWAP alignment + 15m CVD trend + 1m stacked footprint imbalance.",
    },
    {
        "key": "mtf_absorption",
        "name": "4. MTF Institutional Absorption",
        "group": "MTF Institutional",
        "style": "Reversal",
        "summary": "Passive wall absorption at Prior Day VAH/VAL/High/Low confirmed by 15m CVD divergence.",
    },
    {
        "key": "mtf_liqsweep",
        "name": "5. MTF Liquidity Sweep (ST-9–10)",
        "group": "MTF Institutional",
        "style": "Sweep",
        "summary": "Price sweeps a 4H swing high/low to trigger stops, then snaps back inside with an aggressive delta flip.",
    },
    {
        "key": "mtf_vpin",
        "name": "6. MTF VPIN Toxicity Flow",
        "group": "MTF Institutional",
        "style": "Momentum",
        "summary": "Institutional informed-flow breakout when rolling VPIN toxicity spikes alongside VWAP & 15m CVD.",
    },
]


def _raw_ignition(bars, i, cfg):
    b = bars[i]
    if b["vol"] < cfg["vol_mult"] * b["vma"]:
        return None
    if b["sb"] and b["delta"] > 0 and b["c"] > b["o"]:
        return (
            1, 1.2 * cfg["sl_mult"], 2.0 * cfg["tp_mult"], 45,
            f"Stacked 300% buy imbalance + {b['vol']/max(b['vma'],1e-9):.1f}x avg vol + buy delta ({b['delta']:+.1f}).",
        )
    if b["ss"] and b["delta"] < 0 and b["c"] < b["o"]:
        return (
            -1, 1.2 * cfg["sl_mult"], 2.0 * cfg["tp_mult"], 45,
            f"Stacked 300% sell imbalance + {b['vol']/max(b['vma'],1e-9):.1f}x avg vol + sell delta ({b['delta']:+.1f}).",
        )
    return None


def _raw_rdelta(bars, i, cfg):
    b = bars[i]
    if b["vol"] < (cfg["vol_mult"] + 0.3) * b["vma"] or b["dabs"] <= 0:
        return None
    if b["delta"] > 2.2 * b["dabs"] and b["c"] < b["o"]:
        return (
            -1, 1.2 * cfg["sl_mult"], 2.0 * cfg["tp_mult"], 45,
            f"Trapped buyers: heavy buy delta ({b['delta']:+.1f}) absorbed into red close.",
        )
    if b["delta"] < -2.2 * b["dabs"] and b["c"] > b["o"]:
        return (
            1, 1.2 * cfg["sl_mult"], 2.0 * cfg["tp_mult"], 45,
            f"Trapped sellers: heavy sell delta ({b['delta']:+.1f}) absorbed into green close.",
        )
    return None


def _mtf_ignition(bars, i, cfg):
    b, vp = bars[i], bars[i]["pvp"]
    if not vp or b["vol"] < cfg["vol_mult"] * b["vma"]:
        return None
    if b["c"] > vp["vah"] and b["c"] > b["vwap"] and b["cvd15"] > 0 and b["sb"] and b["delta"] > 0:
        return (
            1, 1.8 * cfg["sl_mult"], 3.6 * cfg["tp_mult"], 120,
            f"Above Prior VAH ({vp['vah']:.1f}) & VWAP ({b['vwap']:.1f}), 15m CVD positive, 1m stacked buy imbalance.",
        )
    if b["c"] < vp["val"] and b["c"] < b["vwap"] and b["cvd15"] < 0 and b["ss"] and b["delta"] < 0:
        return (
            -1, 1.8 * cfg["sl_mult"], 3.6 * cfg["tp_mult"], 120,
            f"Below Prior VAL ({vp['val']:.1f}) & VWAP ({b['vwap']:.1f}), 15m CVD negative, 1m stacked sell imbalance.",
        )
    return None


def _mtf_absorption(bars, i, cfg):
    b, vp = bars[i], bars[i]["pvp"]
    if not vp or b["vol"] < (cfg["vol_mult"] + 0.1) * b["vma"] or b["dabs"] <= 0:
        return None
    nh = abs(b["h"] - vp["vah"]) / b["c"] < 0.0025 or abs(b["h"] - vp["hi"]) / b["c"] < 0.0025
    nl = abs(b["l"] - vp["val"]) / b["c"] < 0.0025 or abs(b["l"] - vp["lo"]) / b["c"] < 0.0025
    if nh and b["delta"] > 1.5 * b["dabs"] and b["c"] < b["o"] and b["cvd15"] < 0:
        return (
            -1, 1.5 * cfg["sl_mult"], 3.0 * cfg["tp_mult"], 120,
            f"Buyers absorbed at Prior VAH/High ({vp['vah']:.1f}/{vp['hi']:.1f}) with negative 15m CVD divergence.",
        )
    if nl and b["delta"] < -1.5 * b["dabs"] and b["c"] > b["o"] and b["cvd15"] > 0:
        return (
            1, 1.5 * cfg["sl_mult"], 3.0 * cfg["tp_mult"], 120,
            f"Sellers absorbed at Prior VAL/Low ({vp['val']:.1f}/{vp['lo']:.1f}) with positive 15m CVD divergence.",
        )
    return None


def _mtf_liqsweep(bars, i, cfg):
    b = bars[i]
    if b["hi4"] is None or b["vol"] < cfg["vol_mult"] * b["vma"]:
        return None
    if b["h"] > b["hi4"] and b["c"] < b["hi4"] and b["c"] < b["o"] and b["delta"] < 0:
        return (
            -1, 1.6 * cfg["sl_mult"], 3.2 * cfg["tp_mult"], 120,
            f"Swept 4H High ({b['hi4']:.1f}) then snapped back inside with sell delta ({b['delta']:+.1f}).",
        )
    if b["l"] < b["lo4"] and b["c"] > b["lo4"] and b["c"] > b["o"] and b["delta"] > 0:
        return (
            1, 1.6 * cfg["sl_mult"], 3.2 * cfg["tp_mult"], 120,
            f"Swept 4H Low ({b['lo4']:.1f}) then snapped back inside with buy delta ({b['delta']:+.1f}).",
        )
    return None


def _mtf_vpin(bars, i, cfg):
    b = bars[i]
    if b["vpin"] < 0.28 or b["vol"] < (cfg["vol_mult"] + 0.1) * b["vma"]:
        return None
    if b["c"] > b["vwap"] and b["cvd15"] > 0 and b["delta"] > 1.5 * b["dabs"]:
        return (
            1, 2.0 * cfg["sl_mult"], 4.0 * cfg["tp_mult"], 180,
            f"High VPIN toxicity ({b['vpin']:.2f}) above VWAP ({b['vwap']:.1f}) with strong 15m CVD & buy surge.",
        )
    if b["c"] < b["vwap"] and b["cvd15"] < 0 and b["delta"] < -1.5 * b["dabs"]:
        return (
            -1, 2.0 * cfg["sl_mult"], 4.0 * cfg["tp_mult"], 180,
            f"High VPIN toxicity ({b['vpin']:.2f}) below VWAP ({b['vwap']:.1f}) with strong 15m CVD & sell surge.",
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
