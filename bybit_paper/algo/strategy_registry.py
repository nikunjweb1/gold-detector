"""
Common Strategy Interface & Registry for Backtesting and Live Paper Forward Testing.

Wraps `orderflow.strategies.STRATEGY_FUNCS` and `STRATEGY_META` directly so
signal-generation logic is 100% identical between historical backtesting and
real-time forward testing. Only the data source and execution model differ.
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from bybit_paper.market_adapter import DEFAULT_WATCHLIST

try:
    from orderflow.strategies import STRATEGY_FUNCS, STRATEGY_META
except Exception:
    STRATEGY_FUNCS = {}
    STRATEGY_META = []

VALID_TFS = {1, 5, 15, 30, 60, 120, 240}
SUPPORTED_SYMBOLS = set(DEFAULT_WATCHLIST)


@dataclass
class SignalCandidate:
    algo_id: str
    algo_name: str
    strategy_key: str
    symbol: str
    tf_min: int
    bar_ts: int
    side: str               # LONG | SHORT
    side_int: int           # +1 | -1
    sl_mult_eff: float
    tp_mult_eff: float
    hold_bars: int
    custom_sl: Optional[float]
    signal_close_px: float
    atr: float
    vol_ratio: float
    delta_ratio: float
    reason: str
    score: float = 0.0
    signal_id: str = ""


def list_strategies() -> List[Dict[str, Any]]:
    out = []
    for meta in STRATEGY_META:
        out.append({
            **meta,
            "required_data": ["tickers", "orderbook.50", "publicTrade"],
            "indicators": ["300% Diagonal/Stacked Footprints", "VWAP ±1.8σ", "CVD", "VPIN", "ATR(14)", "Prior-Day Volume Profile", "HTF EMA(8/21)"],
        })
    return out


def validate_algo_config(cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Strict configuration validator preventing invalid algorithms from being saved or started."""
    skey = str(cfg.get("strategy_key") or "").strip()
    if skey not in STRATEGY_FUNCS:
        raise ValueError(f"Unsupported strategy_key '{skey}'. Valid keys: {sorted(STRATEGY_FUNCS.keys())}")

    raw_syms = cfg.get("symbols")
    if isinstance(raw_syms, str):
        syms = [s.strip().upper() for s in raw_syms.split(",") if s.strip()]
    elif isinstance(raw_syms, list):
        syms = [str(s).strip().upper() for s in raw_syms if str(s).strip()]
    else:
        syms = []
    if not syms:
        raise ValueError("Select at least one Bybit USDT perpetual symbol to monitor.")
    invalid_syms = [s for s in syms if s not in SUPPORTED_SYMBOLS]
    if invalid_syms:
        raise ValueError(f"Unsupported symbol(s) {invalid_syms}. Supported Top 10: {DEFAULT_WATCHLIST}")

    tf_min = int(cfg.get("tf_min") or 15)
    if tf_min not in VALID_TFS:
        raise ValueError(f"Invalid timeframe {tf_min}m. Allowed: {sorted(VALID_TFS)}")

    entry_mode = str(cfg.get("entry_mode") or "CANDLE_CLOSE").upper()
    if entry_mode not in ("CANDLE_CLOSE", "INTRABAR"):
        raise ValueError("entry_mode must be CANDLE_CLOSE or INTRABAR.")

    order_mode = str(cfg.get("order_mode") or "MARKET").upper()
    if order_mode not in ("MARKET", "LIMIT"):
        raise ValueError("order_mode must be MARKET or LIMIT.")

    direction = str(cfg.get("direction") or "BOTH").upper()
    if direction not in ("BOTH", "LONG", "SHORT"):
        raise ValueError("direction must be BOTH, LONG, or SHORT.")

    margin_mode = str(cfg.get("margin_mode") or "ISOLATED").upper()
    if margin_mode not in ("ISOLATED", "CROSS"):
        raise ValueError("margin_mode must be ISOLATED or CROSS.")

    risk_pct = float(cfg.get("risk_pct") or 1.0)
    if not (0.05 <= risk_pct <= 10.0):
        raise ValueError("risk_pct must be between 0.05% and 10.0%.")

    leverage = float(cfg.get("leverage") or 3.0)
    if not (1.0 <= leverage <= 50.0):
        raise ValueError("leverage must be between 1x and 50x.")

    sl_mult = float(cfg.get("sl_mult") or 1.0)
    tp_mult = float(cfg.get("tp_mult") or 1.8)
    vol_mult = float(cfg.get("vol_mult") or 1.6)
    if not (0.3 <= sl_mult <= 5.0):
        raise ValueError("sl_mult must be between 0.3 and 5.0.")
    if not (0.5 <= tp_mult <= 10.0):
        raise ValueError("tp_mult must be between 0.5 and 10.0.")
    if not (0.5 <= vol_mult <= 6.0):
        raise ValueError("vol_mult must be between 0.5 and 6.0.")

    cooldown = int(cfg.get("cooldown") if cfg.get("cooldown") is not None else 4)
    if not (0 <= cooldown <= 100):
        raise ValueError("cooldown must be between 0 and 100 bars.")

    hold_bars = int(cfg.get("hold_bars") or 32)
    if not (2 <= hold_bars <= 500):
        raise ValueError("hold_bars must be between 2 and 500 bars.")

    max_open = int(cfg.get("max_open_positions") or 3)
    if not (1 <= max_open <= 10):
        raise ValueError("max_open_positions must be between 1 and 10.")

    max_daily_loss = float(cfg.get("max_daily_loss_pct") or 3.0)
    max_consec = int(cfg.get("max_consec_losses") or 4)
    max_dd = float(cfg.get("max_dd_pct") or 10.0)
    if not (0.5 <= max_daily_loss <= 50.0):
        raise ValueError("max_daily_loss_pct must be between 0.5% and 50%.")
    if not (1 <= max_consec <= 30):
        raise ValueError("max_consec_losses must be between 1 and 30.")
    if not (1.0 <= max_dd <= 80.0):
        raise ValueError("max_dd_pct must be between 1% and 80%.")

    max_spread = float(cfg.get("max_spread_pct") or 0.05)
    max_drift = float(cfg.get("max_drift_pct") or 0.30)
    max_slip = float(cfg.get("max_slippage_bps") or 15.0)
    if not (0.005 <= max_spread <= 2.0):
        raise ValueError("max_spread_pct must be between 0.005% and 2.0%.")
    if not (0.02 <= max_drift <= 5.0):
        raise ValueError("max_drift_pct must be between 0.02% and 5.0%.")
    if not (1.0 <= max_slip <= 200.0):
        raise ValueError("max_slippage_bps must be between 1 and 200 bps.")

    ist_s = int(cfg.get("ist_start_hour") or 0)
    ist_e = int(cfg.get("ist_end_hour") if cfg.get("ist_end_hour") is not None else 23)
    if not (0 <= ist_s <= 23 and 0 <= ist_e <= 23):
        raise ValueError("IST active hours must be between 0 and 23.")

    ptp_r = float(cfg.get("partial_tp_r") or 1.5)
    ptp_pct = float(cfg.get("partial_tp_pct") or 0.5)
    if not (0.3 <= ptp_r <= 10.0):
        raise ValueError("partial_tp_r must be between 0.3R and 10R.")
    if not (0.1 <= ptp_pct <= 0.9):
        raise ValueError("partial_tp_pct must be between 0.1 (10%) and 0.9 (90%).")

    clean = dict(cfg)
    clean["symbols"] = sorted(set(syms))
    clean["tf_min"] = tf_min
    clean["entry_mode"] = entry_mode
    clean["order_mode"] = order_mode
    clean["direction"] = direction
    clean["margin_mode"] = margin_mode
    clean["risk_pct"] = risk_pct
    clean["leverage"] = leverage
    clean["sl_mult"] = sl_mult
    clean["tp_mult"] = tp_mult
    clean["vol_mult"] = vol_mult
    clean["cooldown"] = cooldown
    clean["hold_bars"] = hold_bars
    clean["max_open_positions"] = max_open
    clean["max_daily_loss_pct"] = max_daily_loss
    clean["max_consec_losses"] = max_consec
    clean["max_dd_pct"] = max_dd
    clean["max_spread_pct"] = max_spread
    clean["max_drift_pct"] = max_drift
    clean["max_slippage_bps"] = max_slip
    clean["ist_start_hour"] = ist_s
    clean["ist_end_hour"] = ist_e
    clean["partial_tp_r"] = ptp_r
    clean["partial_tp_pct"] = ptp_pct
    return clean


def evaluate_strategy_on_bars(
    algo: Dict[str, Any],
    symbol: str,
    bars: List[Dict[str, Any]],
    idx: int,
) -> Optional[SignalCandidate]:
    """
    Runs the EXACT `orderflow.strategies.STRATEGY_FUNCS[key](bars, idx, cfg)` used by the backtester.
    Returns a structured `SignalCandidate` with deterministic `signal_id` or None.
    """
    skey = algo["strategy_key"]
    fn = STRATEGY_FUNCS.get(skey)
    if fn is None or idx < 20 or idx >= len(bars):
        return None

    cfg = {
        "vol_mult": float(algo["vol_mult"]),
        "sl_mult": float(algo["sl_mult"]),
        "tp_mult": float(algo["tp_mult"]),
        "hold_bars": int(algo.get("hold_bars") or 32),
        "direction": str(algo.get("direction") or "BOTH").upper(),
        "sig_thresh": algo.get("sig_thresh"),
    }
    raw = fn(bars, idx, cfg)
    if raw is None:
        return None

    side_int, sl_m, tp_m, hold_bars, custom_sl, reason = raw
    bar = bars[idx]
    side_str = "LONG" if side_int == 1 else "SHORT"
    vol = float(bar.get("vol") or 0.0)
    vma = max(float(bar.get("vma") or 1e-9), 1e-9)
    delta = abs(float(bar.get("delta") or 0.0))
    vol_ratio = vol / vma
    delta_ratio = (delta / vol) if vol > 0 else 0.0
    atr = float(bar.get("atr") or (float(bar["c"]) * 0.005))
    sig_id = f"{algo['algo_id']}:{symbol.upper()}:{algo['tf_min']}:{int(bar['ts'])}:{side_str}"

    return SignalCandidate(
        algo_id=str(algo["algo_id"]),
        algo_name=str(algo["name"]),
        strategy_key=skey,
        symbol=symbol.upper(),
        tf_min=int(algo["tf_min"]),
        bar_ts=int(bar["ts"]),
        side=side_str,
        side_int=int(side_int),
        sl_mult_eff=float(sl_m),
        tp_mult_eff=float(tp_m),
        hold_bars=int(hold_bars),
        custom_sl=float(custom_sl) if custom_sl is not None else None,
        signal_close_px=float(bar["c"]),
        atr=atr,
        vol_ratio=round(vol_ratio, 3),
        delta_ratio=round(delta_ratio, 4),
        reason=str(reason),
        signal_id=sig_id,
    )
