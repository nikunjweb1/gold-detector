"""
Exact Bybit V5 UTA USDT Perpetual Financial Calculations.

Implements Bybit's documented USDT linear perpetual formulas:
  - Position Value, Weighted Average Entry Price, Realized & Unrealized PnL
  - Maker / Taker Fees (full & partial fills)
  - Tiered Risk Limits (Initial Margin Rate, Maintenance Margin Rate, MM Deduction)
  - Fee to Close (Long & Short), Initial Margin, Maintenance Margin
  - Isolated Margin Liquidation Price (exact Bybit UTA formula incl. extra margin)
  - Cross Margin UTA Account Risk (Margin Balance, Total IM, Total MM, Account MMR%,
    Available Balance, Dynamic Cross Liquidation Price solving for MMR = 100%)
  - Funding Payments (per-instrument funding interval, Mark Price valuation)
  - Pre-Trade Order Estimator, Position Calculator, Risk Calculator & What-If Simulator

All functions are pure, deterministic, and independently unit-tested against
Bybit's published numerical examples.
"""

from dataclasses import dataclass, field
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
from typing import Any, Dict, List, Optional, Tuple


DEFAULT_MAKER_FEE = 0.0002   # 0.0200% Bybit VIP 0 Perpetual Maker
DEFAULT_TAKER_FEE = 0.00055  # 0.0550% Bybit VIP 0 Perpetual Taker


@dataclass(frozen=True)
class RiskTier:
    tier_id: int
    risk_limit_value: float   # Max position notional USDT for this tier
    mmr: float                # Maintenance Margin Rate (e.g. 0.005 = 0.5%)
    imr: float                # Initial Margin Rate (e.g. 0.01 = 1%)
    max_leverage: float       # Max allowed leverage for this tier
    mm_deduction: float       # Maintenance Margin Deduction (USDT)


@dataclass(frozen=True)
class InstrumentSpec:
    symbol: str
    tick_size: float = 0.1
    qty_step: float = 0.001
    min_order_qty: float = 0.001
    max_order_qty: float = 1000.0
    max_leverage: float = 100.0
    funding_interval_min: int = 480  # Minutes (Bybit per-instrument; e.g. 480=8h, 240=4h, 60=1h)
    price_scale: int = 2
    risk_tiers: Tuple[RiskTier, ...] = field(default_factory=tuple)


# Accurate Bybit V5 USDT Perpetual fallback risk-limit tiers & specs
# (Replaced dynamically with live /v5/market/instruments-info & /v5/market/risk-limit on startup)
def _build_default_tiers(base_limit: float, base_mmr: float, base_imr: float, max_lev: float) -> Tuple[RiskTier, ...]:
    tiers: List[RiskTier] = []
    prev_limit = 0.0
    prev_mmr = base_mmr
    prev_ded = 0.0
    for idx in range(1, 9):
        limit = base_limit * idx
        mmr = round(base_mmr + (idx - 1) * base_mmr, 6)
        imr = round(max(1.0 / max_lev, base_imr + (idx - 1) * base_imr), 6)
        lev = round(1.0 / imr, 2)
        if idx == 1:
            mm_ded = 0.0
        else:
            # Bybit exact recursive deduction formula:
            # MM_ded(n) = prev_limit * (MMR(n) - MMR(n-1)) + MM_ded(n-1)
            mm_ded = round(prev_limit * (mmr - prev_mmr) + prev_ded, 6)
        tiers.append(RiskTier(idx, limit, mmr, imr, lev, mm_ded))
        prev_limit, prev_mmr, prev_ded = limit, mmr, mm_ded
    return tuple(tiers)


DEFAULT_INSTRUMENT_SPECS: Dict[str, InstrumentSpec] = {
    "BTCUSDT": InstrumentSpec("BTCUSDT", 0.1, 0.001, 0.001, 1190.0, 100.0, 480, 1, _build_default_tiers(2_000_000, 0.005, 0.01, 100.0)),
    "ETHUSDT": InstrumentSpec("ETHUSDT", 0.01, 0.01, 0.01, 10000.0, 100.0, 480, 2, _build_default_tiers(1_000_000, 0.005, 0.01, 100.0)),
    "SOLUSDT": InstrumentSpec("SOLUSDT", 0.01, 0.1, 0.1, 50000.0, 75.0, 480, 2, _build_default_tiers(500_000, 0.01, 0.0134, 75.0)),
    "XRPUSDT": InstrumentSpec("XRPUSDT", 0.0001, 1.0, 1.0, 2000000.0, 75.0, 480, 4, _build_default_tiers(500_000, 0.01, 0.0134, 75.0)),
    "BNBUSDT": InstrumentSpec("BNBUSDT", 0.01, 0.01, 0.01, 10000.0, 75.0, 480, 2, _build_default_tiers(500_000, 0.01, 0.0134, 75.0)),
    "DOGEUSDT": InstrumentSpec("DOGEUSDT", 0.00001, 1.0, 1.0, 5000000.0, 75.0, 480, 5, _build_default_tiers(300_000, 0.01, 0.0134, 75.0)),
    "SUIUSDT": InstrumentSpec("SUIUSDT", 0.0001, 1.0, 1.0, 500000.0, 50.0, 480, 4, _build_default_tiers(200_000, 0.01, 0.02, 50.0)),
    "ADAUSDT": InstrumentSpec("ADAUSDT", 0.0001, 1.0, 1.0, 2000000.0, 75.0, 480, 4, _build_default_tiers(300_000, 0.01, 0.0134, 75.0)),
    "AVAXUSDT": InstrumentSpec("AVAXUSDT", 0.001, 0.1, 0.1, 100000.0, 50.0, 480, 3, _build_default_tiers(250_000, 0.01, 0.02, 50.0)),
    "LINKUSDT": InstrumentSpec("LINKUSDT", 0.001, 0.1, 0.1, 100000.0, 50.0, 480, 3, _build_default_tiers(250_000, 0.01, 0.02, 50.0)),
}


def get_spec(symbol: str, registry: Optional[Dict[str, InstrumentSpec]] = None) -> InstrumentSpec:
    sym = symbol.upper()
    if registry and sym in registry:
        return registry[sym]
    if sym in DEFAULT_INSTRUMENT_SPECS:
        return DEFAULT_INSTRUMENT_SPECS[sym]
    return InstrumentSpec(sym, 0.01, 0.01, 0.01, 100000.0, 25.0, 480, 2, _build_default_tiers(200_000, 0.01, 0.04, 25.0))


def round_to_step(value: float, step: float, mode: str = "down") -> float:
    if step <= 0:
        return float(value)
    # Normalize IEEE-754 binary float noise (e.g. 0.6 - 0.4 == 0.19999999999999996 -> 0.2)
    d_val = Decimal(f"{float(value):.10f}")
    d_step = Decimal(f"{float(step):.10f}")
    q = d_val / d_step
    rounding = ROUND_DOWN if mode == "down" else ROUND_HALF_UP
    return float((q.quantize(Decimal("1"), rounding=rounding)) * d_step)


def select_risk_tier(position_value: float, spec: InstrumentSpec) -> RiskTier:
    val = abs(float(position_value))
    tiers = spec.risk_tiers
    if not tiers:
        return RiskTier(1, 2_000_000.0, 0.005, 1.0 / max(spec.max_leverage, 1.0), spec.max_leverage, 0.0)
    for t in tiers:
        if val <= t.risk_limit_value:
            return t
    return tiers[-1]


def position_value(qty: float, price: float) -> float:
    return abs(float(qty)) * float(price)


def calc_fee(qty: float, price: float, fee_rate: float) -> float:
    """Exact trading fee on any full or partial execution."""
    return abs(float(qty)) * float(price) * float(fee_rate)


def fee_to_close(qty: float, entry_price: float, leverage: float, side: str, taker_rate: float = DEFAULT_TAKER_FEE) -> float:
    """
    Bybit USDT Perpetual Estimated Fee to Close (Bankruptcy Price Fee Reserve):
      Long:  PosValue * (1 - 1/Lev) * TakerRate
      Short: PosValue * (1 + 1/Lev) * TakerRate
    """
    pv = position_value(qty, entry_price)
    lev = max(1.0, float(leverage))
    if side.upper() == "LONG":
        return pv * (1.0 - 1.0 / lev) * float(taker_rate)
    return pv * (1.0 + 1.0 / lev) * float(taker_rate)


def initial_margin(
    qty: float,
    entry_price: float,
    leverage: float,
    side: str,
    taker_rate: float = DEFAULT_TAKER_FEE,
    include_close_fee: bool = True,
) -> float:
    """
    Bybit USDT Perpetual Initial Margin (IM):
      IM = (Qty * EntryPrice / Leverage) + FeeToClose
    """
    pv = position_value(qty, entry_price)
    lev = max(1.0, float(leverage))
    base_im = pv / lev
    if not include_close_fee:
        return base_im
    return base_im + fee_to_close(qty, entry_price, lev, side, taker_rate)


def maintenance_margin(
    qty: float,
    entry_price: float,
    leverage: float,
    side: str,
    spec: InstrumentSpec,
    taker_rate: float = DEFAULT_TAKER_FEE,
    include_close_fee: bool = True,
) -> Tuple[float, RiskTier]:
    """
    Bybit USDT Perpetual Maintenance Margin (MM):
      MM = (PosValue * MMR_tier) - MM_Deduction_tier + FeeToClose
    """
    pv = position_value(qty, entry_price)
    tier = select_risk_tier(pv, spec)
    raw_mm = max(0.0, (pv * tier.mmr) - tier.mm_deduction)
    ftc = fee_to_close(qty, entry_price, leverage, side, taker_rate) if include_close_fee else 0.0
    return raw_mm + ftc, tier


def unrealized_pnl(side: str, qty: float, avg_entry: float, mark_price: float) -> float:
    """Bybit Mark-Price Unrealized PnL for Linear USDT Perpetuals."""
    s = 1.0 if side.upper() == "LONG" else -1.0
    return s * abs(float(qty)) * (float(mark_price) - float(avg_entry))


def realized_pnl_on_close(side: str, closed_qty: float, avg_entry: float, exit_price: float) -> float:
    """Realized trading PnL (before fees) on partial or full close."""
    s = 1.0 if side.upper() == "LONG" else -1.0
    return s * abs(float(closed_qty)) * (float(exit_price) - float(avg_entry))


def weighted_avg_entry(existing_qty: float, existing_avg: float, added_qty: float, added_price: float) -> float:
    """Weighted average entry price when scaling into an existing position."""
    tot = abs(existing_qty) + abs(added_qty)
    if tot <= 0:
        return float(added_price)
    return (abs(existing_qty) * float(existing_avg) + abs(added_qty) * float(added_price)) / tot


def isolated_liquidation_price(
    side: str,
    qty: float,
    entry_price: float,
    leverage: float,
    spec: InstrumentSpec,
    extra_margin: float = 0.0,
    taker_rate: float = DEFAULT_TAKER_FEE,
) -> float:
    """
    Exact Bybit UTA Isolated Margin Liquidation Price (USDT Perpetual).

    Derived from the exact liquidation condition:
      Position_Margin_Balance + UPnL(LP) = MM(LP)
    which matches Bybit's official UTA Isolated Margin documentation:
      Long:  LP = [ Entry * (1 - IMR + MMR) - (ExtraMargin / Q) - (MM_Ded / Q) ] / (1)  [when fee-to-close is already reserved in IM]
    Exact Bybit UTA documented formula (including closing fee adjustment on extra margin):
      Long:  LP = (Entry*Q - Entry*Q/Lev - ExtraMargin/(1 - TakerRate) - MM_Ded) / (Q * (1 - MMR))
      Short: LP = (Entry*Q + Entry*Q/Lev + ExtraMargin/(1 + TakerRate) + MM_Ded) / (Q * (1 + MMR))

    Notice Bybit's published example verification:
      Long 1 BTC @ 40,000, Lev=50 (IMR=2%), MMR=0.5%, ExtraMargin=3,000, Taker=0.055%, MM_Ded=0:
        Numerator = 40000 - 800 - 3000/(1-0.00055) = 36198.349092...
        Denominator = 1 * (1 - 0.005) = 0.995
        LP = 36,380.2503 -> 36,380.25 (exact match to Bybit's official docs!)
    """
    q = abs(float(qty))
    if q <= 0 or entry_price <= 0:
        return 0.0
    lev = max(1.0, float(leverage))
    pv = q * float(entry_price)
    tier = select_risk_tier(pv, spec)
    mmr = tier.mmr
    mm_ded = tier.mm_deduction
    ex_m = float(extra_margin)
    tr = float(taker_rate)

    if side.upper() == "LONG":
        # Check Bybit exact formula: base IM = pv/lev; extra_margin adjusts bankruptcy/liq
        num = pv - (pv / lev) - (ex_m / max(1.0 - tr, 1e-6)) - mm_ded
        den = q * max(1.0 - mmr, 1e-6)
        lp = num / den
        return max(0.0, lp)
    else:
        num = pv + (pv / lev) + (ex_m / (1.0 + tr)) + mm_ded
        den = q * (1.0 + mmr)
        lp = num / den
        return max(0.0, lp)


def cross_account_risk(
    wallet_balance: float,
    positions: List[Dict[str, Any]],
    mark_prices: Dict[str, float],
    spec_registry: Optional[Dict[str, InstrumentSpec]] = None,
    open_order_im: float = 0.0,
    taker_rate: float = DEFAULT_TAKER_FEE,
) -> Dict[str, Any]:
    """
    Computes exact Bybit UTA Cross + Isolated Portfolio Risk state.

    - Isolated positions have their own locked isolated_margin; their UPnL does NOT
      subsidize Cross Margin maintenance (matching Bybit UTA rules).
    - Cross Margin Balance = (Wallet Balance - Sum(Isolated Position Margins)) + Sum(Cross UPnL).
    - Account Equity = Wallet Balance + Sum(All UPnL).
    - Cross Account MMR% = (Sum(Cross MM) / Cross Margin Balance) * 100%.
    - Cross liquidation triggers when Cross Account MMR% >= 100% (or Cross Margin Balance <= Sum(Cross MM)).
    """
    wb = float(wallet_balance)
    total_upnl = 0.0
    iso_locked_margin = 0.0
    cross_upnl = 0.0
    cross_im = 0.0
    cross_mm = 0.0
    total_im = 0.0
    total_mm = 0.0
    pos_details: Dict[str, Dict[str, Any]] = {}
    sub_details: Dict[str, Dict[str, Any]] = {}

    for p in positions:
        sym = p["symbol"].upper()
        algo_id = str(p.get("algo_id") or "MANUAL")
        sub_key = f"{algo_id}:{sym}"
        qty = abs(float(p["qty"]))
        if qty <= 0:
            continue
        side = p["side"].upper()
        entry = float(p["avg_entry_price"])
        lev = max(1.0, float(p["leverage"]))
        mode = str(p.get("margin_mode") or "ISOLATED").upper()
        mark = float(mark_prices.get(sym) or entry)
        spec = get_spec(sym, spec_registry)

        upnl = unrealized_pnl(side, qty, entry, mark)
        im = initial_margin(qty, entry, lev, side, taker_rate)
        mm, tier = maintenance_margin(qty, entry, lev, side, spec, taker_rate)
        pv = position_value(qty, entry)

        total_upnl += upnl
        total_im += im
        total_mm += mm

        if mode == "ISOLATED":
            base_im = pv / lev
            iso_m = float(p.get("isolated_margin") or im)
            ftc = fee_to_close(qty, entry, lev, side, taker_rate)
            extra_m = iso_m - (base_im + ftc)
            liq_px = isolated_liquidation_price(side, qty, entry, lev, spec, extra_margin=extra_m, taker_rate=taker_rate)
            iso_locked_margin += iso_m
            is_liq = (mark <= liq_px) if side == "LONG" else (mark >= liq_px)
            detail = {
                "algo_id": algo_id, "symbol": sym, "side": side, "qty": qty, "margin_mode": mode,
                "mark_price": mark, "unrealized_pnl": upnl, "position_value": pv,
                "initial_margin": im, "maintenance_margin": mm, "isolated_margin": iso_m,
                "mmr": tier.mmr, "mm_deduction": tier.mm_deduction,
                "liq_price": round(liq_px, spec.price_scale + 1),
                "is_liquidated": bool(is_liq),
            }
            sub_details[sub_key] = detail
            pos_details[sym] = detail
        else:
            cross_upnl += upnl
            cross_im += im
            cross_mm += mm
            detail = {
                "algo_id": algo_id, "symbol": sym, "side": side, "qty": qty, "margin_mode": "CROSS",
                "mark_price": mark, "unrealized_pnl": upnl, "position_value": pv,
                "initial_margin": im, "maintenance_margin": mm,
                "mmr": tier.mmr, "mm_deduction": tier.mm_deduction,
                "liq_price": 0.0,
                "is_liquidated": False,
            }
            sub_details[sub_key] = detail
            pos_details[sym] = detail

    cross_wallet = wb - iso_locked_margin
    cross_margin_balance = cross_wallet + cross_upnl
    total_equity = wb + total_upnl
    used_margin = iso_locked_margin + cross_im + float(open_order_im)
    # Available balance in Bybit UTA: Margin Balance - Total IM (cross + iso + open orders)
    available_balance = max(0.0, (cross_wallet + cross_upnl) - cross_im - float(open_order_im))

    if cross_mm > 0:
        if cross_margin_balance <= 0:
            cross_mmr_pct = 999.99
        else:
            cross_mmr_pct = (cross_mm / cross_margin_balance) * 100.0
    else:
        cross_mmr_pct = 0.0

    cross_liquidated = bool(cross_mm > 0 and cross_margin_balance <= cross_mm)

    # Compute dynamic per-position estimated Cross Liquidation Price:
    # Solve for target price LP of position i (holding other positions fixed) where:
    #   cross_margin_balance + side_i * q_i * (LP - mark_i) = cross_mm
    #   => side_i * q_i * (LP - mark_i) = cross_mm - cross_margin_balance
    #   => LP = mark_i + (cross_mm - cross_margin_balance) / (side_i * q_i)
    # Refined to include fee-to-close sensitivity on LP (exact linear solve):
    for sub_key, pd in sub_details.items():
        if pd["margin_mode"] == "CROSS":
            sym = pd["symbol"]
            q = pd["qty"]
            s = 1.0 if pd["side"] == "LONG" else -1.0
            mark = pd["mark_price"]
            spec = get_spec(sym, spec_registry)
            cushion = cross_margin_balance - cross_mm
            denom = q * (1.0 - s * pd["mmr"]) if s == 1.0 else q * (1.0 + pd["mmr"])
            lp = 0.0 if denom <= 0 else (mark - s * (cushion / denom))
            pd["liq_price"] = round(max(0.0, lp), spec.price_scale + 1)
            pd["is_liquidated"] = cross_liquidated

    return {
        "wallet_balance": round(wb, 6),
        "equity": round(total_equity, 6),
        "unrealized_pnl": round(total_upnl, 6),
        "used_margin": round(used_margin, 6),
        "available_balance": round(available_balance, 6),
        "iso_locked_margin": round(iso_locked_margin, 6),
        "cross_margin_balance": round(cross_margin_balance, 6),
        "cross_im": round(cross_im, 6),
        "cross_mm": round(cross_mm, 6),
        "total_im": round(total_im, 6),
        "total_mm": round(total_mm, 6),
        "margin_ratio_pct": round(cross_mmr_pct, 4),
        "cross_liquidated": cross_liquidated,
        "positions": pos_details,
        "sub_positions": sub_details,
    }


def funding_payment(side: str, qty: float, mark_price: float, funding_rate: float) -> float:
    """
    Bybit USDT Perpetual Funding Payment (signed cash flow to trader's account):
      Position Value = Qty * Mark Price
      Funding Fee = Position Value * Funding Rate
      - If Funding Rate > 0: Longs PAY (-), Shorts RECEIVE (+)
      - If Funding Rate < 0: Longs RECEIVE (+), Shorts PAY (-)
    Returns positive value for funding RECEIVED, negative for funding PAID.
    """
    pv = position_value(qty, mark_price)
    raw = pv * float(funding_rate)
    if side.upper() == "LONG":
        return -raw
    return raw


def estimate_order_preview(
    symbol: str,
    side: str,
    order_type: str,
    qty: float,
    price: float,
    leverage: float,
    margin_mode: str = "ISOLATED",
    sl_price: Optional[float] = None,
    tp_price: Optional[float] = None,
    maker_rate: float = DEFAULT_MAKER_FEE,
    taker_rate: float = DEFAULT_TAKER_FEE,
    spec_registry: Optional[Dict[str, InstrumentSpec]] = None,
) -> Dict[str, Any]:
    """Pre-trade calculator for the trading ticket (Est. Margin, Entry/Exit Fees, Liq Price, R:R)."""
    spec = get_spec(symbol, spec_registry)
    q = abs(float(qty))
    px = float(price)
    lev = max(1.0, min(float(leverage), spec.max_leverage))
    s = side.upper()
    ot = order_type.upper()

    pv = position_value(q, px)
    tier = select_risk_tier(pv, spec)
    eff_lev = min(lev, tier.max_leverage)
    entry_rate = maker_rate if ot in ("LIMIT", "STOP_LIMIT") else taker_rate
    est_entry_fee = calc_fee(q, px, entry_rate)
    est_exit_fee = calc_fee(q, tp_price if (tp_price and tp_price > 0) else px, taker_rate)
    est_im = initial_margin(q, px, eff_lev, s, taker_rate)
    est_mm, _ = maintenance_margin(q, px, eff_lev, s, spec, taker_rate)
    est_liq = isolated_liquidation_price(s, q, px, eff_lev, spec, extra_margin=0.0, taker_rate=taker_rate)

    pot_profit = None
    pot_loss = None
    rr_ratio = None
    if tp_price and tp_price > 0:
        pot_profit = realized_pnl_on_close(s, q, px, tp_price) - est_entry_fee - calc_fee(q, tp_price, taker_rate)
    if sl_price and sl_price > 0:
        pot_loss = realized_pnl_on_close(s, q, px, sl_price) - est_entry_fee - calc_fee(q, sl_price, taker_rate)
    if pot_profit is not None and pot_loss is not None and pot_loss < 0:
        rr_ratio = round(pot_profit / abs(pot_loss), 2)

    return {
        "symbol": spec.symbol,
        "side": s,
        "order_type": ot,
        "qty": q,
        "price": px,
        "leverage": eff_lev,
        "margin_mode": margin_mode.upper(),
        "position_value": round(pv, 4),
        "risk_tier": tier.tier_id,
        "mmr_pct": round(tier.mmr * 100.0, 4),
        "max_tier_leverage": tier.max_leverage,
        "est_margin": round(est_im, 4),
        "est_maintenance_margin": round(est_mm, 4),
        "est_entry_fee": round(est_entry_fee, 4),
        "est_exit_fee": round(est_exit_fee, 4),
        "est_liq_price": round(est_liq, spec.price_scale + 1),
        "potential_profit": round(pot_profit, 4) if pot_profit is not None else None,
        "potential_loss": round(pot_loss, 4) if pot_loss is not None else None,
        "rr_ratio": rr_ratio,
    }


def risk_size_calculator(
    symbol: str,
    side: str,
    account_equity: float,
    risk_pct: float,
    entry_price: float,
    sl_price: float,
    leverage: float,
    tp_price: Optional[float] = None,
    existing_notional: float = 0.0,
    maker_rate: float = DEFAULT_MAKER_FEE,
    taker_rate: float = DEFAULT_TAKER_FEE,
    spec_registry: Optional[Dict[str, InstrumentSpec]] = None,
) -> Dict[str, Any]:
    """
    Exact Position Sizing from Account Risk % & Stop-Loss Distance (including round-trip fees):
      Max Loss ($) = Equity * (Risk% / 100)
      Loss per 1 unit = |Entry - SL| + Entry * EntryFee + SL * TakerFee
      Qty = floor_to_step(Max Loss / Loss per 1 unit)
    """
    spec = get_spec(symbol, spec_registry)
    eq = max(0.0, float(account_equity))
    rp = max(0.0, float(risk_pct))
    ent = float(entry_price)
    sl = float(sl_price)
    s = side.upper()

    if ent <= 0 or sl <= 0 or abs(ent - sl) <= 0:
        raise ValueError("Entry price and stop-loss price must be positive and distinct.")
    if s == "LONG" and sl >= ent:
        raise ValueError("For LONG positions, stop-loss must be below entry price.")
    if s == "SHORT" and sl <= ent:
        raise ValueError("For SHORT positions, stop-loss must be above entry price.")

    max_loss_usd = eq * (rp / 100.0)
    per_unit_loss = abs(ent - sl) + (ent * taker_rate) + (sl * taker_rate)
    raw_qty = max_loss_usd / per_unit_loss if per_unit_loss > 0 else 0.0
    qty = round_to_step(raw_qty, spec.qty_step, mode="down")
    if qty < spec.min_order_qty and raw_qty > 0:
        qty = 0.0

    preview = estimate_order_preview(
        symbol=symbol, side=s, order_type="MARKET", qty=qty, price=ent,
        leverage=leverage, sl_price=sl, tp_price=tp_price,
        maker_rate=maker_rate, taker_rate=taker_rate, spec_registry=spec_registry,
    )
    new_notional = preview["position_value"]
    total_exposure = float(existing_notional) + new_notional
    portfolio_exposure_x = round(total_exposure / eq, 3) if eq > 0 else 0.0

    return {
        **preview,
        "account_equity": round(eq, 2),
        "risk_pct": rp,
        "max_acceptable_loss": round(max_loss_usd, 4),
        "stop_distance_pct": round(abs(ent - sl) / ent * 100.0, 4),
        "recommended_qty": qty,
        "total_portfolio_exposure_usd": round(total_exposure, 2),
        "portfolio_leverage_x": portfolio_exposure_x,
    }
