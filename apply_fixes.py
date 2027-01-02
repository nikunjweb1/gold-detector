"""Make paper trading follow the backtest rules. Run by GitHub Actions."""
import os, pathlib, subprocess, sys

MANAGER = "bybit_paper/algo/algo_manager.py"
RUNNER = "bybit_paper/strategy_runner.py"
ENGINE = "orderflow/tick_engine.py"
new = {p: pathlib.Path(p).read_text(encoding="utf-8") for p in (MANAGER, RUNNER, ENGINE)}


def swap(path, old, repl):
    found = new[path].count(old)
    if found != 1:
        sys.exit(f"STOPPED, nothing changed: {path} has {found} matches for {old!r}")
    new[path] = new[path].replace(old, repl)


def run_suite():
    env = {**os.environ, "GD_DATA_DIR": "/tmp/gd_test"}
    return subprocess.run([sys.executable, "tests/test_suite.py"], env=env).returncode


before = run_suite()

# 1. Same stop and target limits as the backtest
swap(MANAGER, "sl_dist = max(abs(ent_px - cand.custom_sl), ent_px * min_sl_pct)",
     "sl_dist = max(min(abs(ent_px - cand.custom_sl), max(atr * max(cand.sl_mult_eff * 1.35, 1.5), ent_px * min_sl_pct)), ent_px * min_sl_pct)")
swap(MANAGER, "tp_dist = max(atr * cand.tp_mult_eff, sl_dist * 1.8)",
     """sl_dist = min(sl_dist, ent_px * 0.025)
            tp_dist = min(max(atr * cand.tp_mult_eff, sl_dist * 1.25), sl_dist * 3.0)
            if fee_rt > 0 and tp_dist / ent_px < fee_rt * 5.0:
                self._reject_signal(algo, cand, "Target too small to cover fees")
                return {"status": "REJECTED", "reason": "Target too small to cover fees"}""")
swap(RUNNER, "dist = max(abs(ent_px - custom_sl), ent_px * min_sl_pct)",
     "dist = max(min(abs(ent_px - custom_sl), max(atr * max(sl_m * 1.35, 1.5), ent_px * min_sl_pct)), ent_px * min_sl_pct)")
swap(RUNNER, "tp_dist = max(atr * tp_m, dist * 1.8)",
     """dist = min(dist, ent_px * 0.025)
        tp_dist = min(max(atr * tp_m, dist * 1.25), dist * 3.0)
        if fee_rt > 0 and tp_dist / ent_px < fee_rt * 5.0:
            self.ledger.update_bot_progress(bot["bot_id"], bar["ts"])
            return None""")

# 2. Promoted strategies wait for the candle close, with the backtest holding time
swap(MANAGER, '("INTRABAR" if int(tf_min) <= 30 else "CANDLE_CLOSE")', '"CANDLE_CLOSE"')
swap(MANAGER, 'int(payload.get("hold_bars") or 20)',
     'int(payload.get("hold_bars") or {"raw_ignition": 16, "raw_rdelta": 16, "mtf_ignition": 24, "mtf_vpin": 24}.get(skey, 20))')

# 3. Same VWAP bands as the backtest
swap(RUNNER, "self.cum_p2v += (c * c) * vol", "self.cum_p2v += (((h + l + c) / 3.0) ** 2) * vol")

# 4. Count footprint imbalances per 1-minute, as the backtest does
swap(RUNNER, "def _compute_footprint_imbalances(", "def _minute_imbalances(")
swap(RUNNER, "class LiveFootprintAggregator:", '''def _compute_footprint_imbalances(levels, bin_sz, min_usd):
    """Sum imbalance counts and take the max stacked flag over 1-minute footprints."""
    minutes = {}
    for key, val in levels.items():
        minute, bn = key if isinstance(key, tuple) else (0, key)
        minutes.setdefault(minute, {})[bn] = val
    rows = [_minute_imbalances(m, bin_sz, min_usd) for m in minutes.values()]
    if not rows:
        return 0, 0, 0, 0
    bi, si, sb, ss = zip(*rows)
    return sum(bi), sum(si), max(sb), max(ss)


class LiveFootprintAggregator:''')
swap(RUNNER, "self.cur_levels.setdefault(bn, [0.0, 0.0])",
     "self.cur_levels.setdefault((ts_ms // 60000, bn), [0.0, 0.0])")

# 5. Backtest: close positions still open at the end, so the trade list matches the equity
swap(ENGINE, "    results = {}\n    for meta in selected_metas:",
     """    for st in st_state.values():
        if st["pos"] is not None and last_known_px is not None:
            px = last_known_px * (1.0 - st["pos"]["side"] * half_spread)
            _close_position(st, int(last_ts_sec) * 1000, px, "TIME", half_spread)

    results = {}
    for meta in selected_metas:""")

for path, text in new.items():
    compile(text, path, "exec")
    pathlib.Path(path).write_text(text, encoding="utf-8")

check = """
from bybit_paper.strategy_runner import LiveFootprintAggregator as A
a = A("BTCUSDT", 15)
for m in (0, 1):
    for i in range(3):
        a.on_trade(60000 + i * 10, 5.0, "BUY", m * 60000 + i)
bar = a.on_trade(60000, 1.0, "BUY", 900000)
assert bar["bi"] == 6 and bar["sb"] == 1, bar
print("Footprint check passed")
"""
subprocess.run([sys.executable, "-c", check], check=True)
after = run_suite()
if before == 0 and after != 0:
    sys.exit("STOPPED: your tests passed before the change and fail after it.")
print(f"Test suite exit code before: {before}, after: {after}")
subprocess.run(["git", "add", "-u"], check=True)
