"""Run from the gold-detector folder:  python apply_fixes.py"""
import pathlib, subprocess, sys

ENGINE = "orderflow/tick_engine.py"
COMPACT = "orderflow/tick_compactor.py"
BUILDER = "orderflow/data_builder.py"

original = {p: pathlib.Path(p).read_text(encoding="utf-8") for p in (ENGINE, COMPACT, BUILDER)}
new = dict(original)

def swap(path, old, repl, count=1):
    found = new[path].count(old)
    if found != count:
        sys.exit(f"STOPPED, nothing changed: expected {count} match in {path}, found {found}: {old!r}")
    new[path] = new[path].replace(old, repl)

# 1. Load enough candle history to cover the whole tick period
swap(ENGINE, 'load_bars(sym, days=max(days + 10, 45), tf_min=tf_min, source="tick")',
     'load_bars(sym, days=max((datetime.now(timezone.utc).date() - datetime.fromisoformat(first_day).date()).days + 10, 45), tf_min=tf_min, source="tick")')

# 2. Faster exit search: same rules, scanned in growing blocks
swap(ENGINE, "def _scan_ticks_for_exit(", "def _scan_full(")
WRAPPER = '''_SCAN_CHUNK = 20_000


def _scan_ticks_for_exit(pos, ts_ms, prices, start_idx, use_trail, fee_rt,
                         exit_half_spread=0.0, tp_through_buf=0.0):
    n, lo, size = len(prices), start_idx, _SCAN_CHUNK
    while lo < n:
        hi = min(n, lo + size)
        ex, pos = _scan_full(pos, ts_ms[:hi], prices[:hi], lo, use_trail, fee_rt,
                             exit_half_spread=exit_half_spread, tp_through_buf=tp_through_buf)
        if ex is not None:
            return ex, pos
        lo, size = hi, size * 2
    return None, pos


def _read_day_ticks_from_con('''
swap(ENGINE, "def _read_day_ticks_from_con(", WRAPPER)

# 3. Show real rclone errors
swap(COMPACT, "    if proc.returncode != 0:\n        return []\n",
     '    if proc.returncode != 0 and "directory not found" not in (proc.stderr or "").lower():\n'
     '        raise RuntimeError(f"rclone list failed: {(proc.stderr or \'\').strip()[:240]}")\n'
     '    if proc.returncode != 0:\n        return []\n', count=2)

# 4. Report days that failed to download
swap(BUILDER, "built_any = False", "built_any = False\n                missing = []")
swap(BUILDER, "st = _process_tick_day(sym, d_str)",
     'st = _process_tick_day(sym, d_str)\n                    if st == "skip":\n                        missing.append(d_str)')
swap(BUILDER, 'SYNC_STATE["msg"] = f"Ready (Tick): {sym} ({days}d synced)"',
     'SYNC_STATE["msg"] = (f"INCOMPLETE {sym}: {len(missing)} of {days} days missing, e.g. {\', \'.join(missing[:5])}"\n'
     '                                     if missing else f"Ready (Tick): {sym} ({days}d synced)")')

for path, text in new.items():
    compile(text, path, "exec")

TEST = '''
import numpy as np
import orderflow.tick_engine as t
t._SCAN_CHUNK = 7
rng = np.random.default_rng(1)
for i in range(3000):
    px = 100 + np.cumsum(rng.normal(0, 0.15, 2000)); ts = np.arange(2000)
    side = 1 if i % 2 else -1; d = rng.uniform(0.3, 3); e = float(px[0])
    pos = dict(side=side, ent_px=e, sl=e - side * d, tp=e + side * d * rng.uniform(1.5, 4),
               init_dist=d, exp_ts_ms=int(rng.integers(5, 2500)), atr=d * rng.uniform(0.3, 1.5),
               be_done=False, tr_active=False, peak_px=e)
    for trail in (True, False):
        a = t._scan_full(dict(pos), ts, px, 1, trail, 0.0011, 0.0001, 0.01)
        b = t._scan_ticks_for_exit(dict(pos), ts, px, 1, trail, 0.0011, 0.0001, 0.01)
        assert a[0] == b[0], (i, trail, a[0], b[0])
        assert a[0] is not None or a[1] == b[1], (i, trail)
print("Speed fix test passed: same exits as the old code.")
'''

for path, text in new.items():
    pathlib.Path(path).write_text(text, encoding="utf-8")

if subprocess.run([sys.executable, "-c", TEST]).returncode != 0:
    for path, text in original.items():
        pathlib.Path(path).write_text(text, encoding="utf-8")
    sys.exit("Test failed. Your original files have been restored. Send me the error above.")
print("All fixes applied.")
