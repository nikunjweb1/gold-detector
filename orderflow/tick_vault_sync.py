"""
Gold Detector — v8 Lossless Sweep-Tick Nightly Sync & Lifecycle Roll-Up

Every morning (06:00 IST timer, `--days 3`), in a single Bybit download pass:
  1. Tier 1 (Hot Local SSD Footprints): Exact 1-minute footprint bars + tick-level
     Daily Volume Profiles -> compacted into `bars_compact/{SYM}.parquet`.
  2. Tier 2 (Warm Local SSD Sweep Ticks): Lossless same-millisecond sweep ticks
     (`GROUP BY ts_ms, price, side`) saved into `ticks/{SYM}/{SYM}_{YYYY-MM-DD}_ticks.parquet`
     so `/orderflow` immediately replays yesterday's ticks; folds into `ticks_merged/{SYM}.parquet`
     automatically once >7 daily files accumulate.
  3. Tier 3 (Cold 5 TB Google Drive): Uploads ONLY the tiny ~0.5-2 MB daily lossless
     sweep file to `gdrive5tb:orderflow_tick_vault/_staging/{SYM}/{SYM}_{YYYY-MM-DD}_sweep.parquet`
     (zero daily re-upload of gigabyte archives!).
  4. Automatic Lifecycle Roll-Up: On the 1st of each month seals `_staging/` -> `monthly/`,
     and on Jan 1 seals `monthly/` -> `archive/{SYM}_{YYYY}.parquet`.

Usage:
    python3 -m orderflow.tick_vault_sync --days 3                  # Nightly 06:00 IST catch-up
    python3 -m orderflow.tick_vault_sync --days 365 --symbols BTCUSDT
    python3 -m orderflow.tick_vault_sync --status
"""

import argparse
import fcntl
import glob
import json
import os
import shutil
import subprocess
import time
from datetime import date, datetime, timedelta, timezone
import duckdb

from orderflow.data_builder import (
    BARS_DIR,
    BIN_MAP,
    COMPACT_BARS_DIR,
    MERGED_TICKS_DIR,
    TICKS_DIR,
    VAULT_PROGRESS_PATH,
    VP_PATH,
    _calc_va,
    _download_file,
    atomic_json_write,
    compact_symbol_bars,
    update_vp_entry,
)
from orderflow.tick_compactor import load_merged_meta, merge_symbol_ticks
from orderflow.vault_reshaper import run_drive_rollup, sync_manifest_from_remote

LOCK_FILE = "/tmp/orderflow_tick_vault.lock"
IST_TZ = timezone(timedelta(hours=5, minutes=30))


def _now_ist() -> str:
    return datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M:%S IST")


def _log(msg: str):
    print(f"[{_now_ist()}] {msg}", flush=True)


def _rclone_lsf(remote_target: str) -> set[str]:
    subprocess.run(
        ["rclone", "mkdir", remote_target],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=45, check=False,
    )
    proc = subprocess.run(
        ["rclone", "lsf", "--files-only", remote_target],
        capture_output=True, text=True, timeout=90, check=False,
    )
    if proc.returncode != 0:
        return set()
    return {line.strip() for line in proc.stdout.splitlines() if line.strip()}


def _rclone_copyto(src_local: str, dst_remote: str) -> tuple[bool, str]:
    cmd = [
        "rclone", "copyto", src_local, dst_remote,
        "--drive-stop-on-upload-limit",
        "--retries", "3",
        "--low-level-retries", "5",
        "--contimeout", "30s",
        "--timeout", "180s",
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=300, check=False)
    if proc.returncode == 0:
        return True, ""
    return False, (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()


def _load_vp_keys() -> set[str]:
    if not os.path.exists(VP_PATH):
        return set()
    try:
        with open(VP_PATH, encoding="utf-8") as fh:
            return set(json.load(fh).keys())
    except Exception:
        return set()


def _save_progress(state: dict):
    state["updated_ist"] = _now_ist()
    atomic_json_write(VAULT_PROGRESS_PATH, state)


def _day_covered_by_manifest(manifest: dict, sym: str, d_str: str) -> bool:
    sym_entry = (manifest.get("symbols") or {}).get(sym) or {}
    for bucket in ("archives", "monthly"):
        for info in (sym_entry.get(bucket) or {}).values():
            st, en = info.get("start"), info.get("end")
            if st and en and st <= d_str <= en:
                return True
    return False


def process_one_day(
    sym: str,
    d_str: str,
    need_local_fp: bool,
    need_local_tick: bool,
    need_remote: bool,
    remote: str,
    vault_root: str,
) -> tuple[str, float, str]:
    cfg = BIN_MAP[sym]
    bin_sz = cfg["bin"]
    min_usd = cfg["min_usd"]

    tmp_gz = f"/tmp/gd_v8_{sym}_{d_str}.csv.gz"
    tmp_sweep = f"/tmp/gd_v8_{sym}_{d_str}_sweep.parquet"
    bar_out = os.path.join(BARS_DIR, f"{sym}_{d_str}.parquet")
    bar_tmp = f"{bar_out}.tmp.{os.getpid()}"
    local_tick_dir = os.path.join(TICKS_DIR, sym)
    local_tick_out = os.path.join(local_tick_dir, f"{sym}_{d_str}_ticks.parquet")
    url = f"https://public.bybit.com/trading/{sym}/{sym}{d_str}.csv.gz"

    ok = False
    code = 0
    for attempt in range(3):
        ok, code = _download_file(url, tmp_gz, timeout=120)
        if ok:
            break
        if code == 404:
            return "not_found", 0.0, "HTTP 404 (not listed on Bybit this day)"
        time.sleep(2.0 * (attempt + 1))

    if not ok:
        if os.path.exists(tmp_gz):
            os.remove(tmp_gz)
        return "download_fail", 0.0, f"download error (HTTP {code})"

    sweep_mb = 0.0
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='280MB'; SET threads=1;")
    try:
        con.execute(f"""
            CREATE TEMP TABLE t AS
            SELECT
                CASE WHEN CAST(timestamp AS DOUBLE) > 1e12
                     THEN CAST(timestamp AS DOUBLE) / 1000.0
                     ELSE CAST(timestamp AS DOUBLE) END AS rt,
                CAST(price AS DOUBLE) AS px,
                CAST(size AS DOUBLE) AS sz,
                LOWER(side) AS side
            FROM read_csv_auto('{tmp_gz}')
        """)

        # Tier 1 & 2: Lossless Same-Millisecond Sweep-Tick Parquet (ZSTD-6, ~50% smaller!)
        if need_remote or need_local_tick:
            con.execute(f"""
                COPY (
                    SELECT
                        CAST(ROUND(rt * 1000.0) AS BIGINT) AS ts_ms,
                        CAST(px AS DOUBLE) AS price,
                        CAST(SUM(sz) AS DOUBLE) AS size,
                        CAST(CASE WHEN side = 'buy' THEN 1 ELSE -1 END AS TINYINT) AS side
                    FROM t
                    GROUP BY 1, 2, 4
                    ORDER BY 1, 2, 4
                ) TO '{tmp_sweep}' (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 6, ROW_GROUP_SIZE 122880)
            """)
            if os.path.exists(tmp_sweep):
                sweep_mb = os.path.getsize(tmp_sweep) / (1024 * 1024)

        # Hot Local 1-Minute Exact Footprint Bars + Tick-Level Daily Volume Profile
        if need_local_fp:
            os.makedirs(BARS_DIR, exist_ok=True)
            con.execute(f"""
                COPY (
                    WITH b AS (
                        SELECT
                            CAST(FLOOR(rt / 60) * 60 AS BIGINT) AS ts,
                            arg_min(px, rt) AS o,
                            MAX(px) AS h,
                            MIN(px) AS l,
                            arg_max(px, rt) AS c,
                            SUM(sz) AS vol,
                            SUM(CASE WHEN side = 'buy' THEN sz ELSE 0 END) AS bvol,
                            SUM(CASE WHEN side = 'sell' THEN sz ELSE 0 END) AS svol,
                            SUM(px * sz) AS pv
                        FROM t
                        GROUP BY 1
                    ),
                    lvl AS (
                        SELECT
                            CAST(FLOOR(rt / 60) * 60 AS BIGINT) AS ts,
                            CAST(FLOOR(px / {bin_sz}) AS BIGINT) AS bn,
                            SUM(CASE WHEN side = 'buy' THEN sz ELSE 0 END) AS bv,
                            SUM(CASE WHEN side = 'sell' THEN sz ELSE 0 END) AS sv
                        FROM t
                        GROUP BY 1, 2
                    ),
                    imb AS (
                        SELECT
                            ts,
                            bn,
                            CASE
                                WHEN bv * bn * {bin_sz} >= {min_usd}
                                 AND bv >= 3.0 * COALESCE(CASE WHEN LAG(bn) OVER w = bn - 1 THEN LAG(sv) OVER w ELSE 0 END, 0)
                                THEN 1 ELSE 0
                            END AS bi,
                            CASE
                                WHEN sv * bn * {bin_sz} >= {min_usd}
                                 AND sv >= 3.0 * COALESCE(CASE WHEN LEAD(bn) OVER w = bn + 1 THEN LEAD(bv) OVER w ELSE 0 END, 0)
                                THEN 1 ELSE 0
                            END AS si
                        FROM lvl
                        WINDOW w AS (PARTITION BY ts ORDER BY bn)
                    ),
                    stk AS (
                        SELECT
                            ts,
                            bn,
                            bi,
                            si,
                            CASE
                                WHEN bi = 1 AND LAG(bi, 1) OVER w = 1 AND LAG(bi, 2) OVER w = 1
                                 AND LAG(bn, 2) OVER w = bn - 2
                                THEN 1 ELSE 0
                            END AS sb,
                            CASE
                                WHEN si = 1 AND LAG(si, 1) OVER w = 1 AND LAG(si, 2) OVER w = 1
                                 AND LAG(bn, 2) OVER w = bn - 2
                                THEN 1 ELSE 0
                            END AS ss
                        FROM imb
                        WINDOW w AS (PARTITION BY ts ORDER BY bn)
                    ),
                    fp AS (
                        SELECT
                            ts,
                            SUM(bi) AS buy_imb,
                            SUM(si) AS sell_imb,
                            MAX(sb) AS stk_buy,
                            MAX(ss) AS stk_sell
                        FROM stk
                        GROUP BY 1
                    )
                    SELECT
                        b.ts, b.o, b.h, b.l, b.c, b.vol, b.bvol, b.svol,
                        (b.bvol - b.svol) AS delta, b.pv,
                        COALESCE(fp.buy_imb, 0) AS buy_imb,
                        COALESCE(fp.sell_imb, 0) AS sell_imb,
                        COALESCE(fp.stk_buy, 0) AS stk_buy,
                        COALESCE(fp.stk_sell, 0) AS stk_sell
                    FROM b
                    LEFT JOIN fp ON b.ts = fp.ts
                    ORDER BY b.ts
                ) TO '{bar_tmp}' (FORMAT PARQUET, COMPRESSION ZSTD)
            """)
            os.replace(bar_tmp, bar_out)

            bins = con.execute(
                f"SELECT FLOOR(px / {bin_sz}) * {bin_sz} AS p, SUM(sz) FROM t GROUP BY 1 ORDER BY 1"
            ).fetchall()
            hi, lo = con.execute("SELECT MAX(px), MIN(px) FROM t").fetchone()
            info = _calc_va(bins)
            if info:
                info["hi"], info["lo"] = float(hi), float(lo)
                update_vp_entry(VP_PATH, f"{sym}|{d_str}", info)
    except Exception as exc:
        return "download_fail", 0.0, f"DuckDB parse error: {exc}"
    finally:
        con.close()
        for p in (tmp_gz, bar_tmp):
            if os.path.exists(p):
                try:
                    os.remove(p)
                except OSError:
                    pass

    try:
        # Upload lossless sweep day to Drive _staging/{SYM}/ (tiny ~0.5-2 MB file!)
        if need_remote and os.path.exists(tmp_sweep):
            dst = f"{remote}:{vault_root}/_staging/{sym}/{sym}_{d_str}_sweep.parquet"
            up_ok, err = _rclone_copyto(tmp_sweep, dst)
            if not up_ok:
                low = err.lower()
                if "invalid_grant" in low or "token" in low or "userratelimitexceeded" in low or "upload limit" in low:
                    return "auth_or_quota_stop", 0.0, err
                return "upload_fail", 0.0, err

        # Save local SSD daily sweep copy so /orderflow tick backtests include yesterday immediately!
        if need_local_tick and os.path.exists(tmp_sweep):
            os.makedirs(local_tick_dir, exist_ok=True)
            shutil.move(tmp_sweep, local_tick_out)
    finally:
        if os.path.exists(tmp_sweep):
            try:
                os.remove(tmp_sweep)
            except OSError:
                pass

    return "done", sweep_mb, ""


def print_status(symbols: list[str], remote: str, vault_root: str):
    manifest = sync_manifest_from_remote(remote, vault_root)
    print(f"\n{'SYMBOL':<10} {'LOCAL 1m':>9} {'COMPACT MB':>11} {'DRIVE ARCHIVES':>16} {'STAGING':>8} {'DATE RANGE'}")
    print("-" * 80)
    tot_mb = 0.0
    for sym in symbols:
        files = sorted(glob.glob(os.path.join(BARS_DIR, f"{sym}_*.parquet")))
        dates = [os.path.basename(f).replace(f"{sym}_", "").replace(".parquet", "") for f in files]
        comp = os.path.join(COMPACT_BARS_DIR, f"{sym}.parquet")
        cmb = os.path.getsize(comp) / (1024 * 1024) if os.path.exists(comp) else 0.0
        tot_mb += cmb
        stg = _rclone_lsf(f"{remote}:{vault_root}/_staging/{sym}")
        arch_cnt = len(((manifest.get("symbols") or {}).get(sym) or {}).get("archives") or {})
        mon_cnt = len(((manifest.get("symbols") or {}).get(sym) or {}).get("monthly") or {})
        rng = f"{dates[0]} -> {dates[-1]}" if dates else "-"
        print(f"{sym:<10} {len(dates):>9} {cmb:>10.2f}M {f'{arch_cnt}Y / {mon_cnt}M':>16} {len(stg):>8}  {rng}")
    print("-" * 80)
    print(f"Total Local Compacted Footprints: {tot_mb:.2f} MB\n")


def run_sync(symbols: list[str], days: int, remote: str, vault_root: str, no_upload: bool, skip_rollup: bool = False):
    os.makedirs(BARS_DIR, exist_ok=True)
    os.makedirs(COMPACT_BARS_DIR, exist_ok=True)

    lock_fh = open(LOCK_FILE, "w", encoding="utf-8")
    try:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        _log("Another tick_vault_sync instance is already running. Exiting cleanly.")
        return

    end_d = date.today() - timedelta(days=1)
    date_list = [(end_d - timedelta(days=k)).isoformat() for k in range(days - 1, -1, -1)]
    total_slots = len(symbols) * len(date_list)

    state = {
        "running": True,
        "remote": remote,
        "days": days,
        "symbols": symbols,
        "completed_slots": 0,
        "total_slots": total_slots,
        "uploaded_mb": 0.0,
        "current": "",
        "error": "",
    }
    _save_progress(state)
    _log(f"Starting v8 Lossless Sweep Vault Sync: {len(symbols)} coins x {days}d -> local SSD + {remote}:{vault_root}/_staging")

    t_start = time.time()
    vp_keys = _load_vp_keys()
    manifest = {} if no_upload else sync_manifest_from_remote(remote, vault_root)
    local_meta = load_merged_meta()
    done_slots = 0
    total_up_mb = 0.0
    abort_reason = ""

    try:
        for sym in symbols:
            if sym not in BIN_MAP:
                continue
            stg_files = set() if no_upload else _rclone_lsf(f"{remote}:{vault_root}/_staging/{sym}")
            merged_end = (local_meta.get(sym) or {}).get("end") or ""
            has_local_merged = os.path.exists(os.path.join(MERGED_TICKS_DIR, f"{sym}.parquet"))

            built_for_sym = 0
            for d_str in date_list:
                pq_local = os.path.join(BARS_DIR, f"{sym}_{d_str}.parquet")
                local_tick_fp = os.path.join(TICKS_DIR, sym, f"{sym}_{d_str}_ticks.parquet")
                sweep_fname = f"{sym}_{d_str}_sweep.parquet"

                need_local_fp = not (os.path.exists(pq_local) and f"{sym}|{d_str}" in vp_keys)
                need_local_tick = has_local_merged and (d_str > merged_end) and (not os.path.exists(local_tick_fp))
                already_on_drive = _day_covered_by_manifest(manifest, sym, d_str) or (sweep_fname in stg_files)
                need_remote = (not no_upload) and (not already_on_drive)

                state["current"] = f"{sym} {d_str}"
                if not need_local_fp and not need_local_tick and not need_remote:
                    done_slots += 1
                    continue

                t0 = time.time()
                status, mb, detail = process_one_day(
                    sym, d_str, need_local_fp, need_local_tick, need_remote, remote, vault_root
                )
                dt = time.time() - t0
                done_slots += 1

                if status == "done":
                    total_up_mb += mb
                    if need_local_fp:
                        vp_keys.add(f"{sym}|{d_str}")
                        built_for_sym += 1
                    if need_remote:
                        stg_files.add(sweep_fname)
                    _log(
                        f"  OK {sym} {d_str} | sweep={mb:.2f}MB | {dt:.1f}s "
                        f"| progress {done_slots}/{total_slots}"
                    )
                elif status == "not_found":
                    _log(f"  SKIP {sym} {d_str} ({detail})")
                elif status == "auth_or_quota_stop":
                    abort_reason = f"Stopped on Drive auth/quota error at {sym} {d_str}: {detail}"
                    _log(f"  FATAL: {abort_reason}")
                    break
                else:
                    _log(f"  WARN {sym} {d_str} ({status}): {detail}")

                state["completed_slots"] = done_slots
                state["uploaded_mb"] = round(total_up_mb, 2)
                _save_progress(state)

            if built_for_sym > 0:
                comp_path = compact_symbol_bars(sym)
                if comp_path and os.path.exists(comp_path):
                    cmb = os.path.getsize(comp_path) / (1024 * 1024)
                    _log(f"  COMPACTED {sym} 1m footprints ({cmb:.2f} MB)")
                    if not no_upload and not abort_reason:
                        _rclone_copyto(comp_path, f"{remote}:{vault_root}/_footprints/{sym}.parquet")

            # Fold local daily sweep catch-up files into ticks_merged/{SYM}.parquet once >7 accumulate
            local_daily = glob.glob(os.path.join(TICKS_DIR, sym, f"{sym}_*_ticks.parquet"))
            if has_local_merged and len(local_daily) > 7:
                _log(f"  Folding {len(local_daily)} local daily sweep files into ticks_merged/{sym}.parquet...")
                merge_symbol_ticks(sym, cleanup_daily=True, progress_cb=_log)

            if abort_reason:
                break

        if not no_upload and not abort_reason and os.path.exists(VP_PATH):
            _rclone_copyto(VP_PATH, f"{remote}:{vault_root}/_footprints/daily_vp.json")

        # Automatic Monthly / Yearly Cloud Roll-Up (no-op on mid-month days, seals cleanly on 1st of month / Jan 1!)
        if not no_upload and not abort_reason and not skip_rollup:
            roll = run_drive_rollup(symbols, remote=remote, vault_root=vault_root)
            if roll["monthly_sealed"] or roll["yearly_sealed"]:
                _log(f"  Lifecycle Roll-Up sealed: {roll}")

        _log(
            f"Finished in {(time.time() - t_start)/60.0:.1f} min | slots={done_slots}/{total_slots} "
            f"| uploaded={total_up_mb:.1f} MB"
        )
    finally:
        state["running"] = False
        state["completed_slots"] = done_slots
        state["uploaded_mb"] = round(total_up_mb, 2)
        state["error"] = abort_reason
        _save_progress(state)
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        lock_fh.close()


def main():
    p = argparse.ArgumentParser(description="v8 Lossless Sweep-Tick Vault Sync & Auto Roll-Up")
    p.add_argument("--days", type=int, default=3, help="Lookback days to sync (default: 3 for nightly)")
    p.add_argument("--symbols", type=str, default=",".join(BIN_MAP.keys()), help="Comma-separated symbols")
    p.add_argument("--remote", type=str, default="gdrive5tb", help="rclone remote name")
    p.add_argument("--vault-root", type=str, default="orderflow_tick_vault", help="Google Drive folder")
    p.add_argument("--no-upload", action="store_true", help="Build local files only")
    p.add_argument("--skip-rollup", action="store_true", help="Skip Monthly/Yearly cloud roll-up check")
    p.add_argument("--status", action="store_true", help="Print status table and exit")
    args = p.parse_args()

    syms = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    if args.status:
        print_status(syms, args.remote, args.vault_root)
        return
    run_sync(syms, max(1, args.days), args.remote, args.vault_root, args.no_upload, skip_rollup=args.skip_rollup)


if __name__ == "__main__":
    main()
