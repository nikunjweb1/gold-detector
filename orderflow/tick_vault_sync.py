"""
Gold Detector — 2-Tier Bybit Tick-by-Tick Vault & Instant Local Footprint Builder

Tier 1 (Cold Raw Tick Vault -> 5 TB Google Drive via rclone):
    Stores compact ZSTD tick Parquet (ts_ms, price, size, side) at:
    gdrive5tb:orderflow_tick_vault/{SYMBOL}/{SYMBOL}_{YYYY-MM-DD}_ticks.parquet

Tier 2 (Hot Instant Footprint Cache -> Oracle VM Local SSD):
    Aggregates exact 1-minute footprint bars (OHLCV, BuyVol, SellVol, Delta,
    300% diagonal stacked imbalances) + exact tick-level Daily Volume Profiles,
    then merges all days into 1 compacted Parquet per coin (~20 MB/yr) for
    ~0.15s backtest loads and mirrors a backup to gdrive5tb:orderflow_tick_vault/_footprints/.

Usage:
    python3 -m orderflow.tick_vault_sync --days 365
    python3 -m orderflow.tick_vault_sync --days 3                     # Nightly catch-up
    python3 -m orderflow.tick_vault_sync --days 365 --symbols BTCUSDT,ETHUSDT,SOLUSDT
    python3 -m orderflow.tick_vault_sync --status                     # Check progress
"""

import argparse
import fcntl
import glob
import json
import os
import subprocess
import sys
import time
from datetime import date, datetime, timedelta, timezone
import duckdb

from orderflow.data_builder import (
    BARS_DIR,
    BIN_MAP,
    COMPACT_BARS_DIR,
    VAULT_PROGRESS_PATH,
    VP_PATH,
    _calc_va,
    _download_file,
    atomic_json_write,
    compact_symbol_bars,
    update_vp_entry,
)

LOCK_FILE = "/tmp/orderflow_tick_vault.lock"
IST_TZ = timezone(timedelta(hours=5, minutes=30))


def _now_ist() -> str:
    return datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M:%S IST")


def _log(msg: str):
    print(f"[{_now_ist()}] {msg}", flush=True)


def _rclone_lsf(remote: str, vault_root: str, sym: str) -> set[str]:
    target = f"{remote}:{vault_root}/{sym}"
    # Ensure folder exists remotely
    subprocess.run(
        ["rclone", "mkdir", target],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=45,
        check=False,
    )
    proc = subprocess.run(
        ["rclone", "lsf", "--files-only", target],
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )
    if proc.returncode != 0:
        return set()
    return {line.strip() for line in proc.stdout.splitlines() if line.strip()}


def _rclone_moveto(src_local: str, dst_remote: str) -> tuple[bool, str]:
    cmd = [
        "rclone", "moveto", src_local, dst_remote,
        "--drive-stop-on-upload-limit",
        "--retries", "3",
        "--low-level-retries", "5",
        "--contimeout", "30s",
        "--timeout", "180s",
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=300, check=False)
    if proc.returncode == 0:
        return True, ""
    err = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()
    return False, err


def _rclone_copyto(src_local: str, dst_remote: str) -> bool:
    cmd = [
        "rclone", "copyto", src_local, dst_remote,
        "--retries", "2",
        "--contimeout", "30s",
        "--timeout", "120s",
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=180, check=False)
    return proc.returncode == 0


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


def process_one_day(
    sym: str,
    d_str: str,
    need_local: bool,
    need_remote: bool,
    remote: str,
    vault_root: str,
) -> tuple[str, float, str]:
    """
    Returns (status, uploaded_mb, detail)
    status in: 'done', 'not_found', 'download_fail', 'upload_fail', 'auth_or_quota_stop'
    """
    cfg = BIN_MAP[sym]
    bin_sz = cfg["bin"]
    min_usd = cfg["min_usd"]

    tmp_gz = f"/tmp/gd_v_{sym}_{d_str}.csv.gz"
    tmp_ticks = f"/tmp/gd_v_{sym}_{d_str}_ticks.parquet"
    bar_out = os.path.join(BARS_DIR, f"{sym}_{d_str}.parquet")
    bar_tmp = f"{bar_out}.tmp.{os.getpid()}"
    url = f"https://public.bybit.com/trading/{sym}/{sym}{d_str}.csv.gz"

    # Download with up to 3 retries on transient errors; stop immediately on HTTP 404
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

    tick_mb = 0.0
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

        # Tier 1: Compact Raw Tick-by-Tick Parquet (ts_ms, price, size, side)
        if need_remote:
            con.execute(f"""
                COPY (
                    SELECT
                        CAST(ROUND(rt * 1000.0) AS BIGINT) AS ts_ms,
                        px AS price,
                        sz AS size,
                        CAST(CASE WHEN side = 'buy' THEN 1 ELSE -1 END AS TINYINT) AS side
                    FROM t
                    ORDER BY rt
                ) TO '{tmp_ticks}' (FORMAT PARQUET, COMPRESSION ZSTD)
            """)
            if os.path.exists(tmp_ticks):
                tick_mb = os.path.getsize(tmp_ticks) / (1024 * 1024)

        # Tier 2: Exact 1-Minute Footprint Parquet + Tick-Level Daily Volume Profile
        if need_local:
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

    # Upload Tier-1 raw tick Parquet to 5 TB Google Drive (moveto deletes /tmp copy on success)
    if need_remote and os.path.exists(tmp_ticks):
        dst = f"{remote}:{vault_root}/{sym}/{sym}_{d_str}_ticks.parquet"
        up_ok, err = _rclone_moveto(tmp_ticks, dst)
        if not up_ok:
            if os.path.exists(tmp_ticks):
                try:
                    os.remove(tmp_ticks)
                except OSError:
                    pass
            low = err.lower()
            if "invalid_grant" in low or "token" in low or "userRateLimitExceeded".lower() in low or "upload limit" in low:
                return "auth_or_quota_stop", 0.0, err
            return "upload_fail", 0.0, err

    return "done", tick_mb, ""


def print_status(symbols: list[str], remote: str, vault_root: str):
    print(f"\n{'SYMBOL':<10} {'LOCAL 1m DAYS':>13} {'COMPACT MB':>11} {'5TB RAW TICKS':>14} {'DATE RANGE'}")
    print("-" * 74)
    tot_mb = 0.0
    for sym in symbols:
        files = sorted(glob.glob(os.path.join(BARS_DIR, f"{sym}_*.parquet")))
        dates = [os.path.basename(f).replace(f"{sym}_", "").replace(".parquet", "") for f in files]
        comp = os.path.join(COMPACT_BARS_DIR, f"{sym}.parquet")
        cmb = os.path.getsize(comp) / (1024 * 1024) if os.path.exists(comp) else 0.0
        tot_mb += cmb
        rem = _rclone_lsf(remote, vault_root, sym)
        rng = f"{dates[0]} -> {dates[-1]}" if dates else "-"
        print(f"{sym:<10} {len(dates):>13} {cmb:>10.2f}M {len(rem):>14}   {rng}")
    print("-" * 74)
    print(f"Total Local Compacted Footprints: {tot_mb:.2f} MB (Ready for instant ~0.15s backtests)\n")


def run_sync(symbols: list[str], days: int, remote: str, vault_root: str, no_upload: bool):
    os.makedirs(BARS_DIR, exist_ok=True)
    os.makedirs(COMPACT_BARS_DIR, exist_ok=True)

    # Single-instance file lock so nightly timer never clashes with an active backfill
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
    _log(f"Starting 2-Tier Tick Vault Sync: {len(symbols)} coins x {days}d -> local SSD + {remote}:{vault_root}")

    t_start = time.time()
    vp_keys = _load_vp_keys()
    done_slots = 0
    total_up_mb = 0.0
    abort_reason = ""

    try:
        for sym in symbols:
            if sym not in BIN_MAP:
                _log(f"Skipping unknown symbol: {sym}")
                continue
            remote_files = set() if no_upload else _rclone_lsf(remote, vault_root, sym)
            _log(f"=== {sym}: {len(remote_files)} raw tick days already in {remote}: ===")

            built_for_sym = 0
            for d_str in date_list:
                pq_local = os.path.join(BARS_DIR, f"{sym}_{d_str}.parquet")
                tick_fname = f"{sym}_{d_str}_ticks.parquet"
                need_local = not (os.path.exists(pq_local) and f"{sym}|{d_str}" in vp_keys)
                need_remote = (not no_upload) and (tick_fname not in remote_files)

                state["current"] = f"{sym} {d_str}"
                if not need_local and not need_remote:
                    done_slots += 1
                    continue

                t0 = time.time()
                status, mb, detail = process_one_day(
                    sym, d_str, need_local, need_remote, remote, vault_root
                )
                dt = time.time() - t0
                done_slots += 1

                if status == "done":
                    total_up_mb += mb
                    if need_local:
                        vp_keys.add(f"{sym}|{d_str}")
                        built_for_sym += 1
                    if need_remote:
                        remote_files.add(tick_fname)
                    _log(
                        f"  OK {sym} {d_str} | tick={mb:.1f}MB | {dt:.1f}s "
                        f"| progress {done_slots}/{total_slots} ({total_up_mb/1024:.2f} GB uploaded)"
                    )
                    # Periodically compact every 30 new days so /orderflow gets live updates mid-run
                    if built_for_sym > 0 and built_for_sym % 30 == 0:
                        compact_symbol_bars(sym)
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

            # Final compaction + Drive backup of compact 1m footprint for this symbol
            comp_path = compact_symbol_bars(sym)
            if comp_path and os.path.exists(comp_path):
                cmb = os.path.getsize(comp_path) / (1024 * 1024)
                _log(f"  COMPACTED {sym} -> {os.path.basename(comp_path)} ({cmb:.2f} MB)")
                if not no_upload and not abort_reason:
                    _rclone_copyto(comp_path, f"{remote}:{vault_root}/_footprints/{sym}.parquet")

            if abort_reason:
                break

        # Mirror daily_vp.json backup to Drive
        if not no_upload and not abort_reason and os.path.exists(VP_PATH):
            _rclone_copyto(VP_PATH, f"{remote}:{vault_root}/_footprints/daily_vp.json")

        elapsed_min = (time.time() - t_start) / 60.0
        _log(
            f"Finished in {elapsed_min:.1f} min | slots={done_slots}/{total_slots} "
            f"| uploaded={total_up_mb/1024:.2f} GB"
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
    p = argparse.ArgumentParser(description="2-Tier Bybit Tick Vault (5 TB Drive) + Instant Local Footprints")
    p.add_argument("--days", type=int, default=365, help="Lookback days to sync (default: 365; use 3 for nightly)")
    p.add_argument("--symbols", type=str, default=",".join(BIN_MAP.keys()), help="Comma-separated symbols")
    p.add_argument("--remote", type=str, default="gdrive5tb", help="rclone remote name (default: gdrive5tb)")
    p.add_argument("--vault-root", type=str, default="orderflow_tick_vault", help="Root folder inside Google Drive")
    p.add_argument("--no-upload", action="store_true", help="Build local 1m footprints only without uploading raw ticks")
    p.add_argument("--status", action="store_true", help="Print local + 5 TB Drive sync table and exit")
    args = p.parse_args()

    syms = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    if args.status:
        print_status(syms, args.remote, args.vault_root)
        return
    run_sync(syms, max(1, args.days), args.remote, args.vault_root, args.no_upload)


if __name__ == "__main__":
    main()
