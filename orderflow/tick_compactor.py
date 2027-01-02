"""
Gold Detector — Local VM SSD Raw Tick Puller & Single-File Parquet Compactor (v7)

Pulls raw millisecond tick Parquets from 5 TB Google Drive (gdrive5tb:orderflow_tick_vault/)
onto the Oracle VM SSD (~5.95 GB total for all 10 coins) and streams each coin's 365 daily
files into ONE chronologically sorted ZSTD Parquet file (ROW_GROUP_SIZE=122880) for:
  - 0-second fetch latency on every future tick-by-tick backtest
  - DuckDB min/max row-group pruning (reads only active trade days in milliseconds)
  - Minimal SSD footprint (deletes redundant daily copies after verified merge)

Usage:
    python3 -m orderflow.tick_compactor --all                  # Pull & merge all 10 coins (~6 GB)
    python3 -m orderflow.tick_compactor --symbols ETHUSDT,BTCUSDT
    python3 -m orderflow.tick_compactor --merge-only           # Merge already-pulled daily files
    python3 -m orderflow.tick_compactor --status               # Show merged SSD inventory
"""

import argparse
import fcntl
import glob
import json
import os
import re
import shutil
import subprocess
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

try:
    import duckdb
except ImportError:
    duckdb = None

from orderflow.data_builder import BIN_MAP, MERGED_TICKS_DIR, TICKS_DIR, atomic_json_write

MERGED_META_PATH = os.path.join(MERGED_TICKS_DIR, "meta.json")
LOCK_FILE = "/tmp/orderflow_tick_compactor.lock"
MIN_FREE_DISK_GB = 5.5
IST_TZ = timezone(timedelta(hours=5, minutes=30))
_DATE_RE = re.compile(r"_(\d{4}-\d{2}-\d{2})_ticks\.parquet$")


def _now_ist() -> str:
    return datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M:%S IST")


def _log(msg: str):
    print(f"[{_now_ist()}] {msg}", flush=True)


def _disk_free_gb(path: str) -> float:
    os.makedirs(path, exist_ok=True)
    return round(shutil.disk_usage(path).free / (1024 ** 3), 2)


def load_merged_meta() -> Dict[str, Any]:
    if not os.path.exists(MERGED_META_PATH):
        return {}
    try:
        with open(MERGED_META_PATH, encoding="utf-8") as fh:
            data = json.load(fh)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_merged_meta(meta: Dict[str, Any]):
    os.makedirs(MERGED_TICKS_DIR, exist_ok=True)
    atomic_json_write(MERGED_META_PATH, meta)


def _extract_date(path: str) -> Optional[str]:
    m = _DATE_RE.search(os.path.basename(path))
    return m.group(1) if m else None


def _ms_to_utc_date(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).date().isoformat()


def _rclone_lsf_ticks(remote: str, vault_root: str, sym: str) -> List[str]:
    target = f"{remote}:{vault_root}/{sym}"
    proc = subprocess.run(
        ["rclone", "lsf", "--files-only", target],
        capture_output=True, text=True, timeout=90, check=False,
    )
    if proc.returncode != 0 and "directory not found" not in (proc.stderr or "").lower():
        raise RuntimeError(f"rclone list failed: {(proc.stderr or '').strip()[:240]}")
    if proc.returncode != 0:
        return []
    return sorted(
        ln.strip() for ln in proc.stdout.splitlines()
        if ln.strip().endswith("_ticks.parquet")
    )


def merge_symbol_ticks(
    sym: str,
    cleanup_daily: bool = True,
    progress_cb: Optional[Callable[[str], None]] = None,
) -> Dict[str, Any]:
    """
    Streams daily tick Parquets (plus any existing merged Parquet if incrementally updating)
    into ONE sorted ZSTD Parquet file `orderflow/cache/ticks_merged/{SYM}.parquet`.
    Uses DuckDB streaming read (`preserve_insertion_order = true`, single thread, 280 MB RAM cap)
    so 500M+ rows compact cleanly even on modest Oracle VM RAM.
    """
    sym = sym.upper()
    os.makedirs(MERGED_TICKS_DIR, exist_ok=True)
    sdir = os.path.join(TICKS_DIR, sym)
    daily_files = sorted(glob.glob(os.path.join(sdir, f"{sym}_*_ticks.parquet"))) if os.path.isdir(sdir) else []
    merged_path = os.path.join(MERGED_TICKS_DIR, f"{sym}.parquet")

    if not daily_files and not os.path.exists(merged_path):
        raise RuntimeError(f"No daily tick files found in {sdir} to merge.")

    meta = load_merged_meta()
    prev_entry = meta.get(sym) if os.path.exists(merged_path) else None

    # Build chronological source list: if existing merged file covers older dates and daily_files
    # only holds newer catch-up days, prepend merged_path before strictly newer daily files.
    src_files: List[str] = []
    used_incremental = False
    if prev_entry and os.path.exists(merged_path) and daily_files:
        prev_end = prev_entry.get("end") or ""
        newer = [f for f in daily_files if (_extract_date(f) or "") > prev_end]
        if newer and len(daily_files) < max(30, int(prev_entry.get("days") or 0)):
            src_files = [merged_path] + newer
            used_incremental = True
        else:
            src_files = daily_files
    elif daily_files:
        src_files = daily_files
    else:
        # Already merged and no new daily files -> refresh meta if missing
        src_files = [merged_path]

    if src_files == [merged_path] and prev_entry:
        return prev_entry

    tmp_out = f"{merged_path}.tmp.{os.getpid()}"
    sql_files = "[" + ",".join("'" + f.replace("'", "''") + "'" for f in src_files) + "]"
    t0 = time.time()
    if progress_cb:
        progress_cb(f"Merging {sym} ({len(src_files)} files) into 1 fast Parquet...")

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='280MB'; SET threads=1; SET preserve_insertion_order=true;")
    try:
        if src_files != [merged_path]:
            # Each daily file is already sorted by ts_ms and days are strictly non-overlapping.
            # Streaming COPY preserves chronological order in O(1) RAM!
            con.execute(f"""
                COPY (
                    SELECT
                        CAST(ts_ms AS BIGINT) AS ts_ms,
                        CAST(price AS DOUBLE) AS price,
                        CAST(size AS DOUBLE) AS size,
                        CAST(side AS TINYINT) AS side
                    FROM read_parquet({sql_files})
                ) TO '{tmp_out}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 122880)
            """)
            verify_path = tmp_out
        else:
            verify_path = merged_path

        # Instant metadata verification via Parquet footer statistics
        row_cnt, min_ts, max_ts = con.execute(
            f"SELECT COUNT(*), MIN(ts_ms), MAX(ts_ms) FROM read_parquet('{verify_path}')"
        ).fetchone()
        if not row_cnt or min_ts is None or max_ts is None:
            raise RuntimeError(f"Merged output for {sym} has 0 rows; aborting replace.")

        if verify_path == tmp_out:
            os.replace(tmp_out, merged_path)
    finally:
        con.close()
        if os.path.exists(tmp_out):
            try:
                os.remove(tmp_out)
            except OSError:
                pass

    start_d = _ms_to_utc_date(int(min_ts))
    end_d = _ms_to_utc_date(int(max_ts))
    span_days = (datetime.fromisoformat(end_d) - datetime.fromisoformat(start_d)).days + 1
    sz_gb = round(os.path.getsize(merged_path) / (1024 ** 3), 3)

    entry = {
        "symbol": sym,
        "merged": True,
        "days": int(span_days),
        "rows": int(row_cnt),
        "size_gb": sz_gb,
        "start": start_d,
        "end": end_d,
        "min_ts_ms": int(min_ts),
        "max_ts_ms": int(max_ts),
        "updated_ist": _now_ist(),
    }
    meta[sym] = entry
    save_merged_meta(meta)

    if cleanup_daily and daily_files:
        for f in daily_files:
            try:
                os.remove(f)
            except OSError:
                pass

    dt = time.time() - t0
    mode_tag = "incremental" if used_incremental else "full"
    if progress_cb:
        progress_cb(f"Merged {sym} ({mode_tag}): {row_cnt:,} ticks -> {sz_gb:.2f} GB in {dt:.1f}s")
    return entry


def _rclone_lsf_dir(remote_path: str, suffix: str = ".parquet") -> List[str]:
    proc = subprocess.run(
        ["rclone", "lsf", "--files-only", remote_path],
        capture_output=True, text=True, timeout=90, check=False,
    )
    if proc.returncode != 0 and "directory not found" not in (proc.stderr or "").lower():
        raise RuntimeError(f"rclone list failed: {(proc.stderr or '').strip()[:240]}")
    if proc.returncode != 0:
        return []
    return sorted(ln.strip() for ln in proc.stdout.splitlines() if ln.strip().endswith(suffix))


def _pull_v8_cloud_layout(
    sym: str,
    remote: str,
    vault_root: str,
    progress_cb: Optional[Callable[[str], None]] = None,
) -> Optional[Dict[str, Any]]:
    """
    Fast v8 Pull: downloads ONLY 1 yearly archive file (`archive/{SYM}_*.parquet`)
    plus any sealed monthly (`monthly/{SYM}/`) and active staging (`_staging/{SYM}/`)
    files -> 10x faster than pulling 365 daily files!
    Returns merged metadata entry if v8 archive exists on Drive, else None (triggers legacy fallback).
    """
    arch_dir = f"{remote}:{vault_root}/archive"
    arch_files = [
        f for f in _rclone_lsf_dir(arch_dir, ".parquet")
        if f.startswith(f"{sym}_")
    ]
    if not arch_files:
        return None

    mon_dir = f"{remote}:{vault_root}/monthly/{sym}"
    stg_dir = f"{remote}:{vault_root}/_staging/{sym}"
    mon_files = _rclone_lsf_dir(mon_dir, ".parquet")
    stg_files = _rclone_lsf_dir(stg_dir, ".parquet")

    os.makedirs(MERGED_TICKS_DIR, exist_ok=True)
    merged_path = os.path.join(MERGED_TICKS_DIR, f"{sym}.parquet")
    tmp_dir = f"/tmp/gd_v8_pull_{sym}_{os.getpid()}"
    os.makedirs(tmp_dir, exist_ok=True)
    tmp_merged = f"{merged_path}.tmp.{os.getpid()}"
    t0 = time.time()

    try:
        total_f = len(arch_files) + len(mon_files) + len(stg_files)
        if progress_cb:
            progress_cb(
                f"Fast v8 Pull {sym}: {len(arch_files)} archive + {len(mon_files)} monthly + "
                f"{len(stg_files)} staging file(s) from {remote}:..."
            )

        local_parts: List[str] = []
        # Fast direct download of single archive file when no monthly/staging deltas exist!
        if len(arch_files) == 1 and not mon_files and not stg_files:
            cmd = [
                "rclone", "copyto", f"{arch_dir}/{arch_files[0]}", tmp_merged,
                "--retries", "3", "--contimeout", "30s", "--timeout", "600s",
            ]
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=900, check=False)
            if proc.returncode != 0:
                raise RuntimeError((proc.stderr or proc.stdout or f"rclone exit {proc.returncode}").strip()[:240])
            con = duckdb.connect(":memory:")
            con.execute("SET memory_limit='260MB'; SET threads=1;")
            try:
                row_cnt, min_ts, max_ts = con.execute(
                    f"SELECT COUNT(*), MIN(ts_ms), MAX(ts_ms) FROM read_parquet('{tmp_merged}')"
                ).fetchone()
            finally:
                con.close()
            if not row_cnt or min_ts is None or max_ts is None:
                raise RuntimeError(f"Pulled archive for {sym} is empty.")
            os.replace(tmp_merged, merged_path)
        else:
            # Download archives, monthly, and staging files in chronological order
            idx_seq = 0
            for src_dir, flist in ((arch_dir, arch_files), (mon_dir, mon_files), (stg_dir, stg_files)):
                for fn in flist:
                    idx_seq += 1
                    dst_p = os.path.join(tmp_dir, f"{idx_seq:04d}_{fn}")
                    cmd = [
                        "rclone", "copyto", f"{src_dir}/{fn}", dst_p,
                        "--retries", "3", "--contimeout", "30s", "--timeout", "600s",
                    ]
                    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=900, check=False)
                    if proc.returncode != 0:
                        raise RuntimeError(f"Failed pulling {fn}: {(proc.stderr or '')[:180]}")
                    local_parts.append(dst_p)

            sql_files = "[" + ",".join("'" + p.replace("'", "''") + "'" for p in local_parts) + "]"
            con = duckdb.connect(":memory:")
            con.execute("SET memory_limit='280MB'; SET threads=1; SET preserve_insertion_order=true;")
            try:
                con.execute(f"""
                    COPY (
                        SELECT
                            CAST(ts_ms AS BIGINT) AS ts_ms,
                            CAST(price AS DOUBLE) AS price,
                            CAST(size AS DOUBLE) AS size,
                            CAST(side AS TINYINT) AS side
                        FROM read_parquet({sql_files})
                    ) TO '{tmp_merged}' (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 6, ROW_GROUP_SIZE 122880)
                """)
                row_cnt, min_ts, max_ts = con.execute(
                    f"SELECT COUNT(*), MIN(ts_ms), MAX(ts_ms) FROM read_parquet('{tmp_merged}')"
                ).fetchone()
            finally:
                con.close()
            if not row_cnt or min_ts is None or max_ts is None:
                raise RuntimeError(f"Merged v8 pull for {sym} has 0 rows.")
            os.replace(tmp_merged, merged_path)

        start_d = _ms_to_utc_date(int(min_ts))
        end_d = _ms_to_utc_date(int(max_ts))
        span_days = (datetime.fromisoformat(end_d) - datetime.fromisoformat(start_d)).days + 1
        sz_gb = round(os.path.getsize(merged_path) / (1024 ** 3), 3)
        meta = load_merged_meta()
        entry = {
            "symbol": sym,
            "merged": True,
            "sweep_collapsed": True,
            "days": int(span_days),
            "rows": int(row_cnt),
            "size_gb": sz_gb,
            "start": start_d,
            "end": end_d,
            "min_ts_ms": int(min_ts),
            "max_ts_ms": int(max_ts),
            "updated_ist": _now_ist(),
        }
        meta[sym] = entry
        save_merged_meta(meta)
        if progress_cb:
            progress_cb(
                f"Fast v8 Pull done ({total_f} files in {time.time()-t0:.1f}s): {sym} "
                f"{row_cnt:,} sweep ticks ({sz_gb:.3f} GB)"
            )
        return entry
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        if os.path.exists(tmp_merged):
            try:
                os.remove(tmp_merged)
            except OSError:
                pass


def pull_and_merge_symbol(
    sym: str,
    remote: str = "gdrive5tb",
    vault_root: str = "orderflow_tick_vault",
    cleanup_daily: bool = True,
    progress_cb: Optional[Callable[[str], None]] = None,
) -> Dict[str, Any]:
    """Pulls raw/sweep ticks for `sym` from 5 TB Drive (prefers fast v8 archive layout) into 1 local SSD Parquet."""
    sym = sym.upper()
    if sym not in BIN_MAP:
        raise ValueError(f"Unsupported symbol: {sym}")

    free_gb = _disk_free_gb(MERGED_TICKS_DIR)
    if free_gb < MIN_FREE_DISK_GB:
        raise RuntimeError(f"Low SSD free space ({free_gb:.2f} GB). Keep >= {MIN_FREE_DISK_GB:.1f} GB free.")

    # Fast path: v8 cloud layout (`archive/` + `monthly/` + `_staging/`)
    v8_entry = _pull_v8_cloud_layout(sym, remote=remote, vault_root=vault_root, progress_cb=progress_cb)
    if v8_entry is not None:
        return v8_entry

    # Legacy fallback: 365 daily files in `{remote}:{vault_root}/{sym}/`
    meta = load_merged_meta()
    merged_path = os.path.join(MERGED_TICKS_DIR, f"{sym}.parquet")
    prev = meta.get(sym) if os.path.exists(merged_path) else None

    rem_files = _rclone_lsf_ticks(remote, vault_root, sym)
    if not rem_files:
        raise RuntimeError(f"No tick files found on {remote}:{vault_root} for {sym}")

    rem_dates = sorted(d for f in rem_files if (d := _extract_date(f)))
    rem_latest = rem_dates[-1] if rem_dates else ""

    if prev and prev.get("end") and rem_latest and prev["end"] >= rem_latest and prev.get("days", 0) >= len(rem_dates) - 2:
        if progress_cb:
            progress_cb(f"{sym}: Already merged & up-to-date ({prev['days']}d, {prev['size_gb']} GB)")
        return prev

    dst_dir = os.path.join(TICKS_DIR, sym)
    os.makedirs(dst_dir, exist_ok=True)
    src_remote = f"{remote}:{vault_root}/{sym}"

    if prev and prev.get("end"):
        missing_files = [f for f in rem_files if (_extract_date(f) or "") > prev["end"]]
    else:
        missing_files = rem_files

    if missing_files:
        if progress_cb:
            progress_cb(f"Pulling {sym}: {len(missing_files)} legacy files from {remote}: to SSD...")
        if len(missing_files) < len(rem_files):
            list_path = f"/tmp/gd_inc_{sym}_{os.getpid()}.txt"
            with open(list_path, "w", encoding="utf-8") as fh:
                fh.write("\n".join(missing_files) + "\n")
            cmd = [
                "rclone", "copy", src_remote, dst_dir,
                "--files-from", list_path,
                "--transfers", "8", "--checkers", "16", "--retries", "3",
                "--contimeout", "30s", "--timeout", "180s",
            ]
            try:
                proc = subprocess.run(cmd, capture_output=True, text=True, timeout=1800, check=False)
            finally:
                if os.path.exists(list_path):
                    os.remove(list_path)
        else:
            cmd = [
                "rclone", "copy", src_remote, dst_dir,
                "--include", f"{sym}_*_ticks.parquet",
                "--transfers", "8", "--checkers", "16", "--retries", "3",
                "--contimeout", "30s", "--timeout", "180s",
            ]
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=3600, check=False)

        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or f"rclone exit {proc.returncode}").strip()
            raise RuntimeError(f"rclone copy failed for {sym}: {err[:240]}")

    return merge_symbol_ticks(sym, cleanup_daily=cleanup_daily, progress_cb=progress_cb)

def print_status(symbols: List[str]):
    meta = load_merged_meta()
    print(f"\n{'SYMBOL':<10} {'MODE':<12} {'DAYS':>6} {'ROWS (TICKS)':>15} {'SIZE GB':>9}  {'DATE RANGE'}")
    print("-" * 78)
    tot_gb = 0.0
    tot_rows = 0
    for sym in symbols:
        mp = os.path.join(MERGED_TICKS_DIR, f"{sym}.parquet")
        m = meta.get(sym)
        if os.path.exists(mp) and m:
            tot_gb += float(m.get("size_gb", 0.0))
            tot_rows += int(m.get("rows", 0))
            print(
                f"{sym:<10} {'MERGED 1-F':<12} {m.get('days',0):>6} {m.get('rows',0):>15,} "
                f"{m.get('size_gb',0.0):>8.3f}G  {m.get('start','-')} -> {m.get('end','-')}"
            )
        else:
            sdir = os.path.join(TICKS_DIR, sym)
            cnt = len(glob.glob(os.path.join(sdir, f"{sym}_*_ticks.parquet"))) if os.path.isdir(sdir) else 0
            tag = f"DAILY({cnt})" if cnt else "NOT PULLED"
            print(f"{sym:<10} {tag:<12} {cnt:>6} {'-':>15} {'-':>9}  -")
    print("-" * 78)
    print(f"Total Merged on VM SSD: {tot_gb:.3f} GB ({tot_rows:,} raw ticks) | Free SSD: {_disk_free_gb(MERGED_TICKS_DIR):.2f} GB\n")


def main():
    p = argparse.ArgumentParser(description="Pull 5 TB Drive Raw Ticks to VM SSD & Compact to 1 File/Coin")
    p.add_argument("--all", action="store_true", help="Pull & merge all 10 coins sequentially")
    p.add_argument("--symbols", type=str, default="", help="Comma-separated symbols (default: all 10)")
    p.add_argument("--remote", type=str, default="gdrive5tb", help="rclone remote name (default: gdrive5tb)")
    p.add_argument("--vault-root", type=str, default="orderflow_tick_vault", help="Google Drive folder")
    p.add_argument("--merge-only", action="store_true", help="Only merge daily files already on VM SSD")
    p.add_argument("--keep-daily", action="store_true", help="Keep redundant daily files after merging")
    p.add_argument("--status", action="store_true", help="Print local VM SSD merged tick status")
    args = p.parse_args()

    syms = (
        [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
        if args.symbols
        else list(BIN_MAP.keys())
    )

    if args.status:
        print_status(syms)
        return

    lock_fh = open(LOCK_FILE, "w", encoding="utf-8")
    try:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        _log("Another tick_compactor instance is already running. Exiting cleanly.")
        return

    t_all = time.time()
    cleanup = not args.keep_daily
    _log(f"Starting Local SSD Tick Pull & Single-File Compactor for {len(syms)} coins (cleanup_daily={cleanup})")
    try:
        for idx, sym in enumerate(syms, 1):
            t0 = time.time()
            _log(f"=== [{idx}/{len(syms)}] {sym} (Free SSD: {_disk_free_gb(MERGED_TICKS_DIR):.2f} GB) ===")
            try:
                if args.merge_only:
                    info = merge_symbol_ticks(sym, cleanup_daily=cleanup, progress_cb=_log)
                else:
                    info = pull_and_merge_symbol(
                        sym,
                        remote=args.remote,
                        vault_root=args.vault_root,
                        cleanup_daily=cleanup,
                        progress_cb=_log,
                    )
                _log(
                    f"  DONE {sym}: {info['days']}d | {info['rows']:,} ticks | "
                    f"{info['size_gb']:.3f} GB | {time.time()-t0:.1f}s"
                )
            except Exception as exc:
                _log(f"  ERROR {sym}: {exc}")
        _log(f"All requested coins finished in {(time.time()-t_all)/60.0:.1f} min.")
        print_status(syms)
    finally:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        lock_fh.close()


if __name__ == "__main__":
    main()
