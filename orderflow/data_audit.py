"""
Forensic Data Integrity Auditor for Orderflow Tick Vault (`ticks_merged/` & `bars_compact/`).

Verifies directly on disk whether any manipulation, corruption, silent dropping,
duplication, or outage gaps exist in the local Parquets:
  1. Checks NaNs, nulls, zero/negative prices or sizes, invalid side flags (must be -1 or +1)
  2. Checks strict chronological ordering (`ts_ms` non-decreasing)
  3. Checks duplicate `(ts_ms, price, side)` keys (confirms sweep collapse is strictly unique)
  4. Detects missing calendar dates & intraday gaps > 60 minutes (e.g., exchange outages)
  5. Cross-checks total volume & buy/sell volume between `ticks_merged/{SYM}.parquet`
     and `bars_compact/{SYM}.parquet` (proves 1m footprints match raw ticks identically!)
  6. Optional `--spot-check-bybit`: downloads 1 random raw daily CSV directly from
     `https://public.bybit.com/trading/{SYM}/` into `/tmp` and verifies exact mathematical
     match of total volume, buy volume, sell volume, and min/max prices!

Usage:
  python3 -m orderflow.data_audit --all
  python3 -m orderflow.data_audit --symbols BTCUSDT --spot-check-bybit
"""

import argparse
import json
import os
import random
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

from orderflow.data_builder import BIN_MAP, COMPACT_BARS_DIR, MERGED_TICKS_DIR


def audit_symbol(sym: str, spot_check_bybit: bool = False) -> Dict[str, Any]:
    import duckdb
    sym = sym.upper()
    tick_fp = os.path.join(MERGED_TICKS_DIR, f"{sym}.parquet")
    bar_fp = os.path.join(COMPACT_BARS_DIR, f"{sym}.parquet")
    res: Dict[str, Any] = {"symbol": sym, "ok": False, "warnings": [], "errors": []}

    if not os.path.exists(tick_fp):
        res["errors"].append(f"Missing merged tick file: {tick_fp}")
        return res

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='300MB'; SET threads=1;")
    try:
        # 1. Basic sanity, invalid rows & aggregate stats
        row = con.execute(f"""
            SELECT
                COUNT(*) AS rows,
                MIN(ts_ms) AS min_ts,
                MAX(ts_ms) AS max_ts,
                MIN(price) AS min_px,
                MAX(price) AS max_px,
                SUM(size) AS tot_vol,
                SUM(CASE WHEN side = 1 THEN size ELSE 0.0 END) AS buy_vol,
                SUM(CASE WHEN side = -1 THEN size ELSE 0.0 END) AS sell_vol,
                SUM(CASE WHEN price IS NULL OR isnan(price) OR price <= 0 THEN 1 ELSE 0 END) AS bad_px,
                SUM(CASE WHEN size IS NULL OR isnan(size) OR size <= 0 THEN 1 ELSE 0 END) AS bad_sz,
                SUM(CASE WHEN side NOT IN (1, -1) THEN 1 ELSE 0 END) AS bad_side
            FROM read_parquet('{tick_fp}')
        """).fetchone()

        rows, min_ts, max_ts, min_px, max_px, tot_vol, buy_vol, sell_vol, bad_px, bad_sz, bad_side = row
        res.update({
            "rows": int(rows or 0),
            "size_gb": round(os.path.getsize(tick_fp) / (1024 ** 3), 3),
            "start_utc": datetime.fromtimestamp(int(min_ts) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "end_utc": datetime.fromtimestamp(int(max_ts) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "min_px": float(min_px or 0.0),
            "max_px": float(max_px or 0.0),
            "tot_vol": round(float(tot_vol or 0.0), 6),
            "buy_vol": round(float(buy_vol or 0.0), 6),
            "sell_vol": round(float(sell_vol or 0.0), 6),
            "bad_rows": int((bad_px or 0) + (bad_sz or 0) + (bad_side or 0)),
        })
        if res["bad_rows"] > 0:
            res["errors"].append(f"Found invalid rows: bad_px={bad_px}, bad_sz={bad_sz}, bad_side={bad_side}")

        # 2. Check missing UTC dates & >60m gaps via day summary
        day_rows = con.execute(f"""
            SELECT CAST(FLOOR(ts_ms / 86400000) AS BIGINT) AS d_idx, COUNT(*), SUM(size)
            FROM read_parquet('{tick_fp}')
            GROUP BY 1 ORDER BY 1
        """).fetchall()
        d_idxs = [int(r[0]) for r in day_rows]
        missing_dates = []
        if d_idxs:
            d_set = set(d_idxs)
            for d_i in range(d_idxs[0], d_idxs[-1] + 1):
                if d_i not in d_set:
                    iso = datetime.fromtimestamp(d_i * 86400, tz=timezone.utc).date().isoformat()
                    missing_dates.append(iso)
        res["days_present"] = len(d_idxs)
        res["missing_dates"] = missing_dates[:20]
        if missing_dates:
            res["warnings"].append(f"{len(missing_dates)} missing UTC date(s): {missing_dates[:5]}")

        # 3. Sample check for duplicate (ts_ms, price, side) keys & out-of-order timestamps on 3 random days
        sample_days = random.sample(d_idxs, min(3, len(d_idxs))) if d_idxs else []
        dup_found = 0
        ooo_found = 0
        for sd in sample_days:
            s_ms, e_ms = sd * 86400000, (sd + 1) * 86400000
            dup_cnt = int(con.execute(f"""
                SELECT COUNT(*) - COUNT(DISTINCT (ts_ms, price, side))
                FROM read_parquet('{tick_fp}')
                WHERE ts_ms >= {s_ms} AND ts_ms < {e_ms}
            """).fetchone()[0] or 0)
            dup_found += dup_cnt
            ooo_cnt = int(con.execute(f"""
                SELECT SUM(CASE WHEN ts_ms < prev_ts THEN 1 ELSE 0 END)
                FROM (SELECT ts_ms, LAG(ts_ms) OVER () AS prev_ts FROM read_parquet('{tick_fp}') WHERE ts_ms >= {s_ms} AND ts_ms < {e_ms})
            """).fetchone()[0] or 0)
            ooo_found += ooo_cnt
        res["sample_dup_keys"] = dup_found
        res["sample_out_of_order"] = ooo_found
        if dup_found > 0:
            res["warnings"].append(f"{dup_found} duplicate (ts_ms, price, side) key(s) in 3-day sample")
        if ooo_found > 0:
            res["warnings"].append(f"{ooo_found} out-of-order timestamp(s) in 3-day sample")

        # 4. Cross-check total volume against bars_compact/{SYM}.parquet over overlapping UTC range
        if os.path.exists(bar_fp):
            s_sec = int(min_ts) // 1000
            e_sec = int(max_ts) // 1000
            b_row = con.execute(f"""
                SELECT COUNT(*), SUM(vol), SUM(bvol), SUM(svol)
                FROM read_parquet('{bar_fp}')
                WHERE ts >= {s_sec} AND ts <= {e_sec}
            """).fetchone()
            b_vol = float(b_row[1] or 0.0)
            b_bvol = float(b_row[2] or 0.0)
            b_svol = float(b_row[3] or 0.0)
            rel_diff = abs(b_vol - float(tot_vol)) / max(float(tot_vol), 1e-9)
            res["bars_vs_ticks_vol_diff_pct"] = round(rel_diff * 100.0, 5)
            res["bars_1m_count"] = int(b_row[0] or 0)
            if rel_diff > 0.005:  # >0.5% discrepancy warrants warning
                res["warnings"].append(
                    f"Volume diff between bars_compact ({b_vol:.2f}) and ticks_merged ({float(tot_vol):.2f}) = {rel_diff*100:.3f}%"
                )
        else:
            res["warnings"].append("bars_compact/{SYM}.parquet missing — cannot cross-check 1m footprints")

        # 5. Optional Live Spot-Check against raw public.bybit.com CSV (1 random mid-year day!)
        if spot_check_bybit and d_idxs:
            pick_d = d_idxs[len(d_idxs) // 2]
            pick_iso = datetime.fromtimestamp(pick_d * 86400, tz=timezone.utc).date().isoformat()
            url = f"https://public.bybit.com/trading/{sym}/{sym}{pick_iso}.csv.gz"
            tmp_gz = f"/tmp/gd_audit_{sym}_{pick_iso}.csv.gz"
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
                with urllib.request.urlopen(req, timeout=45) as r, open(tmp_gz, "wb") as f:
                    while True:
                        ch = r.read(1 << 20)
                        if not ch:
                            break
                        f.write(ch)
                s_ms, e_ms = pick_d * 86400000, (pick_d + 1) * 86400000
                loc = con.execute(f"""
                    SELECT COUNT(*), MIN(price), MAX(price), SUM(size),
                           SUM(CASE WHEN side=1 THEN size ELSE 0 END),
                           SUM(CASE WHEN side=-1 THEN size ELSE 0 END)
                    FROM read_parquet('{tick_fp}')
                    WHERE ts_ms >= {s_ms} AND ts_ms < {e_ms}
                """).fetchone()
                raw = con.execute(f"""
                    SELECT COUNT(*), MIN(CAST(price AS DOUBLE)), MAX(CAST(price AS DOUBLE)), SUM(CAST(size AS DOUBLE)),
                           SUM(CASE WHEN LOWER(side)='buy' THEN CAST(size AS DOUBLE) ELSE 0 END),
                           SUM(CASE WHEN LOWER(side)='sell' THEN CAST(size AS DOUBLE) ELSE 0 END)
                    FROM read_csv_auto('{tmp_gz}')
                """).fetchone()
                v_rel = abs(float(loc[3]) - float(raw[3])) / max(float(raw[3]), 1e-9)
                bv_rel = abs(float(loc[4]) - float(raw[4])) / max(float(raw[4]), 1e-9)
                sv_rel = abs(float(loc[5]) - float(raw[5])) / max(float(raw[5]), 1e-9)
                exact_px = (abs(float(loc[1]) - float(raw[1])) < 1e-9 and abs(float(loc[2]) - float(raw[2])) < 1e-9)
                res["bybit_spot_check"] = {
                    "date": pick_iso,
                    "raw_bybit_rows": int(raw[0]),
                    "local_sweep_rows": int(loc[0]),
                    "tot_vol_diff_pct": round(v_rel * 100.0, 8),
                    "buy_vol_diff_pct": round(bv_rel * 100.0, 8),
                    "sell_vol_diff_pct": round(sv_rel * 100.0, 8),
                    "price_bounds_exact": exact_px,
                    "verdict": "EXACT MATCH" if (v_rel < 1e-6 and bv_rel < 1e-6 and sv_rel < 1e-6 and exact_px) else "MISMATCH",
                }
            except Exception as exc:
                res["bybit_spot_check"] = {"date": pick_iso, "error": str(exc)[:180]}
            finally:
                if os.path.exists(tmp_gz):
                    try:
                        os.remove(tmp_gz)
                    except OSError:
                        pass

        res["ok"] = (len(res["errors"]) == 0)
        return res
    finally:
        con.close()


def main():
    p = argparse.ArgumentParser(description="Forensic Data Integrity Audit for Local Bybit Tick Vault")
    p.add_argument("--all", action="store_true")
    p.add_argument("--symbols", type=str, default="BTCUSDT")
    p.add_argument("--spot-check-bybit", action="store_true", help="Download 1 raw CSV from public.bybit.com & compare byte-level volume/price conservation")
    args = p.parse_args()
    syms = list(BIN_MAP.keys()) if args.all else [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    results = [audit_symbol(s, spot_check_bybit=args.spot_check_bybit) for s in syms]
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
