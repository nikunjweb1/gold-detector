import calendar
import csv
import glob
import io
import json
import os
import threading
import urllib.request
import zipfile
from datetime import date, datetime, timedelta, timezone
try:
    import duckdb
except ImportError:
    duckdb = None

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
BARS_DIR = os.path.join(BASE_DIR, "cache", "bars")
COMPACT_BARS_DIR = os.path.join(BASE_DIR, "cache", "bars_compact")
FAST_BARS_DIR = os.path.join(BASE_DIR, "cache", "bars_fast")
TICKS_DIR = os.path.join(BASE_DIR, "cache", "ticks")
MERGED_TICKS_DIR = os.path.join(BASE_DIR, "cache", "ticks_merged")
VP_PATH = os.path.join(BASE_DIR, "cache", "daily_vp.json")
FAST_VP_PATH = os.path.join(BASE_DIR, "cache", "daily_vp_fast.json")
VAULT_PROGRESS_PATH = os.path.join(BASE_DIR, "cache", "vault_progress.json")
VAULT_MANIFEST_PATH = os.path.join(BASE_DIR, "cache", "vault_manifest.json")
TMP_GZ = "/tmp/gd_bybit_ticks.csv.gz"
TMP_ZIP = "/tmp/gd_binance_kline.zip"
TMP_CSV = "/tmp/gd_binance_kline.csv"

# Top 10 liquid Bybit USDT Perpetuals with calibrated footprint price bins
BIN_MAP = {
    "BTCUSDT":  {"bin": 10.0,   "min_usd": 5000.0},
    "ETHUSDT":  {"bin": 1.0,    "min_usd": 2500.0},
    "SOLUSDT":  {"bin": 0.1,    "min_usd": 1000.0},
    "XRPUSDT":  {"bin": 0.002,  "min_usd": 1000.0},
    "BNBUSDT":  {"bin": 0.5,    "min_usd": 1000.0},
    "DOGEUSDT": {"bin": 0.0005, "min_usd": 1000.0},
    "SUIUSDT":  {"bin": 0.005,  "min_usd": 1000.0},
    "ADAUSDT":  {"bin": 0.001,  "min_usd": 1000.0},
    "AVAXUSDT": {"bin": 0.05,   "min_usd": 1000.0},
    "LINKUSDT": {"bin": 0.02,   "min_usd": 1000.0},
}

_LOCK = threading.Lock()
_VP_LOCK = threading.Lock()

SYNC_STATE = {
    "running": False,
    "symbol": "",
    "source": "fast_1m",
    "done": 0,
    "total": 0,
    "msg": "Idle",
    "error": "",
}


def atomic_json_write(path: str, data: dict):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2, sort_keys=True)
    os.replace(tmp, path)


def update_vp_entry(vp_file: str, key: str, info: dict):
    with _VP_LOCK:
        vp = {}
        if os.path.exists(vp_file):
            try:
                with open(vp_file, encoding="utf-8") as fh:
                    vp = json.load(fh)
            except Exception:
                vp = {}
        vp[key] = info
        atomic_json_write(vp_file, vp)


def _calc_va(bins):
    if not bins:
        return None
    tot = sum(v for _, v in bins)
    if tot <= 0:
        return None
    poc_i = max(range(len(bins)), key=lambda i: bins[i][1])
    lo = hi = poc_i
    cum = bins[poc_i][1]
    while cum < 0.70 * tot and (lo > 0 or hi < len(bins) - 1):
        lv = bins[lo - 1][1] if lo > 0 else -1.0
        hv = bins[hi + 1][1] if hi < len(bins) - 1 else -1.0
        if hv >= lv:
            hi += 1
            cum += bins[hi][1]
        else:
            lo -= 1
            cum += bins[lo][1]
    return {
        "poc": float(bins[poc_i][0]),
        "val": float(bins[lo][0]),
        "vah": float(bins[hi][0]),
    }


def compact_symbol_bars(sym: str) -> str | None:
    """Merge all daily 1m footprint Parquet files for a symbol into 1 sorted ZSTD Parquet for ~0.15s loads."""
    sym = sym.upper()
    os.makedirs(COMPACT_BARS_DIR, exist_ok=True)
    files = sorted(glob.glob(os.path.join(BARS_DIR, f"{sym}_*.parquet")))
    if not files:
        return None
    sql_files = "[" + ",".join("'" + f.replace("'", "''") + "'" for f in files) + "]"
    out_path = os.path.join(COMPACT_BARS_DIR, f"{sym}.parquet")
    tmp_path = f"{out_path}.tmp.{os.getpid()}"
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='250MB'; SET threads=1;")
    try:
        con.execute(f"""
            COPY (
                SELECT
                    ts,
                    arg_min(o, ts) AS o,
                    MAX(h) AS h,
                    MIN(l) AS l,
                    arg_max(c, ts) AS c,
                    MAX(vol) AS vol,
                    MAX(bvol) AS bvol,
                    MAX(svol) AS svol,
                    arg_max(delta, ts) AS delta,
                    MAX(pv) AS pv,
                    MAX(buy_imb) AS buy_imb,
                    MAX(sell_imb) AS sell_imb,
                    MAX(stk_buy) AS stk_buy,
                    MAX(stk_sell) AS stk_sell
                FROM read_parquet({sql_files})
                GROUP BY ts
                ORDER BY ts
            ) TO '{tmp_path}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
        os.replace(tmp_path, out_path)
        return out_path
    finally:
        con.close()
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass


def _summarize_dir(folder: str, sym: str):
    files = sorted(glob.glob(os.path.join(folder, f"{sym}_*.parquet")))
    dates = [
        os.path.basename(f).replace(f"{sym}_", "").replace(".parquet", "")
        for f in files
    ]
    return {
        "files": len(dates),
        "days": len(dates),
        "start": dates[0] if dates else None,
        "end": dates[-1] if dates else None,
    }


def get_cached_summary():
    os.makedirs(BARS_DIR, exist_ok=True)
    os.makedirs(COMPACT_BARS_DIR, exist_ok=True)
    os.makedirs(FAST_BARS_DIR, exist_ok=True)
    tick_out = {}
    for sym in BIN_MAP:
        s = _summarize_dir(BARS_DIR, sym)
        compact_fp = os.path.join(COMPACT_BARS_DIR, f"{sym}.parquet")
        s["compact"] = os.path.exists(compact_fp)
        s["compact_mb"] = round(os.path.getsize(compact_fp) / (1024 * 1024), 2) if s["compact"] else 0.0
        tick_out[sym] = s

    fast_out = {}
    for sym in BIN_MAP:
        s = _summarize_dir(FAST_BARS_DIR, sym)
        files = sorted(glob.glob(os.path.join(FAST_BARS_DIR, f"{sym}_*.parquet")))
        day_est = 0
        for f in files:
            tag = os.path.basename(f).replace(f"{sym}_", "").replace(".parquet", "")
            day_est += 30 if len(tag) == 7 else 1
        s["days"] = day_est
        fast_out[sym] = s

    vault_prog = None
    if os.path.exists(VAULT_PROGRESS_PATH):
        try:
            with open(VAULT_PROGRESS_PATH, encoding="utf-8") as fh:
                vault_prog = json.load(fh)
        except Exception:
            vault_prog = None

    return {
        "symbols": list(BIN_MAP.keys()),
        "cached": tick_out,
        "cached_tick": tick_out,
        "cached_fast": fast_out,
        "sync": dict(SYNC_STATE),
        "vault": vault_prog,
    }


def _download_file(url: str, dst: str, timeout: int = 60) -> tuple[bool, int]:
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r, open(dst, "wb") as f:
            while True:
                ch = r.read(1 << 20)
                if not ch:
                    break
                f.write(ch)
        return True, 200
    except urllib.error.HTTPError as he:
        return False, int(he.code)
    except Exception:
        return False, 0


def _process_tick_day(sym: str, d_str: str):
    os.makedirs(BARS_DIR, exist_ok=True)
    pq_out = os.path.join(BARS_DIR, f"{sym}_{d_str}.parquet")
    vp = {}
    if os.path.exists(VP_PATH):
        try:
            vp = json.load(open(VP_PATH, encoding="utf-8"))
        except Exception:
            vp = {}
    if os.path.exists(pq_out) and f"{sym}|{d_str}" in vp:
        return "cached"

    cfg = BIN_MAP.get(sym, {"bin": 1.0, "min_usd": 2000.0})
    bin_sz = cfg["bin"]
    min_usd = cfg["min_usd"]
    url = f"https://public.bybit.com/trading/{sym}/{sym}{d_str}.csv.gz"
    ok, _ = _download_file(url, TMP_GZ)
    if not ok:
        return "skip"

    pq_tmp = f"{pq_out}.tmp.{os.getpid()}"
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='250MB'; SET threads=1;")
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
            FROM read_csv_auto('{TMP_GZ}')
        """)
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
            ) TO '{pq_tmp}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
        os.replace(pq_tmp, pq_out)
        bins = con.execute(
            f"SELECT FLOOR(px / {bin_sz}) * {bin_sz} AS p, SUM(sz) FROM t GROUP BY 1 ORDER BY 1"
        ).fetchall()
        hi, lo = con.execute("SELECT MAX(px), MIN(px) FROM t").fetchone()
        info = _calc_va(bins)
        if info:
            info["hi"], info["lo"] = float(hi), float(lo)
            update_vp_entry(VP_PATH, f"{sym}|{d_str}", info)
        return "built"
    finally:
        con.close()
        for p in (TMP_GZ, pq_tmp):
            if os.path.exists(p):
                try:
                    os.remove(p)
                except OSError:
                    pass


def _ingest_binance_kline_zip(sym: str, zip_path: str, pq_out: str):
    """Parse Binance USD-M Futures 1m kline ZIP (contains exact taker_buy_base_asset_volume)."""
    cfg = BIN_MAP.get(sym, {"bin": 1.0, "min_usd": 2000.0})
    bin_sz = cfg["bin"]
    min_usd = cfg["min_usd"] * 4.0

    with zipfile.ZipFile(zip_path, "r") as zf:
        csv_names = [n for n in zf.namelist() if n.endswith(".csv")]
        if not csv_names:
            return False
        raw_bytes = zf.read(csv_names[0])

    rows_clean = []
    reader = csv.reader(io.StringIO(raw_bytes.decode("utf-8", errors="ignore")))
    for row in reader:
        if len(row) < 10:
            continue
        first = row[0].strip()
        if not first or not first[0].isdigit():
            continue
        raw_ts = int(float(first))
        if raw_ts > 10**14:
            ts = (raw_ts // 1_000_000 // 60) * 60
        elif raw_ts > 10**11:
            ts = (raw_ts // 1000 // 60) * 60
        else:
            ts = (raw_ts // 60) * 60
        o = float(row[1])
        h = float(row[2])
        l = float(row[3])
        c = float(row[4])
        vol = float(row[5])
        quote_vol = float(row[7]) if row[7] else (vol * ((h + l + c) / 3.0))
        bvol = float(row[9])
        svol = max(0.0, vol - bvol)
        delta = bvol - svol
        bi = 1 if (quote_vol >= min_usd and bvol >= 2.6 * max(svol, 1e-9) and c > o) else 0
        si = 1 if (quote_vol >= min_usd and svol >= 2.6 * max(bvol, 1e-9) and c < o) else 0
        sb = 1 if (quote_vol >= min_usd * 1.5 and bvol >= 3.2 * max(svol, 1e-9) and c > o) else 0
        ss = 1 if (quote_vol >= min_usd * 1.5 and svol >= 3.2 * max(bvol, 1e-9) and c < o) else 0
        rows_clean.append((ts, o, h, l, c, vol, bvol, svol, delta, quote_vol, bi, si, sb, ss))

    if not rows_clean:
        return False

    with open(TMP_CSV, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["ts", "o", "h", "l", "c", "vol", "bvol", "svol", "delta", "pv", "buy_imb", "sell_imb", "stk_buy", "stk_sell"])
        w.writerows(rows_clean)

    pq_tmp = f"{pq_out}.tmp.{os.getpid()}"
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='250MB'; SET threads=1;")
    try:
        con.execute(f"""
            COPY (
                SELECT
                    CAST(ts AS BIGINT) AS ts,
                    CAST(o AS DOUBLE) AS o,
                    CAST(h AS DOUBLE) AS h,
                    CAST(l AS DOUBLE) AS l,
                    CAST(c AS DOUBLE) AS c,
                    CAST(vol AS DOUBLE) AS vol,
                    CAST(bvol AS DOUBLE) AS bvol,
                    CAST(svol AS DOUBLE) AS svol,
                    CAST(delta AS DOUBLE) AS delta,
                    CAST(pv AS DOUBLE) AS pv,
                    CAST(buy_imb AS BIGINT) AS buy_imb,
                    CAST(sell_imb AS BIGINT) AS sell_imb,
                    CAST(stk_buy AS BIGINT) AS stk_buy,
                    CAST(stk_sell AS BIGINT) AS stk_sell
                FROM read_csv_auto('{TMP_CSV}')
                ORDER BY ts
            ) TO '{pq_tmp}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
        os.replace(pq_tmp, pq_out)

        vp = json.load(open(FAST_VP_PATH, encoding="utf-8")) if os.path.exists(FAST_VP_PATH) else {}
        day_groups = {}
        day_hl = {}
        for r in rows_clean:
            d_str = datetime.fromtimestamp(r[0], tz=timezone.utc).date().isoformat()
            typ_px = (r[2] + r[3] + r[4]) / 3.0
            b_px = (int(typ_px // bin_sz)) * bin_sz
            dg = day_groups.setdefault(d_str, {})
            dg[b_px] = dg.get(b_px, 0.0) + r[5]
            if d_str not in day_hl:
                day_hl[d_str] = [r[2], r[3]]
            else:
                day_hl[d_str][0] = max(day_hl[d_str][0], r[2])
                day_hl[d_str][1] = min(day_hl[d_str][1], r[3])

        for d_str, dg in day_groups.items():
            bins_sorted = sorted(dg.items(), key=lambda kv: kv[0])
            info = _calc_va(bins_sorted)
            if info:
                info["hi"] = float(day_hl[d_str][0])
                info["lo"] = float(day_hl[d_str][1])
                vp[f"{sym}|{d_str}"] = info
        atomic_json_write(FAST_VP_PATH, vp)
        return True
    finally:
        con.close()
        for p in (TMP_CSV, pq_tmp):
            if os.path.exists(p):
                try:
                    os.remove(p)
                except OSError:
                    pass


def _sync_fast_1m(sym: str, days: int):
    os.makedirs(FAST_BARS_DIR, exist_ok=True)
    end_d = date.today() - timedelta(days=1)
    start_d = end_d - timedelta(days=days - 1)

    tasks = []
    cur = date(start_d.year, start_d.month, 1)
    while cur <= end_d:
        last_day_num = calendar.monthrange(cur.year, cur.month)[1]
        month_end = date(cur.year, cur.month, last_day_num)
        ym = f"{cur.year:04d}-{cur.month:02d}"
        if month_end < date.today().replace(day=1):
            tasks.append(("monthly", ym))
        else:
            d_i = max(start_d, cur)
            while d_i <= end_d:
                tasks.append(("daily", d_i.isoformat()))
                d_i += timedelta(days=1)
        cur = month_end + timedelta(days=1)

    SYNC_STATE["total"] = max(1, len(tasks))
    for idx, (kind, tag) in enumerate(tasks, 1):
        pq_out = os.path.join(FAST_BARS_DIR, f"{sym}_{tag}.parquet")
        SYNC_STATE["msg"] = f"Fast 1m {sym} {tag} ({idx}/{len(tasks)})"
        if not os.path.exists(pq_out):
            if kind == "monthly":
                url = f"https://data.binance.vision/data/futures/um/monthly/klines/{sym}/1m/{sym}-1m-{tag}.zip"
            else:
                url = f"https://data.binance.vision/data/futures/um/daily/klines/{sym}/1m/{sym}-1m-{tag}.zip"
            ok, _ = _download_file(url, TMP_ZIP)
            if ok:
                try:
                    _ingest_binance_kline_zip(sym, TMP_ZIP, pq_out)
                finally:
                    if os.path.exists(TMP_ZIP):
                        os.remove(TMP_ZIP)
        SYNC_STATE["done"] = idx
    SYNC_STATE["msg"] = f"Ready (Fast 1m): {sym} (~{days}d synced)"


def start_sync(symbol: str, days: int, source: str = "fast_1m"):
    sym = symbol.upper()
    if sym not in BIN_MAP:
        raise ValueError(f"Unsupported symbol: {sym}")
    src = "tick" if str(source).lower() == "tick" else "fast_1m"
    max_days = 365 if src == "tick" else 730
    days = max(3, min(max_days, int(days)))
    if not _LOCK.acquire(blocking=False):
        return False

    SYNC_STATE.update({
        "running": True,
        "symbol": sym,
        "source": src,
        "done": 0,
        "total": days,
        "msg": f"Starting {src} sync for {sym} ({days}d)...",
        "error": "",
    })

    def _worker():
        try:
            if src == "fast_1m":
                _sync_fast_1m(sym, days)
            else:
                end = date.today() - timedelta(days=1)
                SYNC_STATE["total"] = days
                built_any = False
                missing = []
                for idx, k in enumerate(range(days - 1, -1, -1), 1):
                    d_str = (end - timedelta(days=k)).isoformat()
                    SYNC_STATE["msg"] = f"Tick Footprint {sym} {d_str} ({idx}/{days})"
                    st = _process_tick_day(sym, d_str)
                    if st == "skip":
                        missing.append(d_str)
                    if st == "built":
                        built_any = True
                    SYNC_STATE["done"] = idx
                if built_any:
                    SYNC_STATE["msg"] = f"Compacting {sym} footprints for instant backtests..."
                    compact_symbol_bars(sym)
                SYNC_STATE["msg"] = (f"INCOMPLETE {sym}: {len(missing)} of {days} days missing, e.g. {', '.join(missing[:5])}"
                                     if missing else f"Ready (Tick): {sym} ({days}d synced)")
        except Exception as e:
            SYNC_STATE["error"] = str(e)
            SYNC_STATE["msg"] = f"Error: {e}"
        finally:
            SYNC_STATE["running"] = False
            _LOCK.release()

    threading.Thread(target=_worker, daemon=True).start()
    return True
