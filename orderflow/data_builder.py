import glob
import json
import os
import threading
import urllib.request
from datetime import date, timedelta
import duckdb

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
BARS_DIR = os.path.join(BASE_DIR, "cache", "bars")
VP_PATH = os.path.join(BASE_DIR, "cache", "daily_vp.json")
TMP_GZ = "/tmp/gd_bybit_ticks.csv.gz"

BIN_MAP = {
    "BTCUSDT": {"bin": 10.0, "min_usd": 5000.0},
    "ETHUSDT": {"bin": 1.0, "min_usd": 2500.0},
    "SOLUSDT": {"bin": 0.1, "min_usd": 1000.0},
}

_LOCK = threading.Lock()
SYNC_STATE = {
    "running": False,
    "symbol": "",
    "done": 0,
    "total": 0,
    "msg": "Idle",
    "error": "",
}


def _calc_va(bins):
    if not bins:
        return None
    tot = sum(v for _, v in bins)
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


def get_cached_summary():
    os.makedirs(BARS_DIR, exist_ok=True)
    out = {}
    for sym in BIN_MAP:
        files = sorted(glob.glob(os.path.join(BARS_DIR, f"{sym}_*.parquet")))
        dates = [
            os.path.basename(f).replace(f"{sym}_", "").replace(".parquet", "")
            for f in files
        ]
        out[sym] = {
            "days": len(dates),
            "start": dates[0] if dates else None,
            "end": dates[-1] if dates else None,
        }
    return {"cached": out, "sync": dict(SYNC_STATE)}


def _process_day(sym: str, d_str: str):
    os.makedirs(BARS_DIR, exist_ok=True)
    pq_out = os.path.join(BARS_DIR, f"{sym}_{d_str}.parquet")
    vp = json.load(open(VP_PATH, encoding="utf-8")) if os.path.exists(VP_PATH) else {}
    if os.path.exists(pq_out) and f"{sym}|{d_str}" in vp:
        return "cached"

    cfg = BIN_MAP.get(sym, {"bin": 1.0, "min_usd": 2000.0})
    bin_sz = cfg["bin"]
    min_usd = cfg["min_usd"]
    url = f"https://public.bybit.com/trading/{sym}/{sym}{d_str}.csv.gz"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r, open(TMP_GZ, "wb") as f:
            while True:
                ch = r.read(1 << 20)
                if not ch:
                    break
                f.write(ch)
    except Exception as e:
        return f"skip:{e}"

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
            ) TO '{pq_out}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
        bins = con.execute(
            f"SELECT FLOOR(px / {bin_sz}) * {bin_sz} AS p, SUM(sz) FROM t GROUP BY 1 ORDER BY 1"
        ).fetchall()
        hi, lo = con.execute("SELECT MAX(px), MIN(px) FROM t").fetchone()
        info = _calc_va(bins)
        if info:
            info["hi"], info["lo"] = float(hi), float(lo)
            vp[f"{sym}|{d_str}"] = info
            with open(VP_PATH, "w", encoding="utf-8") as fh:
                json.dump(vp, fh, indent=2, sort_keys=True)
        return "built"
    finally:
        con.close()
        if os.path.exists(TMP_GZ):
            os.remove(TMP_GZ)


def start_sync(symbol: str, days: int):
    sym = symbol.upper()
    if sym not in BIN_MAP:
        raise ValueError(f"Unsupported symbol: {sym}")
    days = max(3, min(90, int(days)))
    if not _LOCK.acquire(blocking=False):
        return False

    SYNC_STATE.update({
        "running": True,
        "symbol": sym,
        "done": 0,
        "total": days,
        "msg": f"Starting {sym} ({days}d)...",
        "error": "",
    })

    def _worker():
        try:
            end = date.today() - timedelta(days=1)
            for idx, k in enumerate(range(days - 1, -1, -1), 1):
                d_str = (end - timedelta(days=k)).isoformat()
                SYNC_STATE["msg"] = f"Processing {sym} {d_str} ({idx}/{days})"
                _process_day(sym, d_str)
                SYNC_STATE["done"] = idx
            SYNC_STATE["msg"] = f"Ready: {sym} ({days}d synced)"
        except Exception as e:
            SYNC_STATE["error"] = str(e)
            SYNC_STATE["msg"] = f"Error: {e}"
        finally:
            SYNC_STATE["running"] = False
            _LOCK.release()

    threading.Thread(target=_worker, daemon=True).start()
    return True
