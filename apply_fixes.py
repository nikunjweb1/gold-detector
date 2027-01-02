"""180-day BTC/ETH tick backtest, run by GitHub Actions. Writes backtest_results.md."""
import os, subprocess, sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.getcwd())
import duckdb
from orderflow import data_builder as db
from orderflow.tick_engine import run_tick_backtest_sync

DAYS, TF = 180, 15
download = db._download_file
current = {}


def download_and_keep_ticks(url, dst, timeout=120):
    ok, code = download(url, dst, timeout)
    if not ok:
        ok, code = download(url, dst, timeout)  # one retry
    if ok:
        folder = os.path.join(db.TICKS_DIR, current["sym"])
        os.makedirs(folder, exist_ok=True)
        out = os.path.join(folder, f"{current['sym']}_{current['day']}_ticks.parquet")
        con = duckdb.connect()
        con.execute(f"""COPY (
            SELECT CAST(CASE WHEN CAST(timestamp AS DOUBLE) > 1e12 THEN CAST(timestamp AS DOUBLE)
                             ELSE CAST(timestamp AS DOUBLE) * 1000 END AS BIGINT) AS ts_ms,
                   CAST(price AS DOUBLE) AS price
            FROM read_csv_auto('{dst}') ORDER BY ts_ms
        ) TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD)""")
        con.close()
    return ok, code


db._download_file = download_and_keep_ticks
end = datetime.now(timezone.utc).date() - timedelta(days=2)
report = [f"# BTC and ETH backtest: {DAYS} days to {end}, {TF}m candles",
          "Default settings. Fees, spread and 250 ms delay included. Funding NOT included.", ""]

for sym in ("BTCUSDT", "ETHUSDT"):
    missing = []
    for k in range(DAYS - 1, -1, -1):
        day = (end - timedelta(days=k)).isoformat()
        current.update(sym=sym, day=day)
        if db._process_tick_day(sym, day) == "skip":
            missing.append(day)
        print(sym, day, flush=True)
    if len(missing) > 5:
        report.append(f"## {sym}: NO RESULT, {len(missing)} days failed to download\n")
        continue
    db.compact_symbol_bars(sym)
    res = run_tick_backtest_sync({"symbol": sym, "days": DAYS, "tf_min": TF, "strategy": "ALL",
                                  "use_funding": False, "risk_pct": 0.5})
    report += [f"## {sym} (missing days: {len(missing)})", "",
               "| Strategy | Trades | Win % | Profit factor | Return % | Max drawdown % | 1st half net | 2nd half net |",
               "|---|---|---|---|---|---|---|---|"]
    middle = datetime.combine(end - timedelta(days=DAYS // 2), datetime.min.time(), timezone.utc).timestamp()
    for key, s in res["strategies"].items():
        m = s["metrics"]
        first = sum(t["net"] for t in s["trades"] if t["entry_ts"] < middle)
        second = sum(t["net"] for t in s["trades"] if t["entry_ts"] >= middle)
        report.append(f"| {key} | {m['trades']} | {m['win_rate']} | {m['profit_factor']} | {m['net_ret_pct']} "
                      f"| {m['max_dd_pct']} | {first:.0f} | {second:.0f} |")
    report.append("")

with open("backtest_results.md", "w", encoding="utf-8") as fh:
    fh.write("\n".join(report) + "\n")
subprocess.run(["git", "add", "-f", "backtest_results.md"], check=True)
