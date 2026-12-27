"""
Persistent SQLite (WAL) Paper Trading Account & Double-Entry Audit Ledger (v10).

Zero-Wipe Architecture:
  - Stores database OUTSIDE the Git repository in `~/gold-detector-data/bybit_paper_ledger.db`
    (overrideable via `GD_PAPER_DATA_DIR`), so future website updates, ZIP uploads, or
    `git pull` / `git reset` commands NEVER delete or reset trade history, journal, or balances.
  - Automatically migrates legacy `bybit_paper/paper_ledger.db` once without touching the original.
  - Strictly additive schema migrations (`PRAGMA user_version`) — never drops user trade data.
  - Supports isolated virtual sub-positions per algorithm: `PRIMARY KEY (account_id, algo_id, symbol)`.
  - Persists algo configs, presets, live activity feed events, deterministic signal deduplication,
    backtest baselines, and global portfolio risk state.
"""

import json
import os
import shutil
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from bybit_paper.risk_math import DEFAULT_MAKER_FEE, DEFAULT_TAKER_FEE

LEGACY_DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_ledger.db")
DEFAULT_DATA_DIR = os.path.expanduser(os.environ.get("GD_PAPER_DATA_DIR") or "~/gold-detector-data")
DEFAULT_DB_PATH = os.path.join(DEFAULT_DATA_DIR, "bybit_paper_ledger.db")
DEFAULT_ACCOUNT_ID = "paper_main"
DEFAULT_INITIAL_BALANCE = 100_000.0
SCHEMA_VERSION = 2
IST_OFFSET = 19800


def _now_ms() -> int:
    return int(time.time() * 1000)


def _ist_today_str() -> str:
    return datetime.fromtimestamp(time.time() + IST_OFFSET, tz=timezone.utc).date().isoformat()


def _migrate_legacy_db_if_needed(target_db_path: str):
    """One-time non-destructive copy of legacy repo-local DB into external ~/gold-detector-data/."""
    try:
        if os.path.abspath(target_db_path) != os.path.abspath(DEFAULT_DB_PATH):
            return
        if os.path.exists(target_db_path):
            return
        if not os.path.exists(LEGACY_DB_PATH):
            return
        os.makedirs(os.path.dirname(os.path.abspath(target_db_path)), exist_ok=True)
        # Use SQLite online backup API so WAL contents are cleanly consolidated into target file
        src = sqlite3.connect(LEGACY_DB_PATH)
        dst = sqlite3.connect(target_db_path)
        try:
            src.backup(dst)
        finally:
            dst.close()
            src.close()
    except Exception:
        # Fallback plain copy if backup API encounters anything unexpected
        try:
            if not os.path.exists(target_db_path) and os.path.exists(LEGACY_DB_PATH):
                shutil.copy2(LEGACY_DB_PATH, target_db_path)
        except Exception:
            pass


class PaperAccountLedger:
    def __init__(self, db_path: str = DEFAULT_DB_PATH, account_id: str = DEFAULT_ACCOUNT_ID):
        self.db_path = db_path
        self.account_id = account_id
        self._lock = threading.RLock()
        os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        _migrate_legacy_db_if_needed(self.db_path)
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False, isolation_level=None, timeout=15.0)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._conn.execute("PRAGMA foreign_keys=ON;")
        self._conn.execute("PRAGMA busy_timeout=10000;")
        self._init_schema()
        self._run_additive_migrations()
        self.ensure_account()
        self.ensure_portfolio_risk_state()

    def close(self):
        with self._lock:
            try:
                self._conn.close()
            except Exception:
                pass

    @contextmanager
    def transaction(self):
        with self._lock:
            nested = self._conn.in_transaction
            if not nested:
                self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                if not nested and self._conn.in_transaction:
                    self._conn.execute("COMMIT")
            except Exception:
                if not nested and self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def _table_columns(self, table: str) -> set:
        rows = self._conn.execute(f"PRAGMA table_info({table})").fetchall()
        return {r["name"] for r in rows}

    def _init_schema(self):
        with self._lock:
            self._conn.executescript("""
                CREATE TABLE IF NOT EXISTS accounts (
                    account_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    initial_balance REAL NOT NULL,
                    wallet_balance REAL NOT NULL,
                    maker_fee_rate REAL NOT NULL,
                    taker_fee_rate REAL NOT NULL,
                    total_realized_pnl REAL NOT NULL DEFAULT 0.0,
                    total_fees_paid REAL NOT NULL DEFAULT 0.0,
                    total_funding_received REAL NOT NULL DEFAULT 0.0,
                    total_funding_paid REAL NOT NULL DEFAULT 0.0,
                    created_ts_ms INTEGER NOT NULL,
                    updated_ts_ms INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS positions (
                    account_id TEXT NOT NULL,
                    algo_id TEXT NOT NULL DEFAULT 'MANUAL',
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,                  -- LONG | SHORT
                    qty REAL NOT NULL,
                    avg_entry_price REAL NOT NULL,
                    leverage REAL NOT NULL,
                    margin_mode TEXT NOT NULL,           -- ISOLATED | CROSS
                    isolated_margin REAL NOT NULL DEFAULT 0.0,
                    realized_pnl REAL NOT NULL DEFAULT 0.0,
                    funding_pnl REAL NOT NULL DEFAULT 0.0,
                    fees_paid REAL NOT NULL DEFAULT 0.0,
                    sl_price REAL,
                    tp_price REAL,
                    trail_callback_pct REAL,
                    trail_peak_price REAL,
                    init_sl_dist REAL DEFAULT 0.0,
                    entry_atr REAL DEFAULT 0.0,
                    use_be_trail INTEGER NOT NULL DEFAULT 0,
                    be_done INTEGER NOT NULL DEFAULT 0,
                    trail_active INTEGER NOT NULL DEFAULT 0,
                    trail_atr_mult REAL DEFAULT 1.4,
                    max_hold_ts_ms INTEGER,
                    partial_tp_r REAL,
                    partial_tp_pct REAL DEFAULT 0.5,
                    partial_tp_done INTEGER NOT NULL DEFAULT 0,
                    strategy_key TEXT DEFAULT 'MANUAL',
                    entry_reason TEXT DEFAULT '',
                    open_ts_ms INTEGER NOT NULL,
                    updated_ts_ms INTEGER NOT NULL,
                    PRIMARY KEY (account_id, algo_id, symbol)
                );

                CREATE TABLE IF NOT EXISTS orders (
                    order_id TEXT PRIMARY KEY,
                    client_order_id TEXT,
                    account_id TEXT NOT NULL,
                    algo_id TEXT NOT NULL DEFAULT 'MANUAL',
                    signal_id TEXT DEFAULT '',
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,                  -- BUY | SELL
                    order_type TEXT NOT NULL,            -- MARKET | LIMIT | STOP_MARKET | STOP_LIMIT | TAKE_PROFIT | STOP_LOSS | TRAILING_STOP
                    qty REAL NOT NULL,
                    filled_qty REAL NOT NULL DEFAULT 0.0,
                    remaining_qty REAL NOT NULL,
                    price REAL,
                    trigger_price REAL,
                    trigger_by TEXT DEFAULT 'MARK',      -- MARK | LAST
                    avg_fill_price REAL NOT NULL DEFAULT 0.0,
                    leverage REAL NOT NULL,
                    margin_mode TEXT NOT NULL,           -- ISOLATED | CROSS
                    reduce_only INTEGER NOT NULL DEFAULT 0,
                    post_only INTEGER NOT NULL DEFAULT 0,
                    sl_price REAL,
                    tp_price REAL,
                    trail_callback_pct REAL,
                    trail_peak_price REAL,
                    init_sl_dist REAL DEFAULT 0.0,
                    entry_atr REAL DEFAULT 0.0,
                    use_be_trail INTEGER NOT NULL DEFAULT 0,
                    max_hold_ts_ms INTEGER,
                    partial_tp_r REAL,
                    partial_tp_pct REAL DEFAULT 0.5,
                    max_slippage_bps REAL,
                    expire_ts_ms INTEGER,
                    queue_ahead REAL NOT NULL DEFAULT 0.0,
                    locked_margin REAL NOT NULL DEFAULT 0.0,
                    status TEXT NOT NULL,                -- NEW | UNTRIGGERED | PARTIALLY_FILLED | FILLED | CANCELLED | REJECTED
                    reject_reason TEXT DEFAULT '',
                    strategy_key TEXT DEFAULT 'MANUAL',
                    note TEXT DEFAULT '',
                    created_ts_ms INTEGER NOT NULL,
                    updated_ts_ms INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_orders_acct_status ON orders(account_id, status);
                CREATE INDEX IF NOT EXISTS idx_orders_acct_sym ON orders(account_id, symbol);

                CREATE TABLE IF NOT EXISTS executions (
                    exec_id TEXT PRIMARY KEY,
                    order_id TEXT NOT NULL,
                    account_id TEXT NOT NULL,
                    algo_id TEXT NOT NULL DEFAULT 'MANUAL',
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,                  -- BUY | SELL
                    exec_type TEXT NOT NULL,             -- TRADE | LIQUIDATION
                    liquidity TEXT NOT NULL,             -- MAKER | TAKER
                    qty REAL NOT NULL,
                    price REAL NOT NULL,
                    notional REAL NOT NULL,
                    fee REAL NOT NULL,
                    fee_rate REAL NOT NULL,
                    realized_pnl REAL NOT NULL DEFAULT 0.0,
                    slippage_bps REAL NOT NULL DEFAULT 0.0,
                    best_bid REAL NOT NULL DEFAULT 0.0,
                    best_ask REAL NOT NULL DEFAULT 0.0,
                    strategy_key TEXT DEFAULT 'MANUAL',
                    ts_ms INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_execs_acct_ts ON executions(account_id, ts_ms DESC);

                CREATE TABLE IF NOT EXISTS funding_payments (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    account_id TEXT NOT NULL,
                    algo_id TEXT NOT NULL DEFAULT 'MANUAL',
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    qty REAL NOT NULL,
                    mark_price REAL NOT NULL,
                    funding_rate REAL NOT NULL,
                    payment_usd REAL NOT NULL,           -- + received, - paid
                    funding_ts_ms INTEGER NOT NULL,
                    created_ts_ms INTEGER NOT NULL,
                    UNIQUE(account_id, algo_id, symbol, funding_ts_ms)
                );
                CREATE INDEX IF NOT EXISTS idx_funding_acct_ts ON funding_payments(account_id, funding_ts_ms DESC);

                CREATE TABLE IF NOT EXISTS ledger_entries (
                    entry_id TEXT PRIMARY KEY,
                    idempotency_key TEXT UNIQUE,
                    account_id TEXT NOT NULL,
                    algo_id TEXT NOT NULL DEFAULT 'MANUAL',
                    kind TEXT NOT NULL,                  -- INITIAL_DEPOSIT | DEPOSIT | WITHDRAWAL | REALIZED_PNL | TRADING_FEE | FUNDING_RECEIVED | FUNDING_PAID | LIQUIDATION_FEE | RESET
                    symbol TEXT DEFAULT '',
                    ref_id TEXT DEFAULT '',
                    amount REAL NOT NULL,
                    balance_after REAL NOT NULL,
                    note TEXT DEFAULT '',
                    ts_ms INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_ledger_acct_ts ON ledger_entries(account_id, ts_ms DESC);

                CREATE TABLE IF NOT EXISTS equity_snapshots (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    account_id TEXT NOT NULL,
                    ts_ms INTEGER NOT NULL,
                    wallet_balance REAL NOT NULL,
                    unrealized_pnl REAL NOT NULL,
                    equity REAL NOT NULL,
                    available_balance REAL NOT NULL,
                    used_margin REAL NOT NULL,
                    mmr_pct REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_eq_acct_ts ON equity_snapshots(account_id, ts_ms ASC);

                CREATE TABLE IF NOT EXISTS journal_entries (
                    journal_id TEXT PRIMARY KEY,
                    account_id TEXT NOT NULL,
                    algo_id TEXT NOT NULL DEFAULT 'MANUAL',
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    strategy_key TEXT DEFAULT 'MANUAL',
                    qty REAL NOT NULL,
                    entry_price REAL NOT NULL,
                    exit_price REAL NOT NULL,
                    gross_pnl REAL NOT NULL,
                    fees REAL NOT NULL,
                    funding REAL NOT NULL,
                    net_pnl REAL NOT NULL,
                    r_multiple REAL,
                    entry_reason TEXT DEFAULT '',
                    exit_reason TEXT DEFAULT '',
                    notes TEXT DEFAULT '',
                    mistakes TEXT DEFAULT '',
                    screenshot_data TEXT DEFAULT '',
                    open_ts_ms INTEGER NOT NULL,
                    close_ts_ms INTEGER NOT NULL,
                    updated_ts_ms INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_journal_acct_ts ON journal_entries(account_id, close_ts_ms DESC);

                CREATE TABLE IF NOT EXISTS strategy_bots (
                    bot_id TEXT PRIMARY KEY,
                    account_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    strategy_key TEXT NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 0,
                    tf_min INTEGER NOT NULL DEFAULT 15,
                    risk_pct REAL NOT NULL DEFAULT 1.0,
                    leverage REAL NOT NULL DEFAULT 3.0,
                    margin_mode TEXT NOT NULL DEFAULT 'ISOLATED',
                    sl_mult REAL NOT NULL DEFAULT 1.0,
                    tp_mult REAL NOT NULL DEFAULT 1.8,
                    vol_mult REAL NOT NULL DEFAULT 1.6,
                    cooldown INTEGER NOT NULL DEFAULT 4,
                    use_trail INTEGER NOT NULL DEFAULT 1,
                    direction TEXT NOT NULL DEFAULT 'BOTH',
                    sig_thresh REAL,
                    last_bar_ts INTEGER NOT NULL DEFAULT 0,
                    last_exit_bar_ts INTEGER NOT NULL DEFAULT 0,
                    signals_count INTEGER NOT NULL DEFAULT 0,
                    updated_ts_ms INTEGER NOT NULL,
                    UNIQUE(account_id, symbol, strategy_key)
                );

                CREATE TABLE IF NOT EXISTS watchlist_prefs (
                    account_id TEXT PRIMARY KEY,
                    favorites_json TEXT NOT NULL
                );

                -- ============== NEW v10 ALGO ENGINE TABLES ==============

                CREATE TABLE IF NOT EXISTS algo_configs (
                    algo_id TEXT PRIMARY KEY,
                    account_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    description TEXT DEFAULT '',
                    strategy_key TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'PAUSED',   -- RUNNING | PAUSED | STOPPED
                    pause_reason TEXT DEFAULT '',
                    symbols_json TEXT NOT NULL,              -- JSON list of monitored coins
                    tf_min INTEGER NOT NULL DEFAULT 15,
                    entry_mode TEXT NOT NULL DEFAULT 'CANDLE_CLOSE', -- CANDLE_CLOSE | INTRABAR
                    order_mode TEXT NOT NULL DEFAULT 'MARKET',       -- MARKET | LIMIT
                    limit_timeout_sec INTEGER NOT NULL DEFAULT 90,
                    direction TEXT NOT NULL DEFAULT 'BOTH',  -- BOTH | LONG | SHORT
                    sl_mult REAL NOT NULL DEFAULT 1.0,
                    tp_mult REAL NOT NULL DEFAULT 1.8,
                    vol_mult REAL NOT NULL DEFAULT 1.6,
                    cooldown INTEGER NOT NULL DEFAULT 4,
                    hold_bars INTEGER NOT NULL DEFAULT 32,
                    sig_thresh REAL,
                    use_be_trail INTEGER NOT NULL DEFAULT 1,
                    partial_tp_enabled INTEGER NOT NULL DEFAULT 0,
                    partial_tp_r REAL NOT NULL DEFAULT 1.5,
                    partial_tp_pct REAL NOT NULL DEFAULT 0.5,
                    exit_on_opposite INTEGER NOT NULL DEFAULT 0,
                    risk_pct REAL NOT NULL DEFAULT 1.0,
                    leverage REAL NOT NULL DEFAULT 3.0,
                    margin_mode TEXT NOT NULL DEFAULT 'ISOLATED',
                    max_open_positions INTEGER NOT NULL DEFAULT 3,
                    max_daily_loss_pct REAL NOT NULL DEFAULT 3.0,
                    max_consec_losses INTEGER NOT NULL DEFAULT 4,
                    max_dd_pct REAL NOT NULL DEFAULT 10.0,
                    max_spread_pct REAL NOT NULL DEFAULT 0.05,
                    max_drift_pct REAL NOT NULL DEFAULT 0.30,
                    max_slippage_bps REAL NOT NULL DEFAULT 15.0,
                    min_vol_24h_usd REAL NOT NULL DEFAULT 20000000.0,
                    schedule_enabled INTEGER NOT NULL DEFAULT 0,
                    ist_start_hour INTEGER NOT NULL DEFAULT 0,
                    ist_end_hour INTEGER NOT NULL DEFAULT 23,
                    backtest_baseline_json TEXT DEFAULT '{}',
                    signals_count INTEGER NOT NULL DEFAULT 0,
                    trades_count INTEGER NOT NULL DEFAULT 0,
                    consec_losses INTEGER NOT NULL DEFAULT 0,
                    peak_cum_pnl REAL NOT NULL DEFAULT 0.0,
                    last_signal_ts_ms INTEGER NOT NULL DEFAULT 0,
                    last_signal_text TEXT DEFAULT '',
                    last_exec_ts_ms INTEGER NOT NULL DEFAULT 0,
                    last_exec_text TEXT DEFAULT '',
                    created_ts_ms INTEGER NOT NULL,
                    updated_ts_ms INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_algo_cfg_acct ON algo_configs(account_id, status);

                CREATE TABLE IF NOT EXISTS algo_presets (
                    preset_id TEXT PRIMARY KEY,
                    account_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    description TEXT DEFAULT '',
                    strategy_key TEXT NOT NULL,
                    config_json TEXT NOT NULL,
                    created_ts_ms INTEGER NOT NULL,
                    UNIQUE(account_id, name)
                );

                CREATE TABLE IF NOT EXISTS algo_events (
                    event_id TEXT PRIMARY KEY,
                    account_id TEXT NOT NULL,
                    algo_id TEXT DEFAULT '',
                    algo_name TEXT DEFAULT '',
                    symbol TEXT DEFAULT '',
                    event_type TEXT NOT NULL,
                    severity TEXT NOT NULL DEFAULT 'INFO',   -- INFO | OK | WARN | ERROR
                    detail TEXT NOT NULL,
                    ts_ms INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_algo_ev_acct_ts ON algo_events(account_id, ts_ms DESC);

                CREATE TABLE IF NOT EXISTS signal_history (
                    signal_id TEXT PRIMARY KEY,
                    account_id TEXT NOT NULL,
                    algo_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    bar_ts INTEGER NOT NULL,
                    score REAL NOT NULL DEFAULT 0.0,
                    status TEXT NOT NULL,                    -- ACCEPTED | REJECTED | EXECUTED | SKIPPED
                    reason TEXT DEFAULT '',
                    order_id TEXT DEFAULT '',
                    ts_ms INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_sig_hist_acct_ts ON signal_history(account_id, ts_ms DESC);

                CREATE TABLE IF NOT EXISTS portfolio_risk_state (
                    account_id TEXT PRIMARY KEY,
                    stop_all_active INTEGER NOT NULL DEFAULT 0,
                    stop_all_reason TEXT DEFAULT '',
                    portfolio_paused INTEGER NOT NULL DEFAULT 0,
                    portfolio_pause_reason TEXT DEFAULT '',
                    max_total_positions INTEGER NOT NULL DEFAULT 6,
                    max_coin_exposure_pct REAL NOT NULL DEFAULT 30.0,
                    max_portfolio_exposure_x REAL NOT NULL DEFAULT 5.0,
                    max_same_dir_positions INTEGER NOT NULL DEFAULT 4,
                    max_daily_loss_pct REAL NOT NULL DEFAULT 5.0,
                    max_dd_pct REAL NOT NULL DEFAULT 15.0,
                    peak_equity REAL NOT NULL DEFAULT 100000.0,
                    day_start_ist TEXT NOT NULL DEFAULT '',
                    day_start_equity REAL NOT NULL DEFAULT 100000.0,
                    updated_ts_ms INTEGER NOT NULL
                );
            """)

    def _run_additive_migrations(self):
        """
        Additive-only migration from v9 (single position per symbol) to v10 (isolated algo_id sub-positions).
        NEVER drops or loses any existing trades, journal entries, balances, or open positions!
        """
        with self._lock:
            cur_v = int(self._conn.execute("PRAGMA user_version").fetchone()[0])
            if cur_v >= SCHEMA_VERSION:
                return

            with self.transaction() as c:
                # 1. Check if `positions` needs rebuild to include `algo_id` in PRIMARY KEY
                pcols = self._table_columns("positions")
                if "algo_id" not in pcols:
                    c.execute("ALTER TABLE positions RENAME TO _positions_v9_bak")
                    c.execute("""
                        CREATE TABLE positions (
                            account_id TEXT NOT NULL,
                            algo_id TEXT NOT NULL DEFAULT 'MANUAL',
                            symbol TEXT NOT NULL,
                            side TEXT NOT NULL,
                            qty REAL NOT NULL,
                            avg_entry_price REAL NOT NULL,
                            leverage REAL NOT NULL,
                            margin_mode TEXT NOT NULL,
                            isolated_margin REAL NOT NULL DEFAULT 0.0,
                            realized_pnl REAL NOT NULL DEFAULT 0.0,
                            funding_pnl REAL NOT NULL DEFAULT 0.0,
                            fees_paid REAL NOT NULL DEFAULT 0.0,
                            sl_price REAL,
                            tp_price REAL,
                            trail_callback_pct REAL,
                            trail_peak_price REAL,
                            init_sl_dist REAL DEFAULT 0.0,
                            entry_atr REAL DEFAULT 0.0,
                            use_be_trail INTEGER NOT NULL DEFAULT 0,
                            be_done INTEGER NOT NULL DEFAULT 0,
                            trail_active INTEGER NOT NULL DEFAULT 0,
                            trail_atr_mult REAL DEFAULT 1.4,
                            max_hold_ts_ms INTEGER,
                            partial_tp_r REAL,
                            partial_tp_pct REAL DEFAULT 0.5,
                            partial_tp_done INTEGER NOT NULL DEFAULT 0,
                            strategy_key TEXT DEFAULT 'MANUAL',
                            entry_reason TEXT DEFAULT '',
                            open_ts_ms INTEGER NOT NULL,
                            updated_ts_ms INTEGER NOT NULL,
                            PRIMARY KEY (account_id, algo_id, symbol)
                        )
                    """)
                    c.execute("""
                        INSERT INTO positions (
                            account_id, algo_id, symbol, side, qty, avg_entry_price, leverage,
                            margin_mode, isolated_margin, realized_pnl, funding_pnl, fees_paid,
                            sl_price, tp_price, trail_callback_pct, trail_peak_price,
                            strategy_key, entry_reason, open_ts_ms, updated_ts_ms
                        )
                        SELECT
                            account_id, 'MANUAL', symbol, side, qty, avg_entry_price, leverage,
                            margin_mode, isolated_margin, realized_pnl, funding_pnl, fees_paid,
                            sl_price, tp_price, trail_callback_pct, trail_peak_price,
                            strategy_key, entry_reason, open_ts_ms, updated_ts_ms
                        FROM _positions_v9_bak
                    """)
                    c.execute("DROP TABLE _positions_v9_bak")
                else:
                    for col, decl in (
                        ("init_sl_dist", "REAL DEFAULT 0.0"),
                        ("entry_atr", "REAL DEFAULT 0.0"),
                        ("use_be_trail", "INTEGER NOT NULL DEFAULT 0"),
                        ("be_done", "INTEGER NOT NULL DEFAULT 0"),
                        ("trail_active", "INTEGER NOT NULL DEFAULT 0"),
                        ("trail_atr_mult", "REAL DEFAULT 1.4"),
                        ("max_hold_ts_ms", "INTEGER"),
                        ("partial_tp_r", "REAL"),
                        ("partial_tp_pct", "REAL DEFAULT 0.5"),
                        ("partial_tp_done", "INTEGER NOT NULL DEFAULT 0"),
                    ):
                        if col not in pcols:
                            c.execute(f"ALTER TABLE positions ADD COLUMN {col} {decl}")

                # 2. Additive columns on orders
                ocols = self._table_columns("orders")
                for col, decl in (
                    ("algo_id", "TEXT NOT NULL DEFAULT 'MANUAL'"),
                    ("signal_id", "TEXT DEFAULT ''"),
                    ("init_sl_dist", "REAL DEFAULT 0.0"),
                    ("entry_atr", "REAL DEFAULT 0.0"),
                    ("use_be_trail", "INTEGER NOT NULL DEFAULT 0"),
                    ("max_hold_ts_ms", "INTEGER"),
                    ("partial_tp_r", "REAL"),
                    ("partial_tp_pct", "REAL DEFAULT 0.5"),
                    ("max_slippage_bps", "REAL"),
                    ("expire_ts_ms", "INTEGER"),
                ):
                    if col not in ocols:
                        c.execute(f"ALTER TABLE orders ADD COLUMN {col} {decl}")

                # 3. Additive `algo_id` on executions, ledger_entries, journal_entries
                for tbl in ("executions", "ledger_entries", "journal_entries"):
                    cols = self._table_columns(tbl)
                    if "algo_id" not in cols:
                        c.execute(f"ALTER TABLE {tbl} ADD COLUMN algo_id TEXT NOT NULL DEFAULT 'MANUAL'")

                # 4. Upgrade funding_payments UNIQUE key to include algo_id (preserving all rows)
                fcols = self._table_columns("funding_payments")
                if "algo_id" not in fcols:
                    c.execute("ALTER TABLE funding_payments RENAME TO _funding_v9_bak")
                    c.execute("""
                        CREATE TABLE funding_payments (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            account_id TEXT NOT NULL,
                            algo_id TEXT NOT NULL DEFAULT 'MANUAL',
                            symbol TEXT NOT NULL,
                            side TEXT NOT NULL,
                            qty REAL NOT NULL,
                            mark_price REAL NOT NULL,
                            funding_rate REAL NOT NULL,
                            payment_usd REAL NOT NULL,
                            funding_ts_ms INTEGER NOT NULL,
                            created_ts_ms INTEGER NOT NULL,
                            UNIQUE(account_id, algo_id, symbol, funding_ts_ms)
                        )
                    """)
                    c.execute("""
                        INSERT INTO funding_payments (
                            id, account_id, algo_id, symbol, side, qty, mark_price,
                            funding_rate, payment_usd, funding_ts_ms, created_ts_ms
                        )
                        SELECT
                            id, account_id, 'MANUAL', symbol, side, qty, mark_price,
                            funding_rate, payment_usd, funding_ts_ms, created_ts_ms
                        FROM _funding_v9_bak
                    """)
                    c.execute("DROP TABLE _funding_v9_bak")

                c.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

    def ensure_account(self, initial_balance: float = DEFAULT_INITIAL_BALANCE) -> Dict[str, Any]:
        with self.transaction() as c:
            row = c.execute("SELECT * FROM accounts WHERE account_id = ?", (self.account_id,)).fetchone()
            if row:
                return dict(row)
            now = _now_ms()
            bal = float(initial_balance)
            c.execute(
                """
                INSERT INTO accounts (
                    account_id, name, initial_balance, wallet_balance,
                    maker_fee_rate, taker_fee_rate, created_ts_ms, updated_ts_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    self.account_id,
                    "BYBIT PAPER TRADING (SIMULATED)",
                    bal, bal,
                    DEFAULT_MAKER_FEE, DEFAULT_TAKER_FEE,
                    now, now,
                ),
            )
            self._insert_ledger_tx(
                c, kind="INITIAL_DEPOSIT", amount=bal, balance_after=bal,
                note="Initial virtual PAPER TRADING balance",
                idempotency_key=f"init:{self.account_id}:{now}", ts_ms=now,
            )
            c.execute(
                """
                INSERT INTO equity_snapshots (
                    account_id, ts_ms, wallet_balance, unrealized_pnl,
                    equity, available_balance, used_margin, mmr_pct
                ) VALUES (?, ?, ?, 0, ?, ?, 0, 0)
                """,
                (self.account_id, now, bal, bal, bal),
            )
            c.execute(
                "INSERT OR IGNORE INTO watchlist_prefs (account_id, favorites_json) VALUES (?, ?)",
                (self.account_id, json.dumps(["BTCUSDT", "ETHUSDT", "SOLUSDT"])),
            )
            return dict(c.execute("SELECT * FROM accounts WHERE account_id = ?", (self.account_id,)).fetchone())

    def ensure_portfolio_risk_state(self) -> Dict[str, Any]:
        with self.transaction() as c:
            row = c.execute(
                "SELECT * FROM portfolio_risk_state WHERE account_id = ?",
                (self.account_id,),
            ).fetchone()
            if row:
                return dict(row)
            acc = self.get_account()
            bal = float(acc["wallet_balance"])
            now = _now_ms()
            today = _ist_today_str()
            c.execute(
                """
                INSERT INTO portfolio_risk_state (
                    account_id, stop_all_active, stop_all_reason,
                    portfolio_paused, portfolio_pause_reason,
                    max_total_positions, max_coin_exposure_pct, max_portfolio_exposure_x,
                    max_same_dir_positions, max_daily_loss_pct, max_dd_pct,
                    peak_equity, day_start_ist, day_start_equity, updated_ts_ms
                ) VALUES (?, 0, '', 0, '', 6, 30.0, 5.0, 4, 5.0, 15.0, ?, ?, ?, ?)
                """,
                (self.account_id, bal, today, bal, now),
            )
            return dict(c.execute("SELECT * FROM portfolio_risk_state WHERE account_id = ?", (self.account_id,)).fetchone())

    def get_portfolio_risk_state(self) -> Dict[str, Any]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM portfolio_risk_state WHERE account_id = ?",
                (self.account_id,),
            ).fetchone()
            return dict(row) if row else self.ensure_portfolio_risk_state()

    def update_portfolio_risk_state(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        allowed = (
            "stop_all_active", "stop_all_reason", "portfolio_paused", "portfolio_pause_reason",
            "max_total_positions", "max_coin_exposure_pct", "max_portfolio_exposure_x",
            "max_same_dir_positions", "max_daily_loss_pct", "max_dd_pct",
            "peak_equity", "day_start_ist", "day_start_equity",
        )
        sets, vals = [], []
        for k in allowed:
            if k in updates and updates[k] is not None:
                sets.append(f"{k} = ?")
                vals.append(updates[k])
        if not sets:
            return self.get_portfolio_risk_state()
        sets.append("updated_ts_ms = ?")
        vals.append(_now_ms())
        vals.append(self.account_id)
        with self.transaction() as c:
            c.execute(f"UPDATE portfolio_risk_state SET {', '.join(sets)} WHERE account_id = ?", vals)
        return self.get_portfolio_risk_state()

    def _insert_ledger_tx(
        self,
        c: sqlite3.Connection,
        kind: str,
        amount: float,
        balance_after: float,
        symbol: str = "",
        ref_id: str = "",
        note: str = "",
        idempotency_key: Optional[str] = None,
        ts_ms: Optional[int] = None,
        algo_id: str = "MANUAL",
    ) -> str:
        eid = f"led_{uuid.uuid4().hex[:14]}"
        ts = ts_ms or _now_ms()
        c.execute(
            """
            INSERT INTO ledger_entries (
                entry_id, idempotency_key, account_id, algo_id, kind, symbol,
                ref_id, amount, balance_after, note, ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (eid, idempotency_key, self.account_id, str(algo_id or "MANUAL"), kind, symbol, ref_id, round(amount, 8), round(balance_after, 8), note, ts),
        )
        return eid

    def get_account(self) -> Dict[str, Any]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM accounts WHERE account_id = ?", (self.account_id,)).fetchone()
            return dict(row) if row else self.ensure_account()

    def update_fee_rates(self, maker_fee_rate: float, taker_fee_rate: float) -> Dict[str, Any]:
        mk = max(0.0, min(0.01, float(maker_fee_rate)))
        tk = max(0.0, min(0.01, float(taker_fee_rate)))
        with self.transaction() as c:
            c.execute(
                "UPDATE accounts SET maker_fee_rate = ?, taker_fee_rate = ?, updated_ts_ms = ? WHERE account_id = ?",
                (mk, tk, _now_ms(), self.account_id),
            )
        return self.get_account()

    def deposit_funds(self, amount: float, note: str = "Virtual deposit (PAPER TRADING)") -> Dict[str, Any]:
        amt = float(amount)
        if amt <= 0:
            raise ValueError("Deposit amount must be positive.")
        with self.transaction() as c:
            acc = dict(c.execute("SELECT * FROM accounts WHERE account_id = ?", (self.account_id,)).fetchone())
            new_wb = acc["wallet_balance"] + amt
            now = _now_ms()
            c.execute(
                "UPDATE accounts SET wallet_balance = ?, updated_ts_ms = ? WHERE account_id = ?",
                (round(new_wb, 8), now, self.account_id),
            )
            self._insert_ledger_tx(c, kind="DEPOSIT", amount=amt, balance_after=new_wb, note=note, ts_ms=now)
        return self.get_account()

    def withdraw_funds(self, amount: float, available_balance: float, note: str = "Virtual withdrawal (PAPER TRADING)") -> Dict[str, Any]:
        amt = float(amount)
        if amt <= 0:
            raise ValueError("Withdrawal amount must be positive.")
        if amt > float(available_balance) + 1e-6:
            raise ValueError(f"Insufficient available balance ({available_balance:.2f} USDT) for withdrawal of {amt:.2f} USDT.")
        with self.transaction() as c:
            acc = dict(c.execute("SELECT * FROM accounts WHERE account_id = ?", (self.account_id,)).fetchone())
            new_wb = max(0.0, acc["wallet_balance"] - amt)
            now = _now_ms()
            c.execute(
                "UPDATE accounts SET wallet_balance = ?, updated_ts_ms = ? WHERE account_id = ?",
                (round(new_wb, 8), now, self.account_id),
            )
            self._insert_ledger_tx(c, kind="WITHDRAWAL", amount=-amt, balance_after=new_wb, note=note, ts_ms=now)
        return self.get_account()

    def reset_account(self, initial_balance: float = DEFAULT_INITIAL_BALANCE) -> Dict[str, Any]:
        """Explicit user-triggered account reset (preserves algo_configs & algo_presets!)."""
        bal = float(initial_balance)
        if bal <= 0:
            raise ValueError("Initial balance must be positive.")
        with self.transaction() as c:
            now = _now_ms()
            for tbl in ("positions", "orders", "executions", "funding_payments", "ledger_entries", "equity_snapshots", "journal_entries", "signal_history"):
                c.execute(f"DELETE FROM {tbl} WHERE account_id = ?", (self.account_id,))
            c.execute(
                """
                UPDATE accounts
                SET initial_balance = ?, wallet_balance = ?,
                    total_realized_pnl = 0.0, total_fees_paid = 0.0,
                    total_funding_received = 0.0, total_funding_paid = 0.0,
                    updated_ts_ms = ?
                WHERE account_id = ?
                """,
                (bal, bal, now, self.account_id),
            )
            c.execute(
                """
                UPDATE portfolio_risk_state
                SET peak_equity = ?, day_start_ist = ?, day_start_equity = ?,
                    portfolio_paused = 0, portfolio_pause_reason = '', updated_ts_ms = ?
                WHERE account_id = ?
                """,
                (bal, _ist_today_str(), bal, now, self.account_id),
            )
            c.execute(
                """
                UPDATE algo_configs
                SET consec_losses = 0, peak_cum_pnl = 0.0, pause_reason = '', updated_ts_ms = ?
                WHERE account_id = ?
                """,
                (now, self.account_id),
            )
            self._insert_ledger_tx(
                c, kind="RESET", amount=bal, balance_after=bal,
                note=f"Account reset to {bal:.2f} virtual USDT (PAPER TRADING)",
                ts_ms=now,
            )
            c.execute(
                """
                INSERT INTO equity_snapshots (
                    account_id, ts_ms, wallet_balance, unrealized_pnl,
                    equity, available_balance, used_margin, mmr_pct
                ) VALUES (?, ?, ?, 0, ?, ?, 0, 0)
                """,
                (self.account_id, now, bal, bal, bal),
            )
        return self.get_account()

    # --- Position & Order Query Helpers (Isolated Sub-Position Aware!) ---

    def get_positions(self, algo_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            if algo_id is not None:
                rows = self._conn.execute(
                    "SELECT * FROM positions WHERE account_id = ? AND algo_id = ? AND qty > 0 ORDER BY open_ts_ms DESC",
                    (self.account_id, str(algo_id)),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM positions WHERE account_id = ? AND qty > 0 ORDER BY open_ts_ms DESC",
                    (self.account_id,),
                ).fetchall()
            return [dict(r) for r in rows]

    def get_position(self, symbol: str, algo_id: str = "MANUAL") -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM positions WHERE account_id = ? AND algo_id = ? AND symbol = ?",
                (self.account_id, str(algo_id or "MANUAL"), symbol.upper()),
            ).fetchone()
            return dict(row) if row else None

    def get_positions_for_symbol(self, symbol: str) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM positions WHERE account_id = ? AND symbol = ? AND qty > 0",
                (self.account_id, symbol.upper()),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_open_orders(self, symbol: Optional[str] = None, algo_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            q = "SELECT * FROM orders WHERE account_id = ? AND status IN ('NEW', 'UNTRIGGERED', 'PARTIALLY_FILLED')"
            vals: List[Any] = [self.account_id]
            if symbol:
                q += " AND symbol = ?"
                vals.append(symbol.upper())
            if algo_id is not None:
                q += " AND algo_id = ?"
                vals.append(str(algo_id))
            q += " ORDER BY created_ts_ms DESC"
            rows = self._conn.execute(q, vals).fetchall()
            return [dict(r) for r in rows]

    def get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM orders WHERE account_id = ? AND order_id = ?",
                (self.account_id, order_id),
            ).fetchone()
            return dict(row) if row else None

    def get_order_history(self, limit: int = 200, algo_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            if algo_id is not None:
                rows = self._conn.execute(
                    "SELECT * FROM orders WHERE account_id = ? AND algo_id = ? ORDER BY updated_ts_ms DESC LIMIT ?",
                    (self.account_id, str(algo_id), int(limit)),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM orders WHERE account_id = ? ORDER BY updated_ts_ms DESC LIMIT ?",
                    (self.account_id, int(limit)),
                ).fetchall()
            return [dict(r) for r in rows]

    def get_executions(self, limit: int = 300, algo_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            if algo_id is not None:
                rows = self._conn.execute(
                    "SELECT * FROM executions WHERE account_id = ? AND algo_id = ? ORDER BY ts_ms DESC LIMIT ?",
                    (self.account_id, str(algo_id), int(limit)),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM executions WHERE account_id = ? ORDER BY ts_ms DESC LIMIT ?",
                    (self.account_id, int(limit)),
                ).fetchall()
            return [dict(r) for r in rows]

    def get_funding_history(self, limit: int = 200, algo_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            if algo_id is not None:
                rows = self._conn.execute(
                    "SELECT * FROM funding_payments WHERE account_id = ? AND algo_id = ? ORDER BY funding_ts_ms DESC LIMIT ?",
                    (self.account_id, str(algo_id), int(limit)),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM funding_payments WHERE account_id = ? ORDER BY funding_ts_ms DESC LIMIT ?",
                    (self.account_id, int(limit)),
                ).fetchall()
            return [dict(r) for r in rows]

    def get_ledger_entries(self, limit: int = 200) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM ledger_entries WHERE account_id = ? ORDER BY ts_ms DESC, rowid DESC LIMIT ?",
                (self.account_id, int(limit)),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_equity_snapshots(self, limit: int = 3000) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM equity_snapshots WHERE account_id = ? ORDER BY ts_ms ASC LIMIT ?",
                (self.account_id, int(limit)),
            ).fetchall()
            return [dict(r) for r in rows]

    def record_equity_snapshot(
        self,
        wallet_balance: float,
        unrealized_pnl: float,
        equity: float,
        available_balance: float,
        used_margin: float,
        mmr_pct: float,
        min_interval_ms: int = 30_000,
        force: bool = False,
    ):
        now = _now_ms()
        with self.transaction() as c:
            if not force:
                last = c.execute(
                    "SELECT ts_ms FROM equity_snapshots WHERE account_id = ? ORDER BY ts_ms DESC LIMIT 1",
                    (self.account_id,),
                ).fetchone()
                if last and (now - int(last["ts_ms"])) < min_interval_ms:
                    return
            c.execute(
                """
                INSERT INTO equity_snapshots (
                    account_id, ts_ms, wallet_balance, unrealized_pnl,
                    equity, available_balance, used_margin, mmr_pct
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    self.account_id, now,
                    round(wallet_balance, 4), round(unrealized_pnl, 4),
                    round(equity, 4), round(available_balance, 4),
                    round(used_margin, 4), round(mmr_pct, 4),
                ),
            )

    # --- Journal CRUD ---

    def add_journal_entry_tx(self, c: sqlite3.Connection, entry: Dict[str, Any]) -> str:
        jid = entry.get("journal_id") or f"jrn_{uuid.uuid4().hex[:12]}"
        now = _now_ms()
        c.execute(
            """
            INSERT INTO journal_entries (
                journal_id, account_id, algo_id, symbol, side, strategy_key,
                qty, entry_price, exit_price, gross_pnl, fees, funding, net_pnl,
                r_multiple, entry_reason, exit_reason, notes, mistakes,
                screenshot_data, open_ts_ms, close_ts_ms, updated_ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                jid, self.account_id, str(entry.get("algo_id") or "MANUAL"),
                entry["symbol"], entry["side"],
                entry.get("strategy_key") or "MANUAL",
                float(entry["qty"]), float(entry["entry_price"]), float(entry["exit_price"]),
                round(float(entry["gross_pnl"]), 6), round(float(entry["fees"]), 6),
                round(float(entry.get("funding") or 0.0), 6), round(float(entry["net_pnl"]), 6),
                entry.get("r_multiple"),
                str(entry.get("entry_reason") or ""),
                str(entry.get("exit_reason") or ""),
                str(entry.get("notes") or ""),
                str(entry.get("mistakes") or ""),
                str(entry.get("screenshot_data") or ""),
                int(entry.get("open_ts_ms") or now),
                int(entry.get("close_ts_ms") or now),
                now,
            ),
        )
        return jid

    def get_journal_entries(self, limit: int = 500, algo_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            if algo_id is not None:
                rows = self._conn.execute(
                    "SELECT * FROM journal_entries WHERE account_id = ? AND algo_id = ? ORDER BY close_ts_ms DESC LIMIT ?",
                    (self.account_id, str(algo_id), int(limit)),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM journal_entries WHERE account_id = ? ORDER BY close_ts_ms DESC LIMIT ?",
                    (self.account_id, int(limit)),
                ).fetchall()
            return [dict(r) for r in rows]

    def update_journal_entry(self, journal_id: str, updates: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        allowed = ("strategy_key", "entry_reason", "exit_reason", "notes", "mistakes", "screenshot_data")
        sets, vals = [], []
        for k in allowed:
            if k in updates and updates[k] is not None:
                sets.append(f"{k} = ?")
                vals.append(str(updates[k]))
        if not sets:
            return None
        sets.append("updated_ts_ms = ?")
        vals.append(_now_ms())
        vals.extend([self.account_id, journal_id])
        with self.transaction() as c:
            c.execute(
                f"UPDATE journal_entries SET {', '.join(sets)} WHERE account_id = ? AND journal_id = ?",
                vals,
            )
            row = c.execute(
                "SELECT * FROM journal_entries WHERE account_id = ? AND journal_id = ?",
                (self.account_id, journal_id),
            ).fetchone()
            return dict(row) if row else None

    # --- Legacy Strategy Bot CRUD (Preserved for Backwards Compatibility with v9 Tests) ---

    def upsert_strategy_bot(self, cfg: Dict[str, Any]) -> Dict[str, Any]:
        sym = str(cfg["symbol"]).upper()
        skey = str(cfg["strategy_key"])
        now = _now_ms()
        with self.transaction() as c:
            existing = c.execute(
                "SELECT bot_id FROM strategy_bots WHERE account_id = ? AND symbol = ? AND strategy_key = ?",
                (self.account_id, sym, skey),
            ).fetchone()
            bot_id = existing["bot_id"] if existing else f"bot_{uuid.uuid4().hex[:10]}"
            c.execute(
                """
                INSERT INTO strategy_bots (
                    bot_id, account_id, symbol, strategy_key, enabled, tf_min,
                    risk_pct, leverage, margin_mode, sl_mult, tp_mult, vol_mult,
                    cooldown, use_trail, direction, sig_thresh, updated_ts_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(account_id, symbol, strategy_key) DO UPDATE SET
                    enabled = excluded.enabled, tf_min = excluded.tf_min,
                    risk_pct = excluded.risk_pct, leverage = excluded.leverage,
                    margin_mode = excluded.margin_mode, sl_mult = excluded.sl_mult,
                    tp_mult = excluded.tp_mult, vol_mult = excluded.vol_mult,
                    cooldown = excluded.cooldown, use_trail = excluded.use_trail,
                    direction = excluded.direction, sig_thresh = excluded.sig_thresh,
                    updated_ts_ms = excluded.updated_ts_ms
                """,
                (
                    bot_id, self.account_id, sym, skey,
                    1 if cfg.get("enabled", True) else 0,
                    int(cfg.get("tf_min") or 15),
                    float(cfg.get("risk_pct") or 1.0),
                    float(cfg.get("leverage") or 3.0),
                    str(cfg.get("margin_mode") or "ISOLATED").upper(),
                    float(cfg.get("sl_mult") or 1.0),
                    float(cfg.get("tp_mult") or 1.8),
                    float(cfg.get("vol_mult") or 1.6),
                    int(cfg.get("cooldown") if cfg.get("cooldown") is not None else 4),
                    1 if cfg.get("use_trail", True) else 0,
                    str(cfg.get("direction") or "BOTH").upper(),
                    float(cfg["sig_thresh"]) if cfg.get("sig_thresh") not in (None, "") else None,
                    now,
                ),
            )
            row = c.execute(
                "SELECT * FROM strategy_bots WHERE account_id = ? AND symbol = ? AND strategy_key = ?",
                (self.account_id, sym, skey),
            ).fetchone()
            return dict(row)

    def get_strategy_bots(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM strategy_bots WHERE account_id = ? ORDER BY enabled DESC, symbol ASC, strategy_key ASC",
                (self.account_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def update_bot_progress(self, bot_id: str, last_bar_ts: int, inc_signals: int = 0, exit_bar_ts: Optional[int] = None):
        with self.transaction() as c:
            if exit_bar_ts is not None:
                c.execute(
                    "UPDATE strategy_bots SET last_bar_ts = ?, last_exit_bar_ts = ?, signals_count = signals_count + ?, updated_ts_ms = ? WHERE bot_id = ?",
                    (int(last_bar_ts), int(exit_bar_ts), int(inc_signals), _now_ms(), bot_id),
                )
            else:
                c.execute(
                    "UPDATE strategy_bots SET last_bar_ts = ?, signals_count = signals_count + ?, updated_ts_ms = ? WHERE bot_id = ?",
                    (int(last_bar_ts), int(inc_signals), _now_ms(), bot_id),
                )

    def delete_strategy_bot(self, bot_id: str) -> bool:
        with self.transaction() as c:
            cur = c.execute("DELETE FROM strategy_bots WHERE account_id = ? AND bot_id = ?", (self.account_id, bot_id))
            return cur.rowcount > 0

    # --- NEW v10 Algo Configs, Presets, Events & Signal Deduplication ---

    def _hydrate_algo_row(self, row: sqlite3.Row) -> Dict[str, Any]:
        d = dict(row)
        try:
            d["symbols"] = list(json.loads(d.get("symbols_json") or "[]"))
        except Exception:
            d["symbols"] = ["BTCUSDT"]
        try:
            d["backtest_baseline"] = dict(json.loads(d.get("backtest_baseline_json") or "{}"))
        except Exception:
            d["backtest_baseline"] = {}
        return d

    def upsert_algo_config(self, cfg: Dict[str, Any]) -> Dict[str, Any]:
        now = _now_ms()
        algo_id = str(cfg.get("algo_id") or f"algo_{uuid.uuid4().hex[:10]}")
        symbols = cfg.get("symbols")
        if isinstance(symbols, str):
            symbols = [s.strip().upper() for s in symbols.split(",") if s.strip()]
        elif isinstance(symbols, list):
            symbols = [str(s).strip().upper() for s in symbols if str(s).strip()]
        else:
            symbols = ["BTCUSDT"]
        baseline = cfg.get("backtest_baseline")
        if not isinstance(baseline, dict):
            baseline = {}

        with self.transaction() as c:
            existing = c.execute(
                "SELECT algo_id, created_ts_ms FROM algo_configs WHERE account_id = ? AND algo_id = ?",
                (self.account_id, algo_id),
            ).fetchone()
            created = int(existing["created_ts_ms"]) if existing else now
            status = str(cfg.get("status") or ("PAUSED" if not existing else "PAUSED")).upper()
            if status not in ("RUNNING", "PAUSED", "STOPPED"):
                status = "PAUSED"

            c.execute(
                """
                INSERT INTO algo_configs (
                    algo_id, account_id, name, description, strategy_key, status, pause_reason,
                    symbols_json, tf_min, entry_mode, order_mode, limit_timeout_sec, direction,
                    sl_mult, tp_mult, vol_mult, cooldown, hold_bars, sig_thresh,
                    use_be_trail, partial_tp_enabled, partial_tp_r, partial_tp_pct, exit_on_opposite,
                    risk_pct, leverage, margin_mode, max_open_positions,
                    max_daily_loss_pct, max_consec_losses, max_dd_pct,
                    max_spread_pct, max_drift_pct, max_slippage_bps, min_vol_24h_usd,
                    schedule_enabled, ist_start_hour, ist_end_hour, backtest_baseline_json,
                    created_ts_ms, updated_ts_ms
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(algo_id) DO UPDATE SET
                    name = excluded.name,
                    description = excluded.description,
                    strategy_key = excluded.strategy_key,
                    status = excluded.status,
                    pause_reason = excluded.pause_reason,
                    symbols_json = excluded.symbols_json,
                    tf_min = excluded.tf_min,
                    entry_mode = excluded.entry_mode,
                    order_mode = excluded.order_mode,
                    limit_timeout_sec = excluded.limit_timeout_sec,
                    direction = excluded.direction,
                    sl_mult = excluded.sl_mult,
                    tp_mult = excluded.tp_mult,
                    vol_mult = excluded.vol_mult,
                    cooldown = excluded.cooldown,
                    hold_bars = excluded.hold_bars,
                    sig_thresh = excluded.sig_thresh,
                    use_be_trail = excluded.use_be_trail,
                    partial_tp_enabled = excluded.partial_tp_enabled,
                    partial_tp_r = excluded.partial_tp_r,
                    partial_tp_pct = excluded.partial_tp_pct,
                    exit_on_opposite = excluded.exit_on_opposite,
                    risk_pct = excluded.risk_pct,
                    leverage = excluded.leverage,
                    margin_mode = excluded.margin_mode,
                    max_open_positions = excluded.max_open_positions,
                    max_daily_loss_pct = excluded.max_daily_loss_pct,
                    max_consec_losses = excluded.max_consec_losses,
                    max_dd_pct = excluded.max_dd_pct,
                    max_spread_pct = excluded.max_spread_pct,
                    max_drift_pct = excluded.max_drift_pct,
                    max_slippage_bps = excluded.max_slippage_bps,
                    min_vol_24h_usd = excluded.min_vol_24h_usd,
                    schedule_enabled = excluded.schedule_enabled,
                    ist_start_hour = excluded.ist_start_hour,
                    ist_end_hour = excluded.ist_end_hour,
                    backtest_baseline_json = excluded.backtest_baseline_json,
                    updated_ts_ms = excluded.updated_ts_ms
                """,
                (
                    algo_id, self.account_id,
                    str(cfg.get("name") or f"{cfg.get('strategy_key', 'algo')} {symbols[0]}"),
                    str(cfg.get("description") or ""),
                    str(cfg.get("strategy_key") or "mtf_ignition"),
                    status,
                    str(cfg.get("pause_reason") or ""),
                    json.dumps(symbols),
                    int(cfg.get("tf_min") or 15),
                    str(cfg.get("entry_mode") or "CANDLE_CLOSE").upper(),
                    str(cfg.get("order_mode") or "MARKET").upper(),
                    int(cfg.get("limit_timeout_sec") or 90),
                    str(cfg.get("direction") or "BOTH").upper(),
                    float(cfg.get("sl_mult") or 1.0),
                    float(cfg.get("tp_mult") or 1.8),
                    float(cfg.get("vol_mult") or 1.6),
                    int(cfg.get("cooldown") if cfg.get("cooldown") is not None else 4),
                    int(cfg.get("hold_bars") or 32),
                    float(cfg["sig_thresh"]) if cfg.get("sig_thresh") not in (None, "") else None,
                    1 if cfg.get("use_be_trail", True) else 0,
                    1 if cfg.get("partial_tp_enabled", False) else 0,
                    float(cfg.get("partial_tp_r") or 1.5),
                    float(cfg.get("partial_tp_pct") or 0.5),
                    1 if cfg.get("exit_on_opposite", False) else 0,
                    float(cfg.get("risk_pct") or 1.0),
                    float(cfg.get("leverage") or 3.0),
                    str(cfg.get("margin_mode") or "ISOLATED").upper(),
                    int(cfg.get("max_open_positions") or 3),
                    float(cfg.get("max_daily_loss_pct") or 3.0),
                    int(cfg.get("max_consec_losses") or 4),
                    float(cfg.get("max_dd_pct") or 10.0),
                    float(cfg.get("max_spread_pct") or 0.05),
                    float(cfg.get("max_drift_pct") or 0.30),
                    float(cfg.get("max_slippage_bps") or 15.0),
                    float(cfg.get("min_vol_24h_usd") or 20_000_000.0),
                    1 if cfg.get("schedule_enabled", False) else 0,
                    int(cfg.get("ist_start_hour") or 0),
                    int(cfg.get("ist_end_hour") if cfg.get("ist_end_hour") is not None else 23),
                    json.dumps(baseline),
                    created, now,
                ),
            )
            row = c.execute("SELECT * FROM algo_configs WHERE algo_id = ?", (algo_id,)).fetchone()
            return self._hydrate_algo_row(row)

    def get_algo_configs(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM algo_configs WHERE account_id = ? ORDER BY CASE status WHEN 'RUNNING' THEN 0 WHEN 'PAUSED' THEN 1 ELSE 2 END, created_ts_ms DESC",
                (self.account_id,),
            ).fetchall()
            return [self._hydrate_algo_row(r) for r in rows]

    def get_algo_config(self, algo_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM algo_configs WHERE account_id = ? AND algo_id = ?",
                (self.account_id, str(algo_id)),
            ).fetchone()
            return self._hydrate_algo_row(row) if row else None

    def set_algo_status(self, algo_id: str, status: str, pause_reason: str = "") -> Optional[Dict[str, Any]]:
        st = status.upper()
        if st not in ("RUNNING", "PAUSED", "STOPPED"):
            raise ValueError(f"Invalid algo status: {status}")
        with self.transaction() as c:
            c.execute(
                "UPDATE algo_configs SET status = ?, pause_reason = ?, updated_ts_ms = ? WHERE account_id = ? AND algo_id = ?",
                (st, str(pause_reason or ""), _now_ms(), self.account_id, str(algo_id)),
            )
            row = c.execute("SELECT * FROM algo_configs WHERE account_id = ? AND algo_id = ?", (self.account_id, str(algo_id))).fetchone()
            return self._hydrate_algo_row(row) if row else None

    def update_algo_runtime_stats(
        self,
        algo_id: str,
        inc_signals: int = 0,
        inc_trades: int = 0,
        last_signal_text: Optional[str] = None,
        last_exec_text: Optional[str] = None,
        consec_losses: Optional[int] = None,
        peak_cum_pnl: Optional[float] = None,
    ):
        now = _now_ms()
        sets = ["updated_ts_ms = ?"]
        vals: List[Any] = [now]
        if inc_signals:
            sets.append("signals_count = signals_count + ?")
            vals.append(int(inc_signals))
        if inc_trades:
            sets.append("trades_count = trades_count + ?")
            vals.append(int(inc_trades))
        if last_signal_text is not None:
            sets.append("last_signal_ts_ms = ?")
            vals.append(now)
            sets.append("last_signal_text = ?")
            vals.append(str(last_signal_text)[:240])
        if last_exec_text is not None:
            sets.append("last_exec_ts_ms = ?")
            vals.append(now)
            sets.append("last_exec_text = ?")
            vals.append(str(last_exec_text)[:240])
        if consec_losses is not None:
            sets.append("consec_losses = ?")
            vals.append(int(consec_losses))
        if peak_cum_pnl is not None:
            sets.append("peak_cum_pnl = ?")
            vals.append(float(peak_cum_pnl))
        vals.extend([self.account_id, str(algo_id)])
        with self.transaction() as c:
            c.execute(f"UPDATE algo_configs SET {', '.join(sets)} WHERE account_id = ? AND algo_id = ?", vals)

    def delete_algo_config(self, algo_id: str) -> bool:
        with self.transaction() as c:
            cur = c.execute("DELETE FROM algo_configs WHERE account_id = ? AND algo_id = ?", (self.account_id, str(algo_id)))
            return cur.rowcount > 0

    # --- Presets ---

    def save_preset(self, name: str, strategy_key: str, config: Dict[str, Any], description: str = "") -> Dict[str, Any]:
        nm = str(name or "").strip()
        if not nm:
            raise ValueError("Preset name is required.")
        pid = f"pre_{uuid.uuid4().hex[:10]}"
        now = _now_ms()
        with self.transaction() as c:
            c.execute(
                """
                INSERT INTO algo_presets (preset_id, account_id, name, description, strategy_key, config_json, created_ts_ms)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(account_id, name) DO UPDATE SET
                    description = excluded.description,
                    strategy_key = excluded.strategy_key,
                    config_json = excluded.config_json,
                    created_ts_ms = excluded.created_ts_ms
                """,
                (pid, self.account_id, nm, str(description or ""), str(strategy_key), json.dumps(config), now),
            )
            row = c.execute("SELECT * FROM algo_presets WHERE account_id = ? AND name = ?", (self.account_id, nm)).fetchone()
            d = dict(row)
            d["config"] = json.loads(d["config_json"])
            return d

    def get_presets(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM algo_presets WHERE account_id = ? ORDER BY created_ts_ms DESC",
                (self.account_id,),
            ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                try:
                    d["config"] = json.loads(d["config_json"])
                except Exception:
                    d["config"] = {}
                out.append(d)
            return out

    def delete_preset(self, preset_id: str) -> bool:
        with self.transaction() as c:
            cur = c.execute("DELETE FROM algo_presets WHERE account_id = ? AND preset_id = ?", (self.account_id, str(preset_id)))
            return cur.rowcount > 0

    # --- Activity Events & Deterministic Signal Deduplication ---

    def log_algo_event(
        self,
        event_type: str,
        detail: str,
        algo_id: str = "",
        algo_name: str = "",
        symbol: str = "",
        severity: str = "INFO",
    ) -> Dict[str, Any]:
        eid = f"ev_{uuid.uuid4().hex[:12]}"
        now = _now_ms()
        with self.transaction() as c:
            c.execute(
                """
                INSERT INTO algo_events (event_id, account_id, algo_id, algo_name, symbol, event_type, severity, detail, ts_ms)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (eid, self.account_id, str(algo_id), str(algo_name), str(symbol).upper(), str(event_type).upper(), str(severity).upper(), str(detail)[:400], now),
            )
            # Keep last 2000 events so DB stays lean without losing trade history
            c.execute(
                """
                DELETE FROM algo_events
                WHERE account_id = ? AND event_id NOT IN (
                    SELECT event_id FROM algo_events WHERE account_id = ? ORDER BY ts_ms DESC LIMIT 2000
                )
                """,
                (self.account_id, self.account_id),
            )
        return {
            "event_id": eid, "algo_id": algo_id, "algo_name": algo_name,
            "symbol": symbol.upper(), "event_type": event_type.upper(),
            "severity": severity.upper(), "detail": detail[:400], "ts_ms": now,
        }

    def get_algo_events(self, limit: int = 120, algo_id: Optional[str] = None, event_type: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            q = "SELECT * FROM algo_events WHERE account_id = ?"
            vals: List[Any] = [self.account_id]
            if algo_id:
                q += " AND algo_id = ?"
                vals.append(str(algo_id))
            if event_type:
                q += " AND event_type = ?"
                vals.append(str(event_type).upper())
            q += " ORDER BY ts_ms DESC LIMIT ?"
            vals.append(int(limit))
            return [dict(r) for r in self._conn.execute(q, vals).fetchall()]

    def signal_exists(self, signal_id: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM signal_history WHERE signal_id = ?",
                (str(signal_id),),
            ).fetchone()
            return row is not None

    def record_signal(
        self,
        signal_id: str,
        algo_id: str,
        symbol: str,
        side: str,
        bar_ts: int,
        status: str,
        reason: str = "",
        score: float = 0.0,
        order_id: str = "",
    ) -> bool:
        """Atomic insert; returns False if `signal_id` already existed (prevents duplicate execution)."""
        now = _now_ms()
        with self.transaction() as c:
            cur = c.execute(
                """
                INSERT OR IGNORE INTO signal_history (
                    signal_id, account_id, algo_id, symbol, side, bar_ts,
                    score, status, reason, order_id, ts_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (str(signal_id), self.account_id, str(algo_id), symbol.upper(), side.upper(), int(bar_ts), float(score), str(status).upper(), str(reason)[:300], str(order_id or ""), now),
            )
            return cur.rowcount > 0

    def update_signal_status(self, signal_id: str, status: str, reason: str = "", order_id: str = ""):
        with self.transaction() as c:
            c.execute(
                "UPDATE signal_history SET status = ?, reason = ?, order_id = ? WHERE signal_id = ?",
                (str(status).upper(), str(reason)[:300], str(order_id or ""), str(signal_id)),
            )

    def get_signal_history(self, limit: int = 100, algo_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            if algo_id:
                rows = self._conn.execute(
                    "SELECT * FROM signal_history WHERE account_id = ? AND algo_id = ? ORDER BY ts_ms DESC LIMIT ?",
                    (self.account_id, str(algo_id), int(limit)),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM signal_history WHERE account_id = ? ORDER BY ts_ms DESC LIMIT ?",
                    (self.account_id, int(limit)),
                ).fetchall()
            return [dict(r) for r in rows]

    # --- Watchlist Favorites ---

    def get_favorites(self) -> List[str]:
        with self._lock:
            row = self._conn.execute(
                "SELECT favorites_json FROM watchlist_prefs WHERE account_id = ?",
                (self.account_id,),
            ).fetchone()
            if not row:
                return ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
            try:
                return list(json.loads(row["favorites_json"]))
            except Exception:
                return ["BTCUSDT", "ETHUSDT", "SOLUSDT"]

    def set_favorites(self, symbols: List[str]) -> List[str]:
        clean = sorted({str(s).upper() for s in symbols if s})
        with self.transaction() as c:
            c.execute(
                """
                INSERT INTO watchlist_prefs (account_id, favorites_json) VALUES (?, ?)
                ON CONFLICT(account_id) DO UPDATE SET favorites_json = excluded.favorites_json
                """,
                (self.account_id, json.dumps(clean)),
            )
        return clean

    def verify_ledger_reconciliation(self) -> Dict[str, Any]:
        """Audit check: verifies that sum of ledger_entries equals current wallet_balance."""
        with self._lock:
            acc = self.get_account()
            row = self._conn.execute(
                "SELECT COALESCE(SUM(amount), 0.0) AS s, COUNT(*) AS n FROM ledger_entries WHERE account_id = ?",
                (self.account_id,),
            ).fetchone()
            ledger_sum = float(row["s"])
            wb = float(acc["wallet_balance"])
            diff = abs(ledger_sum - wb)
            return {
                "reconciled": diff < 1e-4,
                "wallet_balance": wb,
                "ledger_sum": round(ledger_sum, 8),
                "diff": round(diff, 8),
                "entry_count": int(row["n"]),
                "db_path": self.db_path,
                "schema_version": SCHEMA_VERSION,
            }
