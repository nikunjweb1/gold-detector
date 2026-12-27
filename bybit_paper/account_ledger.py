"""
Persistent SQLite (WAL) Paper Trading Account & Double-Entry Audit Ledger.

Guarantees:
  - Full persistence across browser refreshes, crashes, and server restarts.
  - Strict separation from any real-money credentials or live execution code.
  - Atomic transactions with idempotency keys preventing duplicate executions,
    duplicate funding payments, or inconsistent balance mutations.
  - Full audit trail in `ledger_entries` that strictly reconciles with `wallet_balance`.
"""

import json
import os
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Dict, List, Optional

from bybit_paper.risk_math import DEFAULT_MAKER_FEE, DEFAULT_TAKER_FEE

DEFAULT_DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_ledger.db")
DEFAULT_ACCOUNT_ID = "paper_main"
DEFAULT_INITIAL_BALANCE = 100_000.0


def _now_ms() -> int:
    return int(time.time() * 1000)


class PaperAccountLedger:
    def __init__(self, db_path: str = DEFAULT_DB_PATH, account_id: str = DEFAULT_ACCOUNT_ID):
        self.db_path = db_path
        self.account_id = account_id
        self._lock = threading.RLock()
        os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._conn.execute("PRAGMA foreign_keys=ON;")
        self._init_schema()
        self.ensure_account()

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
                    strategy_key TEXT DEFAULT 'MANUAL',
                    entry_reason TEXT DEFAULT '',
                    open_ts_ms INTEGER NOT NULL,
                    updated_ts_ms INTEGER NOT NULL,
                    PRIMARY KEY (account_id, symbol)
                );

                CREATE TABLE IF NOT EXISTS orders (
                    order_id TEXT PRIMARY KEY,
                    client_order_id TEXT,
                    account_id TEXT NOT NULL,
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
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    qty REAL NOT NULL,
                    mark_price REAL NOT NULL,
                    funding_rate REAL NOT NULL,
                    payment_usd REAL NOT NULL,           -- + received, - paid
                    funding_ts_ms INTEGER NOT NULL,
                    created_ts_ms INTEGER NOT NULL,
                    UNIQUE(account_id, symbol, funding_ts_ms)
                );
                CREATE INDEX IF NOT EXISTS idx_funding_acct_ts ON funding_payments(account_id, funding_ts_ms DESC);

                CREATE TABLE IF NOT EXISTS ledger_entries (
                    entry_id TEXT PRIMARY KEY,
                    idempotency_key TEXT UNIQUE,
                    account_id TEXT NOT NULL,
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
            """)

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
    ) -> str:
        eid = f"led_{uuid.uuid4().hex[:14]}"
        ts = ts_ms or _now_ms()
        c.execute(
            """
            INSERT INTO ledger_entries (
                entry_id, idempotency_key, account_id, kind, symbol,
                ref_id, amount, balance_after, note, ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (eid, idempotency_key, self.account_id, kind, symbol, ref_id, round(amount, 8), round(balance_after, 8), note, ts),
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
        bal = float(initial_balance)
        if bal <= 0:
            raise ValueError("Initial balance must be positive.")
        with self.transaction() as c:
            now = _now_ms()
            for tbl in ("positions", "orders", "executions", "funding_payments", "ledger_entries", "equity_snapshots", "journal_entries"):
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

    # --- Query Helpers ---

    def get_positions(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM positions WHERE account_id = ? AND qty > 0 ORDER BY open_ts_ms DESC",
                (self.account_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_position(self, symbol: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM positions WHERE account_id = ? AND symbol = ?",
                (self.account_id, symbol.upper()),
            ).fetchone()
            return dict(row) if row else None

    def get_open_orders(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            if symbol:
                rows = self._conn.execute(
                    """
                    SELECT * FROM orders
                    WHERE account_id = ? AND symbol = ?
                      AND status IN ('NEW', 'UNTRIGGERED', 'PARTIALLY_FILLED')
                    ORDER BY created_ts_ms DESC
                    """,
                    (self.account_id, symbol.upper()),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT * FROM orders
                    WHERE account_id = ?
                      AND status IN ('NEW', 'UNTRIGGERED', 'PARTIALLY_FILLED')
                    ORDER BY created_ts_ms DESC
                    """,
                    (self.account_id,),
                ).fetchall()
            return [dict(r) for r in rows]

    def get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM orders WHERE account_id = ? AND order_id = ?",
                (self.account_id, order_id),
            ).fetchone()
            return dict(row) if row else None

    def get_order_history(self, limit: int = 200) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM orders WHERE account_id = ? ORDER BY updated_ts_ms DESC LIMIT ?",
                (self.account_id, int(limit)),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_executions(self, limit: int = 300) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM executions WHERE account_id = ? ORDER BY ts_ms DESC LIMIT ?",
                (self.account_id, int(limit)),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_funding_history(self, limit: int = 200) -> List[Dict[str, Any]]:
        with self._lock:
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

    def get_equity_snapshots(self, limit: int = 2000) -> List[Dict[str, Any]]:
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
                journal_id, account_id, symbol, side, strategy_key,
                qty, entry_price, exit_price, gross_pnl, fees, funding, net_pnl,
                r_multiple, entry_reason, exit_reason, notes, mistakes,
                screenshot_data, open_ts_ms, close_ts_ms, updated_ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                jid, self.account_id, entry["symbol"], entry["side"],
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

    def get_journal_entries(self, limit: int = 300) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM journal_entries WHERE account_id = ? ORDER BY close_ts_ms DESC LIMIT ?",
                (self.account_id, int(limit)),
            ).fetchall()
            return [dict(r) for r in rows]

    def update_journal_entry(self, journal_id: str, updates: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        allowed = ("strategy_key", "entry_reason", "exit_reason", "notes", "mistakes", "screenshot_data")
        sets = []
        vals = []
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

    # --- Strategy Forward-Test Bot Configs ---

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
                    enabled = excluded.enabled,
                    tf_min = excluded.tf_min,
                    risk_pct = excluded.risk_pct,
                    leverage = excluded.leverage,
                    margin_mode = excluded.margin_mode,
                    sl_mult = excluded.sl_mult,
                    tp_mult = excluded.tp_mult,
                    vol_mult = excluded.vol_mult,
                    cooldown = excluded.cooldown,
                    use_trail = excluded.use_trail,
                    direction = excluded.direction,
                    sig_thresh = excluded.sig_thresh,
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
                    """
                    UPDATE strategy_bots
                    SET last_bar_ts = ?, last_exit_bar_ts = ?, signals_count = signals_count + ?, updated_ts_ms = ?
                    WHERE bot_id = ?
                    """,
                    (int(last_bar_ts), int(exit_bar_ts), int(inc_signals), _now_ms(), bot_id),
                )
            else:
                c.execute(
                    """
                    UPDATE strategy_bots
                    SET last_bar_ts = ?, signals_count = signals_count + ?, updated_ts_ms = ?
                    WHERE bot_id = ?
                    """,
                    (int(last_bar_ts), int(inc_signals), _now_ms(), bot_id),
                )

    def delete_strategy_bot(self, bot_id: str) -> bool:
        with self.transaction() as c:
            cur = c.execute("DELETE FROM strategy_bots WHERE account_id = ? AND bot_id = ?", (self.account_id, bot_id))
            return cur.rowcount > 0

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
            }
