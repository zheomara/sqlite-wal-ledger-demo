"""Thread-safe SQLite WAL database with versioned migrations and exact integer-cent accounting."""

from contextlib import contextmanager
from datetime import datetime
import os
import sqlite3
import threading
from typing import Dict, Iterator, List, Optional, Tuple

from .models import EntryState, LedgerEntry, LedgerSummary

SCHEMA_VERSION = 2


class LedgerDB:
    """
    Thread-safe SQLite store combining WAL concurrency, versioned schema migrations,
    parameterized state transitions, and integer-cent accounting.
    """

    def __init__(self, db_path: str = ":memory:") -> None:
        self._db_path = db_path
        self._is_memory = db_path == ":memory:"
        self._write_lock = threading.RLock()
        self._conn_lock = threading.Lock()
        self._mem_conn: Optional[sqlite3.Connection] = None
        self._thread_conns: Dict[int, sqlite3.Connection] = {}
        self._closed = False

        if not self._is_memory:
            parent = os.path.dirname(os.path.abspath(db_path))
            if parent:
                os.makedirs(parent, exist_ok=True)
        else:
            self._mem_conn = sqlite3.connect(":memory:", check_same_thread=False)
            self._mem_conn.row_factory = sqlite3.Row

        self._init_and_migrate()

    def _get_file_conn(self) -> sqlite3.Connection:
        tid = threading.get_ident()
        with self._conn_lock:
            if self._closed:
                raise RuntimeError("LedgerDB is closed.")
            conn = self._thread_conns.get(tid)
            if conn is None:
                # check_same_thread=False allows deterministic close() from the owner thread.
                conn = sqlite3.connect(self._db_path, timeout=30.0, check_same_thread=False)
                conn.row_factory = sqlite3.Row
                conn.execute("PRAGMA busy_timeout = 30000")
                conn.execute("PRAGMA synchronous = NORMAL")
                conn.execute("PRAGMA foreign_keys = ON")
                self._thread_conns[tid] = conn
            return conn

    @contextmanager
    def _get_connection(self, write: bool = True) -> Iterator[sqlite3.Connection]:
        if self._is_memory:
            with self._write_lock:
                if self._closed or self._mem_conn is None:
                    raise RuntimeError("In-memory LedgerDB connection is closed.")
                conn = self._mem_conn
                try:
                    yield conn
                    conn.commit()
                except Exception:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    raise
            return

        if write:
            with self._write_lock:
                conn = self._get_file_conn()
                try:
                    yield conn
                    conn.commit()
                except Exception:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    raise
        else:
            # Concurrent WAL readers execute without acquiring _write_lock.
            conn = self._get_file_conn()
            try:
                yield conn
            finally:
                if conn.in_transaction:
                    conn.rollback()

    def _init_and_migrate(self) -> None:
        with self._get_connection() as conn:
            if not self._is_memory:
                conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version INTEGER PRIMARY KEY,
                    description TEXT NOT NULL,
                    applied_at TEXT NOT NULL
                )
            """)
            cur = conn.cursor()
            cur.execute("SELECT COALESCE(MAX(version), 0) FROM schema_migrations")
            current_ver = int(cur.fetchone()[0] or 0)
            if current_ver < 1:
                self._apply_migration_v1(conn)
            if current_ver < 2:
                self._apply_migration_v2(conn)

    def _apply_migration_v1(self, conn: sqlite3.Connection) -> None:
        now = datetime.now().isoformat()
        conn.execute("""
            CREATE TABLE IF NOT EXISTS ledger_entries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source TEXT NOT NULL,
                external_id TEXT NOT NULL,
                title TEXT NOT NULL,
                amount_cents INTEGER NOT NULL DEFAULT 0,
                state TEXT NOT NULL DEFAULT 'pending',
                notes TEXT NOT NULL DEFAULT '',
                duration_seconds INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                resolved_at TEXT,
                UNIQUE(source, external_id)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS withdrawals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                gross_cents INTEGER NOT NULL,
                fee_percent REAL NOT NULL,
                fee_cents INTEGER NOT NULL,
                net_cents INTEGER NOT NULL,
                method TEXT NOT NULL DEFAULT 'Bank',
                withdrawn_at TEXT NOT NULL
            )
        """)
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, description, applied_at) VALUES (?, ?, ?)",
            (1, "Initial integer-cent ledger_entries and withdrawals schema", now),
        )

    def _apply_migration_v2(self, conn: sqlite3.Connection) -> None:
        now = datetime.now().isoformat()
        conn.execute("CREATE INDEX IF NOT EXISTS idx_ledger_state ON ledger_entries(state)")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ledger_source_state ON ledger_entries(source, state)"
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_ledger_created_at ON ledger_entries(created_at)")
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, description, applied_at) VALUES (?, ?, ?)",
            (2, "Add state, composite (source, state), and created_at indexes", now),
        )

    def upsert_entries_batch(self, entries: List[LedgerEntry]) -> int:
        """
        Upserts ledger entries in a single transaction, preserves existing non-empty notes,
        and hydrates `entry.db_id` in <=400-item chunks so SQLite parameter limits are respected.
        """
        if not entries:
            return 0

        now = datetime.now().isoformat()
        deduped: Dict[Tuple[str, str], LedgerEntry] = {}
        for item in entries:
            key = (item.source, item.external_id)
            prev = deduped.get(key)
            if prev is not None and prev.notes and not item.notes:
                item.notes = prev.notes
            deduped[key] = item

        params = [
            (
                e.source,
                e.external_id,
                e.title,
                int(e.amount_cents),
                e.state.value if isinstance(e.state, EntryState) else str(e.state),
                e.notes or "",
                max(0, int(e.duration_seconds)),
                e.created_at or now,
                e.resolved_at,
            )
            for e in deduped.values()
        ]

        with self._get_connection() as conn:
            cur = conn.cursor()
            cur.executemany(
                """
                INSERT INTO ledger_entries (
                    source, external_id, title, amount_cents, state,
                    notes, duration_seconds, created_at, resolved_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source, external_id) DO UPDATE SET
                    title = excluded.title,
                    amount_cents = excluded.amount_cents,
                    notes = COALESCE(NULLIF(excluded.notes, ''), ledger_entries.notes)
                """,
                params,
            )

            # Group external IDs by source and query in <= 400-item chunks to hydrate db_id.
            by_source: Dict[str, List[str]] = {}
            for src, ext_id in deduped:
                by_source.setdefault(src, []).append(ext_id)

            id_map: Dict[Tuple[str, str], int] = {}
            chunk_size = 400
            for src, ext_ids in by_source.items():
                for i in range(0, len(ext_ids), chunk_size):
                    chunk = ext_ids[i : i + chunk_size]
                    placeholders = ",".join("?" for _ in chunk)
                    cur.execute(
                        f"SELECT id, external_id FROM ledger_entries WHERE source = ? AND external_id IN ({placeholders})",
                        [src, *chunk],
                    )
                    for row in cur.fetchall():
                        id_map[(src, row["external_id"])] = int(row["id"])

            for e in entries:
                e.db_id = id_map.get((e.source, e.external_id))

        return len(params)

    def transition_state(
        self,
        entry_id: int,
        new_state: EntryState,
        duration_seconds: Optional[int] = None,
    ) -> bool:
        """Atomically transitions an entry state using strictly parameterized SQL."""
        now = datetime.now().isoformat()
        state_val = new_state.value if isinstance(new_state, EntryState) else str(new_state)
        dur_val = max(0, int(duration_seconds)) if duration_seconds is not None else None

        with self._get_connection() as conn:
            cur = conn.cursor()
            cur.execute(
                """
                UPDATE ledger_entries
                SET state = ?,
                    resolved_at = CASE
                        WHEN ? IN ('approved', 'rejected', 'paid') THEN COALESCE(resolved_at, ?)
                        ELSE resolved_at
                    END,
                    duration_seconds = CASE
                        WHEN ? IS NOT NULL THEN ?
                        ELSE duration_seconds
                    END
                WHERE id = ?
                """,
                (state_val, state_val, now, dur_val, dur_val if dur_val is not None else 0, int(entry_id)),
            )
            return cur.rowcount > 0

    def record_withdrawal_cents(
        self,
        gross_cents: int,
        fee_percent: float = 8.0,
        method: str = "Bank",
    ) -> int:
        """Records a withdrawal in integer cents after validating gross > 0 and clamping fee %."""
        gross = int(gross_cents)
        if gross <= 0:
            raise ValueError("Withdrawal amount must be positive")

        clamped_pct = max(0.0, min(100.0, float(fee_percent)))
        fee_cents = int(round(gross * (clamped_pct / 100.0)))
        net_cents = gross - fee_cents
        now = datetime.now().isoformat()

        with self._get_connection() as conn:
            cur = conn.cursor()
            cur.execute(
                """
                INSERT INTO withdrawals (gross_cents, fee_percent, fee_cents, net_cents, method, withdrawn_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (gross, clamped_pct, fee_cents, net_cents, str(method or "Bank"), now),
            )
            return int(cur.lastrowid)

    def get_summary(self, fee_percent: float = 8.0) -> LedgerSummary:
        """Computes exact integer-cent ledger totals, excluding 0-cent entries from payout averages."""
        fee_rate = max(0.0, min(1.0, float(fee_percent) / 100.0))
        with self._get_connection(write=False) as conn:
            cur = conn.cursor()
            cur.execute("""
                SELECT
                    COUNT(*) AS total_entries,
                    COALESCE(SUM(CASE WHEN state IN ('approved', 'paid') THEN amount_cents ELSE 0 END), 0) AS approved_gross,
                    COALESCE(SUM(CASE WHEN state = 'pending' THEN amount_cents ELSE 0 END), 0) AS pending_gross,
                    AVG(CASE WHEN amount_cents > 0 THEN amount_cents END) AS avg_pos_cents
                FROM ledger_entries
            """)
            row = cur.fetchone()
            approved_gross = int(row["approved_gross"] or 0)
            pending_gross = int(row["pending_gross"] or 0)
            total_entries = int(row["total_entries"] or 0)
            avg_pos = int(round(row["avg_pos_cents"])) if row["avg_pos_cents"] is not None else 0

            cur.execute("SELECT COALESCE(SUM(net_cents), 0) AS total_withdrawn FROM withdrawals")
            withdrawn_net = int(cur.fetchone()["total_withdrawn"] or 0)

        approved_fee = int(round(approved_gross * fee_rate))
        approved_net = approved_gross - approved_fee
        withdrawable = max(0, approved_net - withdrawn_net)

        return LedgerSummary(
            approved_gross_cents=approved_gross,
            approved_net_cents=approved_net,
            pending_gross_cents=pending_gross,
            withdrawn_net_cents=withdrawn_net,
            withdrawable_cents=withdrawable,
            avg_positive_payout_cents=avg_pos,
            total_entries=total_entries,
        )

    def get_entry_by_id(self, entry_id: int) -> Optional[LedgerEntry]:
        with self._get_connection(write=False) as conn:
            cur = conn.cursor()
            cur.execute("SELECT * FROM ledger_entries WHERE id = ?", (int(entry_id),))
            row = cur.fetchone()
            if not row:
                return None
            return LedgerEntry(
                db_id=int(row["id"]),
                source=row["source"],
                external_id=row["external_id"],
                title=row["title"],
                amount_cents=int(row["amount_cents"]),
                state=EntryState(row["state"]),
                notes=row["notes"],
                duration_seconds=int(row["duration_seconds"]),
                created_at=row["created_at"],
                resolved_at=row["resolved_at"],
            )

    def close(self) -> None:
        with self._write_lock:
            with self._conn_lock:
                self._closed = True
                if self._mem_conn is not None:
                    try:
                        self._mem_conn.close()
                    except Exception:
                        pass
                    self._mem_conn = None
                for conn in list(self._thread_conns.values()):
                    try:
                        conn.close()
                    except Exception:
                        pass
                self._thread_conns.clear()
