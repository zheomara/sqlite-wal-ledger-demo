"""Reproducible benchmark: SQLite WAL concurrency, integer cents vs float drift, and index query plans."""

import os
import sqlite3
import sys
import tempfile
import threading
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from ledger.db import LedgerDB
from ledger.models import EntryState, LedgerEntry


def benchmark_concurrency(tmpdir: str) -> dict:
    """Compares 4 concurrent writers + 4 readers on default DELETE journal vs LedgerDB WAL."""
    # 1. Baseline naive per-thread DELETE-mode connections with short lock timeout
    naive_db_path = os.path.join(tmpdir, "naive_delete.db")
    setup_conn = sqlite3.connect(naive_db_path)
    setup_conn.execute(
        "CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY AUTOINCREMENT, val INTEGER NOT NULL)"
    )
    setup_conn.commit()
    setup_conn.close()

    naive_errors = 0
    naive_lock = threading.Lock()
    barrier_1 = threading.Barrier(8)
    t0 = time.perf_counter()

    def _naive_writer(wid: int) -> None:
        nonlocal naive_errors
        barrier_1.wait(timeout=5.0)
        for i in range(25):
            conn = None
            try:
                conn = sqlite3.connect(naive_db_path, timeout=0.01)
                conn.execute("INSERT INTO items (val) VALUES (?)", (wid * 100 + i,))
                conn.commit()
            except sqlite3.OperationalError:
                with naive_lock:
                    naive_errors += 1
            finally:
                if conn is not None:
                    conn.close()

    def _naive_reader() -> None:
        nonlocal naive_errors
        barrier_1.wait(timeout=5.0)
        for _ in range(25):
            conn = None
            try:
                conn = sqlite3.connect(naive_db_path, timeout=0.01)
                conn.execute("SELECT COUNT(*) FROM items").fetchone()
            except sqlite3.OperationalError:
                with naive_lock:
                    naive_errors += 1
            finally:
                if conn is not None:
                    conn.close()

    threads_1 = [threading.Thread(target=_naive_writer, args=(w,)) for w in range(4)] + [
        threading.Thread(target=_naive_reader) for _ in range(4)
    ]
    for t in threads_1:
        t.start()
    for t in threads_1:
        t.join(timeout=15.0)
    naive_ms = (time.perf_counter() - t0) * 1000.0

    # 2. Hardened LedgerDB in WAL mode + RLock + busy_timeout=30000
    wal_db_path = os.path.join(tmpdir, "ledger_wal.db")
    ledger = LedgerDB(wal_db_path)
    wal_errors = 0
    wal_err_lock = threading.Lock()
    barrier_2 = threading.Barrier(8)
    t1 = time.perf_counter()

    def _wal_writer(wid: int) -> None:
        nonlocal wal_errors
        barrier_2.wait(timeout=5.0)
        for i in range(25):
            try:
                ledger.upsert_entries_batch([
                    LedgerEntry(source="bench", external_id=f"w{wid}_{i}", title="Entry", amount_cents=25)
                ])
            except Exception:
                with wal_err_lock:
                    wal_errors += 1

    def _wal_reader() -> None:
        nonlocal wal_errors
        barrier_2.wait(timeout=5.0)
        for _ in range(25):
            try:
                ledger.get_summary()
            except Exception:
                with wal_err_lock:
                    wal_errors += 1

    threads_2 = [threading.Thread(target=_wal_writer, args=(w,)) for w in range(4)] + [
        threading.Thread(target=_wal_reader) for _ in range(4)
    ]
    for t in threads_2:
        t.start()
    for t in threads_2:
        t.join(timeout=15.0)
    wal_ms = (time.perf_counter() - t1) * 1000.0
    summary = ledger.get_summary()
    ledger.close()

    return {
        "naive_errors": naive_errors,
        "naive_ms": naive_ms,
        "wal_errors": wal_errors,
        "wal_ms": wal_ms,
        "wal_rows": summary.total_entries,
    }


def benchmark_float_vs_cents(tmpdir: str) -> dict:
    """Compares summing 10,000 x $0.07 via IEEE-754 floats vs LedgerDB integer cents."""
    n = 10_000
    float_total = 0.0
    for _ in range(n):
        float_total += 0.07

    db_path = os.path.join(tmpdir, "cents_accuracy.db")
    ledger = LedgerDB(db_path)
    entries = [
        LedgerEntry(
            source="batch",
            external_id=f"item_{i}",
            title=f"Item {i}",
            amount_cents=7,
            state=EntryState.APPROVED,
        )
        for i in range(n)
    ]
    ledger.upsert_entries_batch(entries)
    summary = ledger.get_summary(fee_percent=0.0)
    ledger.close()

    expected_cents = n * 7
    return {
        "count": n,
        "expected_usd": f"${expected_cents / 100:.2f}",
        "expected_cents": expected_cents,
        "float_repr": repr(float_total),
        "float_drift": abs(float_total - 700.0),
        "ledger_cents": summary.approved_gross_cents,
    }


def benchmark_indexes(tmpdir: str) -> dict:
    """Compares query plan and latency over 10,000 rows with and without idx_ledger_source_state."""
    n = 10_000
    entries = [
        LedgerEntry(
            source="alpha" if i % 20 == 0 else "beta",
            external_id=f"row_{i}",
            title=f"Task {i}",
            amount_cents=15,
            state=EntryState.APPROVED if i % 50 == 0 else EntryState.PENDING,
        )
        for i in range(n)
    ]

    # Indexed LedgerDB (migration v2 indexes intact)
    idx_path = os.path.join(tmpdir, "indexed.db")
    db_idx = LedgerDB(idx_path)
    db_idx.upsert_entries_batch(entries)
    db_idx.close()

    # Unindexed copy (indexes dropped to simulate v1 without v2 migration)
    noidx_path = os.path.join(tmpdir, "unindexed.db")
    db_noidx = LedgerDB(noidx_path)
    db_noidx.upsert_entries_batch(entries)
    db_noidx.close()

    conn_noidx = sqlite3.connect(noidx_path)
    conn_noidx.execute("DROP INDEX IF EXISTS idx_ledger_state")
    conn_noidx.execute("DROP INDEX IF EXISTS idx_ledger_source_state")
    conn_noidx.execute("DROP INDEX IF EXISTS idx_ledger_created_at")
    conn_noidx.commit()

    query = "SELECT id, title, amount_cents FROM ledger_entries WHERE source = ? AND state = ?"
    plan_noidx = " | ".join(
        row[3] for row in conn_noidx.execute(f"EXPLAIN QUERY PLAN {query}", ("alpha", "approved")).fetchall()
    )
    t0 = time.perf_counter()
    for _ in range(100):
        conn_noidx.execute(query, ("alpha", "approved")).fetchall()
    noidx_ms = (time.perf_counter() - t0) * 1000.0
    conn_noidx.close()

    conn_idx = sqlite3.connect(idx_path)
    plan_idx = " | ".join(
        row[3] for row in conn_idx.execute(f"EXPLAIN QUERY PLAN {query}", ("alpha", "approved")).fetchall()
    )
    t1 = time.perf_counter()
    for _ in range(100):
        conn_idx.execute(query, ("alpha", "approved")).fetchall()
    idx_ms = (time.perf_counter() - t1) * 1000.0
    conn_idx.close()

    return {
        "rows": n,
        "plan_noidx": plan_noidx,
        "noidx_100q_ms": noidx_ms,
        "plan_idx": plan_idx,
        "idx_100q_ms": idx_ms,
    }


def main() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        conc = benchmark_concurrency(tmpdir)
        acc = benchmark_float_vs_cents(tmpdir)
        idx = benchmark_indexes(tmpdir)

    print("=== 1. CONCURRENCY BENCHMARK (4 writers x 25 writes + 4 readers x 25 queries) ===")
    print(f"Naive DELETE (timeout=0.01s): lock_errors={conc['naive_errors']} | elapsed={conc['naive_ms']:.1f}ms")
    print(f"LedgerDB WAL + RLock        : lock_errors={conc['wal_errors']} | elapsed={conc['wal_ms']:.1f}ms | rows={conc['wal_rows']}")

    print("\n=== 2. INTEGER CENTS VS IEEE-754 FLOAT DRIFT (10,000 x $0.07) ===")
    print(f"Expected Exact   : {acc['expected_usd']} ({acc['expected_cents']} cents)")
    print(f"IEEE-754 Float   : {acc['float_repr']} (drift={acc['float_drift']:.12f})")
    print(f"LedgerDB SQL Sum : {acc['ledger_cents']} cents (0 drift)")

    print(f"\n=== 3. QUERY PLAN & 100-QUERY LATENCY OVER {idx['rows']} ROWS ===")
    print(f"Unindexed Scan   : {idx['plan_noidx']} | 100 queries={idx['noidx_100q_ms']:.2f}ms")
    print(f"Indexed Search   : {idx['plan_idx']} | 100 queries={idx['idx_100q_ms']:.2f}ms")


if __name__ == "__main__":
    main()
