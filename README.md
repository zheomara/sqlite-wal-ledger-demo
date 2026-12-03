# Thread-Safe SQLite WAL Ledger, Schema Migrations, and Integer-Cent Accounting in Python

A zero-dependency (Python standard library only) reference implementation and benchmark showing how to eliminate `sqlite3.OperationalError: database is locked`, stop closing-time WAL checkpoint stalls on Windows, protect floating-point financial totals from drift, and speed up filtered queries with versioned composite indexes.

---

## Why This Pattern Exists

Python desktop apps and background workers often start with `sqlite3.connect(path)` and float prices (`0.07`), then run into four compounding failures in production:

1. **`database is locked` under concurrent reads/writes:** Default `DELETE` rollback journal mode blocks readers during commits and fails quickly when background workers overlap.
2. **Per-query open/close WAL churn:** Opening and closing a brand-new `sqlite3.Connection` on every call repeatedly forces `PRAGMA` setup and triggers SQLite WAL checkpointing on Windows when the last handle closes. Reusing per-thread persistent connections (`_thread_conns`) while serializing writes via `threading.RLock` lets WAL readers query concurrently without blocking or hammering the filesystem.
3. **Float accumulation drift & unvalidated math:** Summing decimal floats introduces IEEE-754 drift, and computing averages across `0`-cent placeholders distorts real payout metrics.
4. **Ad-hoc schema edits:** Mutating tables without a monotonic `schema_migrations` ledger breaks upgrades across existing user databases.

```mermaid
flowchart LR
    W["Concurrent Writers"] -->|"RLock (_write_lock)"| FC["Per-Thread Persistent Connection"]
    R["Concurrent Readers"] -->|"No Write Lock (WAL Snapshot)"| FC
    FC -->|"WAL Mode + busy_timeout=30000"| DB["SQLite (.db / -wal / -shm)"]
    DB -->|"EXPLAIN QUERY PLAN"| IDX["idx_ledger_source_state (source, state)"]
```

---

## Repository Structure

```text
sqlite_wal_ledger_demo/
├── ledger/
│   ├── __init__.py          # Public exports (EntryState, LedgerEntry, LedgerSummary, LedgerDB)
│   ├── models.py            # State enum and exact integer-cent dataclasses
│   └── db.py                # Thread-safe WAL LedgerDB, migrations v1/v2, batch hydration
├── tests/
│   └── test_ledger.py       # Concurrency, migrations, chunked upserts, accounting unit tests
├── benchmark_sqlite_wal.py  # 3-part reproducible stress, drift, and query-plan benchmark
├── .github/workflows/ci.yml # Cross-platform Python 3.10–3.13 CI
├── LICENSE
└── .gitignore
```

---

## Quickstart

Requires **Python 3.10+** (tested on Python 3.14.5). Uses only Python's standard library (`sqlite3`, `threading`, `dataclasses`, `unittest`).

```bash
# Run from the repository root:

# 1. Run unit and multi-threaded concurrency tests
py -u -m unittest discover -s tests -p "test_*.py" -v

# 2. Run 3-part concurrency, float-drift, and index query-plan benchmark
py -u benchmark_sqlite_wal.py
```

*(On Linux/macOS, substitute `python3` for `py`.)*

---

## Measured Benchmark Results

Observed output from `py -u benchmark_sqlite_wal.py`:

### 1. Concurrency Stress (4 Writers × 25 Writes + 4 Readers × 25 Queries)

| Configuration | Lock Errors (`OperationalError`) | Total Elapsed | Rows Persisted |
| :--- | :---: | :---: | :---: |
| Naive per-call `DELETE` (`timeout=0.01s`) | **118** | 5133.1 ms | Partial (failed writes dropped) |
| `LedgerDB` (WAL + per-thread pool + `_write_lock`) | **0** | **90.1 ms** | **100 / 100** |

### 2. Integer Cents vs. IEEE-754 Float Drift (10,000 × `$0.07`)

| Representation | Value | Drift vs. `$700.00` |
| :--- | :---: | :---: |
| Expected Exact | `$700.00` (`70000` cents) | `0` |
| Python `float` accumulation | `700.000000000091` | `0.000000000091` |
| `LedgerDB` SQL `SUM(amount_cents)` | `70000` cents | **0** |

### 3. Query Plan & 100-Query Latency Over 10,000 Rows (`WHERE source = ? AND state = ?`)

| Schema State | SQLite `EXPLAIN QUERY PLAN` | 100 Queries Elapsed |
| :--- | :--- | :---: |
| Without v2 secondary indexes | `SEARCH ledger_entries USING INDEX sqlite_autoindex_ledger_entries_1 (source=?)` | 107.45 ms |
| With v2 composite index (`idx_ledger_source_state`) | `SEARCH ledger_entries USING INDEX idx_ledger_source_state (source=? AND state=?)` | **45.27 ms** |

*(Without `idx_ledger_source_state`, SQLite can only use the leading `source` column of the `UNIQUE(source, external_id)` autoindex and must scan all matching rows for `state`; adding the composite `(source, state)` index cuts query latency by more than half.)*

---

## License

MIT — see [LICENSE](LICENSE).
