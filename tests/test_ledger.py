"""Unit and concurrency tests for LedgerDB WAL, schema migrations, and integer-cent accounting."""

import os
import sqlite3
import sys
import tempfile
import threading
import unittest

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from ledger import EntryState, LedgerDB, LedgerEntry, SCHEMA_VERSION


class TestLedgerDB(unittest.TestCase):

    def test_migrations_indexes_and_idempotent_wal_reopen(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "wal_test.db")
            db1 = LedgerDB(db_path)
            db1.upsert_entries_batch([
                LedgerEntry(source="rw", external_id="t1", title="Initial", amount_cents=50)
            ])
            db1.close()

            # Reopening an existing migrated WAL DB must stay idempotent cleanly
            db2 = LedgerDB(db_path)
            conn = sqlite3.connect(db_path)
            try:
                mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
                versions = [
                    r[0] for r in conn.execute("SELECT version FROM schema_migrations ORDER BY version").fetchall()
                ]
                idx_names = {r[1] for r in conn.execute("PRAGMA index_list('ledger_entries')").fetchall()}
            finally:
                conn.close()
                db2.close()

            self.assertEqual(str(mode).lower(), "wal")
            self.assertEqual(versions, list(range(1, SCHEMA_VERSION + 1)))
            self.assertTrue(
                {"idx_ledger_state", "idx_ledger_source_state", "idx_ledger_created_at"}.issubset(idx_names)
            )

    def test_batch_upsert_preserves_notes_and_hydrates_600_entries(self):
        db = LedgerDB(":memory:")
        try:
            entries = [
                LedgerEntry(
                    source="feed_a" if i % 2 == 0 else "feed_b",
                    external_id=f"ext_{i}",
                    title=f"Job {i}",
                    amount_cents=25,
                    notes=f"keep_notes_{i}" if i == 0 else "",
                )
                for i in range(600)
            ]
            written = db.upsert_entries_batch(entries)
            self.assertEqual(written, 600)
            self.assertTrue(all(e.db_id is not None for e in entries))

            # Re-upsert first entry with empty notes -> existing non-empty notes must be preserved
            updated = LedgerEntry(
                source="feed_a",
                external_id="ext_0",
                title="Job 0 Renamed",
                amount_cents=35,
                notes="",
            )
            db.upsert_entries_batch([updated])
            fetched = db.get_entry_by_id(entries[0].db_id)  # type: ignore[arg-type]
            self.assertIsNotNone(fetched)
            self.assertEqual(fetched.title, "Job 0 Renamed")  # type: ignore[union-attr]
            self.assertEqual(fetched.amount_cents, 35)  # type: ignore[union-attr]
            self.assertEqual(fetched.notes, "keep_notes_0")  # type: ignore[union-attr]
        finally:
            db.close()

    def test_withdrawals_validation_clamping_and_summary_excludes_zero_payouts(self):
        db = LedgerDB(":memory:")
        try:
            e_zero = LedgerEntry(source="rw", external_id="z0", title="Zero", amount_cents=0)
            e_paid = LedgerEntry(source="rw", external_id="p100", title="Paid", amount_cents=100)
            e_pend = LedgerEntry(source="rw", external_id="p40", title="Pending", amount_cents=40)
            db.upsert_entries_batch([e_zero, e_paid, e_pend])

            self.assertTrue(db.transition_state(e_paid.db_id, EntryState.APPROVED, duration_seconds=90))  # type: ignore[arg-type]

            with self.assertRaises(ValueError):
                db.record_withdrawal_cents(0)
            with self.assertRaises(ValueError):
                db.record_withdrawal_cents(-50)

            wid = db.record_withdrawal_cents(100, fee_percent=150.0, method="Payoneer")
            self.assertGreater(wid, 0)
            summary = db.get_summary(fee_percent=8.0)
            self.assertEqual(summary.approved_gross_cents, 100)
            self.assertEqual(summary.approved_net_cents, 92)
            self.assertEqual(summary.pending_gross_cents, 40)
            self.assertEqual(summary.withdrawn_net_cents, 0)  # fee clamped to 100% -> 0 net withdrawn
            self.assertEqual(summary.withdrawable_cents, 92)
            # Average over positive payouts only: (100 + 40) / 2 = 70, NOT (0 + 100 + 40) / 3 = 47
            self.assertEqual(summary.avg_positive_payout_cents, 70)
        finally:
            db.close()

    def test_multithreaded_file_wal_concurrency_zero_errors(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "concurrent.db")
            db = LedgerDB(db_path)
            errors = []
            err_lock = threading.Lock()
            barrier = threading.Barrier(8)

            def _writer(wid: int) -> None:
                try:
                    barrier.wait(timeout=5.0)
                    for i in range(50):
                        entry = LedgerEntry(
                            source=f"worker_{wid}",
                            external_id=f"item_{i}",
                            title=f"Worker {wid} Item {i}",
                            amount_cents=10,
                        )
                        db.upsert_entries_batch([entry])
                        self.assertIsNotNone(entry.db_id)
                        db.transition_state(entry.db_id, EntryState.APPROVED, duration_seconds=30)  # type: ignore[arg-type]
                except Exception as exc:
                    with err_lock:
                        errors.append(exc)

            def _reader() -> None:
                try:
                    barrier.wait(timeout=5.0)
                    for _ in range(50):
                        _ = db.get_summary(fee_percent=10.0)
                except Exception as exc:
                    with err_lock:
                        errors.append(exc)

            threads = [threading.Thread(target=_writer, args=(w,)) for w in range(4)] + [
                threading.Thread(target=_reader) for _ in range(4)
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=20.0)

            summary = db.get_summary(fee_percent=10.0)
            db.close()

            self.assertEqual(errors, [])
            self.assertEqual(summary.total_entries, 200)
            self.assertEqual(summary.approved_gross_cents, 2000)
            self.assertEqual(summary.approved_net_cents, 1800)


if __name__ == "__main__":
    unittest.main()
