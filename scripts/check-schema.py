"""Executable storage invariants; uses a disposable SQLite WAL file only."""
import re
import sqlite3
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "spec/v1/schema"
DDL = (ROOT / "sqlite.sql").read_text()


class StorageContract(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.a, self.b = (sqlite3.connect(Path(tmp.name) / "db", isolation_level=None)
                          for _ in range(2))
        for db in (self.a, self.b):
            self.addCleanup(db.close)
            db.executescript("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=20;")
        self.a.executescript(DDL)

    def test_columns_match_postgres(self):
        postgres = (ROOT / "postgres.sql").read_text()
        tables = re.findall(r"CREATE TABLE IF NOT EXISTS (\w+) \(", postgres)
        self.assertEqual(set(tables), {r[0] for r in self.a.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")})
        for table in tables:
            cols = postgres.split(f"EXISTS {table} (", 1)[1].split("\n);", 1)[0]
            self.assertEqual(re.findall(r"^    ([a-z_]+) ", cols, re.MULTILINE),
                             [r[1] for r in self.a.execute(f"PRAGMA table_info({table})")])

    def test_constraints_and_claim_order(self):
        insert = """INSERT INTO jobloom_jobs
                    (id,job_type,run_at,created_at,updated_at,dedup_key)
                    VALUES (?,'t',?,0,0,?)"""
        self.a.execute(insert, ("a", 0, "k"))
        for row in [(None, 0, None), ("b", 0, "k"), ("b", "bad", None), ("b", 0, "")]:
            with self.assertRaises(sqlite3.IntegrityError):
                self.a.execute(insert, row)
        with self.assertRaises(sqlite3.IntegrityError):
            self.a.execute("UPDATE jobloom_jobs SET status='running'")
        plan = self.a.execute("""EXPLAIN QUERY PLAN SELECT id FROM jobloom_jobs
            WHERE queue=? AND status IN ('pending','retry_wait') AND run_at<=?
            ORDER BY priority DESC,run_at,id LIMIT 5""", ("default", 10)).fetchall()
        self.assertNotIn("TEMP B-TREE", str(plan))

    def test_schedule_occurrence(self):
        for cron, interval in [(None, None), ("* * * * *", 1), (None, 0)]:
            with self.assertRaises(sqlite3.IntegrityError):
                self.a.execute("""INSERT INTO jobloom_schedules
                    (id,name,cron_expr,interval_seconds,updated_at) VALUES ('s','s',?,?,0)""",
                               (cron, interval))
        self.a.execute("""INSERT INTO jobloom_schedules
            (id,name,interval_seconds,updated_at) VALUES ('s','s',10,0)""")
        insert = """INSERT INTO jobloom_schedule_runs
              (id,schedule_id,trigger_source,scheduled_for,instance_id,started_at,locked_until)
              VALUES (?,'s','schedule',10,'worker',10,30)"""
        self.a.execute(insert, ("a",))
        with self.assertRaises(sqlite3.IntegrityError):
            self.b.execute(insert, ("b",))

    def test_snapshot_must_restart(self):
        self.a.execute("BEGIN")
        self.a.execute("SELECT * FROM jobloom_jobs").fetchall()
        self.b.execute("""INSERT INTO jobloom_jobs (id,job_type,run_at,created_at,updated_at)
                          VALUES ('j','t',0,0,0)""")
        with self.assertRaisesRegex(sqlite3.OperationalError, "locked") as err:
            self.a.execute("UPDATE jobloom_jobs SET priority=10")
        if hasattr(err.exception, "sqlite_errorname"):
            self.assertEqual(err.exception.sqlite_errorname, "SQLITE_BUSY_SNAPSHOT")
        self.a.rollback()
        self.a.execute("BEGIN IMMEDIATE")
        with self.assertRaisesRegex(sqlite3.OperationalError, "locked"):
            self.b.execute("BEGIN IMMEDIATE")
        self.assertEqual(self.a.execute("UPDATE jobloom_jobs SET priority=10").rowcount, 1)


if __name__ == "__main__":
    unittest.main()
