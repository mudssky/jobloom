"""Executable storage invariants; uses a disposable SQLite WAL file only."""
import re
import sqlite3
import tempfile
import unittest
from pathlib import Path

from contract_catalog import revisions

ROOT = Path(__file__).resolve().parents[1] / "spec/v1/schema"
CATALOG = revisions(ROOT)


class RevisionCatalog(unittest.TestCase):
    def test_missing_dialect_or_gap(self):
        with tempfile.TemporaryDirectory() as tmp:
            schema = Path(tmp)
            for name in ("sqlite.sql", "postgres.sql", "sqlite_0003.sql", "postgres_0003.sql"):
                (schema / name).touch()
            with self.assertRaises(ValueError):
                revisions(schema)
            (schema / "sqlite_0002.sql").touch()
            with self.assertRaises(ValueError):
                revisions(schema)
            (schema / "postgres_0002.sql").touch()
            self.assertEqual(list(revisions(schema)), ["0001", "0002", "0003"])


class StorageContract(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.a, self.b = (sqlite3.connect(Path(tmp.name) / "db", isolation_level=None)
                          for _ in range(2))
        for db in (self.a, self.b):
            self.addCleanup(db.close)
            db.executescript("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=20;")
        self.a.executescript(CATALOG["0001"]["sqlite"].read_text())

    def test_every_prefix_matches_postgres(self):
        postgres = ""
        for version, pair in CATALOG.items():
            with self.subTest(version=version):
                if version != "0001":
                    self.a.executescript(pair["sqlite"].read_text())
                postgres += pair["postgres"].read_text() + "\n"
                self.assert_catalog(postgres)

    def assert_catalog(self, postgres):
        tables = re.findall(r"CREATE TABLE IF NOT EXISTS (\w+) \(", postgres)
        self.assertEqual(set(tables), {r[0] for r in self.a.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")})
        for table in tables:
            cols = postgres.split(f"EXISTS {table} (", 1)[1].split("\n);", 1)[0]
            expected = re.findall(r"^    ([a-z_]+) ", cols, re.MULTILINE)
            expected += re.findall(rf"ALTER TABLE {table} ADD COLUMN(?: IF NOT EXISTS)? ([a-z_]+) ", postgres)
            self.assertEqual(expected, [r[1] for r in self.a.execute(f"PRAGMA table_info({table})")], table)
        # Compare the owner and uniqueness, not merely the existence of a name.
        indexes = re.findall(r"CREATE (UNIQUE )?INDEX IF NOT EXISTS (\w+)\s+ON (\w+)", postgres)
        actual = {(bool(row[2]), row[1], table) for table in tables
                  for row in self.a.execute(f"PRAGMA index_list({table})") if row[3] == "c"}
        self.assertEqual({(bool(unique), name, owner) for unique, name, owner in indexes}, actual)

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

    def test_revision_0002_invariants(self):
        self.a.executescript(CATALOG["0002"]["sqlite"].read_text())

        # concurrency_key forbids empty string, allows NULL and nonempty text.
        self.a.execute("""INSERT INTO jobloom_jobs
            (id,job_type,run_at,created_at,updated_at,concurrency_key)
            VALUES ('ck1','t',0,0,0,'site:a')""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.a.execute("""INSERT INTO jobloom_jobs
                (id,job_type,run_at,created_at,updated_at,concurrency_key)
                VALUES ('ck2','t',0,0,0,'')""")

        # jobloom_workers constraints.
        self.a.execute("""INSERT INTO jobloom_workers
            (worker_id,service_name,queues_json,job_types_json,concurrency,status,
             started_at,last_heartbeat_at,expires_at,updated_at)
            VALUES ('w1','svc','["default"]','["crawl"]',2,'online',10,10,40,10)""")
        for bad in [
            ("", "svc", 1, "online"),
            ("w2", "", 1, "online"),
            ("w2", "svc", 0, "online"),
            ("w2", "svc", 1, "bogus"),
        ]:
            with self.assertRaises(sqlite3.IntegrityError):
                self.a.execute("""INSERT INTO jobloom_workers
                    (worker_id,service_name,concurrency,status,
                     started_at,last_heartbeat_at,expires_at,updated_at)
                    VALUES (?,?,?,?,10,10,40,10)""", bad)

        # jobloom_resource_limits constraints.
        self.a.execute("""INSERT INTO jobloom_resource_limits
            (resource_key,max_concurrency,min_interval_ms,updated_at)
            VALUES ('site:a',1,3000,10)""")
        for bad in [
            ("", 1, None),
            ("k1", None, None),
            ("k2", 0, None),
            ("k3", None, -1),
        ]:
            with self.assertRaises(sqlite3.IntegrityError):
                self.a.execute("""INSERT INTO jobloom_resource_limits
                    (resource_key,max_concurrency,min_interval_ms,updated_at)
                    VALUES (?,?,?,10)""", bad)

    def test_revision_0003_invariants(self):
        self.a.executescript(CATALOG["0002"]["sqlite"].read_text())
        self.a.executescript(CATALOG["0003"]["sqlite"].read_text())

        # jobloom_configs constraints.
        self.a.execute("""INSERT INTO jobloom_configs
            (scope_type,scope_id,namespace,config_json,revision,updated_by,updated_at)
            VALUES ('global','default','runtime','{"global_limit":4}',1,'ops',10)""")
        for bad in [
            ("bogus", "default", "runtime", 1, "ops"),
            ("global", "", "runtime", 1, "ops"),
            ("global", "default", "", 1, "ops"),
            ("global", "default", "crawler", 0, "ops"),
            ("global", "default", "crawler", 1, ""),
        ]:
            with self.assertRaises(sqlite3.IntegrityError):
                self.a.execute("""INSERT INTO jobloom_configs
                    (scope_type,scope_id,namespace,revision,updated_by,updated_at)
                    VALUES (?,?,?,?,?,10)""", bad)

        # jobloom_config_schemas constraints.
        self.a.execute("""INSERT INTO jobloom_config_schemas
            (namespace,schema_json,description,updated_at)
            VALUES ('crawler','{"type":"object"}','Crawler settings',10)""")
        for bad in [
            ("", '{"type":"object"}', "desc"),
            ("empty_desc", '{"type":"object"}', ""),
        ]:
            with self.assertRaises(sqlite3.IntegrityError):
                self.a.execute("""INSERT INTO jobloom_config_schemas
                    (namespace,schema_json,description,updated_at)
                    VALUES (?,?,?,10)""", bad)


if __name__ == "__main__":
    unittest.main()
