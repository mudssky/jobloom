"""SQLite storage invariants. Add --postgres under scripts/test-services.sh for live PG probes."""
import datetime as dt
import re
import secrets
import sqlite3
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from contract_catalog import revisions
from disposable import isolated_service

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


PREFIX = "test_" + "x" * 35  # longest supported prefix
IDENT = re.compile(r"\b(idx_|uq_)?jobloom_(\w+)\b")


class Governance:
    """The same strict rendering and 0003 fixtures for both real engines."""

    dialect = "sqlite"
    schema = ""
    integrity_error = sqlite3.IntegrityError
    collation = ""

    def setUp(self):
        self.db = self.connect()
        self.upgrade("0001", "0002", "0003")

    def connect(self):
        db = sqlite3.connect(":memory:", isolation_level=None)
        self.addCleanup(db.close)
        db.execute("PRAGMA foreign_keys=ON")
        return db

    def query(self, sql, *args, db=None):
        def render(match):
            index, suffix = match.groups()
            name = f"{index or ''}{PREFIX}{suffix}"
            self.assertLessEqual(len(name), 63)
            return ("" if index else self.schema) + f'"{name}"'

        sql = IDENT.sub(render, sql.replace(" IF NOT EXISTS ", " "))
        if self.dialect == "postgres":
            sql = sql.replace("?", "%s")
        return (db or self.db).execute(sql, args)

    def upgrade(self, *versions):
        self.db.execute("BEGIN IMMEDIATE" if self.dialect == "sqlite" else "BEGIN")
        try:
            for version in versions:
                for step in CATALOG[version][self.dialect].read_text().split(";"):
                    if step.strip():
                        self.query(step)
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK")
            raise

    def stamp(self, ms):
        return ms

    def test_cutover(self):
        t = self.stamp
        self.query("""INSERT INTO jobloom_jobs
            (id,job_type,submission_id,fencing_token,run_at,created_at,updated_at)
            VALUES ('j','t','kept',9007199254740993,?,?,?)""", t(0), t(0), t(0))
        for key, interval in (("a", None), ("b", 0), ("c", 1)):
            self.query("""INSERT INTO jobloom_resource_limits
                (resource_key,max_concurrency,min_interval_ms,next_allowed_at,updated_at)
                VALUES (?,1,?,?,?)""", key, interval, t(100), t(0))
        # A host index collision on the last statement must also undo the repair.
        self.query("CREATE TABLE host (v INTEGER)")
        self.query("CREATE INDEX idx_jobloom_workers_offline ON host (v)")
        with self.assertRaises(self.collision):
            self.upgrade("0004")
        self.assertEqual(self.query("SELECT count(next_allowed_at) FROM jobloom_resource_limits").fetchone(), (3,))
        self.query("DROP INDEX idx_jobloom_workers_offline")
        self.upgrade("0004")
        self.assertEqual(self.query("""SELECT submission_id,fencing_token,execution_timeout_ms,expires_at
            FROM jobloom_jobs WHERE id='j'""").fetchone(), ("kept", 9007199254740993, None, None))
        self.assertEqual(self.query("""SELECT next_allowed_at,cooldown_until FROM jobloom_resource_limits
            ORDER BY resource_key""").fetchall(), [(None, None), (None, None), (t(100), None)])

    def test_dispatch_upgrade_and_seek(self):
        self.upgrade("0004")
        t = self.stamp
        self.query("""WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<4161)
            INSERT INTO jobloom_schedules(id,name,interval_seconds,next_run_at,updated_at)
            SELECT 's'||CAST(i+1000 AS TEXT),'name',10,CASE WHEN i<66 THEN ? ELSE ? END,? FROM n""",
                   t(20), t(4000), t(0))
        self.query("UPDATE jobloom_schedules SET revision=7,paused=TRUE WHERE id='s2000'")
        self.query("CREATE TABLE host (v INTEGER)")
        self.query("CREATE INDEX idx_jobloom_deliveries ON host (v)")
        with self.assertRaises(self.collision):
            self.upgrade("0005")
        self.query("DROP INDEX idx_jobloom_deliveries")
        self.upgrade("0005")
        self.assertEqual(self.query("""SELECT target_kind,target_json,revision,paused,deleted,next_run_at
            FROM jobloom_schedules WHERE id='s2000'""").fetchone(), ("callback", None, 7, True, False, t(4000)))
        c = self.collation
        due = f"""SELECT next_run_at,id FROM jobloom_schedules
            WHERE enabled IS TRUE AND paused IS FALSE AND NOT deleted AND next_run_at IS NOT NULL
            AND next_run_at<=? AND (next_run_at,id{c})>(?,?)
            ORDER BY next_run_at,id{c} LIMIT 64"""
        page = self.query(due, t(20), t(0), "").fetchall()
        self.assertEqual((len(page), page[-1]), (64, (t(20), "s1063")))
        self.assertEqual(self.query(due, t(20), *page[-1]).fetchall(), [(t(20), "s1064"), (t(20), "s1065")])
        if self.dialect == "postgres":
            self.query("VACUUM ANALYZE jobloom_schedules")
        plan = str(self.query(self.explain + due, t(20), *page[-1]).fetchall())
        self.assertIn("idx_" + PREFIX + "schedules_seek", plan)
        self.assertNotIn("TEMP B-TREE", plan)
        self.assertNotIn("Sort Key", plan)
        self.query("UPDATE jobloom_schedules SET paused=TRUE WHERE id='s1064'")
        self.query("""UPDATE jobloom_schedules SET deleted=TRUE,enabled=FALSE,retired_once=TRUE,
            revision=2,next_run_at=NULL WHERE id='s1065'""")
        self.assertEqual(self.query(due, t(20), *page[-1]).fetchall(), [])
        self.query("UPDATE jobloom_schedules SET paused=FALSE WHERE id='s1064'")
        self.assertEqual(self.query(due, t(20), *page[-1]).fetchall(), [(t(20), "s1064")])
        # A large tied backlog should also seek directly when loading dispatch inputs.
        self.query("UPDATE jobloom_schedules SET next_run_at=? WHERE NOT deleted", t(20))
        if self.dialect == "postgres":
            self.query("ANALYZE jobloom_schedules")
        full = due.replace("SELECT next_run_at,id", "SELECT *")
        plan = str(self.query(self.explain + full, t(20), *page[-1]).fetchall())
        self.assertIn("idx_" + PREFIX + "schedules_seek", plan)
        self.assertNotIn("TEMP B-TREE", plan)
        self.assertNotIn("Sort Key", plan)

    def test_delivery_receipt_and_atomic_rollback(self):
        self.upgrade("0004", "0005")
        t = self.stamp
        self.query("""INSERT INTO jobloom_schedules
            (id,name,interval_seconds,updated_at,target_kind,target_json,next_run_at)
            VALUES ('s','s',1,?,'enqueue','{}',?)""", t(0), t(1))
        receipt = """INSERT INTO jobloom_schedule_runs
            (id,schedule_id,trigger_source,instance_id,status,scheduled_for,started_at,
             finished_at,schedule_revision,delivery_outcome,job_id)
            VALUES (?,'s','schedule','a','completed',?,?,?,1,'enqueued',?)"""
        self.query(receipt, "old", t(0), t(0), t(0), "removed")
        # A conflicting tick rolls back both the Job admission and cursor.
        self.db.execute("BEGIN")
        self.query("UPDATE jobloom_schedules SET next_run_at=? WHERE id='s'", t(1001))
        self.query("""INSERT INTO jobloom_jobs(id,job_type,run_at,created_at,updated_at)
            VALUES ('j','fetch',?,?,?)""", t(1), t(1), t(1))
        with self.assertRaises(self.integrity_error):
            self.query(receipt, "other", t(0), t(1), t(1), "j")
        self.db.execute("ROLLBACK")
        self.assertEqual(self.query("SELECT count(*) FROM jobloom_jobs").fetchone(), (0,))
        self.assertEqual(self.query("SELECT next_run_at FROM jobloom_schedules").fetchone(), (t(1),))
        with self.assertRaises(self.integrity_error):
            self.query(receipt, "bad", t(1), t(1), t(1), None)
        with self.assertRaises(self.integrity_error):
            self.query("UPDATE jobloom_schedules SET target_json=NULL")
        with self.assertRaises(self.integrity_error):
            self.query("UPDATE jobloom_schedules SET deleted=TRUE")
        self.query("""UPDATE jobloom_schedules SET enabled=FALSE,deleted=TRUE,retired_once=TRUE,
            revision=revision+1,target_json=NULL,next_run_at=NULL WHERE id='s' AND revision=1""")
        stale = self.query("UPDATE jobloom_schedules SET paused=TRUE WHERE id='s' AND revision=1")
        self.assertEqual(stale.rowcount, 0)
        self.assertEqual(self.query("SELECT job_id FROM jobloom_schedule_runs").fetchone(), ("removed",))

    def test_finish_identity_and_independent_job(self):
        self.upgrade("0004", "0005")
        t = self.stamp
        self.query("""INSERT INTO jobloom_jobs (id,job_type,run_at,created_at,updated_at)
            VALUES ('j','report',?,?,?)""", t(1), t(1), t(1))
        insert = """INSERT INTO jobloom_run_finishes
            (run_id,terminal_generation,status,total_items,completed_items,failed_items,cancelled_items,finished_at,job_id)
            VALUES (?,?,'failed',1,0,?,0,?,'j')"""
        for rid in ("source", "copy"):
            self.query("""INSERT INTO jobloom_runs (id,task_type,created_at,updated_at,on_finish_json)
                VALUES (?,'fetch',?,?,'{}')""", rid, t(0), t(0))
            self.query(insert, rid, 1, 1, t(1))
        for gen, n in ((1, 1), (0, 1), (2, 0)):
            with self.assertRaises(self.integrity_error):
                self.query(insert, "source", gen, n, t(2))
        self.query(insert, "source", 9007199254740993, 1, t(3))
        self.query("DELETE FROM jobloom_runs WHERE id='copy'")
        self.assertEqual(self.query("""SELECT terminal_generation FROM jobloom_run_finishes
            ORDER BY terminal_generation""").fetchall(), [(1,), (9007199254740993,)])
        self.query("DELETE FROM jobloom_runs WHERE id='source'")
        self.assertEqual(self.query("SELECT count(*) FROM jobloom_run_finishes").fetchone(), (0,))
        self.assertEqual(self.query("SELECT id,run_id FROM jobloom_jobs").fetchone(), ("j", None))

    def test_step_upgrade_identity_size_and_cascade(self):
        self.upgrade("0004", "0005")
        t = self.stamp
        self.query("""INSERT INTO jobloom_jobs (id,job_type,run_at,created_at,updated_at)
            VALUES ('j','t',?,?,?), ('other','t',?,?,?)""", *([t(0)]*6))
        self.query("CREATE TABLE jobloom_job_steps (host INTEGER)")
        with self.assertRaises(self.collision):
            self.upgrade("0006")
        self.query("DROP TABLE jobloom_job_steps")
        self.upgrade("0006")
        self.assertEqual(self.query("SELECT count(*) FROM jobloom_job_steps").fetchone(), (0,))
        insert = """INSERT INTO jobloom_job_steps (job_id,step_key,ordinal,label,result_json,size_bytes,
            committed_attempt,committed_at,reused_attempt,reused_at) VALUES (?,?,?,?,?,?,?,?,?,?)"""
        wide = 9007199254740993
        values = ["j", "a@v1", 1, "🌱"*64, '"🌱"', 6, wide, t(1), None, None]
        for i, invalid in ((0, "gone"), (2, 0), (2, 33), (3, "a@v1"), (3, "x"*65), (5, 3),
                           (6, 0), (7, t(-1)), (8, wide+1), (9, t(2))):
            with self.assertRaises(self.integrity_error):
                self.query(insert, *values[:i], invalid, *values[i+1:])
        for invalid in (["j", "a@v1", 1, None, '"'+"x"*4095+'"', 4097, *values[6:]],
                        [*values[:8], wide, t(2)]):
            with self.assertRaises(self.integrity_error):
                self.query(insert, *invalid)
        self.query(insert, *values)
        self.query(insert, "other", *values[1:])
        self.query(insert, "j", "A@v1", 2, *values[3:8], wide+1, t(0))
        for key, pos in (("a@v1", 3), ("a@v2", 1)):
            with self.assertRaises(self.integrity_error):
                self.query(insert, "j", key, pos, *values[3:])
        self.assertEqual(self.query("""SELECT ordinal,committed_attempt,reused_attempt FROM jobloom_job_steps
            WHERE job_id='j' ORDER BY ordinal""").fetchall(), [(1, wide, None), (2, wide, wide+1)])
        self.query("DELETE FROM jobloom_jobs WHERE id='j'")
        self.assertEqual(self.query("SELECT job_id FROM jobloom_job_steps").fetchall(), [("other",)])

    def test_governance_bounds(self):
        self.upgrade("0004")
        t = self.stamp
        pause = "INSERT INTO jobloom_queue_pauses (id,queue,job_type,paused_at) VALUES (?,?,?,?)"
        self.query(pause, "p", "q", None, t(0))
        self.query(pause, "a", "q", "t", t(99999999999999))
        self.query(pause, "b", "other", "t", t(1))
        for params in [("q", None, 0), ("q", "t", 0), ("", None, 0), ("q", "", 0),
                       ("other", None, -1), ("other", None, 100000000000000)]:
            with self.assertRaises(self.integrity_error):
                self.query(pause, "new", *params[:2], t(params[2]))
        self.query("""INSERT INTO jobloom_jobs
            (id,job_type,run_at,created_at,updated_at,execution_timeout_ms,expires_at)
            VALUES ('a','t',?,?,?,86400000,?)""", t(1), t(0), t(0), t(99999999999999))
        self.query("""INSERT INTO jobloom_attempts
            (id,job_id,attempt_no,fencing_token,worker_id,started_at,execution_deadline)
            VALUES ('att','a',1,1,'w',?,?)""", t(10), t(11))
        self.query("""INSERT INTO jobloom_resource_limits
            (resource_key,min_interval_ms,cooldown_until,updated_at) VALUES ('A',0,?,?)""", t(15), t(0))
        for table, field, value in [("jobs", "execution_timeout_ms", 0), ("jobs", "execution_timeout_ms", 86400001),
                                    ("jobs", "expires_at", t(-1)), ("attempts", "execution_deadline", t(10)),
                                    ("resource_limits", "cooldown_until", t(100000000000000))]:
            with self.assertRaises(self.integrity_error):
                self.query(f"UPDATE jobloom_{table} SET {field}=?", value)

    def test_bounded_indexes(self):
        self.upgrade("0004")
        if self.dialect == "postgres":
            # Probe whether the ordered access path exists, independent of the
            # cost of scanning and sorting an almost empty test database.
            self.db.execute("SET enable_seqscan=off")
            self.db.execute("SET enable_bitmapscan=off")
        c = self.collation
        plans = {
            "jobs_expiry": f"""SELECT id FROM jobloom_jobs WHERE expires_at IS NOT NULL
                AND status IN ('pending','retry_wait') ORDER BY expires_at,id{c}""",
            "jobs_dead": f"""SELECT id FROM jobloom_jobs WHERE status='dead' AND run_id IS NULL
                ORDER BY finished_at DESC,id{c} DESC""",
            "workers_offline": f"SELECT worker_id FROM jobloom_workers ORDER BY expires_at,worker_id{c}",
            "pauses_recent": "SELECT id FROM jobloom_queue_pauses ORDER BY paused_at DESC,id DESC",
            "pauses_queue": """SELECT id FROM jobloom_queue_pauses WHERE queue='q'
                ORDER BY paused_at DESC,id DESC""",
            "jobs_key_claim": f"""SELECT concurrency_key FROM jobloom_jobs WHERE queue='q'
                AND status IN ('pending','retry_wait') AND concurrency_key{c}>'A'
                ORDER BY concurrency_key{c}""",
        }
        for suffix, sql in plans.items():
            with self.subTest(index=suffix):
                plan = str(self.query(self.explain + sql + " LIMIT 16").fetchall())
                self.assertIn("idx_" + PREFIX + suffix, plan)
                self.assertNotIn("TEMP B-TREE", plan)
                self.assertNotIn("Sort Key", plan)

    def test_seek_past_cooling_key(self):
        self.upgrade("0004")
        c = self.collation
        self.query("""INSERT INTO jobloom_resource_limits
            (resource_key,max_concurrency,cooldown_until,updated_at) VALUES ('A',1,?,?)""",
                   self.stamp(100), self.stamp(0))
        for parent in (None, "r"):
            queue = parent or "solo"
            if parent:
                self.query("""INSERT INTO jobloom_runs (id,queue,task_type,total_items,created_at,updated_at)
                    VALUES ('r','r','t',1025,?,?)""", self.stamp(0), self.stamp(0))
            self.query("""WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<1024)
                INSERT INTO jobloom_jobs (id,run_id,queue,job_type,concurrency_key,priority,run_at,created_at,updated_at)
                SELECT ? || CAST(i AS TEXT),?,?,'t',CASE WHEN i<1024 THEN 'A' ELSE 'B' END,
                    CASE WHEN i<1024 THEN 10 ELSE 0 END,?,?,? FROM n""",
                       queue, parent, queue, self.stamp(0), self.stamp(0), self.stamp(0))
            waiting = "queue=? AND status IN ('pending','retry_wait')"
            for now, winner in ((99, "B"), (100, "A")):
                gate, = self.query("""SELECT cooldown_until FROM jobloom_resource_limits
                    WHERE resource_key='A'""").fetchone()
                key, = self.query(f"""SELECT concurrency_key FROM jobloom_jobs WHERE {waiting}
                    AND concurrency_key{c}>? ORDER BY concurrency_key{c} LIMIT 1""",
                                  queue, "A" if self.stamp(now) < gate else "").fetchone()
                job, = self.query(f"""SELECT id FROM jobloom_jobs WHERE {waiting}
                    AND concurrency_key{c}=? AND run_at<=? ORDER BY priority DESC,run_at,id{c} LIMIT 1""",
                                  queue, key, self.stamp(now)).fetchone()
                self.assertEqual((key, job), (winner, queue + ("1024" if winner == "B" else "0")))


class SQLiteGovernance(Governance, unittest.TestCase):
    collision = sqlite3.OperationalError
    explain = "EXPLAIN QUERY PLAN "


class PostgresProbes(Governance):
    dialect = "postgres"
    collation = ' COLLATE "C"'
    explain = "EXPLAIN "

    def connect(self):
        import psycopg

        self.integrity_error = psycopg.IntegrityError
        self.collision = psycopg.errors.DuplicateTable
        db = psycopg.connect(self.dsn, autocommit=True)
        self.addCleanup(db.close)
        if not self.schema:
            schema = "probe_" + secrets.token_hex(8)
            db.execute(f'CREATE SCHEMA "{schema}"')
            self.addCleanup(db.execute, f'DROP SCHEMA "{schema}" CASCADE')
            self.schema = f'"{schema}".'
        db.execute(f"SET search_path TO {self.schema[:-1]}")
        db.execute("SET statement_timeout='5s'")
        return db

    def stamp(self, ms):
        return dt.datetime(1970, 1, 1, tzinfo=dt.UTC) + dt.timedelta(milliseconds=ms)

    def test_sparse_deep_seek(self):
        # Sparse due rows with one very hot instant and many *distinct*
        # future times can fool the planner into sorting the entire hot
        # group using 0001's shorter, time-only index, even with LIMIT 64.
        self.upgrade("0004", "0005")
        self.query("""INSERT INTO jobloom_schedules(id,name,interval_seconds,next_run_at,updated_at)
            SELECT 's'||CAST(i+100000 AS TEXT),'name',10,
                CASE WHEN i<17000 THEN to_timestamp(20) ELSE to_timestamp(4000+i) END,to_timestamp(0)
            FROM generate_series(0,99999) AS g(i)""")
        self.query("ANALYZE jobloom_schedules")
        explain = self.query("""EXPLAIN (ANALYZE, FORMAT JSON)
            SELECT * FROM jobloom_schedules
            WHERE enabled IS TRUE AND paused IS FALSE AND NOT deleted AND next_run_at IS NOT NULL
                AND next_run_at<=? AND next_run_at<=statement_timestamp()
                AND (next_run_at,id COLLATE "C")>(?,?)
            ORDER BY next_run_at,id COLLATE "C" LIMIT 64""",
            self.stamp(20000), self.stamp(20000), "s116996").fetchone()[0][0]["Plan"]
        self.assertEqual(explain["Actual Rows"], 3)
        seek, = explain["Plans"]
        self.assertEqual(seek.get("Index Name"), "idx_" + PREFIX + "schedules_seek")
        self.assertEqual(seek.get("Rows Removed by Filter", 0), 0)

    def test_last_step_slot_in_fresh_snapshot(self):
        self.upgrade("0004", "0005", "0006")
        self.query("INSERT INTO jobloom_jobs (id,job_type) VALUES ('j','t')")
        self.query("""INSERT INTO jobloom_job_steps
            (job_id,step_key,ordinal,result_json,size_bytes,committed_attempt,committed_at)
            SELECT 'j','s'||i||'@v1',i,'null',4,1,clock_timestamp() FROM generate_series(1,31) i""")
        ready = Barrier(2, timeout=5)

        def reserve(key, db):
            with db.transaction():
                ready.wait()
                self.query("SELECT id FROM jobloom_jobs WHERE id='j' FOR UPDATE", db=db)
                used, = self.query("SELECT count(*) FROM jobloom_job_steps WHERE job_id='j'", db=db).fetchone()
                if used < 32:
                    self.query("""INSERT INTO jobloom_job_steps
                        (job_id,step_key,ordinal,result_json,size_bytes,committed_attempt,committed_at)
                        VALUES ('j',?,?,'null',4,1,clock_timestamp())""", key, used+1, db=db)
                return used

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertCountEqual(pool.map(reserve, ["a@v1", "b@v1"], [self.db, self.connect()]), [31, 32])

    def test_first_pause_serializes_with_claim(self):
        self.upgrade("0004")
        other = self.connect()
        # Same relation through an explicit schema vs search_path. There is no row to lock yet.
        lock = "hashtextextended(?,to_regclass(?)::oid::bigint)"
        name = PREFIX + "queue_pauses"
        probe = f"SELECT pg_try_advisory_xact_lock({lock})"
        with self.db.transaction():
            self.query(f"SELECT pg_advisory_xact_lock_shared({lock})", "q", self.schema + name)
            self.assertEqual(self.query(probe, "q", name, db=other).fetchone(), (False,))
            self.assertEqual(self.query(probe, "other", name, db=other).fetchone(), (True,))
        self.assertEqual(self.query(probe, "q", name, db=other).fetchone(), (True,))

    def test_reverse_discovery_serializes_before_reservation(self):
        self.upgrade("0004")
        self.query("""INSERT INTO jobloom_resource_limits (resource_key,max_concurrency)
            VALUES ('A',1),('B',1)""")
        self.query("""INSERT INTO jobloom_jobs (id,queue,job_type,priority,concurrency_key) VALUES
            ('la','left','t',10,'A'),('lb','left','t',0,'B'),
            ('rb','right','t',10,'B'),('ra','right','t',0,'A')""")
        sync = Barrier(2, timeout=5)

        def claim(queue, db):
            with db.transaction():
                rows = self.query("""SELECT id,concurrency_key FROM jobloom_jobs
                    WHERE queue=? AND status='pending' ORDER BY priority DESC""", queue, db=db).fetchall()
                keys = [key for _, key in rows]
                sync.wait()
                limits = dict(self.query("""SELECT resource_key,max_concurrency FROM jobloom_resource_limits
                    WHERE resource_key=ANY(?) ORDER BY resource_key COLLATE "C" FOR UPDATE""", keys, db=db))
                for jid, key in rows:
                    running, = self.query("""SELECT count(*) FROM jobloom_jobs
                        WHERE concurrency_key=? AND status='running'""", key, db=db).fetchone()
                    if running >= limits[key]:
                        continue
                    self.query("""UPDATE jobloom_jobs SET status='running',locked_by=?,active_attempt_id=?,
                        attempts=1,fencing_token=1,locked_until=clock_timestamp()+interval '60 seconds'
                        WHERE id=? AND status='pending'""", queue, jid, jid, db=db)
                    self.query("""INSERT INTO jobloom_attempts (id,job_id,attempt_no,fencing_token,worker_id)
                        VALUES (?,?,1,1,?)""", jid, jid, queue, db=db)
                return keys

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(list(pool.map(claim, ["left", "right"], [self.db, self.connect()])),
                             [["A", "B"], ["B", "A"]])
        self.assertEqual(self.query("""SELECT concurrency_key,count(*) FROM jobloom_jobs
            WHERE status='running' GROUP BY 1 ORDER BY 1""").fetchall(), [("A", 1), ("B", 1)])
        self.assertEqual(self.query("SELECT count(*) FROM jobloom_attempts").fetchone(), (2,))


if __name__ == "__main__":
    if "--postgres" in sys.argv:
        sys.argv.remove("--postgres")

        class PostgreSQLGovernance(PostgresProbes, unittest.TestCase):
            dsn = isolated_service("postgres")["JOBLOOM_TEST_PG_DSN"]

    unittest.main()
