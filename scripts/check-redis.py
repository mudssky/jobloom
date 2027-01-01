"""Black-box tests for the shared Redis wire contract. Use a disposable Redis 7+."""
import json
import random
import socket
import ssl
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import unquote, urlsplit
from uuid import uuid4

from disposable import isolated_service

SCRIPT = (Path(__file__).resolve().parents[1] / "spec/v1/redis/dispatch.lua").read_bytes()


class Connection:
    """Tiny RESP2 client so the contract suite needs no installed SDK."""

    def __enter__(self):
        url = urlsplit(isolated_service("redis")["JOBLOOM_TEST_REDIS_URL"])
        if url.scheme not in ("redis", "rediss") or not url.hostname:
            raise ValueError("Set JOBLOOM_TEST_REDIS_URL to a test Redis database")
        sock = socket.create_connection((url.hostname, url.port or 6379), timeout=10)
        if url.scheme == "rediss":
            sock = ssl.create_default_context().wrap_socket(sock, server_hostname=url.hostname)
        self.sock = sock
        self.stream = sock.makefile("rb")
        if url.password:
            user = [unquote(url.username)] if url.username else []
            self.cmd("AUTH", *user, unquote(url.password))
        if url.path.strip("/"):
            self.cmd("SELECT", int(url.path.strip("/")))
        return self

    def __exit__(self, *_):
        self.stream.close()
        self.sock.close()

    def read(self):
        line = self.stream.readline()
        kind, value = line[:1], line[1:-2]
        if kind == b"+":
            return value.decode()
        if kind == b":":
            return int(value)
        if kind == b"$":
            if value == b"-1":
                return None
            return self.stream.read(int(value) + 2)[:-2].decode()
        if kind == b"*":
            return [self.read() for _ in range(int(value))]
        raise RuntimeError("Redis rejected the test command; check test DB permissions and Lua syntax")

    def cmd(self, *args):
        msg = [b"*%d\r\n" % len(args)]
        for arg in args:
            data = arg if isinstance(arg, bytes) else str(arg).encode()
            msg.extend((b"$%d\r\n" % len(data), data, b"\r\n"))
        self.sock.sendall(b"".join(msg))
        return self.read()


def owner(claim):
    attempt = claim["attempt"]
    return {"job_id": attempt["job_id"], "attempt_id": attempt["id"],
                "fencing_token": attempt["fencing_token"]}


class RedisFixture(unittest.TestCase):
    """Namespace-scoped RESP helpers also used by check-retention.py."""

    def setUp(self):
        self.prefix = "jl-check-" + uuid4().hex
        self.namespace = self.prefix + ":v1/"
        self.db = Connection().__enter__()
        self.addCleanup(self.db.__exit__)
        self.sha = self.db.cmd("SCRIPT", "LOAD", SCRIPT)
        self.addCleanup(self.cleanup)

    def cleanup(self):
        # Test fixture only. Delete exclusively keys in this invocation's random namespace.
        cursor = "0"
        while True:
            cursor, keys = self.db.cmd("SCAN", cursor, "MATCH", self.namespace + "*", "COUNT", 512)
            if keys:
                self.assertTrue(all(key.startswith(self.namespace) for key in keys))
                self.db.cmd("UNLINK", *keys)
            if cursor == "0":
                break

    def invoke(self, op, args, db=None):
        return json.loads((db or self.db).cmd("EVALSHA", self.sha, 1, self.prefix, op, json.dumps(args)))

    def call(self, op, **args):
        result = self.invoke(op, args)
        self.assertEqual(set(result), {"data"}, (op, result))
        return result["data"]

    def reject(self, code, op, **args):
        self.assertEqual(self.invoke(op, args), {"error": code}, op)

    def wait_until(self, ms):
        # Only Redis TIME controls the assertion; local time bounds test duration.
        deadline = time.monotonic() + 5
        while (remaining := ms - self.call("time")) > 0:
            self.assertLess(time.monotonic(), deadline)
            time.sleep(min(remaining / 1000, 0.05))

    def race(self, op, **args):
        def actor(i):
            with Connection() as db:
                return self.invoke(op, {k: v(i) if callable(v) else v for k, v in args.items()}, db)
        with ThreadPoolExecutor(max_workers=8) as pool:
            return list(pool.map(actor, range(8)))


class RedisContract(RedisFixture):
    def test_config_caps_count_all_running_jobs_and_release_on_terminal_transitions(self):
        self.reject("invalid_argument", "upsert_config_schema", namespace="runtime", schema_json="{}")
        self.call("upsert_config", scope_type="global", scope_id="default", config_json='{"global_limit":2}')
        self.call("upsert_config", scope_type="queue", scope_id="a", config_json='{"global_limit":1}')
        for queue in ("a", "b", "c"):
            for n in range(2):
                self.call("enqueue", id=f"{queue}{n}", queue=queue, job_type="fetch")
        a, = self.call("claim", worker_id="w", queue="a", limit=2)
        b, = self.call("claim", worker_id="w", queue="b")
        self.assertEqual(self.call("claim", worker_id="w", queue="c"), [])
        self.call("complete", **owner(b))
        self.assertEqual(self.call("claim", worker_id="w", queue="a"), [])
        self.call("cancel_job", job_id=a["job"]["id"])
        self.assertEqual(len(self.call("claim", worker_id="w", queue="c", limit=2)), 2)

    def test_token_ceiling_cancels_standalone_and_entire_run(self):
        maximum = "9223372036854775807"
        # Only seed untouched, pending fixture rows. Redis creates the real
        # final Attempt, so cancel must retire its exact stored proof.
        self.call("enqueue", id="one", job_type="fetch", queue="standalone")
        self.call("submit_run", id="r", task_type="fetch", run_concurrency=2,
                  items=[{"priority": 9}, {"priority": 8}, {"priority": 1}])
        group = sorted(self.call("list_jobs", run_id="r"), key=lambda j: -j["priority"])
        for job, token in [(self.call("get_job", job_id="one"), str(int(maximum)-1)),
                           (group[0], str(int(maximum)-1)), (group[2], maximum)]:
            self.assertEqual((job["status"], job["fencing_token"]), ("pending", "0"))
            job["fencing_token"] = token
            self.db.cmd("HSET", self.namespace + "jobs", job["id"], json.dumps(job))
        single, = self.call("claim", worker_id="a", queue="standalone")
        pair = self.call("claim", worker_id="a", limit=2)
        self.assertEqual([c["attempt"]["fencing_token"] for c in [single, *pair]],
                         [maximum, maximum, "1"])
        self.assertEqual(self.call("cancel_job", job_id="one")["fencing_token"], maximum)
        cancelled = self.call("cancel_run", run_id="r")
        self.assertEqual((cancelled["status"], cancelled["running_items"], cancelled["cancelled_items"]),
                         ("cancelled", 0, 3))
        self.assertEqual(self.call("get_job", job_id=group[2]["id"])["fencing_token"], maximum)
        for claim, expected in zip([single, *pair], [maximum, maximum, "2"], strict=True):
            proof = owner(claim)
            for op in ("heartbeat", "complete", "fail_or_retry"):
                self.reject("fencing_mismatch", op, **proof, error_message="late")
            j = self.call("get_job", job_id=proof["job_id"])
            self.assertEqual((j["status"], j["fencing_token"]), ("cancelled", expected))
            self.assertTrue(all(j.get(k) is None for k in ("locked_by", "locked_until", "active_attempt_id")))
            attempt, = self.call("list_attempts", job_id=j["id"])
            self.assertEqual((attempt["status"], attempt["id"]), ("lost", proof["attempt_id"]))
        self.assertEqual(self.call("claim", worker_id="b"), [])

    def test_claim_ceiling_rejects_whole_selection_before_reserving_slots(self):
        self.call("submit_run", id="r", task_type="fetch", run_concurrency=2,
                  items=[{"priority": 8}, {"priority": 7}])
        self.call("enqueue", id="ok", job_type="fetch", priority=10)
        last = min(self.call("list_jobs", run_id="r"), key=lambda j: j["priority"])
        last["fencing_token"] = "9223372036854775807"
        self.db.cmd("HSET", self.namespace + "jobs", last["id"], json.dumps(last))
        before = self.call("list_jobs")
        parent = self.call("get_run", run_id="r")
        self.reject("invalid_state_transition", "claim", worker_id="a", limit=3)
        self.assertEqual(self.call("list_jobs"), before)
        self.assertEqual(self.call("get_run", run_id="r"), parent)
        self.assertEqual(self.db.cmd("ZCARD", self.namespace + "leases"), 0)
        for job in before:
            self.assertEqual(self.call("list_attempts", job_id=job["id"]), [])
        self.call("cancel_job", job_id=last["id"])
        claims = self.call("claim", worker_id="b", limit=3)
        self.assertEqual([c["job"]["priority"] for c in claims], [10, 8])

    def test_receipts_and_precision(self):
        raw = '{"ids":[9007199254740993,9223372036854775807],"arr":[],"obj":{},"n":null}'
        trace = "00-" + "1" * 32 + "-" + "2" * 16 + "-01"
        args = {"job_type": "a", "dedup_key": "k", "submission_id": "once", "trace_parent": trace, "payload_json": raw}
        self.call("enqueue", id="j", **args)
        self.assertEqual(self.call("enqueue", id="other", **args)["job"]["id"], "j")
        self.reject("already_exists", "enqueue", id="b", job_type="a", dedup_key="k", submission_id="twice")
        bumped = self.call("enqueue", id="b", job_type="a", dedup_key="k", priority=1000)
        self.assertTrue(bumped["priority_bumped"])
        self.assertEqual(bumped["job"]["payload_json"], raw)
        self.assertEqual(self.call("claim", worker_id="w", accepted_job_types=[]), [])
        # Simulate a retained row whose lifetime token exceeds JS safe integers.
        j = bumped["job"]
        j["fencing_token"] = "9007199254740992"
        self.db.cmd("HSET", self.namespace + "jobs", "j", json.dumps(j))
        c, = self.call("claim", worker_id="w")
        self.assertEqual(c["job"]["trace_parent"], trace)
        self.assertEqual(c["job"]["fencing_token"], "9007199254740993")
        self.assertEqual(c["attempt"]["attempt_no"], "9007199254740993")
        self.assertFalse(self.call("enqueue", id="b", job_type="a", dedup_key="k",
                                   priority=2000)["priority_bumped"])
        self.reject("fencing_mismatch", "complete", **{**owner(c), "fencing_token": j["fencing_token"]})
        self.call("heartbeat", **owner(c), phase="fetch", lease_duration_ms=1)
        self.assertEqual(self.call("get_job", job_id="j")["locked_until"], c["job"]["locked_until"])
        # A stale secondary index must never invalidate the refreshed primary lease.
        self.db.cmd("ZADD", self.namespace + "leases", 1, "j")
        self.assertEqual(self.call("rescue_expired_leases"), [])
        self.call("complete", **owner(c), result_json=raw)
        a, = self.call("list_attempts", job_id="j")
        self.assertEqual((a["phase"], a["result_json"]), ("fetch", raw))
        self.assertEqual(self.call("enqueue", id="x", **args)["job"]["status"], "completed")
        self.assertFalse(self.call("enqueue", id="b", job_type="a", dedup_key="k")["deduplicated"])

    def test_lease_loss_retry_and_replay(self):
        self.call("enqueue", id="j", job_type="t", max_attempts=2, dedup_key="k")
        a, = self.call("claim", worker_id="a", lease_duration_ms=20)
        self.wait_until(a["job"]["locked_until"])
        for op in ("heartbeat", "complete", "fail_or_retry"):
            self.reject("fencing_mismatch", op, **owner(a), error_message="late")
        self.assertEqual(self.call("rescue_expired_leases"), ["j"])
        b, = self.call("claim", worker_id="b")
        self.assertEqual(b["job"]["attempts"], 2)
        self.reject("fencing_mismatch", "heartbeat", **owner(a))
        dead = self.call("fail_or_retry", **owner(b), error_message="err", retry_at=self.call("time"))
        self.assertEqual(dead["status"], "dead")
        self.call("enqueue", id="new", job_type="t", dedup_key="k")
        self.reject("already_exists", "retry_dead_job", job_id="j")
        self.call("cancel_job", job_id="new")
        self.call("retry_dead_job", job_id="j")
        c, = self.call("claim", worker_id="c")
        self.assertEqual((c["job"]["attempts"], c["attempt"]["attempt_no"]), (1, "3"))
        later = self.call("time") + 30000
        self.call("fail_or_retry", **owner(c), error_message="slow", retry_at=later)
        bump = self.call("enqueue", id="x", job_type="t", dedup_key="k", priority=100)
        self.assertEqual(bump["job"]["run_at"], later)
        self.assertEqual(self.call("claim", worker_id="c"), [])
        self.assertCountEqual([a["status"] for a in self.call("list_attempts", job_id="j")],
                              ["lost", "failed", "retry"])
        self.call("cancel_job", job_id="j")
        self.assertEqual(self.call("queue_stats")[0]["cancelled"], 2)

    def test_batch_atomicity_run_controls_and_clones(self):
        self.reject("already_exists", "submit_run", id="dup", task_type="a", items=[{"dedup_key":"x"}]*2)
        self.reject("invalid_argument", "enqueue_batch",
                    items=[{"id": "x", "job_type": "a"}, {"id": "y", "job_type": ""}])
        self.assertEqual(self.call("list_jobs"), [])
        self.assertEqual(self.call("list_runs"), [])
        self.call("submit_run", id="r", task_type="t", metadata_json="[]", run_concurrency=1,
                  items=[{"item_key": "first", "dedup_key": "k", "priority": 20}, {"priority": 10}])
        self.reject("already_exists", "clone_run", source_run_id="r", id="child")
        self.call("pause_run", run_id="r")
        self.assertEqual(self.call("claim", worker_id="w"), [])
        self.call("resume_run", run_id="r")
        first, = self.call("claim", worker_id="w", limit=4)
        self.assertEqual(first["job"]["item_key"], "first")
        self.assertEqual(self.call("get_run", run_id="r")["running_items"], 1)
        self.call("pause_run", run_id="r")
        self.call("fail_or_retry", **owner(first), error_message="fail")
        self.assertEqual(self.call("claim", worker_id="w"), [])
        self.call("resume_run", run_id="r")
        last, = self.call("claim", worker_id="w")
        self.call("complete", **owner(last))
        self.assertEqual(self.call("list_runs", status="partial_failed")[0]["failed_items"], 1)
        self.reject("invalid_state_transition", "cancel_run", run_id="r")
        self.reject("invalid_state_transition", "cancel_job", job_id=first["job"]["id"])
        child = self.call("rerun_failed", id="child", source_run_id="r")
        self.assertEqual((child["total_items"], child["metadata_json"]), (1, "[]"))
        c, = self.call("claim", worker_id="w")
        self.call("cancel_run", run_id="child")
        self.reject("fencing_mismatch", "complete", **owner(c))
        self.call("retry_dead_job", job_id=first["job"]["id"])
        reopened = self.call("get_run", run_id="r")
        self.assertEqual((reopened["status"], reopened.get("finished_at")), ("running", None))
        again, = self.call("claim", worker_id="w")
        self.call("complete", **owner(again))
        self.reject("invalid_argument", "rerun_failed", source_run_id="r", id="empty")
        clone = self.call("clone_run", source_run_id="r", id="all")
        self.assertEqual(clone["total_items"], 2)
        x, = self.call("claim", worker_id="w")
        self.call("fail_or_retry", **owner(x), error_message="fail")
        cancelled = self.call("cancel_run", run_id="all")
        self.assertEqual((cancelled["failed_items"], cancelled["cancelled_items"]), (1, 1))
        self.reject("invalid_state_transition", "retry_dead_job", job_id=x["job"]["id"])

    def test_typed_claim_merge_and_concurrency(self):
        self.call("submit_run", id="r", queue="q", task_type="t", run_concurrency=3,
                  items=[{"priority": i, "item_key": str(i)} for i in (9, 8, 7, 6)])
        for name, priority in [("ignored", 100), ("u", 10), ("z", 5)]:
            self.call("enqueue", queue="q", id=name, job_type=name, priority=priority)
        rows = self.call("claim", worker_id="w", queue="q", accepted_job_types=["u", "t", "z", "u"], limit=100)
        self.assertEqual([c["job"]["priority"] for c in rows], [10, 9, 8, 7, 5])
        self.assertEqual(self.call("claim", worker_id="x", queue="q", accepted_job_types=["t"]), [])
        self.call("complete", **owner(rows[1]))
        self.assertEqual(len(self.call("claim", worker_id="x", queue="q", accepted_job_types=["t"])), 1)
        self.call("submit_run", id="multi", task_type="t", run_concurrency=2, items=[{}]*10)
        results = self.race("claim", worker_id=lambda i: "w" + str(i), limit=3)
        claimed = [c for result in results for c in result["data"]]
        self.assertEqual(len({c["job"]["id"] for c in claimed}), 2)
        self.assertEqual(len(claimed), 2)

    def test_clock_order_and_pagination(self):
        due = self.call("time") + 350
        items = [{"id": f"j{i:04}", "job_type": "f", "queue": "q:1", "run_at": due,
                      "priority": 2147483647 if i == 519 else -2147483648} for i in range(520)]
        items.append({"id": "extra", "job_type": "f", "queue": "q:1", "run_at": due + 1, "priority": 2147483647})
        self.call("enqueue_batch", items=items)
        args = {"worker_id": "w", "queue": "q:1", "limit": 3}
        self.assertEqual(self.call("claim", **args), [])
        self.wait_until(due + 1)
        self.assertEqual(self.invoke("claim", args), {"data": [], "again": True})
        rows = self.call("claim", **args)
        self.assertEqual([c["job"]["id"] for c in rows], ["j0519", "extra", "j0000"])
        args = {"queue": "q:1", "job_type": "f", "status": "running"}
        row, = self.call("list_jobs", **args, limit=1)
        rest = self.call("list_jobs", **args, before_ms=row["created_at"], before_id=row["id"])
        self.assertEqual([r["id"] for r in [row, *rest]], ["j0519", "j0000", "extra"])
        self.assertEqual(self.call("queue_stats")[0]["pending"], 518)

    def test_schedule_occurrence_and_recovery(self):
        due = self.call("time") - 10
        definition = {"id": "s", "name": "s", "interval_seconds": 60, "initial_next_run_at": due}
        self.call("upsert_schedule", **definition)
        schedule = self.call("upsert_schedule", **{**definition, "initial_next_run_at": due + 10000})
        self.assertEqual((schedule["next_run_at"], schedule["revision"]), (due, 1))
        args = {"schedule_id": "s", "trigger_source": "schedule", "expected_revision": 1,
                    "scheduled_for": due, "next_run_at": due+60000}
        results = self.race("claim_schedule_run", **args, instance_id=lambda i: str(i),
                            run_id=lambda i: f"tick-{i}")
        run, = [r["data"] for r in results if "data" in r]
        self.assertEqual(sum(r.get("error") == "invalid_state_transition" for r in results), 7)
        execute = {"schedule_id": "s", "run_id": run["id"], "instance_id": run["instance_id"]}
        self.call("heartbeat_schedule_run", **execute)
        self.reject("fencing_mismatch", "finish_schedule_run",
                    **{**execute, "instance_id":"other"}, status="completed")
        manual = {"schedule_id": "s", "trigger_source": "manual", "run_id": "manual", "instance_id": "i"}
        self.reject("schedule_already_running", "claim_schedule_run", **manual)
        self.call("finish_schedule_run", **execute, status="failed")
        self.reject("fencing_mismatch", "finish_schedule_run", **execute, status="failed")
        s = self.call("pause_schedule", schedule_id="s")
        self.assertEqual(s["consecutive_failures"], 1)
        m = self.call("claim_schedule_run", **manual, lease_duration_ms=10)
        self.wait_until(m["locked_until"])
        self.reject("fencing_mismatch", "finish_schedule_run", **manual, status="completed")
        self.assertEqual(self.call("rescue_schedule_leases"), ["manual"])
        s = self.call("resume_schedule", schedule_id="s")
        self.assertEqual((s["consecutive_failures"], s["next_run_at"]), (2, due+60000))
        self.assertIsNone(s.get("running_run_id"))
        self.assertEqual(len(self.call("list_schedule_runs", schedule_id="s")), 2)
        self.call("upsert_schedule", **{**definition, "allow_concurrent":True})
        self.reject("invalid_state_transition", "claim_schedule_run", **args, instance_id="i", run_id="old")
        self.call("claim_schedule_run", **{**manual, "run_id":"active"})
        self.call("claim_schedule_run", **{**manual, "run_id":"other"})
        self.call("finish_schedule_run", **{**manual, "run_id":"other"}, status="completed", history_limit=1)
        records = self.call("list_schedule_runs", schedule_id="s")
        self.assertEqual(len(records), 2)
        self.assertIn("active", {r["id"] for r in records})
        self.assertEqual(self.call("get_schedule", schedule_id="s")["consecutive_failures"], 0)

    def test_overlapping_schedule_still_uses_occurrence_cas(self):
        due = self.call("time")
        self.call("upsert_schedule", id="s", name="s", interval_seconds=60,
                  allow_concurrent=True, initial_next_run_at=due)
        results = self.race("claim_schedule_run", schedule_id="s", expected_revision=1,
                            trigger_source="schedule", scheduled_for=due, next_run_at=due+60000,
                            instance_id=lambda i: str(i), run_id=lambda i: f"auto-{i}")
        self.assertEqual(sum("data" in r for r in results), 1)
        self.assertEqual(len(self.call("list_schedule_runs", schedule_id="s")), 1)

    def test_leader_aba_and_cache(self):
        args = {"lock_name": "scheduler", "holder_id": "a"}
        first = self.call("try_acquire", **args, ttl_ms=15000)
        self.assertIsNone(self.call("try_acquire", **args, ttl_ms=15000))
        second = self.call("renew", **first, ttl_ms=20)
        self.wait_until(second["expires_at"])
        current = self.call("try_acquire", **args, ttl_ms=15000)
        self.assertNotEqual(first["generation"], current["generation"])
        self.assertIsNone(self.call("renew", **first, ttl_ms=15000))
        self.assertFalse(self.call("release", **first))
        due = self.call("time")
        self.call("upsert_schedule", id="s", name="s", cron_expr="0 * * * *",
                  mode="leader", initial_next_run_at=due)
        tick = {"instance_id": "a", "expected_revision": 1, "trigger_source": "schedule",
                    "schedule_id": "s", "run_id": "tick", "scheduled_for": due, "next_run_at": due+60000}
        self.reject("fencing_mismatch", "claim_schedule_run", generation=first["generation"], **tick)
        self.call("claim_schedule_run", generation=current["generation"], **tick)
        self.assertTrue(self.call("release", **current))
        expiry = self.call("time") + 100
        self.call("cache_set", key="memo", value_json="null", expires_at=expiry)
        self.assertEqual(self.call("cache_get", key="memo"), "null")
        self.wait_until(expiry)
        self.assertIsNone(self.call("cache_get", key="memo"))

    def test_cache_deadline_is_exclusive(self):
        # Seed an exact-deadline entry in the same Redis script invocation.
        # A client sleep cannot reliably hit this one-millisecond boundary.
        prefix = b"""
local t = redis.call('TIME')
local ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('SET', KEYS[1] .. ':v1/cache:edge', 'null', 'PXAT', ms)
"""
        reply = self.db.cmd("EVAL", prefix + SCRIPT, 1, self.prefix, "cache_get", '{"key":"edge"}')
        self.assertEqual(json.loads(reply), {"data": None})
        self.call("cache_set", key="permanent", value_json="null")
        for key, expected in (("permanent", "null"), ("edge", None), ("missing", None)):
            reply = self.db.cmd("EVAL_RO", SCRIPT, 1, self.prefix, "cache_get", json.dumps({"key": key}))
            self.assertEqual(json.loads(reply), {"data": expected})

    def test_ready_heads_agree_with_sorted_eligible_jobs(self):
        """Compare the indexed merge to a scan oracle across pauses and retries."""
        rng = random.Random(42)
        types = ["t0", "t1", "t2"]
        for i in range(12):
            self.call("submit_run", id=f"r{i}", task_type=types[i % 3],
                      run_concurrency=1 + i % 4,
                      items=[{"priority": rng.randint(-9, 9)} for _ in range(7)])
        for i in range(25):
            self.call("enqueue", id=f"j{i}", job_type=types[i % 3],
                      priority=rng.randint(-20, 20))
        for step in range(45):
            jobs = self.call("list_jobs", limit=130)
            runs = {run["id"]: run for run in self.call("list_runs")}
            accepted = rng.sample(types, rng.randint(1, 3))
            expected = []
            for ident, run in runs.items():
                states = [j["status"] for j in jobs if j.get("run_id") == ident]
                for status in ("running", "dead", "completed", "cancelled"):
                    field = "failed" if status == "dead" else status
                    self.assertEqual(run[field + "_items"], states.count(status))
            for job in sorted(jobs, key=lambda j: (-j["priority"], j["run_at"], j["id"])):
                if job["job_type"] not in accepted or job["status"] not in ("pending", "retry_wait"):
                    continue
                run = runs.get(job.get("run_id"))
                if run:
                    if run["control_status"] != "active" or run["running_items"] >= run["run_concurrency"]:
                        continue
                    run["running_items"] += 1
                expected.append(job["id"])
            limit = rng.randint(1, 10)
            claims = self.call("claim", worker_id="w", limit=limit, accepted_job_types=accepted)
            self.assertEqual(expected[:limit], [c["job"]["id"] for c in claims], step)
            for c in claims:
                outcome = rng.choice(["complete", "complete", "fail", "retry", "cancel"])
                if outcome == "complete":
                    self.call("complete", **owner(c))
                elif outcome == "cancel":
                    self.call("cancel_job", job_id=c["job"]["id"])
                else:
                    self.call("fail_or_retry", **owner(c), error_message="error",
                              retry_at=self.call("time") if outcome == "retry" else None)
            if step < 15:
                run = rng.choice(list(runs.values()))
                # Fetch current state after completions, not the pre-claim snapshot.
                run = self.call("get_run", run_id=run["id"])
                if run["status"] in ("pending", "running"):
                    op = "pause_run" if run["control_status"] == "active" else "resume_run"
                    self.call(op, run_id=run["id"])

    def test_revision_overflow_and_invalid_requests(self):
        self.reject("invalid_argument", "upsert_schedule", id="s", name="s",
                    interval_seconds=10, cron_expr="* * * * *")
        self.reject("invalid_argument", "claim", worker_id="w", limit=0)
        self.reject("invalid_argument", "list_jobs", before_ms=12)
        self.reject("invalid_argument", "enqueue", job_type="t", id="j", payload_json={})
        self.reject("invalid_argument", "submit_run", task_type="t", id="r", items=[])
        self.call("enqueue", id="j1", job_type="t")
        j = self.call("enqueue", id="j2", job_type="t")["job"]
        j["fencing_token"] = "9223372036854775807"
        self.db.cmd("HSET", self.namespace + "jobs", "j2", json.dumps(j))
        self.reject("invalid_state_transition", "claim", worker_id="w", limit=2)
        self.assertEqual(self.call("queue_stats")[0]["running"], 0)
        self.db.cmd("DEL", self.namespace + "version")
        self.reject("invalid_state_transition", "enqueue", id="j3", job_type="t")
        self.db.cmd("SET", self.namespace + "version", "unknown")
        self.reject("invalid_state_transition", "enqueue", id="j3", job_type="t")


if __name__ == "__main__":
    isolated_service("redis")
    unittest.main()
