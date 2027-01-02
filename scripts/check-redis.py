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

    def send(self, *args):
        msg = [b"*%d\r\n" % len(args)]
        for arg in args:
            data = arg if isinstance(arg, bytes) else str(arg).encode()
            msg.extend((b"$%d\r\n" % len(data), data, b"\r\n"))
        self.sock.sendall(b"".join(msg))

    def cmd(self, *args):
        self.send(*args)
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

    def clock(self, ms, budget=None):
        """Override only Redis TIME in a test wrapper, never a production argument."""
        probe = ""
        if budget is not None:
            probe = f"""
            if cmd == 'HGET' and (...) == KEYS[1] .. ':v1/jobs' then
                inspected = inspected + 1
                assert(inspected <= {budget}, 'candidate budget')
            end
            """
        wrapper = f"""
        local real, inspected = redis, 0
        local redis = {{call=function(cmd, ...)
            if cmd == 'TIME' then return {{{ms // 1000}, {ms % 1000 * 1000}}} end
            {probe}
            return real.call(cmd, ...)
        end}}
        """
        self.sha = self.db.cmd("SCRIPT", "LOAD", wrapper.encode() + SCRIPT)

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

    def test_portable_cron_writes_and_stored_execution_barrier(self):
        data = json.loads((Path(__file__).resolve().parents[1] / "spec/v1/conformance/timezones.json").read_bytes())
        for expr in [*data["invalid_cron"], "* * * * *".rjust(4097)]:
            self.reject("invalid_argument", "upsert_schedule", id="bad", cron_expr=expr)
        self.reject("not_found", "get_schedule", schedule_id="bad")
        for expr in ["* * * * *".rjust(4096), *(example[1] for example in data["cron"])]:
            row = self.call("upsert_schedule", id="s", cron_expr=expr, initial_next_run_at=900)
            self.assertEqual(row["cron_expr"], expr)
        table = self.namespace + "schedules"
        old = dict(row, cron_expr="15/20 9 * * 1-5")
        self.db.cmd("HSET", table, "s", json.dumps(old))
        self.reject("invalid_state_transition", "claim_schedule_run", schedule_id="s",
                    instance_id="i", trigger_source="manual", run_id="run")
        self.assertEqual(json.loads(self.db.cmd("HGET", table, "s")), old)

    def test_calendar_name_barrier_and_legacy_rebind(self):
        self.clock(1000)
        row = dict(id="local", interval_seconds=60, initial_next_run_at=900)
        for name in ("CST", "Local", "bad/zone"):
            self.reject("invalid_argument", "upsert_schedule", **row, timezone=name)
        created = self.call("upsert_schedule", **row, timezone="us/pacific")
        self.assertEqual(created["timezone"], "America/Los_Angeles")
        table = self.namespace + "schedules"
        self.db.cmd("HSET", table, row["id"], json.dumps(dict(created, timezone="US/Pacific")))
        same = self.call("upsert_schedule", **dict(row, initial_next_run_at=5000), timezone=created["timezone"])
        self.assertEqual((same["revision"], same["next_run_at"]), (1, 900))
        self.assertEqual(json.loads(self.db.cmd("HGET", table, row["id"]))["timezone"], "US/Pacific")
        self.db.cmd("HSET", table, row["id"], json.dumps(dict(created, timezone="CST")))
        self.reject("invalid_state_transition", "claim_schedule_run", schedule_id="local",
                    trigger_source="manual", run_id="bad", instance_id="i")
        self.assertEqual(self.call("list_schedules")[0]["timezone"], "CST")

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


class Governance(RedisFixture):
    def test_missing_or_unknown_marker_cannot_be_bootstrapped_by_a_reader(self):
        marker = self.namespace + "version"
        self.assertEqual(self.call("list_queue_pauses"), [])
        self.assertIsNone(self.db.cmd("GET", marker))
        self.reject("invalid_state_transition", "upgrade_storage")
        self.call("upsert_worker", worker_id="w")
        self.assertEqual(self.db.cmd("GET", marker), "0004")
        self.db.cmd("DEL", marker, self.namespace + "initialized")
        self.reject("invalid_state_transition", "pause_queue", queue="q", id="p")
        self.assertIsNone(self.db.cmd("GET", marker))
        self.db.cmd("SET", marker, "0005")
        self.reject("invalid_state_transition", "upgrade_storage")
        self.assertEqual(self.db.cmd("GET", marker), "0005")

    def test_offline_upgrade_is_paged_and_preserves_proofs(self):
        p = self.namespace
        self.clock(100)
        self.call("enqueue", id="j", job_type="t", submission_id="kept")
        j = self.call("get_job", job_id="j")
        j["fencing_token"] = "9007199254740993"
        self.db.cmd("HSET", p+"jobs", "j", json.dumps(j))
        # Recreate just the 0001 indexes. No 0002 worker/dead indexes or sentinel.
        for i in range(3):
            name = f"i{i}"
            w = {"worker_id": name, "started_at": 1, "last_heartbeat_at": 1, "expires_at": 10}
            self.db.cmd("HSET", p+"workers", name, json.dumps(w))
            self.db.cmd("ZADD", p+"workers:ids", 0, name)
            rl = {"resource_key": name, "max_concurrency": 1, "next_allowed_at": 200}
            if i:
                rl["min_interval_ms"] = i - 1
            self.db.cmd("HSET", p+"resource_limits", name, json.dumps(rl))
            self.db.cmd("ZADD", p+"resource_limits:keys", 0, name)
            dead = dict(j, id=name, status="dead", finished_at=101+i, last_error_code="busy")
            self.db.cmd("HSET", p+"jobs", name, json.dumps(dead))
            self.db.cmd("ZADD", p+"list:--4:dead", 0, f"{100:014}{name}")
        self.db.cmd("DEL", p+"initialized")
        self.db.cmd("SET", p+"version", "0001")
        self.reject("invalid_state_transition", "time")
        self.reject("invalid_argument", "upgrade_storage", limit=65)
        self.reject("invalid_argument", "upgrade_storage", from_version="0001", to_version="0002")
        self.assertIsNone(self.db.cmd("GET", p+"upgrade"))
        for _ in range(9):
            self.assertEqual(self.db.cmd("GET", p+"version"), "0001")
            self.reject("invalid_state_transition", "claim", worker_id="w")
            result = self.call("upgrade_storage", limit=1)
            self.assertEqual((result["inspected"], result["done"]), (1, False))
        self.assertEqual(self.db.cmd("GET", p+"version"), "0002")
        self.assertIsNone(self.db.cmd("GET", p+"upgrade"))
        self.reject("invalid_state_transition", "time")
        self.assertEqual(self.call("upgrade_storage", limit=1), {"version": "0004", "done": True, "inspected": 0})
        self.assertEqual([r.get("next_allowed_at") for r in self.call("list_resource_limits")], [None, None, 200])
        self.assertEqual(len(self.call("preview_dead_jobs", error_code="busy")), 3)
        self.assertEqual(self.call("cleanup", workers_ms=1)["workers"], 3)
        self.assertEqual(self.call("enqueue", id="new", submission_id="kept", job_type="t")["job"], j)
        self.assertEqual(self.call("claim", worker_id="w")[0]["job"]["fencing_token"], "9007199254740994")

    def test_scopes_are_independent_idempotent_and_atomic_with_claim(self):
        self.clock(10)
        scope = {"queue": "q:x", "job_type": "y"}
        queue = {"queue": "q:x"}
        self.call("pause_job_type", id="a", **scope)
        self.call("pause_queue", id="b", **queue)
        self.call("pause_job_type", id="c", queue="q", job_type="x:y")
        self.clock(11)
        self.call("pause_job_type", id="unused", **scope)
        self.reject("already_exists", "pause_queue", id="c", queue="z")
        self.reject("invalid_argument", "pause_job_type", id="d", job_type="", **queue)
        self.reject("invalid_argument", "resume_queue", **scope)
        self.assertEqual([r["id"] for r in self.call("list_queue_pauses")], ["c", "b", "a"])
        self.assertEqual(self.call("list_queue_pauses", **queue, before_ms=10, before_id="b"),
                         [{**scope, "id": "a", "paused_at": 10}])
        self.call("enqueue", id="first", priority=10, **scope)
        self.call("enqueue", id="other", job_type="other", **queue)
        self.call("submit_run", id="r", task_type="y", items=[{}, {}], run_concurrency=2, **queue)
        self.assertEqual(self.call("claim", worker_id="w", **queue), [])
        for _ in range(2):
            self.assertEqual(self.call("resume_queue", **queue), {**queue, "paused": False})
        self.assertEqual(self.call("claim", worker_id="w", **queue, accepted_job_types=["y"]), [])
        other, = self.call("claim", worker_id="w", **queue, limit=4)
        self.assertEqual(other["job"]["id"], "other")
        self.call("pause_queue", id="d", **queue)
        self.call("resume_job_type", **scope)
        self.call("heartbeat", **owner(other))
        self.call("complete", **owner(other))
        self.assertEqual(self.call("claim", worker_id="w", **queue), [])
        self.assertEqual(self.call("get_job", job_id="first")["attempts"], 0)
        self.call("resume_queue", **queue)
        self.assertEqual(len(self.call("claim", worker_id="w", **queue, limit=3)), 3)
        self.assertEqual(self.call("get_run", run_id="r")["running_items"], 2)

    def test_claim_windows_and_priority_recovery(self):
        fixture = json.loads((Path(__file__).resolve().parents[1] /
                              "spec/v1/conformance/claim-windows.json").read_text())
        self.clock(1000, fixture["candidate_budget"])
        for mode in ("capacity", "cooldown"):
            for shape in fixture["shapes"]:
                for window in [*fixture["windows"], {"blocked_count": 1023, "max_calls": 16}]:
                    n = window["blocked_count"]
                    name = f"{mode}-{shape}-{n}"
                    with self.subTest(case=name):
                        self.call("upsert_resource_limit", resource_key=name, max_concurrency=1)
                        if mode == "capacity":
                            self.call("enqueue", queue="holder", id=name+"-h", job_type="t", concurrency_key=name)
                            held, = self.call("claim", queue="holder", worker_id="h")
                        else:
                            self.call("cooldown_resource", resource_key=name, delay_ms=100)
                        items = [{**fixture["blocked"], "concurrency_key": name}] * n + [fixture["winner"]]
                        if shape == "run":
                            self.call("submit_run", queue=name, id=name, task_type="t", items=items)
                        else:
                            self.call("enqueue_batch", items=[dict(j, id=f"{name}-{i:04}", queue=name, job_type="t")
                                                             for i, j in enumerate(items)])
                        claim = {"queue": name, "worker_id": "w", "limit": fixture["limit"]}
                        if n % 2:
                            claim["accepted_job_types"] = ["absent", "t"]
                        for _ in range(window["max_calls"]):
                            jobs = self.call("claim", **claim)
                            if jobs:
                                break
                        self.assertEqual([row["job"]["concurrency_key"] for row in jobs], ["B"])
                        self.call("complete", **owner(jobs[0]))
                        if mode == "capacity":
                            self.call("complete", **owner(held))
                        else:
                            self.clock(1100, fixture["candidate_budget"])
                        high, = self.call("claim", **claim)
                        self.assertEqual((high["job"]["concurrency_key"], high["job"]["attempts"]), (name, 1))
                        self.clock(1000, fixture["candidate_budget"])

    def test_mixed_gate_proof_is_invalidated_by_either_key(self):
        self.clock(100, 256)
        for key in ("A", "B"):
            self.call("upsert_resource_limit", resource_key=key, max_concurrency=1)
            self.call("cooldown_resource", resource_key=key, delay_ms=200 if key == "A" else 100)
        for queue in ("two", "released"):
            rows = [{"id": f"{queue}{i:03}", "queue": queue, "job_type": "t", "priority": 10,
                     "concurrency_key": "AB"[i % 2]} for i in range(640)]
            self.call("enqueue_batch", items=[*rows, dict(id=queue, queue=queue, job_type="t")])
            self.assertEqual(self.call("claim", queue=queue, worker_id="w"), [])
        self.assertEqual(self.call("claim", queue="two", worker_id="w"), [])
        winner, = self.call("claim", queue="two", worker_id="w")
        self.assertEqual(winner["job"]["id"], "two")
        self.clock(200, 256)
        first, = self.call("claim", queue="released", worker_id="w")
        self.assertEqual(first["job"]["id"], "released001")

    def test_interleaved_run_heads_keep_a_bounded_ordered_frontier(self):
        self.clock(100, 256)
        self.call("upsert_resource_limit", resource_key="A", max_concurrency=1)
        self.call("cooldown_resource", resource_key="A", delay_ms=100)
        for queue in ("inner", "outer"):
            claim = {"queue": queue, "worker_id": "w"}
            if queue == "inner":
                claim["accepted_job_types"] = ["t"]
            for i in range(256):
                # All published heads outrank every second member. Reopening
                # these same 256 Runs each time would leave every tail hidden.
                second = {"priority": 10, "concurrency_key": "A"}
                if queue == "inner" and i == 245:
                    second = {"priority": 5, "concurrency_key": "B"}
                self.call("submit_run", id=f"{queue}{i:03}", task_type="t", queue=queue,
                          items=[{"priority": 20, "concurrency_key": "A"}, second])
            self.call("enqueue", id=queue, queue=queue, job_type="t", concurrency_key="C")
            self.assertEqual(self.call("claim", **claim), [])
            for _ in range(8):
                if jobs := self.call("claim", **claim):
                    break
            winner, = jobs
            self.assertEqual(winner["job"]["concurrency_key"], "B" if queue == "inner" else "C")
            self.call("complete", **owner(winner))
            self.assertEqual(self.call("claim", **claim), [])
            self.clock(200, 256)
            high, = self.call("claim", **claim)
            self.assertEqual(high["job"]["priority"], 20)
            self.call("complete", **owner(high))
            self.clock(100, 256)

    def test_skip_proof_expires_on_gate_open_arrival_and_reorder(self):
        self.clock(100, 256)
        self.call("upsert_resource_limit", resource_key="A", min_interval_ms=0)
        self.call("cooldown_resource", resource_key="A", delay_ms=100)
        self.call("enqueue_batch", items=[{"id": f"a{i:03}", "job_type": "t", "priority": 10,
                                               "concurrency_key": "A", "dedup_key": str(i)} for i in range(520)])
        self.call("enqueue", id="tail", job_type="t")
        self.assertEqual(self.call("claim", worker_id="w"), [])
        self.call("enqueue", id="new", job_type="t", priority=11)
        self.assertEqual(self.call("claim", worker_id="w")[0]["job"]["id"], "new")
        self.assertEqual(self.call("claim", worker_id="w"), [])
        self.call("enqueue", id="bump", dedup_key="500", job_type="t", priority=30)
        self.assertEqual(self.call("claim", worker_id="w"), [])
        self.clock(200, 256)
        self.assertEqual(self.call("claim", worker_id="w")[0]["job"]["id"], "a500")

    def test_independent_gates_and_lost_cooldown_reply(self):
        self.clock(100)
        key = {"resource_key": "A"}
        self.reject("not_found", "cooldown_resource", **key, delay_ms=1)
        self.call("upsert_resource_limit", **key, max_concurrency=3)
        for delay in (0, 86400001, 1.5, True, "10"):
            self.reject("invalid_argument", "cooldown_resource", **key, delay_ms=delay)
        self.assertNotIn("cooldown_until", self.call("get_resource_limit", **key))
        self.call("enqueue_batch", items=[{"id": j, "job_type": "t", "concurrency_key": "A"} for j in "abc"])
        # Send exactly once, confirm commit on a second connection, drop the first reply unread.
        with Connection() as client:
            client.send("EVALSHA", self.sha, 1, self.prefix, "cooldown_resource",
                        json.dumps({**key, "delay_ms": 5000}))
            until = time.monotonic() + 5
            while "cooldown_until" not in self.call("get_resource_limit", **key):
                self.assertLess(time.monotonic(), until)
        self.clock(101)
        self.assertEqual(self.call("cooldown_resource", **key, delay_ms=20), 5100)
        self.reject("invalid_state_transition", "delete_resource_limit", **key)
        self.call("upsert_resource_limit", **key, min_interval_ms=0)
        self.assertEqual(self.call("claim", worker_id="w"), [])
        self.clock(5100)
        self.call("upsert_resource_limit", **key, min_interval_ms=1000)
        first, = self.call("claim", worker_id="w", limit=3)
        self.call("complete", **owner(first))
        self.assertEqual(self.call("upsert_resource_limit", **key, min_interval_ms=10)["next_allowed_at"], 6100)
        self.assertEqual(self.call("cooldown_resource", **key, delay_ms=20), 5120)
        self.clock(5120)
        self.assertEqual(self.call("claim", worker_id="w"), [])
        self.assertNotIn("next_allowed_at", self.call("upsert_resource_limit", **key, max_concurrency=1))
        second, = self.call("claim", worker_id="w")
        self.call("fail_or_retry", **owner(second), retry_at=5300, error_message="429")
        self.assertEqual(self.call("get_resource_limit", **key)["cooldown_until"], 5120)
        self.assertTrue(self.call("delete_resource_limit", **key))
        self.assertNotIn("cooldown_until", self.call("upsert_resource_limit", **key, min_interval_ms=0))
        self.assertEqual(self.call("claim", worker_id="w")[0]["job"]["id"], "c")

    def test_invalid_batch_or_last_deadline_cannot_reserve_a_prefix(self):
        self.clock(100)
        valid = {"id": "a", "job_type": "t"}
        for bad in ({"execution_timeout_ms": 0}, {"execution_timeout_ms": 86400001},
                    {"execution_timeout_ms": 1.2}, {"expires_at": 100}, {"run_at": 101, "expires_at": 101}):
            self.reject("invalid_argument", "enqueue_batch", items=[valid, {**bad, "id": "b", "job_type": "t"}])
        self.reject("invalid_argument", "submit_run", id="r", task_type="t", items=[{}, {"expires_at": 99}])
        self.assertEqual(self.call("list_jobs"), [])
        self.assertEqual(self.call("list_runs"), [])
        self.clock(99999999999989)
        self.call("enqueue", **valid)
        self.call("enqueue", id="b", job_type="t", execution_timeout_ms=11)
        self.call("upsert_resource_limit", resource_key="A", max_concurrency=1)
        self.reject("invalid_argument", "cooldown_resource", resource_key="A", delay_ms=11)
        self.reject("invalid_argument", "claim", worker_id="w", limit=2, lease_duration_ms=1)
        self.assertEqual(self.call("list_attempts", job_id="a"), [])
        self.assertEqual(self.call("get_job", job_id="a")["fencing_token"], "0")

    def test_attempt_deadlines_and_late_rescue(self):
        self.clock(100)
        claims = []
        for name, lease in (("renew", 25), ("tie", 50), ("short", 20)):
            self.call("enqueue", id=name, job_type="t", execution_timeout_ms=50,
                      max_attempts=2 if name == "renew" else 1)
            claim, = self.call("claim", worker_id="w", lease_duration_ms=lease)
            self.assertEqual(claim["attempt"]["execution_deadline"], 150)
            self.assertEqual(claim["job"]["locked_until"], 100 + lease)
            claims.append(claim)
        proof = owner(claims[0])
        self.clock(110)
        self.call("heartbeat", **proof, lease_duration_ms=1000)
        self.assertEqual(self.call("get_job", job_id="renew")["locked_until"], 150)
        self.clock(150)
        for op in ("heartbeat", "complete", "fail_or_retry"):
            self.reject("fencing_mismatch", op, **proof, error_message="too late")
        replies = self.race("rescue_expired_leases")
        self.assertCountEqual([j for result in replies for j in result["data"]], ["renew", "tie", "short"])
        for claim in claims:
            name = claim["job"]["id"]
            a, = self.call("list_attempts", job_id=name)
            self.assertEqual((a["status"], a["error_code"]),
                             ("lost", "lease_expired" if name == "short" else "execution_timeout"))
        self.clock(151)
        next_claim, = self.call("claim", worker_id="w")
        self.assertEqual((next_claim["job"]["locked_until"], next_claim["job"]["fencing_token"]), (201, "2"))

    def test_expiry_receipt_and_paused_run_settle_once(self):
        self.clock(100)
        item = {"job_type": "t", "dedup_key": "shared", "submission_id": "rec", "run_at": 150, "expires_at": 200}
        self.call("pause_queue", queue="default", id="p")
        self.call("enqueue", id="j", **item)
        self.call("submit_run", id="r", task_type="t", items=[{"expires_at": 210}])
        self.call("pause_run", run_id="r")
        self.clock(199)
        self.assertEqual(self.call("expire_jobs"), 0)
        self.clock(210)
        self.reject("invalid_argument", "expire_jobs", limit=65)
        self.assertFalse(self.call("enqueue", id="bump", job_type="t", dedup_key="shared",
                                   priority=99)["priority_bumped"])
        self.assertEqual(self.call("expire_jobs", limit=1), 1)
        self.assertEqual(self.call("get_job", job_id="j")["last_error_code"], "job_expired")
        self.assertEqual(sum(r["data"] for r in self.race("expire_jobs", limit=1)), 1)
        r = self.call("get_run", run_id="r")
        self.assertEqual((r["status"], r["cancelled_items"], r["failed_items"]), ("failed", 1, 0))
        self.assertEqual(self.call("enqueue", id="reconcile", **item)["job"]["id"], "j")
        self.assertFalse(self.call("enqueue", id="new", job_type="t", dedup_key="shared")["deduplicated"])
        self.reject("invalid_state_transition", "clone_run", id="other", source_run_id="r")
        self.assertEqual(self.call("list_attempts", job_id="j"), [])
        self.assertEqual(self.call("preview_dead_jobs"), [])

    def test_expiry_is_not_running_timeout(self):
        self.clock(100)
        for name in ("finish", "retry", "lost", "last", "permanent", "waiting"):
            self.call("enqueue", id=name, job_type=name, expires_at=150, max_attempts=1 if name == "last" else 2,
                      execution_timeout_ms=50 if name == "lost" else None)
        proofs = {name: owner(self.call("claim", worker_id="w", accepted_job_types=[name])[0])
                  for name in ("finish", "retry", "lost", "last", "permanent")}
        self.clock(150)
        self.assertEqual(self.call("claim", worker_id="w"), [])
        self.call("heartbeat", **proofs["finish"])
        self.call("complete", **proofs["finish"])
        for name in ("retry", "last", "permanent"):
            j = self.call("fail_or_retry", **proofs[name], retry_at=None if name == "permanent" else 200,
                          error_code="busy", error_message="denied")
            self.assertEqual(j["status"], "cancelled" if name == "retry" else "dead")
        self.reject("invalid_state_transition", "retry_dead_job", job_id="last")
        self.assertEqual(self.call("rescue_expired_leases"), ["lost"])
        self.assertEqual(self.call("expire_jobs"), 1)
        for name, status, cause in [("lost", "lost", "execution_timeout"), ("retry", "failed", "busy")]:
            self.assertEqual(self.call("get_job", job_id=name)["last_error_code"], "job_expired")
            attempt, = self.call("list_attempts", job_id=name)
            self.assertEqual((attempt["status"], attempt["error_code"]), (status, cause))

    def test_cancel_checks_binding_and_token(self):
        lookup = {"queue": "q", "dedup_key": "d"}
        old = {**lookup, "expected_job_id": "old", "expected_fencing_token": "0"}
        self.assertIsNone(self.call("get_job_by_dedup_key", **lookup))
        self.reject("not_found", "cancel_by_dedup_key", **old)
        self.call("enqueue", id="old", job_type="t", **lookup)
        claim, = self.call("claim", worker_id="w", queue="q")
        self.reject("invalid_state_transition", "cancel_by_dedup_key", **old)
        current = {**old, "expected_fencing_token": "1"}
        self.assertEqual(self.call("cancel_by_dedup_key", **current)["status"], "cancelled")
        self.reject("fencing_mismatch", "complete", **owner(claim))
        self.call("enqueue", id="new", job_type="t", **lookup)
        self.reject("invalid_state_transition", "cancel_by_dedup_key", **old)
        self.assertEqual(self.call("get_job_by_dedup_key", **lookup)["id"], "new")

    def test_dead_preview_filters_before_limit_and_replay_is_conditional(self):
        self.clock(100)
        self.call("submit_run", id="r", task_type="fetch", items=[{}])
        for name in ("a", "b", "wrong", "other", "private", "late"):
            self.call("enqueue", id=name, job_type="index" if name == "wrong" else "fetch",
                      queue="other" if name == "other" else "default")
        for q in ("default", "other"):
            claims = self.call("claim", worker_id="w", queue=q, limit=8)
            for claim in claims:
                name = claim["job"]["id"]
                self.clock(120 if name == "late" else 110)
                self.call("fail_or_retry", **owner(claim), error_message="failure",
                          error_code="private" if name == "private" else "busy")
        filters = {"queue": "default", "job_type": "fetch", "error_code": "busy", "finished_from": 110, "finished_before": 120}
        self.assertEqual(len(self.call("preview_dead_jobs")), 6)
        self.assertEqual(self.call("preview_dead_jobs", limit=1, **filters)[0]["id"], "b")
        self.assertEqual(self.call("preview_dead_jobs", before_ms=110, before_id="b", **filters)[0]["id"], "a")
        self.reject("invalid_argument", "preview_dead_jobs", finished_from=120, finished_before=120)
        member, = self.call("list_jobs", run_id="r")
        self.reject("invalid_state_transition", "retry_dead_job", job_id=member["id"], expected_fencing_token="1")
        self.clock(130)
        self.call("retry_dead_job", job_id="a", expected_fencing_token="1")
        again, = self.call("claim", worker_id="w")
        self.call("fail_or_retry", **owner(again), error_message="again")
        self.reject("invalid_state_transition", "retry_dead_job", job_id="a", expected_fencing_token="1")
        self.assertEqual([j["id"] for j in self.call("preview_dead_jobs", **filters)], ["b"])
        self.clock(150)
        self.call("cleanup", dead_ms=1, jobs_ms=1)
        self.assertEqual(self.call("preview_dead_jobs"), [])
        self.assertEqual(self.call("preview_dead_jobs", **filters), [])


class Steps(RedisFixture):
    def start(self, **options):
        self.clock(100)
        job = self.call("enqueue", id="j", job_type="t", max_attempts=3, **options)["job"]
        job["fencing_token"] = "9007199254740992"
        self.db.cmd("HSET", self.namespace + "jobs", "j", json.dumps(job))
        claim, = self.call("claim", worker_id="a", lease_duration_ms=100)
        return owner(claim)

    def test_no_backfill_or_intermediate_activation(self):
        proof = self.start()
        marker = self.namespace + "version"
        self.db.cmd("SET", marker, "0001")
        for version in ("0001", "0001", "0002", "0004", "0004"):
            if self.db.cmd("GET", marker) != "0004":
                self.reject("invalid_state_transition", "list_job_steps", job_id="j")
                self.reject("invalid_state_transition", "complete", **proof)
            self.assertEqual(self.call("upgrade_storage", limit=1),
                             dict(version=version, done=version == "0004", inspected=0))
        self.reject("invalid_argument", "upgrade_storage", to_version="0003")
        self.db.cmd("SET", marker, "0003")
        self.reject("invalid_state_transition", "list_job_steps", job_id="j")
        self.assertEqual(self.call("upgrade_storage"), dict(version="0004", done=True, inspected=0))
        self.assertIsNone(self.call("list_job_steps", job_id="none"))
        self.assertEqual(self.call("list_job_steps", job_id="j"), [])
        self.call("complete", **proof)
        self.assertEqual(self.db.cmd("EXISTS", self.namespace + "steps:j"), 0)

    def test_lost_reply_null_reuse_and_execution_cutoff(self):
        proof = self.start(execution_timeout_ms=10)
        key = dict(step_key="secret@v1")
        self.assertIsNone(self.call("load_step", **proof, **key))
        write = dict(result_json="null", label="download", **key)
        with Connection() as client:
            client.send("EVALSHA", self.sha, 1, self.prefix, "commit_step", json.dumps({**proof, **write}))
            until = time.monotonic() + 5
            while self.call("load_step", **proof, **key) is None:
                self.assertLess(time.monotonic(), until)
        self.assertEqual(self.call("load_step", **proof, **key), "null")
        self.assertTrue(self.call("commit_step", **proof, **write))
        self.assertEqual(self.db.cmd("PTTL", self.namespace + "steps:j"), -1)
        self.reject("invalid_state_transition", "commit_step", **proof, **key, result_json="null")
        row = dict(ordinal=1, label="download", committed_at=100, committed_attempt="9007199254740993", size_bytes=4)
        self.assertEqual(self.call("list_job_steps", job_id="j"), [row])
        # Check the independent Attempt cutoff, even with a stale longer Job lease.
        job = self.call("get_job", job_id="j")
        self.db.cmd("HSET", self.namespace+"jobs", "j", json.dumps(dict(job, locked_until=200)))
        self.clock(110)
        self.reject("fencing_mismatch", "load_step", **proof, **key)
        self.reject("fencing_mismatch", "commit_step", **proof, **write)
        self.db.cmd("HSET", self.namespace+"jobs", "j", json.dumps(job))
        self.assertEqual(self.call("rescue_expired_leases"), ["j"])
        next_claim, = self.call("claim", worker_id="b", attempt_limit=1)
        self.reject("fencing_mismatch", "commit_step", **proof, **write)
        for ms in (110, 111):
            self.clock(ms)
            self.assertEqual(self.call("load_step", **owner(next_claim), **key), "null")
        self.assertEqual(self.call("list_job_steps", job_id="j"),
                         [dict(row, reused_attempt="9007199254740994", reused_at=110)])

    def test_codec_and_conflicting_replies(self):
        proof = self.start()
        corpus = json.loads((Path(__file__).resolve().parents[1] / "spec/v1/conformance/steps.json").read_text())
        for key in corpus["invalid_keys"]:
            self.reject("invalid_argument", "commit_step", **proof, step_key=key, result_json="0")
        for label in ("", "x@v1", "a"*65, " spaces", "x\ny"):
            self.reject("invalid_argument", "commit_step", **proof, step_key="x@v1", label=label, result_json="0")
        for raw in ("", "no", "null null", '"'+"a"*4095+'"'):
            self.reject("invalid_argument", "commit_step", **proof, step_key="x@v1", result_json=raw)
        self.assertEqual(self.db.cmd("EXISTS", self.namespace+"steps:j"), 0)
        for i, raw in enumerate(corpus["valid_json"]):
            key = dict(step_key=f"r{i}@v1")
            self.assertTrue(self.call("commit_step", **proof, **key, result_json=raw, label="🌱"*64))
            self.assertEqual(self.call("load_step", **proof, **key), raw)
        replies = self.race("commit_step", **proof, step_key="x@v1", result_json=str)
        self.assertEqual(replies.count({"data": True}), 1)
        self.assertEqual(replies.count({"error": "invalid_state_transition"}), 7)
        self.assertEqual(self.call("load_step", **proof, step_key="x@v1"), str(replies.index({"data": True})))

    def capacity(self, values):
        proof = self.start()
        for i, value in enumerate(values):
            self.call("commit_step", **proof, step_key=f"k{i}@v1", result_json=value)
        replies = self.race("commit_step", **proof, step_key=lambda i: f"win{i}@v2", result_json="1")
        self.assertEqual(replies.count({"data": True}), 1)
        self.assertEqual(replies.count({"error": "invalid_state_transition"}), 7)
        rows = self.call("list_job_steps", job_id="j")
        self.assertEqual([r["ordinal"] for r in rows], list(range(1, len(values)+2)))
        self.assertEqual([r["size_bytes"] for r in rows], [len(s.encode()) for s in values]+[1])
        self.call("complete", **proof)

    def test_last_slot(self):
        self.capacity(["1"] * 31)

    def test_last_byte(self):
        self.capacity(['"' + "🌱" * 1023 + 'aa"'] * 3 + ['"' + "b" * 4093 + '"'])


class Dispatch(RedisFixture):
    target = {"queue": "bulk", "job_type": "fetch", "payload_json": '{"v":9007199254740993}'}
    automatic = {"schedule_id": "s", "instance_id": "a", "trigger_source": "schedule",
                 "scheduled_for": 10, "next_run_at": 1010, "expected_revision": 1}

    def declare(self, name="s", revision=0, **options):
        return self.call("declare_schedule", id=name, expected_revision=revision, interval_seconds=1,
                         **{"initial_next_run_at": 10, "target": self.target, **options})

    def test_delivery_cas_and_manual_intent(self):
        self.clock(1)
        self.declare()
        self.reject("invalid_state_transition", "pause_schedule", schedule_id="s")
        self.reject("invalid_state_transition", "claim_schedule_run", schedule_id="s",
                    run_id="legacy", instance_id="a", trigger_source="manual")
        self.clock(10)
        race = self.race("dispatch_schedule", **self.automatic, run_id=lambda i: f"run{i}", job_id=lambda i: f"job{i}")
        self.assertEqual(sum(r.get("error") == "invalid_state_transition" for r in race), 7)
        receipt, = [r["data"] for r in race if "data" in r]
        self.assertEqual((receipt["outcome"], receipt["job_status"]), ("enqueued", "pending"))
        self.assertEqual(self.call("list_due_schedules", cutoff=10), [])
        self.call("set_schedule_paused", schedule_id="s", expected_revision=1, paused=True)
        manual = dict(schedule_id="s", expected_revision=2, trigger_source="manual", instance_id="a", request_id="a"*32)
        self.reject("invalid_argument", "dispatch_schedule", **manual, job_id="j", queue="other")
        results = self.race("dispatch_schedule", **manual, job_id=lambda i: f"m{i}")
        self.assertEqual(len({r["data"]["job_id"] for r in results}), 1)
        self.assertEqual(len(self.call("list_jobs")), 2)
        self.assertEqual(self.call("get_schedule", schedule_id="s")["next_run_at"], 1010)
        page = self.call("list_schedule_deliveries", schedule_id="s", limit=1)
        after, = self.call("list_schedule_deliveries", schedule_id="s", before_ms=10, before_id=page[0]["id"])
        self.assertNotEqual(page[0]["id"], after["id"])
        self.assertNotIn("payload_json", json.dumps(self.call("list_schedule_definitions")))
        self.assertEqual(self.call("get_job", job_id=receipt["job_id"])["payload_json"], self.target["payload_json"])
        self.call("unregister_schedule", schedule_id="s", expected_revision=2)
        self.assertEqual(self.call("list_schedules"), [])
        self.assertEqual(self.call("list_schedule_definitions", schedule_id="s"),
                         [{"id": "s", "revision": 3, "deleted": True, "kind": "enqueue"}])
        self.assertEqual(len(self.call("list_schedule_deliveries", schedule_id="s")), 2)
        self.clock(5)
        self.reject("invalid_state_transition", "declare_schedule", id="s", expected_revision=3, target=self.target,
                    interval_seconds=1, initial_next_run_at=10)
        self.assertEqual(self.declare(revision=3, initial_next_run_at=11)["revision"], 4)
        self.reject("invalid_state_transition", "dispatch_schedule", **manual, job_id="again")
        self.assertEqual(len(self.call("list_jobs")), 2)

    def test_dedup_conflict_no_cursor_advance_and_live_leader(self):
        # The TIME shim does not affect Redis' real PXAT expiration clock.
        base = self.call("time") + 1000
        self.clock(base)
        self.declare(mode="leader", initial_next_run_at=base+10, target=dict(self.target, dedup_key="same"))
        self.call("enqueue", id="old", job_type="other", queue="bulk", dedup_key="same")
        self.clock(base+10)
        tick = dict(self.automatic, scheduled_for=base+10, next_run_at=base+1010, run_id="delivery", job_id="next")
        self.reject("fencing_mismatch", "dispatch_schedule", **tick, generation="1")
        g = self.call("try_acquire", holder_id="a", lock_name="scheduler", ttl_ms=5000)
        tick["generation"] = g["generation"]
        self.reject("already_exists", "dispatch_schedule", **tick)
        self.assertEqual(self.call("get_schedule", schedule_id="s")["next_run_at"], base+10)
        self.assertEqual(self.call("list_schedule_runs", schedule_id="s"), [])
        self.call("cancel_job", job_id="old")
        self.call("enqueue", id="active", job_type="fetch", queue="bulk", dedup_key="same", run_at=base+900, priority=-1)
        receipt = self.call("dispatch_schedule", **tick)
        self.assertEqual((receipt["outcome"], receipt["job_id"]), ("deduplicated", "active"))
        self.assertEqual(self.call("get_job", job_id="active")["run_at"], base+900)
        self.call("cancel_job", job_id="active")
        self.clock(base+100)
        self.call("cleanup", jobs_ms=1)
        self.assertIsNone(self.call("list_schedule_deliveries", schedule_id="s")[0]["job_status"])

    def test_due_page_seek_and_bounded_upgrade(self):
        self.clock(1)
        p = self.namespace
        for i in range(70):
            self.call("upsert_schedule", id=f"k{i:02}", name="cb", interval_seconds=1,
                      initial_next_run_at=10 if i < 66 else 100)
        self.db.cmd("DEL", p+"schedules:due", p+"schedule_ids:active")
        self.db.cmd("SET", p+"version", "0002")
        for i in range(5):
            self.reject("invalid_state_transition", "list_schedules")
            result = self.call("upgrade_storage", limit=16)
            self.assertEqual((result["inspected"], result["done"]), (16 if i < 4 else 6, i == 4))
            self.assertEqual(result["version"], "0004" if i == 4 else "0002")
        self.assertEqual(self.call("upgrade_storage")["inspected"], 0)
        self.clock(10)
        page = self.call("list_due_schedules", cutoff=10)
        self.assertEqual((len(page), page[-1]["id"]), (64, "k63"))
        args = dict(cutoff=10, after_ms=10, after_id="k63")
        self.assertEqual([s["id"] for s in self.call("list_due_schedules", **args)], ["k64", "k65"])
        self.call("pause_schedule", schedule_id="k64")
        self.call("unregister_schedule", schedule_id="k65", expected_revision=1)
        self.assertEqual(self.call("list_due_schedules", **args), [])
        self.reject("invalid_state_transition", "upsert_schedule", id="k65", name="cb", interval_seconds=1)
        self.call("upsert_schedule", id="k65", name="cb", interval_seconds=2,
                  expected_revision=2, initial_next_run_at=100)
        self.reject("invalid_state_transition", "upsert_schedule", id="k65", name="cb", interval_seconds=2)
        self.call("resume_schedule", schedule_id="k64")
        self.assertEqual([s["id"] for s in self.call("list_due_schedules", **args)], ["k64"])
        self.assertEqual(len(self.call("list_schedules")), 70)
        self.reject("invalid_argument", "list_due_schedules", limit=65, cutoff=10)

    def test_finish_generation_and_reopen(self):
        self.clock(100)
        self.call("submit_run", id="r", task_type="read", items=[{}], on_finish=self.target)
        for i in range(17):
            c, = self.call("claim", worker_id="a")
            self.call("fail_or_retry", **owner(c), error_message="failed")
            if i == 0:
                self.call("rerun_failed", source_run_id="r", id="child")
                self.call("cancel_run", run_id="child")
                self.assertEqual(self.call("list_run_finishes", run_id="child"), [])
            self.call("retry_dead_job", job_id=c["job"]["id"])
        c, = self.call("claim", worker_id="a")
        self.call("complete", **owner(c))
        self.reject("fencing_mismatch", "complete", **owner(c))
        rows = self.call("list_run_finishes", run_id="r")
        self.assertEqual([r["terminal_generation"] for r in rows], [str(n) for n in range(18, 2, -1)])
        self.assertEqual([r["status"] for r in rows[:2]], ["completed", "failed"])
        work = self.call("list_jobs", queue="bulk")
        self.assertEqual(len(work), 18)
        self.assertTrue(all(not j.get("run_id") for j in work))
        job = self.call("get_job", job_id=rows[0]["job_id"])
        payload = json.loads(job["payload_json"])
        self.assertEqual(payload["input"], {"v": 9007199254740993})
        self.assertEqual(payload["run"]["terminal_generation"], "18")
        self.clock(105)
        self.call("cleanup", jobs_ms=1)
        self.assertEqual(self.db.cmd("EXISTS", self.namespace+"run:finishes:r"), 0)
        self.assertEqual(len(self.call("list_jobs", queue="bulk")), 18)

    def test_whole_cancel_and_last_group_conflict_preflight(self):
        self.clock(10)
        self.call("submit_run", id="all", task_type="read", items=[{}, {}, {}],
                  on_finish=dict(self.target, when=["cancelled"]))
        self.call("claim", worker_id="a")
        self.call("cancel_run", run_id="all")
        row, = self.call("list_run_finishes", run_id="all")
        self.assertEqual((row["status"], row["cancelled_items"], row["outcome"]), ("cancelled", 3, "enqueued"))
        self.reject("invalid_argument", "submit_run", id="bad", task_type="read", items=[{}],
                    on_finish=dict(self.target, dedup_key="forbidden"))
        self.reject("invalid_argument", "submit_run", id="bad", task_type="read", items=[{}],
                    on_finish=dict(self.target, when=[]))
        for i in range(2):
            self.call("submit_run", id=f"r{i}", task_type="read", items=[{"expires_at": 20}],
                      on_finish=self.target)
        self.call("enqueue", id="fin_r1_1", job_type="collision", queue="other")
        self.clock(20)
        self.reject("already_exists", "expire_jobs")
        for i in range(2):
            self.assertEqual(self.call("get_run", run_id=f"r{i}")["status"], "pending")
            self.assertEqual(self.call("list_run_finishes", run_id=f"r{i}"), [])
        self.assertEqual(len(self.call("list_jobs", queue="bulk")), 1)

if __name__ == "__main__":
    isolated_service("redis")
    unittest.main()
