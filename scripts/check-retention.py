"""Black-box retention and interleaving checks. Run under scripts/test-services.sh."""
import json
import runpy
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from disposable import isolated_service

# Reuse the isolated namespace and RESP fixture, not an SDK or a second Lua model.
wire = runpy.run_path(str(Path(__file__).with_name("check-redis.py")))
owner = wire["owner"]
MAX_MS = 315360000000
ZERO = {"jobs": 0, "runs": 0, "schedule_runs": 0, "workers": 0}


class Retention(wire["RedisFixture"]):
    def elapsed(self):
        self.wait_until(self.call("time") + 2)

    def clean(self, jobs=0, runs=0, executions=0, workers=0, **options):
        self.assertEqual(self.call("cleanup", **options),
                         {"jobs": jobs, "runs": runs, "schedule_runs": executions, "workers": workers})

    def fixture(self, table, row):
        """Edit only this test's own fixture; never expose a record edit API."""
        self.assertEqual(self.db.cmd("HSET", self.namespace + table, row["id"], json.dumps(row)), 0)

    def terminal(self, key, status="completed", **options):
        self.call("enqueue", id=key, job_type=key, **options)
        if status == "cancelled":
            return self.call("cancel_job", job_id=key)
        c, = self.call("claim", worker_id="a", accepted_job_types=[key],
                       queue=options.get("queue", "default"))
        if status == "dead":
            return self.call("fail_or_retry", **owner(c), error_message="failed")
        return self.call("complete", **owner(c))

    def manual(self, sid, key, status="completed"):
        proof = {"schedule_id": sid, "run_id": key, "instance_id": "actor"}
        self.call("claim_schedule_run", **proof, trigger_source="manual")
        return self.call("finish_schedule_run", **proof, status=status)

    def simultaneous(self, calls):
        """Prepare independent connections, then release the actors together."""
        barrier = Barrier(len(calls), timeout=10)

        def run(action):
            with wire["Connection"]() as connection:
                barrier.wait()
                return self.invoke(*action, db=connection)

        with ThreadPoolExecutor(max_workers=len(calls)) as pool:
            return list(pool.map(run, calls))

    def test_disabled_and_invalid_windows_are_side_effect_free(self):
        self.clean()
        self.clean(jobs_ms=1, dead_ms=1, receipts_ms=1, schedule_runs_ms=1)
        self.assertEqual(self.db.cmd("EXISTS", self.namespace + "version",
                                     self.namespace + "cleanup:cursors"), 0)
        self.terminal("old")
        self.call("submit_run", id="r", task_type="a", items=[{}])
        self.call("cancel_run", run_id="r")
        self.call("upsert_schedule", id="s", name="s", interval_seconds=60)
        self.manual("s", "done")
        self.elapsed()
        policy = {"jobs_ms": 1, "dead_ms": 1, "receipts_ms": 1, "schedule_runs_ms": 1}
        for key in policy:
            for value in (-1, 0.5, True, "1", MAX_MS + 1):
                self.reject("invalid_argument", "cleanup", **{**policy, key: value})
        for limit in (0, -1, 1.5, 65, True, "2"):
            self.reject("invalid_argument", "cleanup", **policy, limit=limit)
        for disabled in ({}, dict.fromkeys(policy, 0), {"receipts_ms": 1}):
            # EVAL_RO doubles as a check for hidden writes in a disabled pass.
            result = self.db.cmd("EVAL_RO", wire["SCRIPT"], 1, self.prefix,
                                 "cleanup", json.dumps(disabled))
            self.assertEqual(json.loads(result), {"data": ZERO})
        self.clean(**dict.fromkeys(policy, MAX_MS), now=99999999999999)
        self.clean(jobs=2, runs=1, executions=1, **policy)
        self.assertEqual(self.call("queue_stats"), [])

    def test_maintenance_generation_and_worker_offline_windows(self):
        # Leader keys also have real Redis TTLs. Keep them beyond this test
        # while varying the sampled script time around the logical cutoff.
        base = self.call("time") + 60000
        self.clock(base)
        sched = self.call("try_acquire", lock_name="scheduler", holder_id="s", ttl_ms=1000)
        old = self.call("try_acquire", lock_name="maintenance", holder_id="a", ttl_ms=30)
        for wid, ttl in [("graceful", 100), ("vanished", 10), ("replaced", 5)]:
            self.call("upsert_worker", worker_id=wid, ttl_ms=ttl)
        self.call("enqueue", id="j", job_type="t")
        running, = self.call("claim", worker_id="vanished")
        self.clock(base + 1)
        self.call("deregister_worker", worker_id="graceful")
        self.clock(base + 20)
        self.clean(**old)
        self.clean(**old, workers_ms=20)
        for invalid in (1.2, -1, MAX_MS+1, True):
            self.reject("invalid_argument", "cleanup", **old, workers_ms=invalid)
        self.clock(base + 30)
        current = self.call("try_acquire", lock_name="maintenance", holder_id="b", ttl_ms=100)
        self.assertNotEqual(current["generation"], old["generation"])
        self.clock(base + 31)
        meta = '{"lang":"en"}'
        self.call("upsert_worker", worker_id="replaced", queues=["bulk"], job_types=["fetch"],
                  concurrency=2, metadata_json=meta, ttl_ms=100)
        for proof in (old, sched, {}):
            self.reject("fencing_mismatch", "cleanup", **proof, workers_ms=20)
        self.clean(**current, workers_ms=20, limit=1, workers=1)
        self.assertEqual([w["worker_id"] for w in self.call("list_workers")], ["replaced", "vanished"])
        self.clean(**current, workers_ms=20, limit=1, workers=1)
        self.clean(**current, workers_ms=20, limit=1)
        self.reject("not_found", "heartbeat_worker", worker_id="vanished")
        self.call("complete", **owner(running))
        w = self.call("heartbeat_worker", worker_id="replaced")
        self.assertEqual((w["started_at"], w["queues_json"], w["job_types_json"], w["concurrency"],
                          w["metadata_json"]), (base, '["bulk"]', '["fetch"]', 2, meta))
        w = self.call("heartbeat_worker", worker_id="replaced", queues=[], job_types=[], metadata_json="null")
        self.assertEqual((w["queues_json"], w["job_types_json"], w.get("metadata_json")), ("[]", "[]", None))
        self.assertTrue(self.call("renew", **sched, ttl_ms=1000))
        self.clock(base + 130)
        self.reject("fencing_mismatch", "cleanup", **current, workers_ms=1)
        self.clean(workers_ms=1)

    def test_worker_expiry_index_is_bounded_and_rechecks_replacement(self):
        self.clock(100)
        self.call("upsert_worker", worker_id="refresh", ttl_ms=100)
        self.call("upsert_worker", worker_id="race", ttl_ms=1)
        self.clock(150)
        expiry = self.namespace + "workers:expiry"
        self.db.cmd("ZADD", expiry, 10, "removed", 20, "refresh")
        self.db.cmd("ZADD", self.namespace + "workers:ids", 0, "removed")
        self.clean(workers_ms=20, limit=1)
        self.assertEqual(self.db.cmd("ZSCORE", expiry, "refresh"), "20")
        self.clean(workers_ms=20, limit=1)
        self.assertEqual(self.db.cmd("ZSCORE", expiry, "refresh"), "200")
        self.assertIsNone(self.db.cmd("ZSCORE", self.namespace + "workers:ids", "removed"))
        self.clean(workers_ms=0)
        results = self.simultaneous([("cleanup", {"workers_ms": 20, "limit": 1}),
                                     ("upsert_worker", {"worker_id": "race", "ttl_ms": 100})])
        self.assertIn(results[0]["data"]["workers"], (0, 1))
        self.assertEqual(results[1]["data"]["expires_at"], 250)
        self.clean(workers_ms=20)
        self.assertEqual(self.db.cmd("ZSCORE", expiry, "race"), "250")
        self.assertEqual([w["worker_id"] for w in self.call("list_workers")], ["race", "refresh"])

    def test_independent_windows_and_new_dedup_owner(self):
        queue = "jobs:猫"
        qkey = self.namespace + f"q:{len(queue.encode())}:{queue}"
        self.terminal("ordinary", queue=queue)
        self.terminal("cancel", "cancelled", queue=queue)
        self.terminal("with-key", queue=queue, dedup_key="k", submission_id="r")
        self.terminal("dead", "dead", queue=queue)
        self.terminal("dead-receipt", "dead", queue=queue, submission_id="d")
        self.call("enqueue", id="new", queue=queue, job_type="new", dedup_key="k")
        self.elapsed()
        self.clean(jobs=2, jobs_ms=1)
        self.clean(jobs=1, dead_ms=1)
        self.clean(jobs_ms=1, dead_ms=1, receipts_ms=MAX_MS)
        self.clean(jobs_ms=MAX_MS, dead_ms=MAX_MS, receipts_ms=1)
        for receipt, ident in (("r", "with-key"), ("d", "dead-receipt")):
            result = self.call("enqueue", id="never", queue=queue, job_type=ident, submission_id=receipt)
            self.assertTrue(result["deduplicated"])
            self.assertEqual(result["job"]["id"], ident)
        self.clean(jobs=1, jobs_ms=1, receipts_ms=1)
        self.assertEqual(self.db.cmd("HGET", qkey + ":dedup", "k"), "new")
        result = self.call("enqueue", id="duplicate", queue=queue, job_type="new", dedup_key="k")
        self.assertEqual((result["deduplicated"], result["job"]["id"]), (True, "new"))
        self.assertFalse(self.call("enqueue", id="again", job_type="with-key", queue=queue,
                                   submission_id="r")["deduplicated"])
        self.assertEqual(self.db.cmd("ZRANGE", qkey + ":dlq", 0, -1), ["dead-receipt"])
        self.clean(jobs=1, dead_ms=1, receipts_ms=1)
        self.assertEqual(self.db.cmd("EXISTS", qkey + ":dlq"), 0)
        self.assertEqual(self.db.cmd("HGET", qkey + ":receipts", "r"), "again")
        for key in ("ordinary", "cancel", "with-key", "dead", "dead-receipt"):
            self.reject("not_found", "get_job", job_id=key)
            self.reject("not_found", "list_attempts", job_id=key)
            self.assertEqual(self.db.cmd("EXISTS", self.namespace + "attempts:" + key), 0)
        # A stale secondary index would surface a missing row through list_jobs.
        for criteria in ({}, {"queue": queue}, {"job_type": "with-key"},
                         {"queue": queue, "job_type": "with-key"}):
            for state in ("completed", "dead", "cancelled"):
                self.assertEqual(self.call("list_jobs", status=state, **criteria), [])
            self.assertTrue(all(j["status"] == "pending" for j in self.call("list_jobs", **criteria)))
        stats, = self.call("queue_stats")
        self.assertEqual((stats["pending"], stats["dead"], stats["completed"], stats["cancelled"]),
                         (2, 0, 0, 0))
        for key in ("again", "new"):
            self.call("cancel_job", job_id=key)
        self.elapsed()
        self.clean(jobs=2, jobs_ms=1, receipts_ms=1)
        self.assertEqual(self.call("queue_stats"), [])
        self.assertEqual(self.db.cmd("EXISTS", qkey + ":counts", qkey + ":dedup",
                                     qkey + ":receipts", self.namespace + "queues"), 0)

    def test_exact_expiry_and_default_limit(self):
        for key in ("edge", "later"):
            self.terminal(key, submission_id=key)
        # Capture one real Redis TIME for fixture setup and the unmodified
        # dispatcher. This distinguishes equality from one millisecond early
        # without depending on round-trip latency or the test runner's clock.
        seed = b"""
local real, clock = redis, redis.call('TIME')
local ms = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local jobs = KEYS[1] .. ':v1/jobs'
for i, key in ipairs({'edge', 'later'}) do
    local row = cjson.decode(real.call('HGET', jobs, key))
    row.finished_at = ms - 1000 + (i - 1)
    real.call('HSET', jobs, key, cjson.encode(row))
end
local redis = {call=function(op, ...)
    if op == 'TIME' then return clock end
    return real.call(op, ...)
end}
"""
        raw = self.db.cmd("EVAL", seed + wire["SCRIPT"], 1, self.prefix, "cleanup",
                          '{"jobs_ms":1,"receipts_ms":1000}')
        self.assertEqual(json.loads(raw), {"data": {**ZERO, "jobs": 1}})
        self.assertEqual([j["id"] for j in self.call("list_jobs")], ["later"])
        for i in range(16):
            self.terminal(f"j{i:02}", "cancelled")
        self.elapsed()
        self.clean(jobs=16, jobs_ms=1, receipts_ms=1)
        self.clean(jobs=1, jobs_ms=1, receipts_ms=1)
        self.assertEqual(self.call("queue_stats"), [])

    def test_lease_rescue_retry_and_attempt_history(self):
        self.call("enqueue", id="j", job_type="x", max_attempts=3)
        first, = self.call("claim", worker_id="a", lease_duration_ms=20)
        self.wait_until(first["job"]["locked_until"])
        self.clean(jobs_ms=1, dead_ms=1)  # Overdue is not terminal.
        self.assertEqual(self.call("rescue_expired_leases"), ["j"])
        self.clean(jobs_ms=1, dead_ms=1)
        second, = self.call("claim", worker_id="b")
        self.call("fail_or_retry", **owner(second), error_message="transient", retry_at=self.call("time"))
        self.clean(jobs_ms=1, dead_ms=1)
        third, = self.call("claim", worker_id="c")
        self.call("complete", **owner(third))
        self.assertEqual(self.db.cmd("LLEN", self.namespace + "attempts:j"), 3)
        self.elapsed()
        self.clean(jobs=1, jobs_ms=1)
        self.assertEqual(self.call("list_jobs"), [])
        self.assertEqual(self.db.cmd("EXISTS", self.namespace + "attempts:j",
                                     self.namespace + "leases"), 0)
        self.assertEqual(self.call("rescue_expired_leases"), [])

    def test_step_checkpoint_follows_replay_and_whole_group_deletion(self):
        self.clock(100)
        self.call("enqueue", id="j", job_type="t")
        claim, = self.call("claim", worker_id="a")
        self.call("commit_step", **owner(claim), step_key="one@v1", result_json="null")
        self.call("fail_or_retry", **owner(claim), error_message="err")
        self.clock(101)
        self.clean(dead_ms=2)
        self.call("retry_dead_job", job_id="j")
        replay, = self.call("claim", worker_id="b")
        self.assertEqual(self.call("load_step", **owner(replay), step_key="one@v1"), "null")
        self.call("complete", **owner(replay))
        self.call("submit_run", id="parent", task_type="f", run_concurrency=2, items=[{}, {}])
        members = self.call("claim", worker_id="c", limit=2)
        self.assertEqual(len(members), 2)
        jobs = [item["job"]["id"] for item in members]
        for item in members:
            self.call("commit_step", **owner(item), step_key="one@v1", result_json="1")
        self.call("complete", **owner(members[0]))
        self.clock(102)
        self.clean(jobs=1, jobs_ms=1)
        self.assertIsNone(self.call("list_job_steps", job_id="j"))
        self.assertEqual(self.db.cmd("EXISTS", self.namespace+"steps:j"), 0)
        hashes = [self.namespace + "steps:" + j for j in jobs]
        self.assertEqual(self.db.cmd("EXISTS", *hashes), 2)
        self.call("complete", **owner(members[1]))
        self.clock(103)
        cleaned, late = self.simultaneous([
            ("cleanup", {"jobs_ms": 1}),
            ("commit_step", dict(**owner(members[1]), step_key="two@v1", result_json="1")),
        ])
        self.assertEqual(cleaned["data"], dict(ZERO, jobs=2, runs=1))
        self.assertIn(late["error"], ("not_found", "fencing_mismatch"))
        self.assertEqual(self.db.cmd("EXISTS", *hashes), 0)

    def test_run_uses_later_finish_and_preserves_active_child(self):
        self.call("submit_run", id="parent", task_type="f", items=[{"priority": 3}, {}, {}])
        c, = self.call("claim", worker_id="a")
        dead = self.call("fail_or_retry", **owner(c), error_message="failed")
        self.elapsed()
        self.clean(jobs_ms=1, dead_ms=1)
        self.assertEqual(len(self.call("list_jobs", run_id="parent")), 3)
        for _ in range(2):
            c, = self.call("claim", worker_id="b")
            self.call("complete", **owner(c))
        run = self.call("get_run", run_id="parent")
        self.assertEqual(run["status"], "partial_failed")
        # Even when the failed member is old, the Run's newer finish protects it.
        self.fixture("jobs", {**dead, "finished_at": run["finished_at"] - 120000})
        self.elapsed()
        self.clean(jobs_ms=1, dead_ms=60000)
        self.clean(jobs_ms=1)
        self.clean(dead_ms=1)
        self.assertEqual(len(self.call("list_jobs", run_id="parent")), 3)
        child = self.call("clone_run", source_run_id="parent", id="child")
        self.clean(jobs=3, runs=1, jobs_ms=1, dead_ms=1)
        self.reject("not_found", "get_run", run_id="parent")
        self.assertEqual(self.call("list_runs", status="partial_failed"), [])
        self.assertEqual(self.call("list_jobs", run_id="parent"), [])
        self.assertEqual(self.call("get_run", run_id="child"), child)
        self.assertEqual(child["parent_run_id"], "parent")
        self.assertEqual(len(self.call("list_jobs", run_id="child")), 3)
        self.assertEqual(self.db.cmd("EXISTS", self.namespace + "run:members:parent",
                                     self.namespace + "run:ready:parent"), 0)
        self.assertEqual(self.call("queue_stats")[0]["pending"], 3)

    def test_incomplete_or_guarded_group_is_never_partly_removed(self):
        self.call("submit_run", id="r", task_type="f", items=[{}, {}])
        run = self.call("cancel_run", run_id="r")
        self.elapsed()
        key = self.namespace + "run:members:r"
        entry = self.db.cmd("ZRANGE", key, 0, 0)[0]
        self.db.cmd("ZREM", key, entry)
        self.clean(jobs_ms=1)
        self.db.cmd("ZADD", key, 0, entry)
        for patch in ({"running_items": 1}, {"total_items": 1025}, {"total_items": None},
                      {"finished_at": None}, {"cancelled_items": 1}):
            self.fixture("runs", {**run, **patch})
            self.clean(jobs_ms=1)
        self.fixture("runs", run)
        member = self.call("list_jobs", run_id="r")[0]
        for patch in ({"locked_by": "live"}, {"run_id": "other"}, {"status": "retry_wait"},
                      {"finished_at": None}, {"run_at": None}, {"active_attempt_id": "active"}):
            self.fixture("jobs", {**member, **patch})
            self.clean(jobs_ms=1)
        self.fixture("jobs", member)
        self.assertEqual(self.call("get_run", run_id="r"), run)
        self.assertEqual(len(self.call("list_jobs")), 2)
        self.clean(jobs=2, runs=1, jobs_ms=1)

    def test_schedule_cleanup_keeps_active_lease_leader_and_occurrence(self):
        due = self.call("time") - 1
        first = self.call("try_acquire", lock_name="scheduler", holder_id="a", ttl_ms=30000)
        definition = {"id": "s", "name": "s", "interval_seconds": 60, "mode": "leader", "initial_next_run_at": due}
        self.call("upsert_schedule", **definition)
        tick = {"schedule_id": "s", "instance_id": "a", "trigger_source": "schedule", "run_id": "tick",
                    "scheduled_for": due, "expected_revision": 1, "generation": first["generation"], "next_run_at": due+60000}
        self.call("claim_schedule_run", **tick)
        self.call("finish_schedule_run", **tick, status="failed", summary="last", error_message="failure")
        live = {"schedule_id": "s", "run_id": "live", "instance_id": "b", "trigger_source": "manual"}
        self.call("claim_schedule_run", **live)
        state = self.call("get_schedule", schedule_id="s")
        self.elapsed()
        self.clean(executions=1, schedule_runs_ms=1)
        self.assertEqual(self.call("get_schedule", schedule_id="s"), state)
        self.assertEqual((state["consecutive_failures"], state["last_summary"], state["running_run_id"]),
                         (1, "last", "live"))
        self.assertEqual([r["id"] for r in self.call("list_schedule_runs", schedule_id="s")], ["live"])
        self.assertEqual(self.db.cmd("ZCARD", self.namespace + "schedule:finished:s"), 0)
        self.assertEqual(self.db.cmd("ZCARD", self.namespace + "schedule_leases"), 1)
        self.call("heartbeat_schedule_run", **live)
        self.call("finish_schedule_run", **live, status="completed")
        second = self.call("renew", **first, ttl_ms=30000)
        self.assertEqual(second["generation"], first["generation"])
        state = self.call("upsert_schedule", **{**definition, "interval_seconds": 90})
        # Replacing the definition cannot replay an occurrence whose history expired.
        self.reject("invalid_state_transition", "claim_schedule_run",
                    **{**tick, "run_id": "repeat", "expected_revision": state["revision"]})
        self.assertTrue(self.call("release", **second))
        newer = self.call("try_acquire", lock_name="scheduler", holder_id="a", ttl_ms=30000)
        self.assertGreater(int(newer["generation"]), int(first["generation"]))

    def test_rolling_bound_and_new_arrivals_do_not_starve_revisits(self):
        self.call("enqueue_batch", items=[{"id": f"j{i:03}", "job_type": "f"} for i in range(66)])
        for key in ("j064", "j065"):
            self.call("cancel_job", job_id=key)
        self.elapsed()
        self.clean(jobs_ms=1)  # one 64-candidate pass, not a full namespace scan
        cursor = self.db.cmd("HGET", self.namespace + "cleanup:cursors", "jobs")
        self.assertTrue(json.loads(cursor)["after"].endswith("j063"))
        self.clean()
        self.clean(jobs_ms=0, dead_ms=0, receipts_ms=0, schedule_runs_ms=0)
        self.assertEqual(self.db.cmd("HGET", self.namespace + "cleanup:cursors", "jobs"), cursor)
        self.call("cancel_job", job_id="j000")
        self.call("enqueue_batch", items=[{"id": f"z{i:03}", "job_type": "f"} for i in range(150)])
        self.elapsed()
        self.clean(jobs=2, jobs_ms=1)
        self.assertIsNone(self.db.cmd("HGET", self.namespace + "cleanup:cursors", "jobs"))
        self.clean(jobs=1, jobs_ms=1)  # j000 revisited before the appended tail
        self.assertEqual(self.call("queue_stats")[0]["pending"], 213)

    def test_schedule_ids_and_finished_entries_have_separate_rolling_budgets(self):
        for i in range(66):
            self.call("upsert_schedule", id=f"s{i:03}", name="s", interval_seconds=60)
        for i in range(69):
            self.manual("s064", f"old{i:03}", "skipped")
        self.manual("s065", "next")
        self.elapsed()
        self.clean(schedule_runs_ms=1, limit=64)  # first 64 IDs are empty
        self.clean(executions=64, schedule_runs_ms=1, limit=64)
        self.clean(executions=2, schedule_runs_ms=1, limit=2)
        self.clean(executions=4, schedule_runs_ms=1, limit=64)
        self.assertEqual(self.call("list_schedule_runs", schedule_id="s064"), [])
        self.assertEqual(self.call("list_schedule_runs", schedule_id="s065"), [])
        self.assertEqual(len(self.call("list_schedules")), 66)

    def test_member_budget_includes_protected_groups_and_defers_the_next_group(self):
        items = [{}] * 599 + [{"priority": 1}]
        self.call("submit_run", id="protected", task_type="f", items=items)
        c, = self.call("claim", worker_id="a")
        self.call("fail_or_retry", **owner(c), error_message="failed")
        self.call("cancel_run", run_id="protected")
        self.call("submit_run", id="second", task_type="f", items=[{}] * 500)
        self.call("cancel_run", run_id="second")
        self.elapsed()
        self.clean(jobs_ms=1, limit=64)
        self.assertEqual(self.call("queue_stats")[0]["cancelled"], 1099)
        self.clean(jobs=500, runs=1, jobs_ms=1, limit=64)
        self.clean(jobs=600, runs=1, jobs_ms=1, dead_ms=1, limit=64)
        self.assertEqual(self.call("queue_stats"), [])

    def test_maximal_run_and_standalone_have_independent_limits(self):
        self.terminal("single")
        self.terminal("other")
        self.elapsed()  # standalone candidates must precede the large Run
        for key, size in (("a", 1024), ("b", 1)):
            self.call("submit_run", id=key, task_type="f", items=[{}] * size)
            self.call("cancel_run", run_id=key)
        self.elapsed()
        self.clean(jobs=1026, runs=1, jobs_ms=1, limit=2)
        self.assertEqual(self.call("get_run", run_id="b")["total_items"], 1)
        self.clean(jobs=1, runs=1, jobs_ms=1, limit=2)
        self.assertEqual(self.call("queue_stats"), [])
        self.assertEqual(self.call("list_runs"), [])

    def test_concurrent_passes_count_each_unit_only_once(self):
        self.call("enqueue_batch", items=[{"id": f"j{i:03}", "job_type": "f"} for i in range(64)])
        for i in range(64):
            self.call("cancel_job", job_id=f"j{i:03}")
        self.call("upsert_schedule", id="s", name="s", interval_seconds=60)
        for i in range(64):
            self.call("submit_run", id=f"r{i:03}", task_type="f", items=[{}, {}])
            self.call("cancel_run", run_id=f"r{i:03}")
            self.manual("s", f"sr{i:03}")
        self.elapsed()
        options = {"jobs_ms": 1, "schedule_runs_ms": 1, "limit": 4}
        replies = self.simultaneous([("cleanup", options)] * 16)
        self.assertEqual([reply["data"] for reply in replies],
                         [{"jobs": 12, "runs": 4, "schedule_runs": 4, "workers": 0}] * 16)
        self.assertEqual(self.call("queue_stats"), [])
        self.assertEqual(self.call("list_runs"), [])
        self.assertEqual(self.call("list_schedule_runs", schedule_id="s"), [])

    def test_cleanup_races_retry_clone_and_rerun_without_detaching_members(self):
        items = [{"item_key": str(i)} for i in range(3)]
        self.call("submit_run", id="p", task_type="fetch", run_concurrency=3, items=items)
        claims = self.call("claim", worker_id="w", limit=3)
        for c in claims:
            self.call("fail_or_retry", **owner(c), error_message="failed")
        self.elapsed()
        actions = [("cleanup", {"jobs_ms": 1, "dead_ms": 1})] * 4
        actions += [("retry_dead_job", {"job_id": claims[0]["job"]["id"]})] * 4
        actions += [(op, {"source_run_id": "p", "id": f"{op}{i}"})
                    for op in ("clone_run", "rerun_failed") for i in range(4)]
        results = self.simultaneous(actions)
        removed = sum(r["data"]["runs"] for r in results[:4])
        retried = sum("data" in r for r in results[4:8])
        self.assertEqual(removed + retried, 1)
        self.assertEqual(sum(r["data"]["jobs"] for r in results[:4]), 3 * removed)
        self.assertEqual(len(self.call("list_jobs", run_id="p")), 3 * (1 - removed))
        if removed:
            self.reject("not_found", "get_run", run_id="p")
            self.assertTrue(all(r.get("error") == "not_found" for r in results[4:8]))
        else:
            self.assertEqual(self.call("get_run", run_id="p")["status"], "running")
        for (op, args), reply in zip(actions[8:], results[8:], strict=True):
            if "error" in reply:
                self.assertTrue(removed and reply["error"] == "not_found")
                continue
            rows = self.call("list_jobs", run_id=args["id"])
            self.assertEqual(len(rows), reply["data"]["total_items"])
            self.assertIn(len(rows), (3,) if op == "clone_run" or removed else (2, 3))
            self.assertTrue(all(j["status"] == "pending" for j in rows))
            self.assertEqual(self.call("get_run", run_id=args["id"])["parent_run_id"], "p")


if __name__ == "__main__":
    isolated_service("redis")
    unittest.main()
