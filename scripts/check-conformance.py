"""Check JobLoom v1 vectors and optional per-target SDK execution reports."""

import argparse
import json
import re
import sys
import unicodedata
from datetime import datetime
from pathlib import Path

import yaml

SPEC = Path(__file__).resolve().parents[1] / "spec/v1"
SCENARIOS = SPEC / "conformance/scenarios.yaml"
BACKENDS = {"memory", "sqlite", "postgres", "redis"}
GOVERNANCE = {
    "governance": ({f"C{n}" for n in range(40, 53)}, BACKENDS),
    "governance_postgres": ({"C53", "C54"}, {"postgres"}),
    "governance_redis": ({"C55"}, {"redis"}),
    "governance_upgrade": ({"C56"}, BACKENDS - {"memory"}),
}
DISPATCH = {
    "dispatch": ({f"C{n}" for n in range(57, 75)}, BACKENDS),
    "dispatch_durable": ({"C75", "C76"}, BACKENDS - {"memory"}),
}
DISPATCH_CASES = set().union(*(cases for cases, _ in DISPATCH.values()))
STEPS = {
    "steps": ({f"C{n}" for n in range(77, 87)}, BACKENDS),
    "steps_durable": ({"C87", "C88"}, BACKENDS - {"memory"}),
}
MATRIX = GOVERNANCE | DISPATCH | STEPS
STEP_LAYOUT = {"sqlite": "0006", "postgres": "0006", "redis": "0004"}
# Without a barrier these would be sequential happy paths, not race tests.
REQUIRED_RACES = {
    "C41": ["claim", "pause_queue"],
    "C45": ["complete", "fail", "heartbeat", "rescue_expired_leases", "retry"],
    "C52": ["cleanup", "upsert_worker"],
    "C53": ["claim", "claim"],
    "C57": ["tick", "tick"],
    "C59": ["dispatch_schedule_now", "dispatch_schedule_now"],
    "C61": ["dispatch_schedule", "unregister_schedule"],
    "C65": ["complete", "complete"],
    "C67": ["cancel_run", "complete"],
    "C72": ["run_once", "run_once"],
    "C80": ["commit_step", "commit_step"],
    "C81": ["commit_step", "commit_step"],
    "C83": ["cleanup", "retry_dead_job"],
}
CASES = {f"C{n:02}" for n in range(1, 89)}
SUITES = {"backend", "runtime", "fallback", "leader", "sqlite", "http", "interop",
          "worker_limits", "dynamic_config", *MATRIX}
SDKS = {"rust", "go", "python", "ts"}
# Validate the common step envelope, not an SDK-specific call signature.
OPS = {
    "acquire_leader", "begin", "cancel_by_dedup_key", "cancel_job", "cancel_run", "claim", "claim_manual",
    "claim_schedule", "cleanup", "clone_run", "commit", "complete", "cooldown_resource", "declare_schedule",
    "delete_config", "delete_resource_limit", "deregister_worker", "disconnect", "dispatch_schedule",
    "dispatch_schedule_now", "drain_local", "enqueue", "enqueue_in_tx",
    "expire_jobs", "fail", "finish_schedule", "get_config", "get_effective_config", "get_job_by_dedup_key", "heartbeat",
    "heartbeat_worker", "http", "inspect", "list_configs", "list_queue_pauses", "list_workers", "next_cron",
    "pause_job_type", "pause_queue", "pause_run", "probe_policies", "reconnect", "register_config_schema",
    "register_schedule", "release_leader",
    "renew_leader", "rerun_failed", "rescue_expired_leases", "rescue_schedules", "resume_job_type",
    "resume_queue", "resume_run", "retry", "retry_dead_job", "rollback", "run_once", "seed_token",
    "set_resource_limit", "set_schedule_paused", "shutdown", "start", "submit_run", "tick",
    "unregister_schedule", "upgrade_storage", "upsert_config", "upsert_worker",
    "step", "load_step", "commit_step",
}


# Object references and inputs that a driver must never silently invent.
REQUIRED = {
    "acquire_leader": {"lock", "ttl_ms"},
    "begin": {"mode"},
    "cancel_by_dedup_key": {"queue", "dedup_key", "expected_job_id", "expected_fencing_token"},
    "cancel_job": {"job"},
    "claim_manual": {"schedule"},
    "claim_schedule": {"schedule", "revision", "scheduled_for_ms", "next_run_at_ms"},
    "cooldown_resource": {"resource_key", "delay_ms"},
    "declare_schedule": {"schedule", "expected_revision", "target"},
    "delete_config": {"scope_type", "scope_id"},
    "delete_resource_limit": {"resource_key"},
    "deregister_worker": {"worker_id"},
    "dispatch_schedule": {"schedule", "revision", "scheduled_for_ms", "next_run_at_ms"},
    "dispatch_schedule_now": {"schedule", "expected_revision", "request_id"},
    "finish_schedule": {"execution", "status"},
    "get_config": {"scope_type", "scope_id"},
    "get_effective_config": {"namespace"},
    "get_job_by_dedup_key": {"queue", "dedup_key"},
    "heartbeat_worker": {"worker_id"},
    "http": {"method", "path"},
    "next_cron": {"cron_expr", "timezone", "after", "expect"},
    "probe_policies": {"group", "expect"},
    "register_config_schema": {"namespace", "schema_json"},
    "register_schedule": {"schedule"},
    "retry": {"attempt", "retry_at_ms"},
    "retry_dead_job": {"job"},
    "seed_token": {"job", "fencing_token"},
    "set_resource_limit": {"resource_key"},
    "set_schedule_paused": {"schedule", "expected_revision", "paused"},
    "submit_run": {"items"},
    "unregister_schedule": {"schedule", "expected_revision"},
    "upsert_config": {"scope_type", "scope_id", "config_json"},
    "upsert_worker": {"worker_id"},
    "step": {"attempt", "step_key"},
    "load_step": {"attempt", "step_key"},
    "commit_step": {"attempt", "step_key", "result_json"},
    **{op: {"attempt"} for op in ("complete", "fail", "heartbeat")},
    **{op: {"guard"} for op in ("renew_leader", "release_leader")},
    **{op: {"queue"} for op in ("pause_queue", "resume_queue")},
    **{op: {"queue", "job_type"} for op in ("pause_job_type", "resume_job_type")},
    **{op: {"run"} for op in ("pause_run", "resume_run", "cancel_run", "rerun_failed", "clone_run")},
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def strings(values, label):
    require(isinstance(values, list) and values and
            all(isinstance(x, str) and x.strip() for x in values),
            f"{label}: expected a nonempty string list")
    unique = set(values)
    require(len(values) == len(unique), f"{label}: duplicate entries")
    return unique


def check_steps(case, code, actors):
    steps = case["steps"]
    require(isinstance(steps, list) and steps, f"{code}: no steps")
    clock = -1
    races = {}
    aliases = set()
    for i, step in enumerate(steps):
        label = f"{code}.steps[{i}]"
        require(isinstance(step, dict), f"{label}: expected an object")
        actor, op, at = step.get("actor"), step.get("op"), step.get("at_ms")
        require(actor in actors, f"{label}: invalid actor {actor!r}")
        require(op in OPS, f"{label}: invalid op {op!r}")
        missing = REQUIRED.get(op, set()) - step.keys()
        require(not missing, f"{label}: missing inputs {sorted(missing)}")
        require(type(at) is int and at >= max(0, clock), f"{label}: invalid clock offset")
        clock = at
        if "expect" in step:
            require(isinstance(step["expect"], dict) and step["expect"], f"{label}: empty expect")
        if "race" in step:
            key = step["race"]
            require(isinstance(key, str) and key, f"{label}: empty barrier name")
            races.setdefault(key, []).append((i, at, actor))
        for name in ("attempt", "execution", "guard", "next_page_of"):
            if name in step:
                require(step[name] in aliases, f"{label}: unknown {name} alias")
        if "as" in step:
            key = step["as"]
            require(isinstance(key, str) and key and key not in aliases,
                    f"{label}: invalid or repeated binding {key!r}")
            aliases.add(key)
    for name, group in races.items():
        indices, offsets, participants = zip(*group, strict=True)
        require(len(group) >= 2 and len(set(participants)) == len(group) and
                len(set(offsets)) == 1 and indices[-1] - indices[0] + 1 == len(group),
                f"{code}: {name} needs contiguous simultaneous steps by distinct actors")
    if code in REQUIRED_RACES:
        require(any(sorted(steps[i]["op"] for i, _, _ in group) == REQUIRED_RACES[code]
                    for group in races.values()),
                f"{code}: missing required race")


def check_phase_fixture(path, api):
    """C39 is one shared corpus, not four language-specific copies of the expectations."""
    labels = json.loads(path.read_text(encoding="utf-8"))
    label = api["components"]["schemas"]["PublicLabel"]
    require((label["minLength"], label["maxLength"]) == (1, 64), "C39: PublicLabel length drift")
    for group in ("valid", "invalid"):
        values = labels[group]
        require(isinstance(values, list) and values, f"C39: empty {group} corpus")
        for value in values:
            require(isinstance(value, str), "C39: expected a string")
            safe = (1 <= len(value) <= 64 and value == value.strip()
                    and not any(unicodedata.category(c) in {"Cc", "Cs"} for c in value))
            require(safe == (group == "valid"), f"C39: misclassified {group} label")
    edge = labels["valid"][-1]
    require(len(edge) == 64 and any(ord(c) > 0xFFFF for c in edge)
            and any(len(v) == 65 and v.startswith(edge) for v in labels["invalid"]),
            "C39: missing 64/65 non-BMP boundary")


def check_timezones(path):
    """Pin aliases and real DST edges, not the test runner's local ICU."""
    fixture = json.loads(path.read_text(encoding="utf-8"))
    names = json.loads((SPEC / "timezone/timezone-names.json").read_bytes())
    rules = json.loads((SPEC / "timezone/timezone-rules.json").read_bytes())
    require(rules["version"] == fixture["version"] and set(names.values()) == rules["zones"].keys(),
            "C28: name and transition data drift")
    require({"UTC", "utc", "asia/shanghai", "US/Pacific", "Europe/Kiev"} <= fixture["names"].keys()
            and all(names.get(k.lower()) == v for k, v in fixture["names"].items())
            and {"CST", "PST", "Local", "+08:00"} <= set(fixture["invalid"])
            and all(not k.isascii() or k.lower() not in names for k in fixture["invalid"]),
            "C28: incomplete spelling or alias corpus")
    zones = {row[0] for row in fixture["cron"]}
    examples = {row[1] for row in fixture["cron"]}
    invalid = strings(fixture["invalid_cron"], "C28.invalid_cron")
    missing = strings(fixture["no_occurrence"], "C28.no_occurrence")
    require({"*/5 * * * *", "30 0 9 * * 1-5", "15-59/20 9 * * 1-5"} <= examples
            and {"15/20 9 * * 1-5", "0 9 */1 * 1", "0 9 13 * */1", "0 9 1,* * 1"} <= invalid
            and "0 0 31 2 *" in missing and not examples & (invalid | missing) and not invalid & missing,
            "C28: missing or contradictory portable Cron cases")
    require({"America/Vancouver", "America/New_York", "Australia/Lord_Howe", "Pacific/Apia"}
            <= zones <= set(names.values()), "C28: missing shared transition cases")
    for zone, expr, after, expected in fixture["cron"]:
        require(len(expr.split()) in (5, 6) and expected > after, f"C28: invalid sample for {zone}")
        for stamp in (after, expected):
            datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%S.%fZ")


def check_claim_windows(path):
    """Keep the off-by-one and old 256-row starvation cases in every SDK."""
    data = json.loads(path.read_text(encoding="utf-8"))
    require(strings(data["shapes"], "C42.shapes") == {"standalone", "run"}
            and data["limit"] == 1 and data["candidate_budget"] == 256, "C42: scan scope changed")
    blocked, winner = data["blocked"], data["winner"]
    require(blocked["concurrency_key"] == "A" and winner["concurrency_key"] == "B"
            and blocked["priority"] > winner["priority"], "C42: missing priority inversion")
    windows = data["windows"]
    require([w["blocked_count"] for w in windows] == [63, 64, 65, 256]
            and all(w["max_calls"] == w["blocked_count"] // 64 + 1 for w in windows),
            "C42: missing boundary or incorrect progress bound")
    require(data["mixed"] == {"keys": ["A", "B"], "winner": "C", "per_key": [64, 320], "max_calls": 10}
            and data["reopen"] == {"head": 128, "tail": 128, "other_keys": 27, "priorities": [50, 40, 30, 10]},
            "C42: missing mixed-key and restored middle-row regressions")


def check_queue_policies(path, expected):
    """Recompute tickets and exact empty-prefix probes independently of the SDKs."""
    data = json.loads(path.read_text(encoding="utf-8"))
    queues, turns = data["queues"], data["turns"]
    require(queues == ["a", "b", "c"] and turns == 12, "C70: incomplete backlog")
    for group in ("backlog", "holes"):
        rows = data[group]
        require([r["strategy"] for r in rows] == ["strict", "round_robin", "weighted"],
                f"C70: missing strategy for {group}")
        for row in rows:
            strategy = row["strategy"]
            weights = row.get("weights", [1, 1, 1])
            require(all(type(w) is int for w in weights)
                    and (weights == [3, 2, 1] if strategy == "weighted" else "weights" not in row),
                    f"C70: unexpected {strategy} weights")
            tickets = [q for q, n in zip(queues, weights, strict=True) for _ in range(n)]
            if group == "backlog":
                cycle = tickets[:1] if strategy == "strict" else tickets
                counts = [cycle.count(q) * (turns // len(cycle)) for q in queues]
                require(row["cycle"] == cycle and expected["counts"][strategy] == counts,
                        f"C70: {strategy} distribution drift")
                continue
            # Only 'a' is blocked. A serial sweep resumes after the winning
            # ticket, not the skipped block and not the entire winning block.
            cursor, probes = 0, []
            for _ in range(3):
                start = tickets[cursor]
                if start == "a":
                    cursor = tickets.index("b")
                probes.append(["a", "b"] if start == "a" else [start])
                cursor = 0 if strategy == "strict" else (cursor + 1) % len(tickets)
            require(row["probes"] == probes, f"C71: {strategy} empty-prefix drift")

    def valid(row):
        names, weights = row["queues"], row.get("weights")
        if not (1 <= len(names) <= 64 and all(q.strip() for q in names) and len(set(names)) == len(names)):
            return False
        if row["strategy"] != "weighted":
            return row["strategy"] in ("strict", "round_robin") and "weights" not in row
        return isinstance(weights, list) and len(names) == len(weights) and all(
            type(w) is int and 1 <= w <= 64 for w in weights)

    invalid = data["invalid"]
    require(not any(valid(row) for row in invalid), "C70: valid policy in invalid corpus")
    # Python considers True == 1; keep the type as well as the numeric value.
    bad_weights = {(type(w), w) for row in invalid if row["strategy"] == "weighted" for w in row.get("weights", [])}
    require({(int, -1), (int, 0), (int, 65), (bool, True), (float, 1.5)} <= bad_weights
            and any(r["strategy"] == "weighted" and "weights" not in r for r in invalid),
            "C70: missing invalid weights")


def check_dispatch_inputs(path, approved):
    """Keep C73's nested input rejections independent of a particular SDK."""
    corpus = json.loads(path.read_text(encoding="utf-8"))
    require(corpus["limits"] == {"max_depth": 8, "max_object_members": 128}, "C73: structural bounds drift")
    require(corpus["valid"] == [row["input"] for row in approved], "C73: approved input drift")
    invalid = corpus["invalid"]
    require(all(isinstance(v, dict) and v not in corpus["valid"] for v in invalid),
            "C73: invalid inputs must be distinct from valid objects")

    def leaves(value):
        if isinstance(value, dict):
            for key, child in value.items():
                yield re.sub("[-_]", "", key).lower()
                yield from leaves(child)
        elif isinstance(value, list):
            for child in value:
                yield from leaves(child)
        elif isinstance(value, str) and "://" in value:
            yield "://"

    required = set("command exec executable script shell url endpoint destination jobid lease leaseid leasems "
                   "dedupkey concurrencykey resourcekey businesskey submissionid credentials password apikey ://".split())
    require(required <= set(leaves(invalid)) and any(isinstance(v.get("nested"), list) for v in invalid),
            "C73: incomplete reserved, sensitive or URL input coverage")


def check_dispatch_vector(case, code, scenarios):
    """Keep the boundary fixtures stronger than a sequential happy path."""
    state, steps, expected = case["initial_state"], case["steps"], case["expected"]
    if code == "C59":
        intents = [s["request_id"] for s in steps if s["op"] == "dispatch_schedule_now"]
        require(len(intents) == 4 and len(set(intents[:3])) == 1 and intents[3] != intents[0]
                and all(re.fullmatch("[0-9a-f]{32}", value) for value in intents),
                "C59: missing repeated and distinct intents")
    elif code == "C63":
        groups = state["due_series"]["groups"]
        pages = [s["expect"]["due_rows"] for s in steps if s["op"] == "tick"]
        blocked = sum(groups[k] for k in ("missing_callback", "denied_enqueue", "busy_callback"))
        require(state["page_size"] == blocked == 64 and groups["local_callback"] == groups["allowed_enqueue"] == 1
                and pages == [64, 2, 64] and state["future_count"] == 4096
                and expected["due_page_requests"] == [1, 1, 1] and expected["scheduler_inventory_calls"] == 0,
                "C63: missing bounded progress past an ineligible page")
    elif code == "C64":
        require(state["missing_capabilities"]["unindexed"] == ["list_due_schedules"]
                and any(s["actor"] == "unindexed" and s["op"] == "register_schedule"
                        and s["expect"] == {"error": "backend_unavailable", "written": False} for s in steps)
                and expected["scheduler_inventory_calls"] == 0,
                "C64: missing refusal of unbounded callback discovery")
    elif code == "C66":
        generations = [r["terminal_generation"] for r in expected["finishes"]["r"]]
        require(generations == ["2", "1"] and expected["distinct_pending_finish_jobs"] == 2,
                "C66: missing independent finish on reopen")
    elif code in {"C70", "C71"}:
        require(state["fixture"] == "queue-policies.json", f"{code}: missing shared queue fixture")
        if code == "C70":
            check_queue_policies(scenarios.with_name(state["fixture"]), expected)
    elif code == "C73":
        require(state["fixture"] == "dispatch-inputs.json", "C73: missing declaration inputs")
        check_dispatch_inputs(scenarios.with_name(state["fixture"]), state["ops"]["approved"])
    elif code == "C75":
        require([s["op"] for s in steps if s.get("lose_reply") and s["expect"]["error"] == "outcome_unknown"]
                == ["dispatch_schedule", "complete"], "C75: missing lost commit acknowledgement")
    elif code == "C76":
        layouts = [s["expect"]["layout_by_backend"] for s in steps if s["op"] == "upgrade_storage"]
        require(state["layout_by_backend"] == {"sqlite": "0004", "postgres": "0004", "redis": "0002"}
                and layouts == [STEP_LAYOUT],
                "C76: missing dispatch version barrier")


def check_step_cases(case, code, scenarios):
    """Check the portable inputs and the negative edges a passing trace must exercise."""
    state, steps, expected = case["initial_state"], case["steps"], case["expected"]
    if code == "C77":
        require(state["fixture"] == "steps.json", "C77: missing checkpoint corpus")
        fixture = json.loads(scenarios.with_name(state["fixture"]).read_text(encoding="utf-8"))
        require(fixture["limits"] == {"max_steps": 32, "max_result_bytes": 4096,
                                      "max_total_bytes": 16384, "max_depth": 16}, "step budgets drift")
        for kind in ("valid", "invalid"):
            keys = fixture[kind + "_keys"]
            require(isinstance(keys, list) and len(keys) >= 4 and len(keys) == len(set(keys))
                    and all(bool(re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,47}@v[1-9][0-9]{0,8}", k))
                            == (kind == "valid") for k in keys), "step spelling drift")
        require("null" in fixture["valid_json"] and "1.5" in fixture["invalid_json"]
                and "9007199254740992" in fixture["invalid_json"], "step codec drift")
        literal = {"$serde_json::private::RawValue": "42"}
        require(literal in [json.loads(raw) for raw in fixture["valid_json"]]
                and fixture["handoff"]["value"]["literal"] == literal, "step literal key drift")
        calls = [s for s in steps if s["op"] == "step"]
        require([(s["step_key"], s["expect"]["calls"]) for s in calls] ==
                [("parse@v1", 1), ("parse@v1", 0), ("parse@v2", 1)]
                and calls[1]["expect"]["result_json"] == "null", "C77: null hit or version drift")
    elif code == "C78":
        require(state["fixture"] == "steps.json" and expected["literal_object_keys"] is True
                and expected["incompatible"] == "invalid_state_transition"
                and expected["silent_recomputations"] == expected["invalid_writes"] == 0,
                "C78: missing incompatible-data guard")
    elif code in ("C79", "C86"):
        require(sum(s.get("expect", {}).get("error") == "fencing_mismatch" for s in steps) == 2,
                f"{code}: both ownership windows required")
        if code == "C86":
            require(expected["cancelled_queued_starts"] == expected["expired_sql_mutations"] == 0,
                    "C86: queued work or expired mutation allowed")
    elif code in ("C80", "C81"):
        commits = [s for s in steps if s["op"] == "commit_step"]
        require(len({s["attempt"] for s in commits}) == 1 and
                len({s["step_key"] for s in commits}) == (2 if code == "C80" else 1),
                f"{code}: invalid competing identities")
        if code == "C80":
            require(expected["ownership_changed"] is False and expected["automatic_retries"] == 0
                    and [s["expect"] for s in steps if s["op"] == "run_once"
                         and s["fixture"] == "full_archive" and s["max_attempts"] == 3]
                    == [{"status": "dead", "attempts": 1, "error_code": "invalid_state_transition"}],
                    "C80: missing propagated commit refusal")
    elif code == "C82":
        require({"clone_run", "rerun_failed", "retry_dead_job"} <= {s["op"] for s in steps},
                "C82: new and original Jobs must be compared")
    elif code == "C83":
        require(expected["one_of"] == [{"present": True, "steps": 1}, {"present": False, "steps": 0}]
                and expected["orphan_rows"] == expected["orphan_run_steps"] == 0,
                "C83: inconsistent cleanup outcome")
    elif code == "C84":
        require(expected["raw_fields"] == [] and expected["decimal_attempts"] is True
                and state["ops"]["writes"] is False, "C84: unsafe read scope")
    elif code == "C85":
        require(expected["ordinary_step_io"] == expected["silent_fallbacks"] == 0,
                "C85: missing unconfigured fast path")
    elif code == "C87":
        require([s["op"] for s in steps if s.get("lose_reply") and s["expect"]["error"] == "outcome_unknown"]
                == ["commit_step"] and steps[-1]["op"] == "load_step", "C87: no lost acknowledgement")
    elif code == "C88":
        require(state["layout_by_backend"] == {"sqlite": "0005", "postgres": "0005", "redis": "0003"}
                and [s["expect"]["layout_by_backend"] for s in steps if s["op"] == "upgrade_storage"] ==
                [STEP_LAYOUT], "C88: missing step version barrier")


def check_http(cases, paths, suite, tag, count):
    """A declared grant must match both the permitted and rejected actors."""
    required = {(path, method) for path, item in paths.items() for method, op in item.items()
                if tag in op.get("tags", [])}
    require(len(required) == count, f"{suite}: incomplete route inventory")
    covered, denied = set(), set()
    for case in cases:
        if case["suite"] != suite:
            continue
        for step in case["steps"]:
            if step["op"] != "http":
                continue
            path = re.sub(r"\{\w+\}", "{id}", step["path"].partition("?")[0])
            method = step["method"].lower()
            operation = paths[path][method]
            auth = case["initial_state"]["ops"]
            grants = [auth["grants"][step["actor"]]] if "grants" in auth else auth["scopes"]
            allowed = operation["x-permission"] in grants and (method == "get" or auth["writes"])
            status = step["expect"]["status"]
            if not allowed:
                denied.add((path, method))
            elif operation["operationId"] == "declareSchedule" and status != 400:
                target = {key: step["body"][key] for key in ("queue", "job_type", "input")}
                allowed = target in auth["approved"]
                require(allowed != (step["expect"].get("reason") == "target_denied"),
                        f"{case['id']}: target policy drift")
            require(str(status) in operation["responses"] and allowed == (status != 403),
                    f"{case['id']}: {path} status or permission drift")
            if status == 200 and (path, method) in required:
                covered.add((path, method))
    require(covered == required, f"{suite}: missing successful HTTP vector")
    if suite in ("dispatch", "steps"):
        require(required <= denied, f"{suite}: missing rejected grant")


def check_vectors(doc, scenarios=SCENARIOS):
    require(doc["spec_version"] == "v1", "wrong spec_version")
    require(strings(doc["defaults"]["backends"], "defaults.backends") == BACKENDS,
            "incomplete backend inventory")
    coverage = doc["coverage"]
    require(set(coverage) == SUITES, "unexpected/missing suite in coverage")
    required = {}
    for suite, gate in coverage.items():
        backends = strings(gate["backends"], f"{suite}.backends")
        require(backends <= BACKENDS, f"{suite}: unknown backend")
        cases = strings(gate["cases"], f"{suite}.cases")
        if suite in MATRIX:
            require((cases, backends) == MATRIX[suite], f"{suite}: incomplete matrix")
        for code in cases:
            require(code not in required, f"{code}: assigned to multiple suites")
            required[code] = (suite, backends)
    require(required.keys() == CASES, f"coverage must contain {min(CASES)}–{max(CASES)} exactly once")

    ids = {}
    for case in doc["scenarios"]:
        name = case["id"]
        require(re.fullmatch(r"C[0-9]{2}_[a-z0-9_]+", name), f"invalid id: {name}")
        code = name[:3]
        require(code in CASES and code not in ids, f"unknown/duplicate case {code}")
        ids[code] = name
        for key in ("category", "summary", "suite", "clock"):
            require(isinstance(case.get(key), str) and case[key].strip(), f"{code}: missing {key}")
        datetime.strptime(case["clock"], "%Y-%m-%dT%H:%M:%S.%fZ")
        require(re.search(r"\.[0-9]{3}Z$", case["clock"]), f"{code}: expected UTC milliseconds")
        targets = strings(case["applies_to"], f"{code}.applies_to")
        require((case["suite"], targets) == required[code], f"{code}: scope differs from coverage")
        require(isinstance(case["initial_state"], dict), f"{code}: invalid initial_state")
        require(isinstance(case["expected"], dict) and case["expected"], f"{code}: empty expected")
        if case["suite"] in ("fallback", "leader", "sqlite", "dispatch_durable", "steps_durable") or case["suite"].startswith("governance_"):
            require(case.get("fault_injection"), f"{code}: missing fault injection")
        check_steps(case, code, strings(case["actors"], f"{code}.actors"))
        if code == "C28":
            require(case["initial_state"].get("fixture") == "timezones.json", "C28: missing shared calendar")
            check_timezones(scenarios.with_name("timezones.json"))
        if code == "C36":
            require(case["initial_state"].get("fixture") == "runtime-schema.json", "C36: missing runtime schema")
            schema = json.loads(scenarios.with_name("runtime-schema.json").read_bytes())
            require(schema["type"] == "object" and schema["additionalProperties"] is False
                    and set(schema["properties"]) == {"global_limit", "local_limit", "draining",
                                                       "poll_interval_ms", "scheduler_interval_ms"},
                    "C36: runtime schema drift")
        if code in DISPATCH_CASES:
            check_dispatch_vector(case, code, scenarios)
        if case["suite"] in STEPS:
            check_step_cases(case, code, scenarios)
        if code in {"C30", "C39"}:
            require(any(step.get("fixture") == "phase-labels.json" for step in case["steps"]),
                    f"{code}: missing shared phase fixture")
        if code == "C42":
            require(case["initial_state"].get("fixture") == "claim-windows.json", "C42: missing shared windows")
            check_claim_windows(scenarios.with_name("claim-windows.json"))
    require(ids.keys() == CASES, f"missing vectors: {sorted(CASES - ids.keys())}")
    api = yaml.safe_load((SPEC / "openapi.yaml").read_text(encoding="utf-8"))
    check_phase_fixture(scenarios.with_name("phase-labels.json"), api)
    check_http(doc["scenarios"], api["paths"], "governance", "Governance", 6)
    check_http(doc["scenarios"], api["paths"], "dispatch", "Dispatch", 7)
    check_http(doc["scenarios"], api["paths"], "steps", "Steps", 1)
    return ids


def check_evidence(report, ids, coverage):
    require(report["spec_version"] == "v1", "wrong report spec_version")
    sdk, backend, suite = report["sdk"], report["backend"], report["suite"]
    require(sdk in SDKS and suite in coverage and backend in coverage[suite]["backends"],
            f"unsupported target {sdk}/{backend}/{suite}")
    target = f"{sdk}/{backend}/{suite}"
    if suite == "interop":
        peer = report.get("peer_sdk")
        require(peer in SDKS and peer != sdk, f"{target}: need a distinct peer_sdk")
        target = f"{sdk}->{peer}/{backend}/{suite}"

    required = set(coverage[suite]["cases"])
    seen = set()
    require(isinstance(report["results"], list), f"{target}: results must be a list")
    for result in report["results"]:
        code = result["id"]
        require(code in required and code in ids and code not in seen,
                f"{target}: duplicate, unknown or inapplicable case {code}")
        require(isinstance(result.get("test"), str) and result["test"].strip(),
                f"{target}/{code}: expected concrete test name")
        require(result.get("status") == "passed",
                f"{target}/{code}: execution did not pass ({result.get('status')!r})")
        seen.add(code)
    require(required == seen, f"{target}: missing executions: {sorted(required - seen)}")
    return target


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenarios", type=Path, default=SCENARIOS)
    parser.add_argument("--list", action="store_true", help="print machine-readable gates and IDs")
    parser.add_argument("--evidence", type=Path, action="append", default=[],
                        help="validate a normalized SDK report (JSON); repeat for multiple targets")
    args = parser.parse_args()
    try:
        doc = yaml.safe_load(args.scenarios.read_text(encoding="utf-8"))
        ids = check_vectors(doc, args.scenarios)
        checked = []
        for path in args.evidence:
            report = json.loads(path.read_text(encoding="utf-8"))
            checked.append(check_evidence(report, ids, doc["coverage"]))
        if args.list:
            print(json.dumps({"spec_version": "v1", "ids": ids, "coverage": doc["coverage"],
                              "evidence": checked}, indent=2))
        else:
            print(f"Validated {len(ids)} vectors; no SDK tests executed by this checker.")
            for target in checked:
                print(f"Evidence complete: {target}")
    except (KeyError, TypeError, ValueError, OSError, yaml.YAMLError) as exc:
        print(f"conformance: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
