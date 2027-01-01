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
GOVERNANCE_CASES = set().union(*(cases for cases, _ in GOVERNANCE.values()))
# Without a barrier these would be sequential happy paths, not race tests.
GOVERNANCE_RACES = {
    "C41": ["claim", "pause_queue"],
    "C45": ["complete", "fail", "heartbeat", "rescue_expired_leases", "retry"],
    "C52": ["cleanup", "upsert_worker"],
    "C53": ["claim", "claim"],
}
CASES = {f"C{n:02}" for n in range(1, 40)} | GOVERNANCE_CASES
SUITES = {"backend", "runtime", "fallback", "leader", "sqlite", "http", "interop",
          "worker_limits", "dynamic_config", *GOVERNANCE}
SDKS = {"rust", "go", "python", "ts"}
# Validate the common step envelope, not an SDK-specific call signature.
OPS = {
    "acquire_leader", "begin", "cancel_by_dedup_key", "cancel_job", "cancel_run", "claim", "claim_manual",
    "claim_schedule", "cleanup", "clone_run", "commit", "complete", "cooldown_resource", "delete_config",
    "delete_resource_limit", "deregister_worker", "disconnect", "drain_local", "enqueue", "enqueue_in_tx",
    "expire_jobs", "fail", "finish_schedule", "get_effective_config", "get_job_by_dedup_key", "heartbeat",
    "heartbeat_worker", "http", "inspect", "list_configs", "list_queue_pauses", "list_workers", "next_cron",
    "pause_job_type", "pause_queue", "pause_run", "reconnect", "register_config_schema", "release_leader",
    "renew_leader", "rerun_failed", "rescue_expired_leases", "rescue_schedules", "resume_job_type",
    "resume_queue", "resume_run", "retry", "retry_dead_job", "rollback", "run_once", "seed_token",
    "set_resource_limit", "shutdown", "start", "submit_run", "tick", "upgrade_storage", "upsert_config",
    "upsert_worker",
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
    "delete_config": {"scope_type", "scope_id"},
    "delete_resource_limit": {"resource_key"},
    "deregister_worker": {"worker_id"},
    "finish_schedule": {"execution", "status"},
    "get_effective_config": {"namespace"},
    "get_job_by_dedup_key": {"queue", "dedup_key"},
    "heartbeat_worker": {"worker_id"},
    "http": {"method", "path"},
    "next_cron": {"cron_expr", "timezone", "after", "expect"},
    "register_config_schema": {"namespace", "schema_json"},
    "retry": {"attempt", "retry_at_ms"},
    "retry_dead_job": {"job"},
    "seed_token": {"job", "fencing_token"},
    "set_resource_limit": {"resource_key"},
    "submit_run": {"items"},
    "upsert_config": {"scope_type", "scope_id", "config_json"},
    "upsert_worker": {"worker_id"},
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
    if code in GOVERNANCE_RACES:
        require(any(sorted(steps[i]["op"] for i, _, _ in group) == GOVERNANCE_RACES[code]
                    for group in races.values()),
                f"{code}: missing governance race")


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


def check_governance_http(cases, paths):
    """A declared grant must match both the permitted and rejected actors."""
    required = {(path, method) for path, item in paths.items() for method, op in item.items()
                if "Governance" in op.get("tags", [])}
    require(len(required) == 6, "governance: incomplete route inventory")
    covered = set()
    for case in cases:
        if case["suite"] != "governance":
            continue
        for step in case["steps"]:
            if step["op"] != "http":
                continue
            path = step["path"].partition("?")[0]
            method = step["method"].lower()
            operation = paths[path][method]
            auth = case["initial_state"]["ops"]
            grants = [auth["grants"][step["actor"]]] if "grants" in auth else auth["scopes"]
            allowed = operation["x-permission"] in grants and (method == "get" or auth["writes"])
            status = step["expect"]["status"]
            require(str(status) in operation["responses"] and allowed == (status != 403),
                    f"{case['id']}: {path} status or permission drift")
            if status == 200:
                covered.add((path, method))
    require(covered == required, "governance: missing successful HTTP vector")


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
        if suite in GOVERNANCE:
            require((cases, backends) == GOVERNANCE[suite], f"{suite}: incomplete governance matrix")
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
        if case["suite"] in ("fallback", "leader", "sqlite") or case["suite"].startswith("governance_"):
            require(case.get("fault_injection"), f"{code}: missing fault injection")
        check_steps(case, code, strings(case["actors"], f"{code}.actors"))
        if code in {"C30", "C39"}:
            require(any(step.get("fixture") == "phase-labels.json" for step in case["steps"]),
                    f"{code}: missing shared phase fixture")
        if code == "C42":
            require(case["initial_state"].get("fixture") == "claim-windows.json", "C42: missing shared windows")
            check_claim_windows(scenarios.with_name("claim-windows.json"))
    require(ids.keys() == CASES, f"missing vectors: {sorted(CASES - ids.keys())}")
    api = yaml.safe_load((SPEC / "openapi.yaml").read_text(encoding="utf-8"))
    check_phase_fixture(scenarios.with_name("phase-labels.json"), api)
    check_governance_http(doc["scenarios"], api["paths"])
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
