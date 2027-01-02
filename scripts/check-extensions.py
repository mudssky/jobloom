"""Check Ops profiles, reviewed route bindings and supplied wire samples."""

import argparse
import json
import math
import re
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator

SPEC = Path(__file__).resolve().parents[1] / "spec/v1"
METRICS = {
    "jobloom_queue_wait_seconds": "histogram",
    "jobloom_job_duration_seconds": "histogram",
    "jobloom_queue_depth": "gauge",
    "jobloom_schedule_lag_seconds": "gauge",
    "jobloom_lease_rescued_total": "counter",
    "jobloom_fencing_mismatch_total": "counter",
    "jobloom_backend_degraded": "gauge",
}
SCHEDULER_PROGRESS = {
    "jobloom_scheduler_scan_in_progress_seconds": "gauge",
    "jobloom_scheduler_consecutive_failures": "gauge",
}
BUCKETS = ("0.01", "0.1", "1", "10", "60", "300", "+Inf")
KINDS = {
    "Invalidation": {"job_settled", "schedule_settled", "rescued", "leadership", "error"},
    "Alert": {"job_dead", "schedule_consecutive_failures", "backend_degraded", "lease_rescued_spike"},
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def check_routes(paths, tag, prefix, expected):
    """A valid but unguarded model must not substitute for a guarded operation."""
    tagged = {op["operationId"] for item in paths.values() for op in item.values()
              if tag in op.get("tags", [])}
    require(tagged == expected.keys(), f"unexpected {tag} operations")
    for name, (route, grant, request, result) in expected.items():
        item = paths["/api/v1/" + route]
        method = "post" if request else "get"
        require(set(item) == {method}, f"{name}: unexpected method")
        op = item[method]
        require(op["operationId"] == name and op["x-permission"] == "ops:" + grant, f"{name}: grant drift")
        if request:
            body = op["requestBody"]
            require(op["security"] == [{"Bearer": []}] and body["required"] is True, f"{name}: unprotected write")
            require(body["content"]["application/json"]["schema"] == {"$ref": prefix + request},
                    f"{name}: request drift")
        else:
            require("requestBody" not in op, f"{name}: unexpected read body")
        require(op["responses"]["200"]["content"]["application/json"]["schema"] == {"$ref": prefix + result},
                f"{name}: result drift")


def check_fields(schemas, fields):
    """Review the complete field allowlist, not just fields marked required."""
    for name, names in fields.items():
        schema = schemas[name]
        Draft202012Validator.check_schema(schema)
        require(schema["additionalProperties"] is False and set(schema["properties"]) == names,
                f"unsafe {name} fields")


def schema_check(base):
    """Resolve references against the complete OpenAPI document for this profile."""
    def accepts(name, value):
        return Draft202012Validator({**base, "$ref": "#/components/schemas/" + name}).is_valid(value)
    return accepts


def check_governance(base):
    """Keep the guarded writes and their independent grants in the core API."""
    prefix = "#/components/schemas/"
    check_routes(base["paths"], "Governance", prefix, {
        "listQueuePauses": ("queues/pauses", "read", None, "QueuePausePage"),
        "pauseClaims": ("queues/pause", "control", "QueuePauseTarget", "QueuePauseState"),
        "resumeClaims": ("queues/resume", "control", "QueuePauseTarget", "QueuePauseState"),
        "previewDeadJobs": ("jobs/dead", "read", None, "DeadJobPage"),
        "replayDeadJobs": ("jobs/replay", "replay", "ReplayDeadJobsRequest", "BatchRetryResponse"),
        "expireJobs": ("maintenance/expire", "maintenance", "ExpireJobsRequest", "ExpireJobsResponse"),
    })
    schemas = base["components"]["schemas"]
    check_fields(schemas, {
        "QueuePauseTarget": {"queue", "job_type"}, "QueuePauseState": {"queue", "job_type", "paused"},
        "QueuePausePage": {"pauses", "next_cursor"}, "DeadJobPage": {"jobs", "next_cursor"},
        "ReplayDeadJobsRequest": {"targets", "max_per_second"},
        "ExpireJobsRequest": {"limit"}, "ExpireJobsResponse": {"expired"},
    })
    for model, collection, row_fields in (
        ("DeadJobPage", "jobs", {"id", "queue", "job_type", "finished_at", "fencing_token", "last_error_code"}),
        ("QueuePausePage", "pauses", {"id", "queue", "job_type", "paused_at"}),
        ("ReplayDeadJobsRequest", "targets", {"id", "fencing_token"}),
    ):
        row = schemas[model]["properties"][collection]["items"]
        require(row["additionalProperties"] is False and set(row["properties"]) == row_fields,
                f"unsafe {model} fields")

    accepts = schema_check(base)
    targets = [{"id": str(i), "fencing_token": "9007199254740993"} for i in range(101)]
    require(accepts("ReplayDeadJobsRequest", {"targets": targets[:100], "max_per_second": 100}),
            "missing bounded replay")
    for invalid in ([], targets, targets[:1] * 2, [{"id": "a", "fencing_token": 1}], [{"id": "a"}]):
        require(not accepts("ReplayDeadJobsRequest", {"targets": invalid}), "unsafe replay selection")
    require(not accepts("ReplayDeadJobsRequest", {"targets": targets[:1], "max_per_second": 0}),
            "unbounded replay")
    require(accepts("ExpireJobsRequest", {"limit": 64}) and not accepts("ExpireJobsRequest", {"limit": 65}),
            "expiry budget drift")


def check_dispatch(base):
    """Keep the seven Dispatch operations distinct from legacy callback controls."""
    paths = base["paths"]
    schemas = base["components"]["schemas"]
    prefix = "#/components/schemas/"
    require(sum(len(item) for item in paths.values()) == 37, "unexpected core operation count")
    check_routes(paths, "Dispatch", prefix, {
        "listScheduleDefinitions": ("schedules/definitions", "read", None, "ScheduleDefinitions"),
        "declareSchedule": ("schedules/declare", "dispatch", "DeclareScheduleRequest", "ScheduleDefinition"),
        "setSchedulePaused": ("schedules/set-paused", "dispatch", "SetSchedulePausedRequest", "ScheduleDefinition"),
        "unregisterSchedule": ("schedules/unregister", "dispatch", "UnregisterScheduleRequest", "ScheduleDefinition"),
        "dispatchScheduleNow": ("schedules/dispatch", "dispatch", "DispatchScheduleRequest", "ScheduleDelivery"),
        "listScheduleDeliveries": ("schedules/{id}/deliveries", "read", None, "ScheduleDeliveryPage"),
        "listRunFinishes": ("runs/{id}/finishes", "read", None, "RunFinishHistory"),
    })
    target = {"id", "expected_revision"}
    fields = {
        "DeclareScheduleRequest": target | {"name", "interval_seconds", "cron_expr", "timezone",
                                            "mode", "queue", "job_type", "input"},
        "SetSchedulePausedRequest": target | {"paused"},
        "UnregisterScheduleRequest": target,
        "DispatchScheduleRequest": target | {"request_id"},
        "ScheduleDefinition": {"id", "revision", "kind", "deleted", "schedule", "queue", "job_type"},
        "ScheduleDefinitions": {"definitions"},
        "ScheduleDelivery": {"id", "schedule_id", "revision", "trigger_source", "scheduled_for",
                             "started_at", "outcome", "job_id", "job_status"},
        "ScheduleDeliveryPage": {"deliveries", "next_cursor"},
        "RunFinish": {"run_id", "terminal_generation", "status", "total_items", "completed_items",
                      "failed_items", "cancelled_items", "finished_at", "outcome", "job_id", "job_status"},
        "RunFinishHistory": {"finishes", "truncated"},
    }
    require(fields.keys() <= schemas.keys(), "missing dispatch schemas")
    check_fields(schemas, fields)
    require(schemas["DeclareScheduleRequest"]["properties"]["input"]["writeOnly"] is True,
            "dispatch input must be write-only")

    accepts = schema_check(base)
    binding = {"id": "s", "expected_revision": 1}
    requests = {
        "DeclareScheduleRequest": {**binding, "queue": "q", "job_type": "fetch", "input": {}, "interval_seconds": 2},
        "SetSchedulePausedRequest": {**binding, "paused": True},
        "UnregisterScheduleRequest": binding,
        "DispatchScheduleRequest": {**binding, "request_id": "a" * 32},
    }
    for name, request in requests.items():
        require(accepts(name, request) and not accepts(name, {"dedup_key": "k", **request}),
                f"{name}: missing or unsafe target")
        for key in request:
            require(not accepts(name, {k: v for k, v in request.items() if k != key}), f"{name}: optional {key}")
        for rev in (0, -1, 2147483648, None, True):
            require(accepts(name, dict(request, expected_revision=rev)) ==
                    (name == "DeclareScheduleRequest" and rev == 0), f"{name}: revision drift")
    cron = dict(requests["DeclareScheduleRequest"], cron_expr="* * * * *")
    require(not accepts("DeclareScheduleRequest", cron), "ambiguous calendar")
    del cron["interval_seconds"]
    require(accepts("DeclareScheduleRequest", cron) and not accepts("DeclareScheduleRequest", dict(cron, input=None)),
            "missing cron or invalid input")
    require(not accepts("DispatchScheduleRequest", dict(binding, request_id="")), "unbound manual delivery")

    tombstone = {"id": "s", "revision": 2, "kind": "enqueue", "deleted": True}
    schedule = {"id": "s", "name": "s", "timezone": "UTC", "mode": "cas", "interval_seconds": 10,
                "allow_concurrent": False, "enabled": True, "paused": False, "consecutive_failures": 0}
    live = dict(tombstone, deleted=False, schedule=schedule)
    target = dict(live, queue="q", job_type="fetch")
    require(all(accepts("ScheduleDefinitions", {"definitions": [row]})
                for row in (target, dict(live, kind="callback"), tombstone))
            and not accepts("ScheduleDefinition", dict(tombstone, queue="q"))
            and not accepts("ScheduleDefinition", live)
            and not accepts("ScheduleDefinition", dict(target, kind="callback")), "unsafe schedule projection")
    stamp = "2026-01-01T00:00:00.000Z"
    delivery = {"id": "srun_" + "a" * 32, "schedule_id": "s", "revision": 1, "trigger_source": "manual",
                "scheduled_for": None, "started_at": stamp, "outcome": "deduplicated", "job_id": "j", "job_status": "dead"}
    automatic = dict(delivery, id="automatic", trigger_source="schedule",
                     scheduled_for=stamp, outcome="enqueued", job_id="gone", job_status=None)
    require(accepts("ScheduleDeliveryPage", {"deliveries": [delivery, automatic]})
            and not accepts("ScheduleDelivery", dict(delivery, scheduled_for=stamp))
            and not accepts("ScheduleDelivery", dict(delivery, trigger_source="schedule")), "incorrect occurrence binding")
    finish = {"run_id": "r", "terminal_generation": "9007199254740993", "status": "failed", "total_items": 1,
              "completed_items": 0, "failed_items": 1, "cancelled_items": 0, "finished_at": stamp, "outcome": "skipped"}
    sent = dict(finish, terminal_generation="9007199254740994", status="completed", completed_items=1,
                failed_items=0, outcome="enqueued", job_id="j", job_status=None)
    require(accepts("RunFinishHistory", {"finishes": [sent, finish], "truncated": True})
            and not accepts("RunFinish", dict(finish, job_id="j"))
            and not accepts("RunFinish", dict(finish, outcome="enqueued"))
            and not accepts("RunFinish", dict(finish, terminal_generation=1)), "unsafe finish association")
    require(schemas["RunFinishHistory"]["properties"]["finishes"]["maxItems"] == 16, "finish history grew")
    for name, row in (("ScheduleDelivery", delivery), ("RunFinish", finish)):
        for key in row:
            require(not accepts(name, {k: v for k, v in row.items() if k != key}), f"{name}: optional {key}")


def check_steps(base):
    """Validate only the public projection. The private capability is never an HTTP operation."""
    check_routes(base["paths"], "Steps", "#/components/schemas/", {
        "listJobSteps": ("jobs/{id}/steps", "read", None, "JobSteps"),
    })
    op = base["paths"]["/api/v1/jobs/{id}/steps"]["get"]
    require(op["parameters"] == [{"$ref": "#/components/parameters/Id"}], "steps: unexpected query")
    check_fields(base["components"]["schemas"], {
        "JobSteps": {"job_id", "present", "steps"},
        "JobStepView": {"ordinal", "label", "size_bytes", "committed_attempt", "committed_at",
                        "reused_attempt", "reused_at"},
    })
    accepts = schema_check(base)
    at = "2026-01-01T00:00:00.000Z"
    row = dict(ordinal=1, label=None, size_bytes=4096, committed_attempt="9007199254740993",
               committed_at=at, reused_attempt=None, reused_at=None)
    result = dict(job_id="j", present=True, steps=[row])
    require(accepts("JobSteps", result) and accepts("JobSteps", dict(result, steps=[], present=False))
            and accepts("JobStepView", dict(row, reused_at=at, reused_attempt="9007199254740994")),
            "steps: missing commit or reuse projection")
    for bad in (dict(result, present=False), dict(result, steps=[row] * 33), dict(result, result_json="null")):
        require(not accepts("JobSteps", bad), "steps: invalid history accepted")
    for extra in ({"step_key": "a@v1"}, {"result_json": "null"}, {"committed_attempt": 1},
                  {"ordinal": 0}, {"size_bytes": 4097}, {"reused_at": at}, {"reused_attempt": "2"}):
        require(not accepts("JobStepView", {**row, **extra}), "steps: unsafe entry")
    for name, value in (("JobStepView", row), ("JobSteps", result)):
        for key in value:
            require(not accepts(name, {k: v for k, v in value.items() if k != key}), f"{name}: optional {key}")


def check_spec(*, static=False):
    """No optional route can quietly become a public core operation."""
    base = yaml.safe_load((SPEC / "openapi.yaml").read_text(encoding="utf-8"))
    doc = yaml.safe_load((SPEC / "ops-extensions.yaml").read_text(encoding="utf-8"))
    # Only the static CI gate needs openapi-spec-validator. SDK jobs validate
    # actual telemetry samples with PyYAML and jsonschema alone.
    if static:
        from openapi_spec_validator import validate

        validate(base)
        check_governance(base)
        check_dispatch(base)
        check_steps(base)
        print("Core governance, dispatch and step routes valid; no SDK handlers executed.")
    require(doc["security"] == [{"Bearer": []}], "extensions must require authentication")
    require(set(doc["paths"]) == {"/api/v1/metrics", "/api/v1/events"}, "unexpected paths")
    require(not doc["paths"].keys() & base["paths"].keys(), "extension overlaps core API")
    for path, item in doc["paths"].items():
        require(set(item) == {"get"}, "only GET extensions are permitted")
        op = item["get"]
        require("security" not in op and op["x-permission"] == "ops:read", "read auth mismatch")
        media = op["responses"]["200"]["content"]
        expected = "text/event-stream" if path.endswith("events") else "text/plain"
        require(set(media) == {expected}, "extension media drift")
    require(set(doc["webhooks"]["anomaly"]) == {"post"}, "invalid webhook method")
    schemas = doc["components"]["schemas"]
    for name, kinds in KINDS.items():
        schema = schemas[name]
        Draft202012Validator.check_schema(schema)
        fields = {"kind", "spec_version"} | ({"count"} if name == "Alert" else set())
        require(schema["additionalProperties"] is False, "open event shape")
        require(set(schema["properties"]) == set(schema["required"]) == fields, "unsafe event fields")
        require(set(schema["properties"]["kind"]["enum"]) == kinds, "event kind drift")
        validate = Draft202012Validator(schema).is_valid
        for kind in kinds:
            obj = {"spec_version": "v1", "kind": kind}
            if name == "Alert":
                obj["count"] = 1
                require(not validate({**obj, "count": 0}), "zero alert count")
            require(validate(obj), "missing expected event")
            require(not validate({**obj, "payload_json": {}}), "payload leaked")
            require(not validate({**obj, "spec_version": "v2"}), "invalid spec version")
    return schemas


def check_metrics(raw, *, require_progress=False):
    """Reject extra dimensions, malformed histograms and non-finite values."""
    require(raw.endswith("\n"), "missing final newline")
    current = METRICS | SCHEDULER_PROGRESS
    types, samples = {}, {}
    for line in raw.splitlines():
        if line.startswith("# HELP "):
            require(line.split(" ", 3)[2] in current, "unexpected HELP metric")
            continue
        if line.startswith("# TYPE "):
            key, typ = line[7:].split()
            require(key not in types, "duplicate metric type")
            types[key] = typ
            continue
        match = re.fullmatch(r'(\w+(?:\{le="[^"]+"\})?) ([0-9.]+(?:[eE][+-]?[0-9]+)?)', line)
        require(match, "unexpected metric label or invalid sample")
        key, value = match.groups()
        require(key not in samples and math.isfinite(float(value)), "duplicate/non-finite metric")
        samples[key] = float(value)
    # Older captures have exactly the original seven families. A partial
    # extension is never valid, and current native tests must emit the pair.
    require(types == current or (not require_progress and types == METRICS),
            "metric family mismatch")
    for key, typ in types.items():
        if typ == "histogram":
            values = [samples.pop(f'{key}_bucket{{le="{bound}"}}') for bound in BUCKETS]
            require(values == sorted(values) and all(n.is_integer() for n in values),
                    "non-cumulative histogram")
            require(samples.pop(key + "_count") == values[-1], "histogram count mismatch")
            samples.pop(key + "_sum")
        else:
            n = samples.pop(key)
            if key.endswith("_degraded"):
                require(n in (0, 1), "invalid degradation flag")
            if typ == "counter" or key.endswith(("_depth", "_consecutive_failures")):
                require(n.is_integer(), "fractional count")
    require(not samples, "unexpected metric")


def check_events(raw, schema):
    """Validate a finite captured prefix of complete SSE frames."""
    frames = raw.replace("\r\n", "\n").split("\n\n")
    require(len(frames) >= 3 and frames[0].startswith(":") and frames[-1] == "", "incomplete SSE")
    data = 0
    for frame in frames[:-1]:
        if frame.startswith(":") and "\n" not in frame:
            continue
        match = re.fullmatch(r"event: ?jobloom\ndata: ?(.+)", frame)
        require(match and Draft202012Validator(schema).is_valid(json.loads(match[1])), "unsafe event")
        data += 1
    require(data, "missing event sample")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--require-progress", action="store_true",
                        help="require both scheduler progress gauges in each metrics sample")
    parser.add_argument("--samples", action="append", type=Path, default=[],
                        help="require a complete SDK wire sample directory (repeatable)")
    for opt in ("metrics", "events", "alert"):
        parser.add_argument("--" + opt, action="append", type=Path, default=[])
    args = parser.parse_args()
    schemas = check_spec(static=not any((args.samples, args.metrics, args.events, args.alert)))
    count = 0
    for folder in args.samples:
        args.metrics.append(folder / "metrics.txt")
        args.events.append(folder / "events.sse")
        args.alert.append(folder / "alert.json")
    for kind in ("metrics", "events", "alert"):
        paths = getattr(args, kind)
        for path in paths:
            raw = path.read_text(encoding="utf-8")
            if kind == "metrics":
                check_metrics(raw, require_progress=args.require_progress)
            elif kind == "events":
                check_events(raw, schemas["Invalidation"])
            else:
                require(Draft202012Validator(schemas["Alert"]).is_valid(json.loads(raw)), "unsafe alert")
            count += 1
    print(f"Optional Ops contract valid; {count} wire samples checked.")


if __name__ == "__main__":
    try:
        main()
    except (KeyError, ValueError, IndexError, OSError):
        # Never echo a suspect sample; it may contain private user data.
        raise SystemExit("Invalid extension contract or wire sample") from None
