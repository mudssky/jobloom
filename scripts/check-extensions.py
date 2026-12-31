"""Check the optional Ops contract and, when supplied, real SDK wire samples."""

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
BUCKETS = ("0.01", "0.1", "1", "10", "60", "300", "+Inf")
KINDS = {
    "Invalidation": {"job_settled", "schedule_settled", "rescued", "leadership", "error"},
    "Alert": {"job_dead", "schedule_consecutive_failures", "backend_degraded", "lease_rescued_spike"},
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def check_spec():
    """No optional route can quietly become a public core operation."""
    base = yaml.safe_load((SPEC / "openapi.yaml").read_text(encoding="utf-8"))
    doc = yaml.safe_load((SPEC / "ops-extensions.yaml").read_text(encoding="utf-8"))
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


def check_metrics(raw):
    """Reject extra dimensions, malformed histograms and non-finite values."""
    require(raw.endswith("\n"), "missing final newline")
    types, samples = {}, {}
    for line in raw.splitlines():
        if line.startswith("# HELP "):
            require(line.split(" ", 3)[2] in METRICS, "unexpected HELP metric")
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
    require(types == METRICS, "metric family mismatch")
    for key, typ in METRICS.items():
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
            if typ == "counter" or key.endswith("_depth"):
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
    parser.add_argument("--samples", action="append", type=Path, default=[],
                        help="require a complete SDK wire sample directory (repeatable)")
    for opt in ("metrics", "events", "alert"):
        parser.add_argument("--" + opt, action="append", type=Path, default=[])
    args = parser.parse_args()
    schemas = check_spec()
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
                check_metrics(raw)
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
