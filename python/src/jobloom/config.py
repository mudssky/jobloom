"""Dynamic configuration models, secret guard, schema validator and RFC 7396 merge."""

from __future__ import annotations

import copy
import json
import math
import re
from dataclasses import dataclass
from typing import Any

from .errors import fail, require
from .models import encode_json, valid_text

CONFIG_SCOPE_TYPES = ("global", "service", "queue", "worker")
RUNTIME_NAMESPACE = "runtime"
GLOBAL_SCOPE_ID = "default"

_NAMESPACE_RE = re.compile(r"^[a-z][a-z0-9_.-]{0,63}$")
_URL_CRED_RE = re.compile(r"[a-z][a-z0-9+.-]*://[^/\s:@]+:[^/\s@]+@", re.IGNORECASE)
_SENSITIVE_WORDS = frozenset(
    {
        "password",
        "passwd",
        "pwd",
        "secret",
        "token",
        "cookie",
        "cookies",
        "apikey",
        "accesskey",
        "secretkey",
        "privatekey",
        "credential",
        "credentials",
        "authorization",
        "bearer",
        "dsn",
        "passphrase",
    }
)
_SENSITIVE_PAIRS = frozenset(
    {
        "api_key",
        "access_key",
        "secret_key",
        "private_key",
        "auth_header",
        "session_id",
        "session_key",
        "connection_string",
        "client_secret",
        "refresh_token",
        "access_token",
    }
)
_SCHEMA_TYPES = frozenset({"string", "integer", "number", "boolean", "array", "object"})

BUILTIN_RUNTIME_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "properties": {
        "global_limit": {
            "type": "integer",
            "minimum": 1,
            "maximum": 100000,
            "title": "Global concurrency limit",
            "description": "Cluster-wide concurrent running job ceiling across all workers",
        },
        "local_limit": {
            "type": "integer",
            "minimum": 1,
            "maximum": 4096,
            "title": "Local concurrency limit",
            "description": "Per-worker process concurrent slot ceiling",
        },
        "draining": {
            "type": "boolean",
            "title": "Draining mode",
            "description": "Pause claiming new jobs while allowing in-flight attempts to finish",
        },
        "poll_interval_ms": {
            "type": "integer",
            "minimum": 1,
            "maximum": 86400000,
            "title": "Poll interval (ms)",
            "description": "Fallback poll interval in milliseconds",
        },
        "scheduler_interval_ms": {
            "type": "integer",
            "minimum": 1,
            "maximum": 86400000,
            "title": "Scheduler interval (ms)",
            "description": "Schedule scan interval in milliseconds",
        },
    },
}


@dataclass(slots=True)
class ConfigEntry:
    scope_type: str
    scope_id: str
    namespace: str
    config_json: dict[str, Any]
    revision: int
    updated_by: str | None
    updated_at: int


@dataclass(slots=True)
class ConfigSchema:
    namespace: str
    schema_json: dict[str, Any]
    description: str | None
    updated_at: int


@dataclass(slots=True)
class EffectiveConfig:
    namespace: str
    config: dict[str, Any]
    revision: int


def builtin_runtime_config_schema() -> ConfigSchema:
    return ConfigSchema(
        namespace=RUNTIME_NAMESPACE,
        schema_json=copy.deepcopy(BUILTIN_RUNTIME_SCHEMA),
        description="Built-in worker runtime concurrency, draining, and polling controls",
        updated_at=0,
    )


def valid_scope_type(value: Any) -> bool:
    return isinstance(value, str) and value in CONFIG_SCOPE_TYPES


def valid_config_namespace(value: Any) -> bool:
    return isinstance(value, str) and _NAMESPACE_RE.fullmatch(value) is not None


def _split_tokens(key: str) -> list[str]:
    tokens: list[str] = []
    cur: list[str] = []

    def flush() -> None:
        if cur:
            tokens.append("".join(cur).lower())
            cur.clear()

    for i, ch in enumerate(key):
        if ch in "_-. :/":
            flush()
            continue
        if ch.isupper() and cur:
            prev = key[i - 1]
            next_lower = i + 1 < len(key) and key[i + 1].islower()
            if prev.islower() or prev.isdigit() or (prev.isupper() and next_lower):
                flush()
        cur.append(ch)
    flush()
    return tokens


def is_sensitive_key(key: str) -> bool:
    tokens = _split_tokens(key)
    if not tokens:
        return False
    joined = "_".join(tokens)
    if joined in _SENSITIVE_WORDS or joined in _SENSITIVE_PAIRS:
        return True
    for i, tok in enumerate(tokens):
        if tok in _SENSITIVE_WORDS:
            return True
        if i + 1 < len(tokens) and f"{tok}_{tokens[i + 1]}" in _SENSITIVE_PAIRS:
            return True
    return False


def reject_sensitive_config(value: Any) -> None:
    """Recursively reject keys and string values resembling secrets or credentials."""
    if isinstance(value, dict):
        for k, v in value.items():
            require(isinstance(k, str) and not is_sensitive_key(k))
            reject_sensitive_config(v)
    elif isinstance(value, list):
        for item in value:
            reject_sensitive_config(item)
    elif isinstance(value, str):
        trimmed = value.strip()
        if trimmed.lower().startswith("bearer ") or _URL_CRED_RE.search(trimmed):
            fail("invalid_argument")


def normalize_config_object(raw: Any) -> dict[str, Any]:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (ValueError, TypeError, RecursionError):
            fail("invalid_argument")
    require(isinstance(raw, dict))
    # Verify strict JSON serializability (no NaN/Infinity/custom objects).
    canonical = json.loads(encode_json(raw))
    require(isinstance(canonical, dict))
    reject_sensitive_config(canonical)
    return canonical


def validate_config_schema(raw: Any) -> dict[str, Any]:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (ValueError, TypeError, RecursionError):
            fail("invalid_argument")
    require(isinstance(raw, dict))
    canonical = json.loads(encode_json(raw))
    require(isinstance(canonical, dict))
    if "type" in canonical:
        require(canonical["type"] == "object")
    if "properties" in canonical:
        props = canonical["properties"]
        require(isinstance(props, dict))
        for prop_name, prop_def in props.items():
            require(isinstance(prop_name, str) and not is_sensitive_key(prop_name))
            require(isinstance(prop_def, dict))
            if "type" in prop_def:
                require(prop_def["type"] in _SCHEMA_TYPES)
    return canonical


def validate_config_against_schema(
    obj: dict[str, Any], schema: dict[str, Any], *, enforce_required: bool
) -> None:
    require(isinstance(obj, dict) and isinstance(schema, dict))
    props = schema.get("properties")
    if props is not None:
        require(isinstance(props, dict))
    additional = schema.get("additionalProperties", True)
    if enforce_required:
        reqs = schema.get("required") or []
        for req_key in reqs:
            require(req_key in obj and obj[req_key] is not None)
    for k, v in obj.items():
        if v is None:
            if additional is False and (not props or k not in props):
                fail("invalid_argument")
            continue
        prop_schema = props.get(k) if isinstance(props, dict) else None
        if prop_schema is None:
            if additional is False:
                fail("invalid_argument")
            continue
        _validate_value(v, prop_schema)


def _validate_value(v: Any, schema: dict[str, Any]) -> None:
    if "enum" in schema:
        require(isinstance(schema["enum"], list))
        matched = any(
            type(v) is type(a) and v == a
            or (
                isinstance(v, (int, float))
                and not isinstance(v, bool)
                and isinstance(a, (int, float))
                and not isinstance(a, bool)
                and v == a
            )
            for a in schema["enum"]
        )
        require(matched)
    expected = schema.get("type")
    if expected == "string":
        require(isinstance(v, str))
        if "minLength" in schema:
            require(len(v) >= schema["minLength"])
        if "maxLength" in schema:
            require(len(v) <= schema["maxLength"])
    elif expected == "boolean":
        require(type(v) is bool)
    elif expected == "integer":
        require(type(v) is int)
        if "minimum" in schema:
            require(v >= schema["minimum"])
        if "maximum" in schema:
            require(v <= schema["maximum"])
    elif expected == "number":
        require(
            isinstance(v, (int, float))
            and not isinstance(v, bool)
            and math.isfinite(v)
        )
        if "minimum" in schema:
            require(v >= schema["minimum"])
        if "maximum" in schema:
            require(v <= schema["maximum"])
    elif expected == "array":
        require(isinstance(v, list))
    elif expected == "object":
        require(isinstance(v, dict))
        validate_config_against_schema(v, schema, enforce_required=True)


def merge_config_patch(
    base: dict[str, Any], patch: dict[str, Any]
) -> dict[str, Any]:
    """RFC 7396 JSON Merge Patch returning a fresh deep copy."""
    out = copy.deepcopy(base)
    for k, v in patch.items():
        if v is None:
            out.pop(k, None)
        elif isinstance(v, dict):
            existing = out.get(k)
            out[k] = merge_config_patch(
                existing if isinstance(existing, dict) else {}, v
            )
        else:
            out[k] = copy.deepcopy(v)
    return out


def extract_runtime_global_limit(config_obj: Any) -> int | None:
    if not isinstance(config_obj, dict):
        return None
    val = config_obj.get("global_limit")
    if type(val) is int and val >= 1:
        return val
    return None


def normalize_scope(
    scope_type: str, scope_id: str | None, namespace: str | None = None
) -> tuple[str, str, str]:
    require(valid_scope_type(scope_type))
    sid = GLOBAL_SCOPE_ID if (not scope_id and scope_type == "global") else scope_id
    require(valid_text(sid))
    ns = RUNTIME_NAMESPACE if not namespace else namespace
    require(valid_config_namespace(ns))
    return scope_type, str(sid), ns
