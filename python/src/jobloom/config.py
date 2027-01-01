"""Dynamic configuration models, secret guard, schema validator and RFC 7396 merge."""

from __future__ import annotations

import copy
import json
import re
from dataclasses import dataclass
from typing import Any

from .errors import fail, require
from .models import encode_json, valid_text

CONFIG_SCOPE_TYPES = ("global", "service", "queue", "worker")
RUNTIME_NAMESPACE = "runtime"
GLOBAL_SCOPE_ID = "default"

_NAMESPACE_RE = re.compile(r"^[a-z][a-z0-9_.-]{0,63}$")
_URL_CRED_RE = re.compile(r"[a-z][a-z0-9+.-]*://[^/\s:@]*:[^/\s@]+@", re.IGNORECASE)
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

_RUNTIME_SCHEMA: dict[str, Any] = {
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


# The public snapshot is mutable for callers building forms. It is not
# the authority used to validate subsequent writes.
BUILTIN_RUNTIME_SCHEMA = copy.deepcopy(_RUNTIME_SCHEMA)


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
        schema_json=copy.deepcopy(_RUNTIME_SCHEMA),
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
        lower = trimmed.lower()
        if (
            lower.startswith(("bearer ", "bearer\t"))
            or ("-----begin " in lower and "private key-----" in lower)
            or _URL_CRED_RE.search(trimmed)
        ):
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
    """Validate nested definitions and defaults before persisting a schema."""
    canonical = normalize_config_object(raw)
    require(canonical.get("type", "object") == "object")
    _validate_schema_node(canonical)
    return canonical


def _validate_schema_node(node: dict[str, Any]) -> None:
    if "type" in node:
        require(isinstance(node["type"], str) and node["type"] in _SCHEMA_TYPES)
    if "additionalProperties" in node:
        require(type(node["additionalProperties"]) is bool)
    for key in ("minimum", "maximum"):
        if key in node:
            require(type(node[key]) in (int, float))
    for key in ("minLength", "maxLength"):
        if key in node:
            require(type(node[key]) is int and node[key] >= 0)
    for key in ("title", "description"):
        if key in node:
            require(isinstance(node[key], str))
    if "enum" in node:
        require(isinstance(node["enum"], list) and bool(node["enum"]))
    names = node.get("required", [])
    require(isinstance(names, list))
    require(all(isinstance(k, str) and not is_sensitive_key(k) for k in names))
    require(len(names) == len(set(names)))
    props = node.get("properties", {})
    require(isinstance(props, dict))
    for child in props.values():
        require(isinstance(child, dict))
        _validate_schema_node(child)


def validate_config_write(
    scope_type: str,
    scope_id: str,
    namespace: str,
    config: dict[str, Any],
    registered: ConfigSchema | None,
) -> None:
    """Apply the same guard to facade and direct store writes."""
    require(scope_type != "global" or scope_id == GLOBAL_SCOPE_ID)
    if namespace == RUNTIME_NAMESPACE:
        schema = _RUNTIME_SCHEMA
    elif registered is not None:
        schema = registered.schema_json
    else:
        return
    validate_config_against_schema(
        config, schema, enforce_required=scope_type == "global"
    )


def validate_config_against_schema(
    obj: dict[str, Any], schema: dict[str, Any], *, enforce_required: bool
) -> None:
    require(isinstance(obj, dict) and isinstance(schema, dict))
    props = schema.get("properties", {})
    require(isinstance(props, dict))
    if enforce_required:
        for key in schema.get("required", []):
            require(obj.get(key) is not None)
    for key, value in obj.items():
        if key not in props:
            require(schema.get("additionalProperties") is not False)
        elif value is not None:
            # Nested RFC 7396 patches have the same sparse semantics as the root.
            _validate_value(value, props[key], enforce_required)


def _json_equal(left: Any, right: Any) -> bool:
    if type(left) in (int, float):
        return type(right) in (int, float) and left == right
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(
            _json_equal(v, right[k]) for k, v in left.items()
        )
    if isinstance(left, list):
        return len(left) == len(right) and all(
            _json_equal(v, right[i]) for i, v in enumerate(left)
        )
    return left == right


def _validate_value(v: Any, schema: dict[str, Any], enforce_required: bool) -> None:
    if "enum" in schema:
        require(any(_json_equal(v, allowed) for allowed in schema["enum"]))
    expected = schema.get("type")
    if isinstance(v, str):
        require(expected in (None, "string"))
        if "minLength" in schema:
            require(len(v) >= schema["minLength"])
        if "maxLength" in schema:
            require(len(v) <= schema["maxLength"])
    elif type(v) is bool:
        require(expected in (None, "boolean"))
    elif type(v) in (int, float):
        require(
            expected in (None, "number") or (expected == "integer" and type(v) is int)
        )
        if "minimum" in schema:
            require(v >= schema["minimum"])
        if "maximum" in schema:
            require(v <= schema["maximum"])
    elif isinstance(v, list):
        require(expected in (None, "array"))
    elif isinstance(v, dict):
        require(expected in (None, "object"))
        validate_config_against_schema(v, schema, enforce_required=enforce_required)


def merge_config_patch(base: dict[str, Any], patch: dict[str, Any]) -> dict[str, Any]:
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
    sid = (
        GLOBAL_SCOPE_ID
        if (scope_id in (None, "") and scope_type == "global")
        else scope_id
    )
    require(valid_text(sid))
    ns = RUNTIME_NAMESPACE if namespace is None or namespace == "" else namespace
    require(valid_config_namespace(ns))
    return scope_type, str(sid), ns
