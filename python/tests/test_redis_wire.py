"""No driver or external service needed to check response validation."""

import json

import pytest

from jobloom import FallbackPolicy, JobLoomError
from jobloom._redis import wire
from jobloom.redis import RedisBackend


@pytest.mark.asyncio
async def test_invalid_configurations_cannot_opt_into_local_work():
    for url in [
        "SENTINEL",
        "redis://",
        "redis://example.invalid:-1",
        "redis://example.invalid/-1",
        "redis://example.invalid?retry_on_timeout=true",
        "rediss://example.invalid?ssl_check_hostname=false",
        "redis://example.invalid/1#SENTINEL",
        "http://example.invalid",
    ]:
        with pytest.raises(JobLoomError, match="invalid_argument") as caught:
            await RedisBackend.open(url, fallback=FallbackPolicy.FALLBACK_MEMORY)
        assert "SENTINEL" not in str(caught.value)
    for options in [
        {"key_prefix": "invalid/key"},
        {"key_prefix": "x" * 129},
        {"key_prefix": ""},
        {"history_limit": 1001},
        {"pool_size": 0},
        {"fallback": "implicit"},
        {"read_only": True, "fallback": FallbackPolicy.FALLBACK_MEMORY},
    ]:
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await RedisBackend.open("redis://example.invalid", **options)


def test_wide_tokens_and_rejected_malformed_writes():
    token = "9007199254740993"
    payload = {
        "job": {
            "id": "j",
            "job_type": "fetch",
            "queue": "default",
            "created_at": 1,
            "updated_at": 1,
            "run_at": 1,
            "max_attempts": 3,
            "payload_json": "[]",
            "status": "running",
            "fencing_token": token,
            "active_attempt_id": "a",
            "locked_until": 30001,
        },
        "attempt": {
            "id": "a",
            "job_id": "j",
            "worker_id": "w",
            "attempt_no": token,
            "fencing_token": token,
            "started_at": 1,
            "status": "running",
        },
    }

    def decode():
        raw = json.dumps({"data": [payload]}).encode()
        return wire.decode(raw, "claim", wire.many(wire.claim))

    (owned,) = decode()
    assert owned.attempt.attempt_no == owned.job.fencing_token == int(token)
    assert wire.owner(*owned.owner)["fencing_token"] == token
    for value in [int(token), "0" + token, "-1", str(2**63), "1"]:
        payload["job"]["fencing_token"] = value
        with pytest.raises(JobLoomError, match="outcome_unknown"):
            decode()

    for raw in [
        b"{",
        b'{"data":null}',
        b'{"data":{}}',
        b'{"error":"SENTINEL"}',
        b'{"data":[1],"again":true}',
        b'{"data":[],"again":1}',
        b'{"data":[],"error":"SENTINEL"}',
    ]:
        with pytest.raises(JobLoomError, match="outcome_unknown"):
            wire.decode(raw, "claim", wire.many(wire.claim))
    with pytest.raises(JobLoomError, match="internal_error"):
        wire.decode(b'{"data":{"payload_json":{}}}', "get_job", wire.job)
    with pytest.raises(JobLoomError, match="outcome_unknown"):
        wire.decode(b'{"data":false}', "heartbeat", wire.ack)
    assert (
        wire.decode(b'{"data":[],"again":true}', "claim", wire.many(wire.claim))
        is wire.AGAIN
    )
