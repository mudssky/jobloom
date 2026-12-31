"""Loopback preflight shared by test runners; never fall back to a host DSN."""

import ipaddress
import os
from urllib.parse import parse_qsl, urlsplit

SERVICES = {"postgres": "JOBLOOM_TEST_PG_DSN", "redis": "JOBLOOM_TEST_REDIS_URL"}


def isolated_service(backend):
    """Return just the selected disposable service's environment variable."""
    key = SERVICES[backend]
    value = os.environ.get(key)
    hint = f"Use scripts/test-services.sh with a disposable {backend} service"
    if os.getenv("JOBLOOM_TEST_EPHEMERAL") != "1" or not value:
        raise SystemExit(hint)
    try:
        url = urlsplit(value)
        if not url.hostname or not url.port or url.fragment:
            raise SystemExit(hint)
        if url.hostname != "localhost" and not ipaddress.ip_address(url.hostname).is_loopback:
            raise SystemExit(hint)
        if backend == "postgres":
            # A driver option may override the parsed target host.
            options = parse_qsl(url.query, keep_blank_values=True, strict_parsing=True)
            if url.scheme not in ("postgres", "postgresql") or any(k != "sslmode" for k, _ in options):
                raise SystemExit(hint)
        elif url.scheme not in ("redis", "rediss") or url.query:
            raise SystemExit(hint)
    except ValueError:
        raise SystemExit(hint) from None
    return {key: value}
