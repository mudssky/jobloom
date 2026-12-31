"""Sanitized samples for scripts/check-extensions.py; never persist HTTP headers."""

import os
from pathlib import Path


def capture(name: str, body: bytes) -> None:
    assert name in ("metrics.txt", "events.sse", "alert.json")
    assert b"PRIVATE" not in body and b"://" not in body
    if dest := os.environ.get("JOBLOOM_MONITOR_EVIDENCE"):
        folder = Path(dest)
        folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd = os.open(folder / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as out:
            out.write(body)
