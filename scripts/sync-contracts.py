"""Verify packaged bytes against spec/v1; --write explicitly refreshes all SDKs."""
import argparse
import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCES = (
    "schema/sqlite.sql",
    "schema/postgres.sql",
    "schema/sqlite_0002.sql",
    "schema/postgres_0002.sql",
    "schema/sqlite_0003.sql",
    "schema/postgres_0003.sql",
    "redis/dispatch.lua",
)
PACKAGES = ("rust/contracts", "go/internal/contracts", "python/src/jobloom/assets", "ts/contracts")


def sync(root: Path, *, write: bool) -> int:
    """Keep resources portable: no package needs access to the source tree."""
    failures = 0
    for relative in SOURCES:
        source = root / "spec/v1" / relative
        data = source.read_bytes()
        print(hashlib.sha256(data).hexdigest(), relative)
        for package in PACKAGES:
            dest = root / package / source.name
            if any(path.is_symlink() for path in (dest, *dest.parents) if path.is_relative_to(root)):
                raise ValueError(f"Refusing a symlink in {package}")
            if dest.is_file() and dest.read_bytes() == data:
                continue
            if write:
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(data)
            else:
                print(f"Stale or missing: {package}/{source.name}", file=sys.stderr)
                failures += 1
    if failures:
        print("Run python3 scripts/sync-contracts.py --write", file=sys.stderr)
    return int(bool(failures))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    flags = parser.add_mutually_exclusive_group()
    flags.add_argument("--check", action="store_true", help="check without writing (default)")
    flags.add_argument("--write", action="store_true", help="copy the three authoritative files")
    raise SystemExit(sync(ROOT, write=parser.parse_args().write))
