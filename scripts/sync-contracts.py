"""Verify packaged bytes against spec/v1; --write explicitly refreshes all SDKs."""
import argparse
import hashlib
import sys
from pathlib import Path

from contract_catalog import assets

ROOT = Path(__file__).resolve().parents[1]
PACKAGES = ("rust/contracts", "go/internal/contracts", "python/src/jobloom/assets", "ts/contracts")


def sync(root: Path, *, write: bool) -> int:
    """Keep resources portable: no package needs access to the source tree."""
    failures = 0
    spec = root / "spec/v1"
    sources = assets(spec)
    for package in PACKAGES:
        directory = root / package
        if any(p.is_symlink() for p in (directory, *directory.parents) if p.is_relative_to(root)):
            raise ValueError(f"Refusing a symlink in {package}")
        # Never silently ship or remove a migration that only one SDK knows.
        for path in directory.glob("*"):
            if path.suffix in {".sql", ".lua", ".json"} and path.name not in sources:
                raise ValueError(f"Unexpected contract: {package}/{path.name}")
    for source in sources.values():
        if source.is_symlink():
            raise ValueError("Refusing a symlink in the canonical contracts")
        data = source.read_bytes()
        print(hashlib.sha256(data).hexdigest(), source.relative_to(spec))
        for package in PACKAGES:
            dest = root / package / source.name
            if dest.is_symlink():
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
    flags.add_argument("--write", action="store_true", help="copy canonical SQL, Redis Lua and time zone data")
    raise SystemExit(sync(ROOT, write=parser.parse_args().write))
