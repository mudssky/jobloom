"""Copy the same reviewed production bundle into the two independent SDKs."""

import argparse
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "webui/dist"
TARGETS = (ROOT / "go/webui/assets", ROOT / "rust/webui")
STATIC = {"index.html", "loom.svg", "jobloom-config.json", "NOTICE.txt",
          "shadcn-LICENSE.txt", "OFL.txt"}
FINGERPRINT = re.compile(r"assets/[A-Za-z0-9_-]+-[a-zA-Z0-9_-]{8,}\.(?:js|css|woff2)")


def files(directory):
    """Fail closed on symlinks, maps, unpublished prototypes and extra files."""
    for parent in (directory, *directory.parents):
        if parent == ROOT:
            break
        if parent.is_symlink():
            raise ValueError("Refusing a symlink in " + str(directory.relative_to(ROOT)))
    result = {}
    for path in directory.rglob("*"):
        name = path.relative_to(directory).as_posix()
        if path.is_symlink():
            raise ValueError("Refusing symlink: " + name)
        if name == "assets" and path.is_dir():
            continue
        if not path.is_file() or not (name in STATIC or FINGERPRINT.fullmatch(name)):
            raise ValueError("Unexpected bundle entry: " + name)
        result[name] = path.read_bytes()
    return result


def validate(source):
    if not STATIC.issubset(source):
        raise ValueError("Missing console entry or license; run pnpm run build in webui/")
    config = json.loads(source["jobloom-config.json"])
    if config != {"source": "single", "layout": "embed", "permissions": ["ops:read"]}:
        raise ValueError("Default console must be read-only")
    index = source["index.html"].decode()
    refs = re.findall(r'(?:href|src)="([^"]+)"', index)
    if not any(s.endswith(".js") for s in refs) or not any(s.endswith(".css") for s in refs):
        raise ValueError("Missing script or stylesheet")
    if any(not s.startswith("./") or s[2:] not in source for s in refs):
        raise ValueError("Every resource must be local to its mount")
    # Budget covers core console + shadcn/Radix primitives + lazy CodeMirror 6 JSON editor chunk.
    if sum(map(len, source.values())) > 1_600_000:
        raise ValueError("Review the WebUI bundle size before increasing the budget")


def sync(write):
    source = files(SOURCE)
    validate(source)
    outputs = [(root, files(root)) for root in TARGETS]
    for root, previous in outputs:
        if previous == source:
            continue
        if not write:
            raise ValueError(f"Stale {root.relative_to(ROOT)}; run scripts/sync-webui.py --write")
        for name, data in source.items():
            if previous.get(name) != data:
                target = root / name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(data)
        # Only obsolete, fingerprinted output of a previous build is removed.
        for name in previous.keys() - source.keys():
            (root / name).unlink()
        if files(root) != source:
            raise ValueError("Bundle verification failed")
    print(f"WebUI: {len(source)} files, {sum(map(len, source.values()))} bytes each, Go and Rust identical")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    flags = cli.add_mutually_exclusive_group()
    flags.add_argument("--check", action="store_true", help="verify without changing SDKs (default)")
    flags.add_argument("--write", action="store_true", help="refresh both SDK bundles")
    sync(cli.parse_args().write)
