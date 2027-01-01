"""Fail-closed component tag, package contents and public registry checks (Python 3.11+)."""

import argparse
import hashlib
import io
import json
import re
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.request
from pathlib import Path

import tomllib
from contract_catalog import assets

ROOT = Path(__file__).resolve().parents[1]
SEMVER = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
REGISTRY = "https://registry.npmjs.org"
NAME = "jobloom"


def require(condition, reason):
    if not condition:
        raise SystemExit(reason)


def parse_tag(tag):
    match = re.fullmatch(rf"(go|ts|rust)/v({SEMVER})", tag)
    require(match, "Expected go/vX.Y.Z, rust/vX.Y.Z or ts/vX.Y.Z")
    component, version = match.groups()
    if component == "go":
        require(version.split(".")[0] in ("0", "1"), "Go v2+ requires a new module path")
        require((ROOT / "go/go.mod").read_text().splitlines()[0] == "module github.com/mudssky/jobloom/go",
                "Unexpected Go module path")
    else:
        if component == "ts":
            meta = json.loads((ROOT / "ts/package.json").read_text())
            require(meta["publishConfig"] == {"registry": REGISTRY + "/", "access": "public"},
                    "Unexpected npm destination")
            require(meta["repository"] == {"type": "git", "url": "git+https://github.com/mudssky/jobloom.git",
                                            "directory": "ts"}, "Unexpected npm repository")
        else:
            meta = tomllib.loads((ROOT / "rust/Cargo.toml").read_text())["package"]
            require(meta["repository"] == "https://github.com/mudssky/jobloom", "Unexpected crate repository")
        require(meta["name"] == NAME and meta["version"] == version, "Tag and package name/version disagree")
        require((ROOT / component / "LICENSE").read_bytes() == (ROOT / "LICENSE").read_bytes(), "Stale MIT license")
    return component, version


def files(data, prefix):
    # Never extract an untrusted archive to disk. Reject links and duplicate names.
    result = {}
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        for member in archive:
            path = member.name.removeprefix(prefix + "/")
            require(member.isfile() and path != member.name and path not in result and
                    not path.startswith("/") and ".." not in path.split("/"), "Unexpected archive entry")
            result[path] = archive.extractfile(member).read()
    return result


def check_contracts(content):
    """Check the actual tarball, not just the SDK's build directory."""
    expected = assets(ROOT / "spec/v1")
    bundled = {name.removeprefix("contracts/"): data for name, data in content.items()
               if name.startswith("contracts/")}
    require(bundled.keys() == expected.keys(), "Missing or unexpected contract files")
    for name, source in expected.items():
        require(bundled[name] == source.read_bytes(), f"Stale contracts/{name}")


def check_archive(component, version, data):
    require(component != "go", "Go is distributed through the module proxy")
    prefix = "package" if component == "ts" else f"{NAME}-{version}"
    content = files(data, prefix)
    require(content.get("LICENSE") == (ROOT / component / "LICENSE").read_bytes(), "Missing or stale LICENSE")
    check_contracts(content)
    if component == "ts":
        require(json.loads(content["package.json"]) == json.loads((ROOT / "ts/package.json").read_text()),
                "Unexpected npm manifest")
        for entry in ("index", "worker", "sqlite", "postgres", "redis"):
            for ext in ("js", "d.ts"):
                require(f"dist/{entry}.{ext}" in content, f"Missing {entry}.{ext}")
        require(all(p in {"package.json", "README.md", "LICENSE"} or p.startswith(("contracts/", "dist/"))
                    for p in content), "Unexpected npm file")
    else:
        head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        vcs = json.loads(content[".cargo_vcs_info.json"])
        require(vcs["git"]["sha1"] == head and not vcs["git"].get("dirty") and vcs["path_in_vcs"] == "rust",
                "Crate does not match the release commit")
        require(content["Cargo.toml.orig"] == (ROOT / "rust/Cargo.toml").read_bytes(), "Stale crate manifest")
        require("webui/index.html" in content, "Missing embedded WebUI")
    return content


def fetch(url):
    request = urllib.request.Request(url, headers={"User-Agent": "JobLoom-release (github.com/mudssky/jobloom)"})
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read()


def registry(component, version, expected):
    # A 404 on metadata is the only signal for initial publication. A CDN lag,
    # mismatched package or registry outage must never trigger another upload.
    if component == "ts":
        endpoint = f"{REGISTRY}/{NAME}/{version}"
        archive = f"{REGISTRY}/{NAME}/-/{NAME}-{version}.tgz"
    else:
        endpoint = f"https://crates.io/api/v1/crates/{NAME}/{version}"
        archive = f"https://static.crates.io/crates/{NAME}/{NAME}-{version}.crate"
    try:
        metadata = json.loads(fetch(endpoint))
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return False
        raise
    data = fetch(archive)
    if component == "ts":
        require(metadata["dist"]["shasum"] == hashlib.sha1(data).hexdigest(), "npm tarball checksum mismatch")
    else:
        require(not metadata["version"]["yanked"], "Crate version was yanked")
        require(metadata["version"]["checksum"] == hashlib.sha256(data).hexdigest(), "Crate checksum mismatch")
    actual = check_archive(component, version, data)
    if component == "rust":
        # Cargo generates a normalized manifest and a lock file, which can differ
        # between Cargo releases. The original manifest and VCS SHA are checked above.
        for contents in (actual, expected):
            for key in ("Cargo.toml", "Cargo.lock"):
                contents.pop(key, None)
    require(actual == expected, "Published contents differ from this tag; do not overwrite")
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag")
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--registry", choices=("probe", "verify"))
    args = parser.parse_args()
    component, version = parse_tag(args.tag)
    if not args.archive:
        require(not args.registry, "--registry needs --archive")
        print(f"component={component}\nversion={version}")
        return
    expected = check_archive(component, version, args.archive.read_bytes())
    if not args.registry:
        return
    # Processing and CDN propagation of a successful npm upload may take
    # several minutes. Retry reads, never the publish operation itself.
    for attempt in range(31 if args.registry == "verify" else 1):
        if attempt:
            time.sleep(15)
        try:
            if registry(component, version, expected):
                print("present")
                return
        except urllib.error.HTTPError as exc:
            if args.registry != "verify" or exc.code not in (403, 404, 429, 502, 503):
                raise
    if args.registry == "verify":
        sys.exit("Publication not yet verified; check the registry before retrying")
    print("missing")


if __name__ == "__main__":
    main()
