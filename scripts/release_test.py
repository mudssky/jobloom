"""Release gates must not convert a registry outage to permission to publish."""
import io
import json
import tarfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import release


class ReleaseGate(unittest.TestCase):
    def test_components_and_versions_are_independent(self):
        for component in ("go", "rust", "ts"):
            if component == "go":
                version = "1.2.3"
            elif component == "rust":
                version = release.tomllib.loads((release.ROOT / "rust/Cargo.toml").read_text())["package"]["version"]
            else:
                version = json.loads((release.ROOT / "ts/package.json").read_text())["version"]
            self.assertEqual(release.parse_tag(f"{component}/v{version}"), (component, version))
        for tag in ("v0.1.0", "python/v0.1.0", "go/v2.0.0", "ts/v01.0.0", "rust/v0.1.0-rc",
                    "go/v0.1.0\nversion=1", "rust/v99.99.99", "ts/v99.99.99"):
            with self.subTest(tag=tag), self.assertRaises(SystemExit):
                release.parse_tag(tag)

    def test_only_metadata_404_means_missing(self):
        missing = HTTPError("registry", 404, "Missing", {}, None)
        with patch.object(release, "fetch", side_effect=missing):
            self.assertFalse(release.registry("ts", "0.1.0", {}))
        for responses in ([HTTPError("registry", 503, "Unavailable", {}, None)], [b"{}", missing]):
            with patch.object(release, "fetch", side_effect=responses), self.assertRaises(HTTPError):
                release.registry("ts", "0.1.0", {})

    def test_archive_rejects_conflicting_names_and_paths(self):
        for names in (["package/a", "package/a"], ["package/../b"], ["other/a"]):
            out = io.BytesIO()
            with tarfile.open(fileobj=out, mode="w:gz") as archive:
                for name in names:
                    archive.addfile(tarfile.TarInfo(name))
            with self.subTest(names=names), self.assertRaises(SystemExit):
                release.files(out.getvalue(), "package")
