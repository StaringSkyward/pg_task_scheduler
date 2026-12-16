#!/usr/bin/env python3
"""Run with `python3 .github/consumer/test_archive.py`."""

import io
import json
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest

# A __pycache__ here would make the release checkout dirty.
sys.dont_write_bytecode = True
from archive import verified_archive  # noqa: E402

HEAD = "a" * 40
OTHER = "b" * 40


class VerifiedArchive(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._dir.cleanup)
        self.dir = Path(self._dir.name)

    def package(self, version, git):
        """Write a .crate holding only `.cargo_vcs_info.json` (or nothing for `git=None`)."""
        name = f"pg_task_scheduler-{version}"
        path = self.dir / f"{name}.crate"
        with tarfile.open(path, "w:gz") as tar:
            if git is not None:
                info = json.dumps({"git": git, "path_in_vcs": ""}).encode()
                member = tarfile.TarInfo(f"{name}/.cargo_vcs_info.json")
                member.size = len(info)
                tar.addfile(member, io.BytesIO(info))
        return path

    def test_an_old_archive_beside_the_current_one_is_not_selected(self):
        self.package("0.0.9", {"sha1": HEAD})
        current = self.package("0.1.0", {"sha1": HEAD})
        self.assertEqual(verified_archive(self.dir, "0.1.0", HEAD), current)

    def test_only_an_old_archive_is_an_error(self):
        self.package("0.0.9", {"sha1": HEAD})
        with self.assertRaisesRegex(SystemExit, "run cargo package"):
            verified_archive(self.dir, "0.1.0", HEAD)

    def test_the_same_version_from_another_commit_is_rejected(self):
        self.package("0.1.0", {"sha1": OTHER})
        with self.assertRaisesRegex(SystemExit, f"built from {OTHER}, not {HEAD}"):
            verified_archive(self.dir, "0.1.0", HEAD)

    def test_an_archive_of_a_dirty_tree_is_rejected(self):
        self.package("0.1.0", {"sha1": HEAD, "dirty": True})
        with self.assertRaisesRegex(SystemExit, "uncommitted changes"):
            verified_archive(self.dir, "0.1.0", HEAD)

    def test_an_archive_without_a_commit_is_rejected(self):
        self.package("0.1.0", None)
        with self.assertRaisesRegex(SystemExit, "records no commit"):
            verified_archive(self.dir, "0.1.0", HEAD)


if __name__ == "__main__":
    unittest.main()
