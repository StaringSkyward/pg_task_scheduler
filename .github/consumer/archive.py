#!/usr/bin/env python3
"""Print the path of the core crate's archive, once it is shown to come from the given commit.

usage: archive.py PACKAGE_DIR VERSION COMMIT
"""

import json
from pathlib import Path
import sys
import tarfile


def verified_archive(package_dir: Path, version: str, commit: str) -> Path:
    """The archive named for exactly `version`; exits if it is not a clean build of `commit`."""
    name = f"pg_task_scheduler-{version}"
    archive = package_dir / f"{name}.crate"
    if not archive.is_file():
        sys.exit(f"{archive} not found: run cargo package -p pg_task_scheduler --locked first")
    with tarfile.open(archive) as tar:
        try:
            info = tar.extractfile(f"{name}/.cargo_vcs_info.json")
        except KeyError:
            sys.exit(f"{archive} records no commit; package it from a git checkout")
        git = json.load(info)["git"]
    if git["sha1"] != commit:
        sys.exit(f"{archive} was built from {git['sha1']}, not {commit}: package this commit again")
    if git.get("dirty"):
        sys.exit(f"{archive} was built with uncommitted changes")
    return archive


if __name__ == "__main__":
    print(verified_archive(Path(sys.argv[1]), *sys.argv[2:]))
