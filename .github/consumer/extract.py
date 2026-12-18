#!/usr/bin/env python3
"""Copy the README's Install block and the guide's Rust samples into a scratch consumer."""

import json
from pathlib import Path
import sys


def sample(markdown: str, heading: str, language: str) -> list[str]:
    lines = markdown.splitlines()
    start = lines.index(heading)
    level = len(heading) - len(heading.lstrip("#"))
    higher = tuple("#" * n + " " for n in range(1, level + 1))
    end = len(lines)
    fenced = False
    for index in range(start + 1, len(lines)):
        if lines[index].strip().startswith("```"):
            fenced = not fenced
        elif not fenced and lines[index].startswith(higher):
            end = index
            break
    opening = next(
        index
        for index in range(start + 1, end)
        if lines[index].strip().startswith(f"```{language}")
    )
    indent = lines[opening][: len(lines[opening]) - len(lines[opening].lstrip())]
    closing = next(
        index for index in range(opening + 1, end) if lines[index].strip() == "```"
    )
    return [
        line[len(indent) :] if indent and line.startswith(indent) else line
        for line in lines[opening + 1 : closing]
    ]


def rust_sample(markdown: str, heading: str) -> str:
    lines = sample(markdown, heading, "rust")
    visible = [line[2:] if line.startswith("# ") else line for line in lines]
    return "\n".join(visible) + "\n"


def main() -> None:
    root, consumer_path, packaged_path = map(Path, sys.argv[1:])
    readme = (root / "README.md").read_text()
    enqueue = (root / "docs/guide/Enqueue.md").read_text()
    worker = (root / "docs/guide/Worker.md").read_text()
    consumer_path.mkdir(parents=True)
    (consumer_path / "src").mkdir()

    dependencies = sample(readme, "## Install", "toml")
    dependency = 'pg_task_scheduler = { path = ' + json.dumps(str(packaged_path)) + ' }'
    replacements = 0
    for index, line in enumerate(dependencies):
        if line.startswith("pg_task_scheduler = "):
            dependencies[index] = dependency
            replacements += 1
    if replacements != 1:
        raise RuntimeError("README Install block must contain one pg_task_scheduler dependency")

    manifest = """[package]
name = "pg-task-scheduler-readme-consumer"
version = "0.0.0"
edition = "2024"
publish = false

""" + "\n".join(dependencies) + "\n"
    (consumer_path / "Cargo.toml").write_text(manifest)
    (consumer_path / "src" / "enqueue.rs").write_text(rust_sample(enqueue, "# Enqueue"))
    (consumer_path / "src" / "worker.rs").write_text(rust_sample(worker, "# Worker"))
    (consumer_path / "src" / "shipping.rs").write_text(
        rust_sample(worker, "## PostgreSQL-contained work")
    )
    (consumer_path / "src" / "outbox.rs").write_text(
        rust_sample(worker, "## Transactional outbox")
    )


if __name__ == "__main__":
    main()
