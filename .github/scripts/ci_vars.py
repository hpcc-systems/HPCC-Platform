#!/usr/bin/env python3
"""Expand branch-specific CI data and calculate non-publishing image tags."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import sys
from pathlib import Path
from typing import Any


TAG_RE = re.compile(r"^(community|internal)_(\d+\.\d+\.\d+)-([A-Za-z0-9][A-Za-z0-9.-]*)$")
BRANCH_RE = re.compile(r"^candidate-(\d+\.\d+)\.x$")


def fail(message: str) -> None:
    raise ValueError(message)


def branch_for_ref(ref: str) -> str:
    short_ref = ref.removeprefix("refs/heads/").removeprefix("refs/tags/")
    branch_match = BRANCH_RE.fullmatch(short_ref)
    if branch_match:
        return f"{branch_match.group(1)}.x"
    tag_match = TAG_RE.fullmatch(short_ref)
    if tag_match:
        major, minor, _patch = tag_match.group(2).split(".")
        return f"{major}.{minor}.x"
    fail(f"Unsupported candidate branch or release tag ref: {ref}")


def load_matrix(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        fail(f"Unable to read matrix file {path}: {error}")
    if (
        not isinstance(data, dict)
        or data.get("schema") != 1
        or not isinstance(data.get("branches"), dict)
        or not isinstance(data.get("defaults"), dict)
    ):
        fail(f"Invalid matrix file: {path}")
    return data


def plan(matrix_file: Path, edition: str, ref: str) -> dict[str, Any]:
    if edition not in {"community", "ln"}:
        fail(f"Unsupported edition: {edition}")
    branch = branch_for_ref(ref)
    matrix_data = load_matrix(matrix_file)
    branch_data = matrix_data["branches"].get(branch, matrix_data["defaults"])

    variants = branch_data[edition]
    cells = [
        {
            **variant,
            "edition": edition,
            "arch": arch,
            "runner": "ubuntu-24.04-arm" if arch == "arm64" else "ubuntu-24.04",
            "ref": ref,
        }
        for variant in variants
        for arch in branch_data["architectures"]
    ]
    image_matrix = [cell for cell in cells if cell["mode"] == "ubuntu24"]
    if edition == "community":
        verify_matrix = [
            {
                "distro": distro,
                "arch": arch,
                "runner": "ubuntu-24.04-arm" if arch == "arm64" else "ubuntu-24.04",
            }
            for distro in branch_data["verify_distros"]
            for arch in branch_data["architectures"]
        ]
    else:
        verify_distros_by_mode = {
            "bare": branch_data["verify_distros"],
            "ubuntu24": ["ubuntu:24.04"],
        }
        verify_matrix = [
            {
                "mode": cell["mode"],
                "distro": distro,
                "arch": cell["arch"],
                "runner": cell["runner"],
            }
            for cell in cells
            for distro in verify_distros_by_mode.get(cell["mode"], [])
        ]

    tag_match = TAG_RE.fullmatch(ref.removeprefix("refs/tags/"))
    expected_tag_edition = "internal" if edition == "ln" else "community"
    if tag_match and tag_match.group(1) != expected_tag_edition:
        fail(f"Release tag edition does not match requested edition: {ref}")
    return {
        "branch": branch,
        "edition": edition,
        "ref": ref,
        "tag": tag_match.group(0) if tag_match else "",
        "version": tag_match.group(2) if tag_match else "",
        "matrix": cells,
        "verify_matrix": verify_matrix,
        "image_matrix": image_matrix,
        "publish": False,
    }


def image_tags(tag: str, branch: str, date: str) -> dict[str, Any]:
    match = TAG_RE.fullmatch(tag)
    if not match:
        fail(f"Invalid release tag: {tag}")
    try:
        parsed_date = dt.date.fromisoformat(date)
    except ValueError:
        fail(f"Invalid ISO date: {date}")
    version, build = match.group(2), match.group(3)
    major, minor, patch = (int(value) for value in version.split("."))
    full = f"{version}-{build}"
    return {
        "immutable": f"{full}-os{parsed_date:%Y.%m.%d}",
        "floating": [f"{major}.{minor}", f"{major}.{minor}.{patch}", full, branch],
    }


def write_github_output(output: Path | None, data: dict[str, Any]) -> None:
    if output is None:
        return
    with output.open("a", encoding="utf-8") as stream:
        for key, value in data.items():
            if isinstance(value, (dict, list)):
                encoded = json.dumps(value, separators=(",", ":"))
            elif isinstance(value, bool):
                encoded = str(value).lower()
            else:
                encoded = str(value)
            stream.write(f"{key}={encoded}\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    plan_parser = subparsers.add_parser("plan")
    plan_parser.add_argument("--matrix", type=Path, required=True)
    plan_parser.add_argument("--edition", required=True, choices=["community", "ln"])
    plan_parser.add_argument("--ref", required=True)
    plan_parser.add_argument("--output", type=Path)
    tags_parser = subparsers.add_parser("tags")
    tags_parser.add_argument("--tag", required=True)
    tags_parser.add_argument("--branch", required=True)
    tags_parser.add_argument("--date", default=dt.date.today().isoformat())
    tags_parser.add_argument("--output", type=Path)
    args = parser.parse_args()

    try:
        if args.command == "plan":
            result = plan(args.matrix, args.edition, args.ref)
        else:
            result = image_tags(args.tag, args.branch, args.date)
        write_github_output(args.output, result)
        print(json.dumps(result, sort_keys=True))
    except ValueError as error:
        print(f"ci_vars.py: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
