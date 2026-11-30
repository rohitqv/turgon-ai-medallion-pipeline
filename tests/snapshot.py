"""Tiny snapshot helper: `assert_snapshot(name, text)` against tests/snapshots/<name>.txt.

Set UPDATE_SNAPSHOTS=1 to (re)write the snapshot instead of comparing. A mismatch fails with a unified diff.
"""
from __future__ import annotations

import difflib
import os
from pathlib import Path

SNAPSHOT_DIR = Path(__file__).parent / "snapshots"


def assert_snapshot(name: str, text: str) -> None:
    path = SNAPSHOT_DIR / f"{name}.txt"
    if os.environ.get("UPDATE_SNAPSHOTS") == "1":
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return
    if not path.exists():
        raise AssertionError(f"snapshot {path} is missing; run with UPDATE_SNAPSHOTS=1 to create it")
    expected = path.read_text(encoding="utf-8")
    if text != expected:
        diff = "".join(difflib.unified_diff(expected.splitlines(keepends=True), text.splitlines(keepends=True),
                                            fromfile=f"{name}.txt (expected)", tofile=f"{name} (actual)"))
        raise AssertionError(f"snapshot {name} differs from {path}; run with UPDATE_SNAPSHOTS=1 to update if intended\n{diff}")
