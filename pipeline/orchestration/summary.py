"""Summary blocks printed when a stage finishes: one look tells what the run did.

Plain text, so logs and CI output stay readable; colour only on an interactive terminal.
"""
from __future__ import annotations

import os
import sys
from pathlib import PurePosixPath
from typing import Iterable, TextIO

WIDTH = 48
_RESET = "\033[0m"
_STYLES = {"bold": "\033[1m", "fail": "\033[31m", "warn": "\033[33m"}


def use_color(stream: TextIO | None = None) -> bool:
    """True for an interactive terminal, unless NO_COLOR is set (https://no-color.org)."""
    stream = stream if stream is not None else sys.stdout
    return "NO_COLOR" not in os.environ and bool(getattr(stream, "isatty", lambda: False)())


def paint(text: str, style: str, color: bool) -> str:
    return f"{_STYLES[style]}{text}{_RESET}" if color else text


def plural(n: int, word: str) -> str:
    return f"{n:,} {word}{'' if n == 1 else 's'}"


def file_list(names: Iterable[str], limit: int = 3) -> str:
    """Base names, the first `limit` of them, then "+N more"."""
    names = [PurePosixPath(n).name for n in names]
    shown = ", ".join(names[:limit])
    return f"{shown}, +{len(names) - limit} more" if len(names) > limit else shown


def block(title: str, rows: list[tuple[str, str]], extra: Iterable[str] = (), *, color: bool = False) -> str:
    """A titled rule, aligned `key  value` rows, any extra lines, and a closing rule."""
    key_w = max((len(k) for k, _ in rows), default=0)
    head = f"── {title} " + "─" * max(WIDTH - len(title) - 4, 2)
    body = [f"  {k:<{key_w}}  {v}".rstrip() for k, v in rows] + [f"  {line}" for line in extra]
    return "\n".join([paint(head, "bold", color), *body, paint("─" * WIDTH, "bold", color)])


def format_bronze(
    *,
    run_id: str,
    ingested: list[str],
    skipped: list[str],
    blocked: list[str],
    rows: int,
    duration: float,
    color: bool = False,
) -> str:
    def files(names: list[str], note: str = "") -> str:
        count = plural(len(names), "file")
        if not names:
            return count
        return f"{count:<9}  {file_list(names)}" + (f"  ({note})" if note else "")

    lines = [("run", run_id), ("ingested", files(ingested)), ("skipped", files(skipped, "already ingested"))]
    if blocked:
        lines.append(("blocked", paint(files(blocked, "see errors above"), "fail", color)))
    lines += [("rows added", f"{rows:,}"), ("duration", f"{duration:.1f}s")]
    return block("Bronze", lines, color=color)
