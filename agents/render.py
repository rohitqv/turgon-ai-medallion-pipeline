"""Prompt loading and strict `{{token}}` rendering."""
from __future__ import annotations

import hashlib
import re
from pathlib import Path

import yaml

PROMPTS_DIR = Path(__file__).parent / "prompts"
_PLACEHOLDER = re.compile(r"\{\{[^{}]*\}\}")
_FRONT = re.compile(r"\A---\n(.*?)\n---\n?", re.DOTALL)


class PromptRenderError(Exception):
    pass


def _read(agent: str, name: str) -> tuple[dict, str]:
    path = PROMPTS_DIR / agent / f"{name}.md"
    text = path.read_text(encoding="utf-8")
    m = _FRONT.match(text)
    if not m:
        return {}, text
    meta = yaml.safe_load(m.group(1)) or {}
    return meta, text[m.end():]


def load_prompt(agent: str, name: str) -> str:
    """Prompt body without the YAML front-matter."""
    return _read(agent, name)[1]


def prompt_tokens(agent: str, name: str) -> list[str]:
    return list(_read(agent, name)[0].get("tokens") or [])


def render(template: str, **tokens: str) -> str:
    """Replace `{{name}}`; fail on leftover placeholders or unused tokens."""
    unused = [k for k in tokens if "{{" + k + "}}" not in template]
    if unused:
        raise PromptRenderError(f"unused tokens: {sorted(unused)}")
    out = template
    for k, v in tokens.items():
        out = out.replace("{{" + k + "}}", str(v))
    left = _PLACEHOLDER.findall(out)
    if left:
        raise PromptRenderError(f"unfilled placeholders: {sorted(set(left))}")
    return out


def prompt_hash(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]
