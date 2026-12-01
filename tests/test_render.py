import pytest

from agents.core.render import (PROMPTS_DIR, PromptRenderError, load_prompt, prompt_hash,
                           prompt_tokens, render)


def test_render_replaces_and_keeps_single_braces():
    assert render('{"a": {{x}}}', x="1") == '{"a": 1}'


def test_render_unfilled_raises():
    with pytest.raises(PromptRenderError):
        render("hi {{name}} {{other}}", name="a")


def test_render_values_may_contain_jinja():
    # gold proposals embed dbt SQL; its `{{ source(...) }}` is data, not an unfilled placeholder
    sql = "select {{ dim_key('building') }} from {{ source('silver', 'tickets') }}"
    assert render("Review:\n{{proposal}}", proposal=sql) == "Review:\n" + sql


def test_render_does_not_resubstitute_inside_values():
    assert render("{{a}} {{b}}", a="{{b}}", b="2") == "{{b}} 2"


def test_render_unused_token_raises():
    with pytest.raises(PromptRenderError):
        render("hi {{name}}", name="a", extra="b")


def test_prompt_hash_is_12_hex():
    h = prompt_hash("abc")
    assert len(h) == 12 and int(h, 16) >= 0


def test_front_matter_stripped_and_tokens_read(tmp_path, monkeypatch):
    d = tmp_path / "ag"
    d.mkdir()
    (d / "p.md").write_text("---\ntokens: [a, b]\n---\nBody {{a}} {{b}}\n")
    monkeypatch.setattr("agents.core.render.PROMPTS_DIR", tmp_path)
    assert load_prompt("ag", "p") == "Body {{a}} {{b}}\n"
    assert prompt_tokens("ag", "p") == ["a", "b"]


_FILES = sorted(PROMPTS_DIR.glob("*/*.md"))


@pytest.mark.parametrize("path", _FILES or [None], ids=lambda p: p.stem if p else "none")
def test_every_prompt_file_renders(path):
    if path is None:
        pytest.skip("no prompt files yet")
    agent, name = path.parent.name, path.stem
    tokens = prompt_tokens(agent, name)
    out = render(load_prompt(agent, name), **{t: "x" for t in tokens})
    assert "{{" not in out
