"""Every model sent to the LLM as structured output must convert to a strict json_schema that
OpenAI accepts. ChatOpenAI hands the pydantic class to the OpenAI SDK, whose `to_strict_json_schema`
fills `required` and `additionalProperties` itself; what it cannot repair is an object with no
declared properties (a free-form `dict`), which the API rejects with a 400."""
import pytest
from openai.lib._pydantic import to_strict_json_schema

from agents.silver import classify as C
from agents.cli.approve import _load_registrations
from agents.core.graph import ReviewResult
from agents.core.registry import AGENT_SPECS
from evals.judge import _Verdict


def strict_problems(model) -> list[str]:
    schema = to_strict_json_schema(model)
    defs, out = schema.get("$defs", {}), []

    def walk(s, path):
        if not isinstance(s, dict):
            return
        if "$ref" in s:
            return walk(defs[s["$ref"].split("/")[-1]], path)
        if s.get("type") == "object":
            if not s.get("properties"):
                out.append(f"{path}: object without properties (free-form dict)")
            if isinstance(s.get("additionalProperties"), dict):
                out.append(f"{path}: dict with typed values (additionalProperties schema)")
        for k, v in s.get("properties", {}).items():
            walk(v, f"{path}.{k}")
        walk(s.get("items"), f"{path}[]")
        for alt in s.get("anyOf", []):
            walk(alt, path)

    walk(schema, model.__name__)
    return out


def test_detects_free_form_dict():
    from agents.silver.dq import DQProposal  # the original bug: Rule.params is a bare dict
    assert strict_problems(DQProposal) == ["DQProposal.rules[].params: object without properties (free-form dict)"]


def _spec_models(settings):
    _load_registrations()
    for name, factory in sorted(AGENT_SPECS.items()):
        spec = factory(settings)
        yield name, spec.llm_output_model or spec.output_model


def test_agent_llm_output_models_are_strict(settings):
    problems = {name: p for name, m in _spec_models(settings) if (p := strict_problems(m))}
    assert problems == {}


@pytest.mark.parametrize("model", [ReviewResult, _Verdict, C.CategoryBatch, C.DescriptionBatch,
                                   C.NotesBatch, C.Taxonomy])
def test_other_structured_outputs_are_strict(model):
    assert strict_problems(model) == []
