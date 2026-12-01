"""Golden-master prompt snapshots, rendered from a static profile fixture (no Spark, no salts, no timestamps).

Regenerate with UPDATE_SNAPSHOTS=1 and review the diff by eye.
"""
import json
from pathlib import Path

from agents.silver import classify as C
from agents.silver import dq as D
from agents.evidence.profiler import Profile
from agents.core.render import load_prompt, prompt_tokens, render
from pipeline.silver.interface import describe_interface, load_gold_interface
from snapshot import assert_snapshot
from test_dq_agent import CONTRACT, yaml_dump

FIXTURE = Path(__file__).parent / "fixtures" / "profile_fixture.json"
REPO_SOURCES = Path(__file__).resolve().parent.parent / "pipeline" / "gold_dbt" / "models" / "sources.yml"


def _profile_json() -> str:
    return Profile.model_validate_json(FIXTURE.read_text(encoding="utf-8")).model_dump_json(indent=2)


def test_dq_generate_snapshot():
    ctx = {"quarantine_rate_fail": "0.05", "profile": _profile_json(), "contract": yaml_dump(CONTRACT),
           "existing_rules": "rules: []\n", "rule_catalog": D.rule_catalog(),
           "output_schema": json.dumps(D.DQDraft.model_json_schema(), indent=2),
           "gold_interface": describe_interface(load_gold_interface(REPO_SOURCES, "tickets"), {"rules"})}
    assert sorted(ctx) == sorted(prompt_tokens("dq", "generate"))
    assert_snapshot("dq_generate", render(load_prompt("dq", "generate"), **ctx))


def test_review_snapshot():
    proposal = {"rules": [{"id": "status_enum", "type": "enum_map", "columns": ["status"], "action": "fix",
                           "why": "12 rows use an upper-case spelling variant of closed", "observed": 12}],
                "findings": []}
    assert_snapshot("review", render(load_prompt("review", "review"), profile=_profile_json(),
                                     proposal=json.dumps(proposal, indent=2)))


def test_classify_category_batch_snapshot():
    labels = C.Labels.model_validate({
        "categories": [{"name": "Plumbing", "definition": "Pipes and leaks"},
                       {"name": "HVAC", "definition": "Heating and cooling"},
                       {"name": "Electrical", "definition": "Power and lighting"}],
        "urgency": ["low", "normal", "high", "critical"],
        "notes_status": ["resolved", "other"]})
    items = [C.Item(key="plumbng", text="plumbng"), C.Item(key="hvac", text="HVAC"),
             C.Item(key="a&b <c>", text="power {{out}} & lights")]
    assert_snapshot("classify_category_batch", C.render_prompt("category", labels, items))
