import dataclasses
import json

import pytest
import yaml
from pyspark.sql import Row

from agents import dq_agent as D
from agents.registry import AGENT_SPECS
from agents.render import load_prompt, prompt_tokens, render
from pipeline.silver.contracts import ColumnSpec, Rule, RuleSet, SchemaContract, load_rules, save_contract, save_rules
from snapshot import assert_snapshot


def col(name, type_="string", sem="identifier", **kw):
    return ColumnSpec(name=name, type=type_, semantic_type=sem, **kw)


CONTRACT = SchemaContract(version=1, source="tickets", key="ticket_id", columns=[
    col("ticket_id"), col("status", sem="enum"), col("cost", "double", "money"),
    col("description", sem="free_text"), col("submitted_by", sem="person_name", sensitivity="pii"),
])


def rule(id_, type_="null_tokens", columns=("status",), action="flag", params=None, why="because", **kw):
    return Rule(id=id_, type=type_, columns=list(columns), params=params or {}, action=action,
                why=why, proposed_by="dq_agent", **kw)


def prop(*rules, findings=()):
    return D.DQProposal(rules=list(rules), findings=list(findings))


@pytest.fixture
def cfg_settings(settings, tmp_path):
    cfg = tmp_path / "config"
    cfg.mkdir()
    save_contract(CONTRACT, cfg / "silver_schema.yml")
    (cfg / "thresholds.yml").write_text(("quarantine_rate_fail: 0.05\nrow_count_change_warn: 0.5\nnull_rate_delta_warn: 0.1\n"
                                              "unmapped_enum_warn: 0.02\nparse_rate_warn: 0.95\ndbt_test_failure: fail\n"))
    return dataclasses.replace(settings, root=tmp_path, config_dir=cfg, seeds_dir=cfg / "seeds")


@pytest.fixture
def view(spark):
    rows = [Row(ticket_id=f"T{i}", status="n/a" if i < 10 else "Open", cost="-1" if i < 2 else "5",
                description="see T1", submitted_by=f"Person {i}") for i in range(100)]
    spark.createDataFrame(rows).createOrReplaceTempView("bronze_agent")
    yield
    spark.catalog.dropTempView("bronze_agent")


@pytest.fixture
def spec(cfg_settings):
    return D.dq_spec(cfg_settings)


def test_rule_catalog_lists_all_types():
    from pipeline.silver.rule_types import RULE_TYPES
    cat = D.rule_catalog()
    for name, rt in RULE_TYPES.items():
        assert f"### {name}" in cat
        for field in rt.params_model.model_json_schema().get("properties", {}):
            assert field in cat
    assert "None" not in cat.split("params:")[0]
    assert all(type(rt).__doc__ for rt in RULE_TYPES.values())


def test_validator_accepts_good_proposal(spark, view, spec):
    good = rule("nulls_status", params={})
    assert spec.validate(prop(good)) == []


def test_validator_rejects_unknown_column(spark, view, spec):
    errs = spec.validate(prop(rule("r1", columns=("nope",))))
    assert any("r1" in e and "nope" in e for e in errs)


def test_validator_rejects_breaker_breach(spark, view, spec):
    # 10 of 100 rows affected > 5%
    errs = spec.validate(prop(rule("q1", columns=("status",), action="quarantine")))
    assert any("quarantine rate" in e for e in errs)
    assert not any("n/a" in e for e in errs)
    # non-quarantine action on same rule is fine
    assert spec.validate(prop(rule("q1", columns=("status",), action="flag"))) == []


def test_quarantine_under_threshold_passes(spark, view, spec):
    r = rule("neg_cost", "range", ("cost",), "quarantine", {"min": 0})
    assert spec.validate(prop(r)) == []


def test_validator_requires_why(spark, view, spec):
    errs = spec.validate(prop(rule("r1", why="   ")))
    assert any("r1" in e and "why" in e for e in errs)


def test_zero_affected_rule_must_say_defensive(spark, view, spec):
    r = rule("never", "range", ("cost",), "flag", {"min": -100})
    assert any("never" in e and "defensive" in e for e in spec.validate(prop(r)))
    r2 = rule("never", "range", ("cost",), "flag", {"min": -100}, why="Defensive: future bad values")
    assert spec.validate(prop(r2)) == []


def test_enrichment_output_rule_not_rejected(spark, view, cfg_settings):
    from pipeline.silver.contracts import EnrichmentSpec
    c = CONTRACT.model_copy(update={"enrichments": [EnrichmentSpec(
        seed="s", source_column="description", key_kind="normalized_hash", seed_key="k", columns=["vendor"])]})
    save_contract(c, cfg_settings.config_dir / "silver_schema.yml")
    r = rule("vendor_null", columns=("vendor",), action="quarantine")
    assert D.dq_spec(cfg_settings).validate(prop(r)) == []


def test_validator_reads_view_fail_closed(spark, spec):
    spark.catalog.dropTempView("bronze_agent")
    with pytest.raises(Exception, match="not registered"):
        spec.validate(prop(rule("r1")))


def test_promote_merges_by_id(cfg_settings):
    path = cfg_settings.config_dir / "silver_rules.yml"
    old = [rule("a"), rule("cost_sentinel", "range", ("cost",), "flag", {"min": 0}, why="old"), rule("z")]
    save_rules(RuleSet(rules=old), path)
    spec = D.dq_spec(cfg_settings)
    new_sentinel = rule("cost_sentinel", "range", ("cost",), "nullify", {"min": 0}, why="new")
    paths = spec.promote_decided(prop(new_sentinel, rule("fresh", columns=("ticket_id",))), {"by": "alice"})
    assert paths == [path]
    merged = load_rules(path, CONTRACT).rules
    assert [r.id for r in merged] == ["a", "cost_sentinel", "z", "fresh"]
    by_id = {r.id: r for r in merged}
    assert by_id["cost_sentinel"].action == "nullify" and by_id["cost_sentinel"].why == "new"
    assert by_id["cost_sentinel"].approved_by == "alice" and by_id["fresh"].approved_by == "alice"
    assert by_id["cost_sentinel"].proposed_by == "dq_agent"
    assert by_id["a"].approved_by is None and by_id["a"].proposed_by == "dq_agent"


def test_promote_creates_missing_file(cfg_settings):
    D.dq_spec(cfg_settings).promote_decided(prop(rule("only")), {"by": "bob"})
    assert [r.id for r in load_rules(cfg_settings.config_dir / "silver_rules.yml", CONTRACT).rules] == ["only"]


def test_lazy_spark_not_started_by_spec_or_promote(cfg_settings, monkeypatch):
    import pipeline.spark as ps

    def boom(*a, **k):
        raise AssertionError("Spark started")

    monkeypatch.setattr(ps, "get_spark", boom)
    spec = D.dq_spec(cfg_settings)
    assert sorted(t.name for t in spec.tools) == ["profile_column", "run_sql", "test_cast", "test_rule"]
    spec.promote_decided(prop(rule("x")), {"by": "c"})
    spec.render_artifact(prop(rule("x")))


def test_render_artifact_yaml(cfg_settings):
    suffix, text = D.dq_spec(cfg_settings).render_artifact(
        prop(rule("x"), findings=[D.Finding(title="t", level="column", evidence="e", observed=3)]))
    assert suffix == "yml" and yaml.safe_load(text)["rules"][0]["id"] == "x"


def test_registered_and_context_matches_prompt(spark, cfg_settings, monkeypatch):
    assert "dq" in AGENT_SPECS
    src = "bronze.dq_agent_fixture"
    spark.createDataFrame([Row(ticket_id="T1", status="Open", cost="5", description="Ann Lee called", submitted_by="Ann Lee", _run_id="r")]
                          ).write.mode("overwrite").saveAsTable(src)
    monkeypatch.setattr(D, "BRONZE_TABLE", src)
    try:
        ctx = D.dq_spec(cfg_settings).build_context()
        assert sorted(ctx) == sorted(prompt_tokens("dq", "generate"))
        assert "profile" in ctx
        render(load_prompt("dq", "generate"), **ctx)
    finally:
        spark.catalog.dropTempView("bronze_agent")
        spark.sql(f"DROP TABLE IF EXISTS {src}")


def test_prompt_snapshot():
    ctx = {"profile": '{"row_count": 100}', "contract": yaml_dump(CONTRACT),
           "existing_rules": "rules: []\n", "rule_catalog": D.rule_catalog(),
           "output_schema": json.dumps(D.DQProposal.model_json_schema(), indent=2)}
    assert sorted(ctx) == sorted(prompt_tokens("dq", "generate"))
    assert_snapshot("dq_generate", render(load_prompt("dq", "generate"), **ctx))


def yaml_dump(c):
    return yaml.safe_dump(c.model_dump(mode="json", exclude_none=True), sort_keys=False)
