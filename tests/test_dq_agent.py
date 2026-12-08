import dataclasses
import json

import pytest
import yaml
from pyspark.sql import Row

from agents.silver import dq as D
from agents.core.registry import AGENT_SPECS
from agents.core.render import load_prompt, prompt_tokens, render
from pipeline.silver.contracts import (ColumnSpec, IncidentSpec, Rule, RuleSet, SchemaContract, load_rules,
                                       save_contract, save_rules)


def col(name, type_="string", sem="identifier", **kw):
    return ColumnSpec(name=name, type=type_, semantic_type=sem, **kw)


CONTRACT = SchemaContract(version=1, source="tickets", key="ticket_id", columns=[
    col("ticket_id"), col("status", sem="enum"), col("cost", "double", "money"),
    col("description", sem="free_text"), col("submitted_by", sem="person_name", sensitivity="pii"),
])


def rule(id_, type_="null_tokens", columns=("status",), action="flag", params=None, why="because", observed=1, **kw):
    return Rule(id=id_, type=type_, columns=list(columns), params=params or {}, action=action,
                why=why, observed=observed, proposed_by="dq_agent", **kw)


def prop(*rules, findings=()):
    return D.DQProposal(rules=list(rules), findings=list(findings))


@pytest.fixture
def cfg_settings(settings, tmp_path):
    cfg = tmp_path / "config"
    cfg.mkdir()
    save_contract(CONTRACT, cfg / "silver_schema.yml")
    (cfg / "thresholds.yml").write_text(("quarantine_rate_fail: 0.05\nrow_count_change_warn: 0.5\nnull_rate_delta_warn: 0.1\n"
                                              "unmapped_enum_warn: 0.02\nparse_rate_warn: 0.95\ndbt_test_failure: fail\n"))
    return dataclasses.replace(settings, root=tmp_path, config_dir=cfg, agent_config_dir=cfg, seeds_dir=cfg / "seeds",
                               dbt_dir=_interface(tmp_path, BASE_IFACE))


def _interface(tmp_path, columns: str):
    dbt = tmp_path / "dbt"
    (dbt / "models").mkdir(parents=True, exist_ok=True)
    (dbt / "models" / "sources.yml").write_text(
        "version: 2\nsources:\n  - name: silver\n    tables:\n      - name: tickets\n        columns:\n" + columns)
    return dbt


BASE_IFACE = ("          - {name: ticket_id, data_type: string, meta: {provided_by: contract}}\n"
              "          - {name: _run_id, meta: {provided_by: engine}}\n")
RICH_IFACE = BASE_IFACE + (
    "          - {name: date_order_flag, meta: {provided_by: rules}, description: field_order flag}\n"
    "          - {name: status_flag, meta: {provided_by: rules}}\n"
    "          - {name: inferred_category, meta: {provided_by: enrichment}}\n")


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
    assert any("never" in e and "affects 0 rows" in e for e in spec.validate(prop(r)))
    r2 = rule("never", "range", ("cost",), "flag", {"min": -100}, why="Defensive: future bad values")
    assert spec.validate(prop(r2)) == []


def test_enrichment_output_rule_not_rejected(spark, view, cfg_settings):
    from pipeline.silver.contracts import EnrichmentSpec
    c = CONTRACT.model_copy(update={"enrichments": [EnrichmentSpec(
        seed="s", source_column="description", key_kind="normalized_hash", seed_key="k", columns=["vendor"])]})
    save_contract(c, cfg_settings.config_dir / "silver_schema.yml")
    spec = D.dq_spec(cfg_settings)
    assert spec.validate(prop(rule("vendor_null", columns=("vendor",), action="flag"))) == []
    errs = spec.validate(prop(rule("vendor_q", columns=("vendor",), action="quarantine")))
    assert any("vendor_q" in e and "cannot be dry-run" in e for e in errs)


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


def _manual(cfg_settings):
    save_rules(RuleSet(rules=[Rule(id="hand_written", type="null_tokens", columns=["status"], action="flag",
                                   why="human", proposed_by="manual")]), cfg_settings.manual_rules_path)


def test_proposal_cannot_replace_a_manual_rule(spark, view, cfg_settings):
    _manual(cfg_settings)
    errs = D.dq_spec(cfg_settings).validate(prop(rule("hand_written")))
    assert any("hand_written" in e and "hand-written" in e for e in errs), errs


def _dedup_view_and_rule(spark, cfg_settings, duplicates: int):
    """bronze_agent drops lineage columns; the hand-written dedup orders by them (as in production)."""
    rows = [Row(ticket_id=f"T{i % (100 - duplicates)}", status="n/a" if i % 25 == 0 else "Open", cost="5", description="d",
                submitted_by=f"Person {i}") for i in range(100)]
    spark.createDataFrame(rows).createOrReplaceTempView("bronze_agent")
    save_rules(RuleSet(rules=[Rule(
        id="deduplicate_ticket_id", type="dedup", columns=["ticket_id"], action="quarantine",
        params={"key": "ticket_id", "completeness_columns": ["status", "cost", "description"],
                "order_by": ["_ingested_at", "_row_hash", "_source_file", "_source_row"]},
        why="one row per ticket", proposed_by="manual")]), cfg_settings.manual_rules_path)


def test_manual_dedup_dry_runs_without_lineage_columns(spark, cfg_settings):
    _dedup_view_and_rule(spark, cfg_settings, duplicates=2)
    try:
        assert D.dq_spec(cfg_settings).validate(prop(rule("nulls_status"))) == []
    finally:
        spark.catalog.dropTempView("bronze_agent")


def test_manual_dedup_losers_count_toward_the_breaker(spark, cfg_settings):
    _dedup_view_and_rule(spark, cfg_settings, duplicates=10)
    try:
        errs = D.dq_spec(cfg_settings).validate(prop(rule("nulls_status")))
    finally:
        spark.catalog.dropTempView("bronze_agent")
    assert any("quarantine rate 0.1 (10 of 100 rows" in e and "deduplicate_ticket_id" in e for e in errs), errs


def test_dry_run_errors_carry_the_spark_message(spark, view, spec):
    bad = rule("bad_regex", type_="pattern", columns=("status",), params={"regex": "(unclosed"})
    errs = spec.validate(prop(bad))
    msg = next(e for e in errs if e.startswith("rule bad_regex: dry-run failed"))
    assert "unclosed" in msg or "Unclosed" in msg, msg  # Spark's own text, not just the exception type


def test_promote_never_writes_manual_rules(cfg_settings):
    _manual(cfg_settings)
    D.dq_spec(cfg_settings).promote_decided(prop(rule("agent_rule")), {"by": "bob"})
    assert [r.id for r in load_rules(cfg_settings.rules_path, CONTRACT).rules] == ["agent_rule"]
    assert [r.id for r in load_rules(cfg_settings.rules_path, CONTRACT, cfg_settings.manual_rules_path).rules] == [
        "agent_rule", "hand_written"]


def test_promote_creates_missing_file(cfg_settings):
    D.dq_spec(cfg_settings).promote_decided(prop(rule("only")), {"by": "bob"})
    assert [r.id for r in load_rules(cfg_settings.config_dir / "silver_rules.yml", CONTRACT).rules] == ["only"]


def test_lazy_spark_not_started_by_spec_or_promote(cfg_settings, monkeypatch):
    import pipeline.common.spark as ps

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


def yaml_dump(c):
    return yaml.safe_dump(c.model_dump(mode="json", exclude_none=True), sort_keys=False)


def test_observed_zero_requires_defensive_even_when_rule_affects_rows(spark, view, spec):
    r = rule("nulls_status", observed=0)  # affects 10 rows, declares 0, why lacks "defensive"
    assert any("nulls_status" in e and "observed is 0" in e for e in spec.validate(prop(r)))
    assert spec.validate(prop(rule("nulls_status", observed=0, why="defensive guard"))) == []


def test_observed_zero_checked_for_non_dry_runnable_rules(spark, view, cfg_settings):
    from pipeline.silver.contracts import EnrichmentSpec
    c = CONTRACT.model_copy(update={"enrichments": [EnrichmentSpec(
        seed="s", source_column="description", key_kind="normalized_hash", seed_key="k", columns=["vendor"])]})
    save_contract(c, cfg_settings.config_dir / "silver_schema.yml")
    errs = D.dq_spec(cfg_settings).validate(prop(rule("v", columns=("vendor",), observed=0)))
    assert any("v" in e and "defensive" in e for e in errs)


def test_java_invalid_regex_is_a_validation_error_not_a_crash(spark, view, spec):
    r = rule("bad_re", "pattern", ("status",), "flag", {"regex": "(?P<n>x)"})
    errs = spec.validate(prop(r))
    assert any("bad_re" in e and "dry-run failed" in e for e in errs)


def test_breaker_counts_existing_quarantine_rules(spark, view, cfg_settings):
    # existing approved quarantine rule affects 10 rows (10%): any proposal now breaches the breaker
    save_rules(RuleSet(rules=[rule("old_q", columns=("status",), action="quarantine")]),
               cfg_settings.config_dir / "silver_rules.yml")
    spec = D.dq_spec(cfg_settings)
    errs = spec.validate(prop(rule("harmless", columns=("ticket_id",), action="flag", observed=0, why="defensive")))
    assert any("quarantine rate" in e and "old_q" in e for e in errs)
    # replacing the existing rule with a flag rule removes it from the sum
    assert spec.validate(prop(rule("old_q", columns=("status",), action="flag"))) == []


def test_spec_builds_without_contract(cfg_settings):
    (cfg_settings.config_dir / "silver_schema.yml").unlink()
    spec = D.dq_spec(cfg_settings)
    assert len(spec.tools) == 4


def test_artifact_lists_replaced_rules(cfg_settings):
    save_rules(RuleSet(rules=[rule("cost_sentinel", "range", ("cost",), "flag", {"min": 0})]),
               cfg_settings.config_dir / "silver_rules.yml")
    p = prop(rule("cost_sentinel", "range", ("cost",), "quarantine", {"min": 1}), rule("fresh"))
    data = yaml.safe_load(D.dq_spec(cfg_settings).render_artifact(p)[1])
    (rep,) = data["replaces_existing_rules"]
    assert rep["id"] == "cost_sentinel" and rep["old"]["action"] == "flag" and rep["new"]["action"] == "quarantine"
    assert rep["old"]["proposed_by"] == "dq_agent" and rep["new"]["params"] == {"min": 1}


# -- LLM draft (strict json_schema) -----------------------------------------------------------
def draft_rule(**kw):
    base = dict(id="r1", type="range", columns=["cost"], params_json='{"min": 0, "sentinels": [-1]}',
                action="flag", flag="bad_cost", observed=2, why="sentinel costs")
    return D.RuleDraft(**{**base, **kw})


def test_from_draft_decodes_params_and_stamps_proposer():
    p = D.from_draft(D.DQDraft(rules=[draft_rule(), draft_rule(id="r2", params_json="", flag=None)], findings=[]))
    assert isinstance(p, D.DQProposal)
    r1, r2 = p.rules
    assert r1.params == {"min": 0, "sentinels": [-1]} and r1.flag == "bad_cost" and r1.observed == 2
    assert r1.proposed_by == "dq_agent" and r1.approved_by is None
    assert r2.params == {}


@pytest.mark.parametrize("bad", ["{not json", "[1, 2]", '"x"'])
def test_rule_draft_rejects_params_that_are_not_a_json_object(bad):
    with pytest.raises(ValueError, match="params_json"):
        draft_rule(params_json=bad)


def test_dq_spec_asks_the_llm_for_the_draft(cfg_settings):
    spec = D.dq_spec(cfg_settings)
    assert spec.llm_output_model is D.DQDraft and spec.from_llm is D.from_draft
    assert spec.output_model is D.DQProposal


# -- gold interface ---------------------------------------------------------------------------
@pytest.fixture
def rich_spec(cfg_settings, tmp_path):
    return D.dq_spec(dataclasses.replace(cfg_settings, dbt_dir=_interface(tmp_path, RICH_IFACE)))


def test_validator_reports_missing_rule_column(spark, view, rich_spec):
    errs = rich_spec.validate(prop(rule("nulls_status")))
    assert "gold needs silver column 'date_order_flag' (provided by rules): no rule produces it" in errs
    assert not any("'status_flag'" in e for e in errs)  # produced by the null_tokens rule on status


def test_validator_reports_missing_wiring_as_human_owned(spark, view, rich_spec):
    errs = rich_spec.validate(prop(rule("nulls_status")))
    assert any("'inferred_category' (provided by enrichment): human-owned wiring" in e for e in errs)


def test_validator_default_interface_is_satisfied(spark, view, spec):
    assert spec.validate(prop(rule("nulls_status"))) == []


def test_context_loads_existing_rules_when_incidents_inputs_missing(spark, cfg_settings, tmp_path, monkeypatch):
    s = dataclasses.replace(cfg_settings, dbt_dir=_interface(tmp_path, RICH_IFACE))
    wired = CONTRACT.model_copy(update={"incidents": IncidentSpec(reference_column="claimed_duplicate_of",
                                                                  tier_column="duplicate_claim_tier")})
    save_contract(wired, s.config_dir / "silver_schema.yml")
    save_rules(RuleSet(rules=[rule("nulls_status")]), s.config_dir / "silver_rules.yml")
    src = "bronze.dq_agent_iface_fixture"
    spark.createDataFrame([Row(ticket_id="T1", status="Open", cost="5", description="d", submitted_by="Ann Lee", _run_id="r")]
                          ).write.mode("overwrite").saveAsTable(src)
    monkeypatch.setattr(D, "BRONZE_TABLE", src)
    try:
        ctx = D.dq_spec(s).build_context()  # must not raise on the not-yet-produced incidents inputs
        assert "- date_order_flag (provided by rules): field_order flag" in ctx["gold_interface"]
        assert "inferred_category" not in ctx["gold_interface"]  # human-owned: not the LLM's job
        assert "nulls_status" in ctx["existing_rules"]
    finally:
        spark.catalog.dropTempView("bronze_agent")
        spark.sql(f"DROP TABLE IF EXISTS {src}")


@pytest.mark.parametrize("raw, regex", [
    (r'{"regex": "#?(\d+)"}', r"#?(\d+)"),               # single-escaped regex (invalid JSON escape)
    (r'{"regex": "\bdup\b"}', r"\bdup\b"),               # \b must stay a word boundary, never a backspace
    (r'{"regex": "#?(\\d+)"}', r"#?(\d+)"),              # correctly double-escaped
    (r'{"regex": "a\tb\n"}', r"a\tb\n"),                 # no control characters in params
    (r'{"regex": "say \"hi\" é a\/b"}', 'say "hi" é a/b'),
])
def test_params_json_backslashes_are_literal(raw, regex):
    p = D.from_draft(D.DQDraft(rules=[draft_rule(params_json=raw)], findings=[]))
    assert p.rules[0].params["regex"] == regex
