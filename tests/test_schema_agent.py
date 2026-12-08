import dataclasses
import json

import pytest
import yaml
from pyspark.sql import Row

from agents.silver import schema as S
from agents.evidence.profiler import masked_bronze
from agents.core.registry import AGENT_SPECS
from agents.core.render import load_prompt, prompt_tokens, render
from pipeline.silver.contracts import ColumnSpec, SchemaContract, load_contract, save_contract
from pipeline.silver.drift import DriftReport


MINI_INTERFACE = """version: 2
sources:
  - name: silver
    tables:
      - name: tickets
        columns:
          - {name: ticket_id, data_type: string, meta: {provided_by: contract}}
          - {name: created_at, data_type: timestamp, meta: {provided_by: contract}}
          - {name: cost, data_type: double, meta: {provided_by: contract}}
          - {name: date_order_flag, meta: {provided_by: rules}, description: "field_order flag"}
"""


@pytest.fixture
def cfg_settings(settings, tmp_path):
    cfg = tmp_path / "config"
    cfg.mkdir()
    dbt = tmp_path / "dbt"
    (dbt / "models").mkdir(parents=True)
    (dbt / "models" / "sources.yml").write_text(MINI_INTERFACE)
    return dataclasses.replace(settings, root=tmp_path, config_dir=cfg, agent_config_dir=cfg, dbt_dir=dbt)


@pytest.fixture
def view(spark):
    rows = []
    for i in range(40):
        rows.append(Row(
            ticket_id=f"T{i}",
            # second part > 12 => must be MM/dd, never dd/MM
            created_at=f"01/{13 + i % 15:02d}/2024 10:00",
            cost="$12.50" if i % 10 else "garbage-x",
            status="Open",
            submitted_by=f"Person {i}",
        ))
    df = spark.createDataFrame(rows)
    df.createOrReplaceTempView("bronze_agent")
    yield
    spark.catalog.dropTempView("bronze_agent")


def col(name, type_="string", sem="identifier", **kw):
    return ColumnSpec(name=name, type=type_, semantic_type=sem, **kw)


def contract(version=1, cols=None, key="ticket_id"):
    cols = cols or [
        col("ticket_id"),
        col("created_at", "timestamp", "timestamp", formats=["MM/dd/yyyy HH:mm"]),
        col("cost", "double", "money", formats=[]),
        col("status", sem="enum"),
        col("submitted_by", sem="person_name", sensitivity="pii"),
    ]
    return SchemaContract(version=version, source="tickets", key=key, columns=cols)


def proposal(c=None):
    return S.SchemaProposal(contract=c or contract(), evidence=[])


@pytest.fixture
def spec(cfg_settings):
    return S.schema_spec(cfg_settings, "initial")


def test_validator_accepts_good_proposal(spark, view, spec):
    # cost has 10% garbage -> 0.90 >= 0.80
    assert spec.validate(proposal()) == []


def test_validator_rejects_uncovered_column(spark, view, spec):
    c = contract(cols=[x for x in contract().columns if x.name != "status"])
    errs = spec.validate(proposal(c))
    assert any("status" in e and "not covered" in e for e in errs)


def test_alias_counts_as_covered(spark, view, spec):
    cols = [x if x.name != "status" else col("state", sem="enum", aliases=["status"]) for x in contract().columns]
    assert spec.validate(proposal(contract(cols=cols))) == []


def test_validator_rejects_low_parse_rate(spark, view, spec):
    cols = [x if x.name != "created_at" else col("created_at", "timestamp", "timestamp", formats=["yyyy-MM-dd"])
            for x in contract().columns]
    errs = spec.validate(proposal(contract(cols=cols)))
    assert any("created_at" in e and "parse rate" in e for e in errs)


def test_validator_rejects_wrong_day_month_order(spark, view, spec):
    cols = [x if x.name != "created_at" else col("created_at", "timestamp", "timestamp", formats=["dd/MM/yyyy HH:mm"])
            for x in contract().columns]
    errs = spec.validate(proposal(contract(cols=cols)))
    assert any("day/month" in e and "created_at" in e for e in errs)


def test_validator_rejects_missing_key_and_wrong_source(spark, view, spec):
    c = contract()
    c = c.model_copy(update={"key": "nope", "source": "other"})
    errs = spec.validate(proposal(c))
    assert any("key" in e for e in errs) and any("source" in e for e in errs)


def test_swap_day_month():
    assert S.swap_day_month("dd/MM/yyyy HH:mm") == "MM/dd/yyyy HH:mm"
    assert S.swap_day_month("M/d/yy") == "d/M/yy"
    assert S.swap_day_month("yyyy-MM-dd") is None  # not a slash format


def test_promote_writes_contract(cfg_settings, spec):
    paths = spec.promote(proposal())
    path = cfg_settings.config_dir / "silver_schema.yml"
    assert paths == [path]
    assert load_contract(path) == contract()


HEADER = "ticket_id,created_at,cost,status,submitted_by\n"


@pytest.fixture
def candidate(tmp_path):
    p = tmp_path / "cand.csv"
    p.write_text(HEADER + 'T1,"01/20/2024 10:00",$5.00,Open,Ann Lee\n')
    return p


def old_contract():
    """Pre-drift contract: the file used to call `status` by the name `state`."""
    cols = [x if x.name != "status" else col("state", sem="enum") for x in contract().columns]
    return contract(cols=cols)


def migrated(version=2):
    cols = [x if x.name != "state" else col("state", sem="enum", aliases=["status"]) for x in old_contract().columns]
    return contract(version=version, cols=cols)


def drift_spec(cfg_settings, candidate):
    save_contract(old_contract(), cfg_settings.config_dir / "silver_schema.yml")
    drift = DriftReport(missing=["state"], extra=["status"])  # a rename, as check_drift reports it
    return S.schema_spec(cfg_settings, "drift", drift, candidate)


def test_drift_mode_requires_drift_and_candidate(cfg_settings, candidate):
    with pytest.raises(ValueError):
        S.schema_spec(cfg_settings, "drift", DriftReport())
    with pytest.raises(ValueError):
        S.schema_spec(cfg_settings, "drift", None, candidate)


def test_drift_mode_bumps_version_and_adds_alias(spark, view, cfg_settings, candidate):
    spec = drift_spec(cfg_settings, candidate)
    assert spec.prompt == "drift"
    assert spec.validate(proposal(migrated())) == []
    errs = spec.validate(proposal(migrated(version=1)))
    assert any("version" in e for e in errs)
    dropped = migrated().model_copy(update={"columns": [x for x in migrated().columns if x.name != "cost"]})
    assert any("cost" in e for e in spec.validate(proposal(dropped)))
    spec.promote(proposal(migrated()))
    saved = load_contract(cfg_settings.config_dir / "silver_schema.yml")
    assert saved.version == 2
    assert next(c for c in saved.columns if c.name == "state").aliases == ["status"]


def test_drift_version_bump_alone_is_rejected(spark, view, cfg_settings, candidate):
    spec = drift_spec(cfg_settings, candidate)
    errs = spec.validate(proposal(old_contract().model_copy(update={"version": 2})))
    assert any("state" in e and "drift" in e for e in errs)


def test_drift_rejects_column_absent_from_candidate(spark, view, cfg_settings, candidate):
    spec = drift_spec(cfg_settings, candidate)
    bad = migrated().model_copy(update={"columns": [*migrated().columns, col("ghost", sem="enum")]})
    assert any("ghost" in e for e in spec.validate(proposal(bad)))


def test_validator_reads_view_fail_closed(spark, cfg_settings, spec):
    spark.catalog.dropTempView("bronze_agent")
    with pytest.raises(Exception, match="not registered"):
        spec.validate(proposal())


def test_lazy_spark_not_started_by_spec_or_promote(cfg_settings, monkeypatch):
    import pipeline.common.spark as ps

    def boom(*a, **k):
        raise AssertionError("Spark started")

    monkeypatch.setattr(ps, "get_spark", boom)
    spec = S.schema_spec(cfg_settings, "initial")
    assert [t.name for t in spec.tools] == ["profile_column", "test_cast"]
    spec.promote(proposal())
    drift = S.schema_spec(cfg_settings, "drift", DriftReport(), cfg_settings.root / "x.csv")
    assert drift.prompt == "drift"


def test_artifact_records_mode_and_candidate(cfg_settings, candidate):
    spec = drift_spec(cfg_settings, candidate)
    text = spec.render_artifact(proposal(migrated()))[1]
    assert "mode: drift" in text and str(candidate) in text
    assert "mode: initial" in S.schema_spec(cfg_settings, "initial").render_artifact(proposal())[1]


def test_registered_and_prompts_match_context(spark, cfg_settings, monkeypatch):
    assert "schema" in AGENT_SPECS
    src = "bronze.schema_agent_fixture"
    spark.createDataFrame([Row(ticket_id="T1", created_at="01/20/2024", submitted_by="Ann Lee", _run_id="r")]
                          ).write.mode("overwrite").saveAsTable(src)
    monkeypatch.setattr(S, "BRONZE_TABLE", src)
    try:
        ctx = S.schema_spec(cfg_settings, "initial").build_context()
        assert sorted(ctx) == sorted(prompt_tokens("schema", "generate"))
        render(load_prompt("schema", "generate"), **ctx)
        assert "Ann Lee" not in ctx["profile"]
        save_contract(contract(), cfg_settings.config_dir / "silver_schema.yml")
        cand = cfg_settings.root / "c.csv"
        cand.write_text("ticket_id,created_at,cost,status,submitted_by,priority\nT9,01/20/2024,$1,Open,Zed Roe,High\n")
        dctx = S.schema_spec(cfg_settings, "drift", DriftReport(extra=["p"]), cand).build_context()
        assert "priority" in dctx["profile"] and "Zed Roe" not in dctx["profile"]
        assert sorted(dctx) == sorted(prompt_tokens("schema", "drift"))
        render(load_prompt("schema", "drift"), **dctx)
        assert json.loads(dctx["drift_report"])["extra"] == ["p"]
    finally:
        spark.catalog.dropTempView("bronze_agent")
        spark.sql(f"DROP TABLE IF EXISTS {src}")


def test_drift_optional_missing_passes_required_missing_fails(spark, view, cfg_settings, candidate):
    spec = drift_spec(cfg_settings, candidate)
    with_ghost = lambda req: migrated().model_copy(update={"columns": [
        *migrated().columns, col("legacy", sem="enum", required=req)]})
    assert spec.validate(proposal(with_ghost(False))) == []
    errs = spec.validate(proposal(with_ghost(True)))
    assert any("legacy" in e for e in errs)


def test_drift_context_explains_missing_pii_column(spark, cfg_settings):
    save_contract(contract(), cfg_settings.config_dir / "silver_schema.yml")
    cand = cfg_settings.root / "nopii.csv"
    cand.write_text("ticket_id,created_at,cost,status\nT1,01/20/2024,$1,Open\n")
    spec = S.schema_spec(cfg_settings, "drift", DriftReport(missing=["submitted_by"]), cand)
    with pytest.raises(ValueError, match="submitted_by.*alias of that column.*required: false"):
        spec.build_context()


def test_drift_context_masks_unknown_extra_column(spark, cfg_settings):
    save_contract(contract(), cfg_settings.config_dir / "silver_schema.yml")
    cand = cfg_settings.root / "extra.csv"
    cand.write_text("ticket_id,created_at,cost,status,submitted_by,secret_note\nT1,01/20/2024,$1,Open,Ann Lee,SENSITIVE-XYZ\n")
    ctx = S.schema_spec(cfg_settings, "drift", DriftReport(extra=["secret_note"]), cand).build_context()
    assert "secret_note" in ctx["profile"] and "SENSITIVE-XYZ" not in ctx["profile"]


def test_unknown_timestamp_validated_on_unmasked_candidate(spark, cfg_settings, tmp_path):
    save_contract(contract(), cfg_settings.config_dir / "silver_schema.yml")
    cand = tmp_path / "opened.csv"
    rows = "".join(f'T{i},"01/20/2024 10:00",$1,Open,Ann,"01/{13 + i}/2024 10:00"\n' for i in range(5))
    cand.write_text(HEADER.strip() + ",opened\n" + rows)
    # the agent-facing view holds tokens for the unknown column: they never parse as dates
    spark.createDataFrame([Row(ticket_id=f"T{i}", created_at="01/20/2024 10:00", cost="$1", status="Open",
                               submitted_by="tok", opened="tok") for i in range(5)]).createOrReplaceTempView("bronze_agent")
    spec = S.schema_spec(cfg_settings, "drift", DriftReport(extra=["opened"]), cand)
    cols = [*contract().columns, col("opened", "timestamp", "timestamp", formats=["MM/dd/yyyy HH:mm"], required=False)]
    assert spec.validate(proposal(contract(version=2, cols=cols))) == []
    bad = [*contract().columns, col("opened", "timestamp", "timestamp", formats=["yyyy-MM-dd"], required=False)]
    assert any("opened" in e for e in spec.validate(proposal(contract(version=2, cols=bad))))
    spark.catalog.dropTempView("bronze_agent")


def test_drift_context_drops_raw_candidate_view_but_keeps_masked_view(spark, cfg_settings):
    save_contract(contract(), cfg_settings.config_dir / "silver_schema.yml")
    cand = cfg_settings.root / "drop.csv"
    cand.write_text("ticket_id,created_at,cost,status,submitted_by\nT1,01/20/2024,$1,Open,Ann Lee\n")
    S.schema_spec(cfg_settings, "drift", DriftReport(), cand).build_context()
    assert not spark.catalog.tableExists("bronze_candidate")  # raw, unmasked view must not linger
    assert spark.table("bronze_agent").count() == 1  # the masked view still works
    spark.catalog.dropTempView("bronze_agent")


# -- gold interface + human-owned wiring ------------------------------------------------------
from pipeline.silver.contracts import EnrichmentSpec, IncidentSpec
from pipeline.silver.interface import interface_path, load_gold_interface

WIRING_ENRICHMENTS = [EnrichmentSpec(seed="description_enrichment", source_column="status", key_kind="normalized_hash",
                                     seed_key="description_hash", columns=["inferred_category"])]
WIRING_INCIDENTS = IncidentSpec(reference_column="ticket_id", tier_column="status")


def contract_with_wiring():
    return contract().model_copy(update={"enrichments": WIRING_ENRICHMENTS, "incidents": WIRING_INCIDENTS})


def contract_with_other_wiring():
    other = [WIRING_ENRICHMENTS[0].model_copy(update={"columns": ["llm_invented"]})]
    return contract().model_copy(update={"enrichments": other, "incidents": None})


def test_with_wiring_takes_current_wiring_and_drops_llm_wiring():
    cur, prop = contract_with_wiring(), contract_with_other_wiring()
    merged = S.with_wiring(prop, cur)
    assert merged.enrichments == cur.enrichments and merged.incidents == cur.incidents
    assert merged.columns == prop.columns
    none = S.with_wiring(prop, None)
    assert none.enrichments == [] and none.incidents is None


def test_initial_promote_keeps_wiring(cfg_settings, spec):
    path = cfg_settings.config_dir / "silver_schema.yml"
    save_contract(contract_with_wiring(), path)
    spec.promote(proposal(contract_with_other_wiring()))
    saved = load_contract(path)
    assert saved.enrichments == WIRING_ENRICHMENTS and saved.incidents == WIRING_INCIDENTS


def test_drift_promote_keeps_wiring(spark, view, cfg_settings, candidate):
    spec = drift_spec(cfg_settings, candidate)
    path = cfg_settings.config_dir / "silver_schema.yml"
    save_contract(old_contract().model_copy(update={"enrichments": WIRING_ENRICHMENTS, "incidents": WIRING_INCIDENTS}), path)
    spec.promote(proposal(migrated()))
    saved = load_contract(path)
    assert saved.version == 2 and saved.enrichments == WIRING_ENRICHMENTS and saved.incidents == WIRING_INCIDENTS


def test_validate_reports_missing_gold_contract_column(spark, view, cfg_settings):
    req = load_gold_interface(interface_path(cfg_settings), "tickets")
    c = contract(cols=[x for x in contract().columns if x.name != "cost"])
    errs = S.validate_proposal(spark, proposal(c), "initial", None, required=req)
    assert "gold needs silver column 'cost' (provided by contract): not a contract column" in errs


def test_spec_validate_checks_gold_interface(spark, view, spec):
    c = contract(cols=[x if x.name != "created_at" else col("created_at", "string", "free_text")
                       for x in contract().columns])
    assert "gold needs silver column 'created_at' as timestamp, contract declares string" in spec.validate(proposal(c))


def test_render_shows_merged_wiring(cfg_settings, spec):
    save_contract(contract_with_wiring(), cfg_settings.config_dir / "silver_schema.yml")
    assert "description_enrichment" in spec.render_artifact(proposal(contract_with_other_wiring()))[1]
    assert "llm_invented" not in spec.render_artifact(proposal(contract_with_other_wiring()))[1]


def test_context_lists_contract_interface(spark, cfg_settings, monkeypatch):
    src = "bronze.schema_agent_iface_fixture"
    spark.createDataFrame([Row(ticket_id="T1", created_at="01/20/2024", submitted_by="Ann Lee", _run_id="r")]
                          ).write.mode("overwrite").saveAsTable(src)
    monkeypatch.setattr(S, "BRONZE_TABLE", src)
    try:
        ctx = S.schema_spec(cfg_settings, "initial").build_context()
        assert "- ticket_id (string, provided by contract):" in ctx["gold_interface"]
        assert "date_order_flag" not in ctx["gold_interface"]
    finally:
        spark.catalog.dropTempView("bronze_agent")
        spark.sql(f"DROP TABLE IF EXISTS {src}")


def _with_wiring_file(cfg_settings):
    cfg_settings.wiring_path.write_text(yaml.safe_dump({
        "incidents": WIRING_INCIDENTS.model_dump(mode="json", exclude_none=True),
        "enrichments": [e.model_dump(mode="json", exclude_none=True) for e in WIRING_ENRICHMENTS]}))


def test_promote_never_writes_wiring_when_wiring_file_exists(cfg_settings, spec):
    _with_wiring_file(cfg_settings)
    path = cfg_settings.contract_path
    spec.promote(proposal(contract_with_other_wiring()))
    raw = yaml.safe_load(path.read_text())
    assert "enrichments" not in raw and "incidents" not in raw
    saved = load_contract(path, cfg_settings.wiring_path)
    assert saved.enrichments == WIRING_ENRICHMENTS and saved.incidents == WIRING_INCIDENTS


def test_wiring_file_survives_a_fresh_schema(cfg_settings, spec):
    """No current contract (the file was removed): the wiring still comes from its own file."""
    _with_wiring_file(cfg_settings)
    assert not cfg_settings.contract_path.exists()
    spec.promote(proposal())
    saved = load_contract(cfg_settings.contract_path, cfg_settings.wiring_path)
    assert saved.enrichments == WIRING_ENRICHMENTS and saved.incidents == WIRING_INCIDENTS


WIRED_INTERFACE = MINI_INTERFACE + (
    "          - {name: inferred_category, meta: {provided_by: enrichment}}\n"
    "          - {name: incident_id, meta: {provided_by: incidents}}\n")


def test_warns_when_gold_needs_wiring_that_is_missing(cfg_settings):
    (cfg_settings.dbt_dir / "models" / "sources.yml").write_text(WIRED_INTERFACE)
    warns = S.schema_spec(cfg_settings, "initial").warnings(proposal())
    assert any("inferred_category" in w and "silver_wiring.yml" in w for w in warns), warns
    assert any("incident_id" in w for w in warns), warns


def test_no_wiring_warning_when_wiring_file_provides_it(cfg_settings):
    (cfg_settings.dbt_dir / "models" / "sources.yml").write_text(WIRED_INTERFACE)
    _with_wiring_file(cfg_settings)  # wires inferred_category and the incidents
    assert S.schema_spec(cfg_settings, "initial").warnings(proposal()) == []


def test_no_wiring_warning_when_gold_needs_none(cfg_settings):
    assert S.schema_spec(cfg_settings, "initial").warnings(proposal()) == []
