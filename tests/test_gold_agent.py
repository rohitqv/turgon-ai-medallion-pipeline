import dataclasses
import json
import shutil

import pytest
import yaml

from agents import gold_agent as G
from agents.registry import AGENT_SPECS
from agents.render import load_prompt, prompt_tokens, render
from pipeline.silver.contracts import ColumnSpec, SchemaContract, save_contract
from snapshot import assert_snapshot
from test_gold import ROWS, SILVER_SCHEMA


def col(name, type_="string", sem="identifier", **kw):
    return ColumnSpec(name=name, type=type_, semantic_type=sem, **kw)


CONTRACT = SchemaContract(version=1, source="tickets", key="ticket_id", columns=[
    col("ticket_id"), col("status", sem="enum"), col("cost", "double", "money"),
    col("submitted_by", sem="person_name", sensitivity="pii", aliases=["Requester Name"]),
    col("contact_email", sem="identifier", sensitivity="pii"),
])

GOOD_SQL = "select status, count(*) as n from {{ source('silver', 'tickets') }} group by status"


def model(name="mart_status_counts", sql=GOOD_SQL, description="Tickets per status"):
    return G.DbtModel(name=name, sql=sql, description=description)


def prop(*models, schema_yml="", rationale=("ops managers track status mix",)):
    return G.GoldProposal(models=list(models) or [model()], schema_yml=schema_yml, rationale=list(rationale))


@pytest.fixture
def cfg_settings(settings, tmp_path):
    cfg = tmp_path / "config"
    cfg.mkdir()
    save_contract(CONTRACT, cfg / "silver_schema.yml")
    (cfg / "domain.md").write_text("# Domain\n")
    return dataclasses.replace(settings, root=tmp_path, config_dir=cfg, seeds_dir=cfg / "seeds")


@pytest.fixture
def tmp_dbt(cfg_settings, tmp_path):
    """Settings whose dbt project is a throwaway copy with one hand-curated gold model."""
    gold = tmp_path / "dbt" / "models" / "gold"
    gold.mkdir(parents=True)
    (gold / "dim_vendor.sql").write_text("select 1 as x")
    (gold / "agent_dim_x.sql").write_text("select 1 as x")
    (gold / "schema.yml").write_text("version: 2\nmodels: []\n")
    return dataclasses.replace(cfg_settings, dbt_dir=tmp_path / "dbt")


@pytest.fixture
def spec(cfg_settings):
    return G.gold_spec(cfg_settings)


def errs_for(spec, *models, **kw):
    return spec.validate(prop(*models, **kw))


# ---- static validator ----

def test_validator_rejects_raw_table_reference(spec):
    for sql in ("select * from silver.tickets", "select a from `silver`.`tickets`", "select a from BRONZE . tickets",
                "select a from meta.alerts", "select a from {{ source('bronze', 'tickets') }}"):
        errs = errs_for(spec, model(sql=sql))
        assert any("mart_status_counts" in e and "ref()/source()" in e for e in errs), (sql, errs)


def test_validator_rejects_pii_column(spec):
    for sql in ("select submitted_by from {{ source('silver','tickets') }}",
                "select SUBMITTED_BY from {{ source('silver','tickets') }}",
                "select `Requester Name` from {{ source('silver','tickets') }}",
                "select contact_email from {{ source('silver','tickets') }}"):
        errs = errs_for(spec, model(sql=sql))
        assert any("PII" in e and "mart_status_counts" in e for e in errs), (sql, errs)
    # whole word only
    assert not any("PII" in e for e in errs_for(spec, model(
        sql="select status as submitted_by_count from {{ source('silver','tickets') }}")))
    assert not any("PII" in e for e in errs_for(spec, model(
        sql="select status as xcontact_emailx from {{ source('silver','tickets') }}")))
    assert any("PII" in e for e in errs_for(spec, schema_yml="version: 2\nmodels:\n  - name: mart_status_counts\n"
                                            "    columns:\n      - name: submitted_by\n"))
    assert any("PII" in e for e in errs_for(spec, model(description="by Submitted_By")))


def test_validator_rejects_select_star_on_source(spec):
    assert any("wildcard" in e for e in errs_for(spec, model(sql="select * from {{ source('silver','tickets') }}")))
    assert not any("wildcard" in e for e in errs_for(spec, model(sql=GOOD_SQL)))


def test_validator_rejects_non_select_bodies(spec):
    bad = [
        "{{ config(post_hook='drop table gold.fct_tickets') }} select 1",
        "{{ config(materialized='view') }} select 1",
        "{% set r = run_query('delete from x') %} select 1",
        "{{ run_query('select 1') }}",
        "drop table gold.fct_tickets",
        "select 1; delete from gold.fct_tickets",
        "insert into gold.x select 1",
        "create table x as select 1",
        "alter table x add column y int",
        "merge into x using y on 1=1",
        "update x set a = 1",
        "grant all on x to y",
        "truncate table x",
        "with a as (select 1) delete from a",
        "",
    ]
    for sql in bad:
        errs = errs_for(spec, model(sql=sql))
        assert errs and all("mart_status_counts" in e for e in errs), (sql, errs)
    # keywords inside string literals / comments / identifiers are fine
    ok = "-- drop me\nselect 'update' as a, created_at from {{ source('silver','tickets') }} /* delete */"
    assert G.static_errors(prop(model(sql=ok)), CONTRACT) == []


def test_validator_accepts_ref_source_and_with(spec):
    sql = "with a as (select 1 as x) select x from a join {{ ref('dim_vendor') }} v on 1=1"
    assert G.static_errors(prop(model(sql=sql)), CONTRACT) == []


def test_validator_model_names(spec):
    for name in ("../evil", "a/b", "A_b", "1abc", "a" * 64, "", "a b", "a\n", "a.b"):
        assert any("model name" in e for e in errs_for(spec, model(name=name))), name
    assert not any("model name" in e for e in errs_for(spec, model(name="a" * 63)))
    errs = errs_for(spec, model(), model())
    assert any("duplicate" in e for e in errs)


def test_validator_schema_yml(spec):
    assert any("YAML" in e for e in errs_for(spec, schema_yml="models: [unclosed"))
    assert any("unknown model" in e for e in errs_for(spec, schema_yml="version: 2\nmodels:\n  - name: other\n"))
    assert any("top-level" in e for e in errs_for(spec, schema_yml="version: 2\nsources:\n  - name: x\n"))
    ok = "version: 2\nmodels:\n  - name: mart_status_counts\n    columns:\n      - name: status\n        tests: [not_null]\n"
    assert not any("YAML" in e or "top-level" in e or "unknown model" in e for e in errs_for(spec, schema_yml=ok))


def test_errors_are_value_free(spec):
    secret = "Jane Doe 555-1212"
    errs = errs_for(spec, model(sql=f"select '{secret}' as a from silver.tickets where submitted_by = '{secret}'"))
    assert errs and not any(secret in e or "555" in e for e in errs)


# ---- dbt build on fixture silver ----

@pytest.fixture(scope="module")
def silver(spark):
    df = spark.createDataFrame([[r.get(f.name) for f in SILVER_SCHEMA] for r in ROWS], SILVER_SCHEMA)
    spark.sql("DROP TABLE IF EXISTS silver.tickets")
    df.write.format("delta").saveAsTable("silver.tickets")


def test_validator_runs_dbt_build(spark, silver, cfg_settings, spec):
    yml = ("version: 2\nmodels:\n  - name: mart_status_counts\n    columns:\n      - name: status\n"
           "        tests: [not_null]\n")
    second = model("mart_status_top", "select status from {{ ref('mart_status_counts') }} order by n desc limit 1")
    assert spec.validate(prop(model(), second, schema_yml=yml)) == []
    proposals = cfg_settings.dbt_dir / "models" / "proposals"
    assert not proposals.exists()
    assert spark.catalog.tableExists("gold_proposal.mart_status_counts") is False  # trial tables dropped


def test_failed_dbt_build_is_value_free_error_and_cleans_up(spark, silver, cfg_settings, spec):
    bad = model("bad_model", "select no_such_col_xyz from {{ source('silver','tickets') }}")
    errs = spec.validate(prop(bad))
    assert errs and any("bad_model" in e for e in errs)
    assert not any("no_such_col_xyz" in e for e in errs)
    assert not (cfg_settings.dbt_dir / "models" / "proposals").exists()


def test_failing_dbt_test_names_the_node(spark, silver, spec):
    yml = ("version: 2\nmodels:\n  - name: mart_dupes\n    columns:\n      - name: status\n        tests: [unique]\n")
    errs = spec.validate(prop(model("mart_dupes", "select status from {{ source('silver','tickets') }}"), schema_yml=yml))
    assert any("unique_mart_dupes_status" in e for e in errs)


def test_workspace_removed_even_if_dbt_raises(spark, cfg_settings, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("kaboom")
    monkeypatch.setattr(G, "run_dbt", boom)
    errs = G.gold_spec(cfg_settings).validate(prop())
    assert errs and not (cfg_settings.dbt_dir / "models" / "proposals").exists()


def test_workspace_lock_serialises_validations(cfg_settings):
    with G._workspace(cfg_settings):
        with pytest.raises(G.WorkspaceBusy):
            with G._workspace(cfg_settings, wait=0):
                pass
    assert not (cfg_settings.dbt_dir / "models" / "proposals").exists()


# ---- promote ----

def test_promote_does_not_overwrite_existing_model(tmp_dbt):
    gold = tmp_dbt.dbt_dir / "models" / "gold"
    before = (gold / "dim_vendor.sql").read_text()
    p = prop(model("dim_vendor", "select status from {{ source('silver','tickets') }}"),
             model("mart_x", "select status from {{ ref('dim_vendor') }}"))
    paths = G.gold_spec(tmp_dbt).promote_decided(p, {"by": "alice"})
    assert (gold / "dim_vendor.sql").read_text() == before
    assert (gold / "agent_dim_vendor.sql").exists() and (gold / "mart_x.sql").exists()
    # internal ref follows the rename
    assert "ref('agent_dim_vendor')" in (gold / "mart_x.sql").read_text()
    assert "alice" in (gold / "agent_dim_vendor.sql").read_text()
    assert {x.name for x in paths if x.suffix == ".sql"} == {"agent_dim_vendor.sql", "mart_x.sql"}


def test_promote_rejects_when_prefixed_name_also_collides(tmp_dbt):
    gold = tmp_dbt.dbt_dir / "models" / "gold"
    (gold / "dim_x.sql").write_text("select 1")
    before = sorted(x.name for x in gold.iterdir())
    p = prop(model("fresh", GOOD_SQL), model("dim_x", GOOD_SQL))
    with pytest.raises(ValueError, match="dim_x"):
        G.gold_spec(tmp_dbt).promote_decided(p, {"by": "a"})
    assert sorted(x.name for x in gold.iterdir()) == before  # nothing partially written
    assert any("dim_x" in e and "agent_dim_x" in e for e in G.gold_spec(tmp_dbt).validate(p))


def test_promote_writes_separate_schema_file_never_clobbering_schema_yml(tmp_dbt):
    gold = tmp_dbt.dbt_dir / "models" / "gold"
    schema_before = (gold / "schema.yml").read_text()
    yml = "version: 2\nmodels:\n  - name: dim_vendor\n    columns:\n      - name: status\n        tests: [not_null]\n"
    p = prop(model("dim_vendor"), schema_yml=yml)
    paths = G.gold_spec(tmp_dbt).promote_decided(p, {"by": "a"})
    assert (gold / "schema.yml").read_text() == schema_before
    ymls = [x for x in paths if x.suffix == ".yml"]
    assert len(ymls) == 1 and ymls[0].name.startswith("schema_agent_") and ymls[0].parent == gold
    data = yaml.safe_load(ymls[0].read_text())
    assert data["models"][0]["name"] == "agent_dim_vendor"
    assert data["models"][0]["description"] == "Tickets per status"
    with pytest.raises(ValueError, match="dim_vendor"):  # same proposal again: both names taken, never overwrite
        G.gold_spec(tmp_dbt).promote_decided(p, {"by": "a"})


def test_promote_rejects_unsafe_proposal(tmp_dbt):
    with pytest.raises(ValueError):
        G.gold_spec(tmp_dbt).promote_decided(prop(model("../x")), {"by": "a"})
    with pytest.raises(ValueError):
        G.gold_spec(tmp_dbt).promote_decided(prop(model(sql="drop table x")), {"by": "a"})


def test_render_lists_collisions(tmp_dbt):
    (tmp_dbt.dbt_dir / "models" / "gold" / "dim_x.sql").write_text("select 1")
    p = prop(model("dim_vendor"), model("dim_x"), model("fresh"))
    suffix, text = G.gold_spec(tmp_dbt).render_artifact(p)
    assert suffix == "md"
    assert "Name collisions" in text
    assert "dim_vendor" in text and "agent_dim_vendor" in text
    assert "REJECTED" in text and "dim_x" in text
    assert "fresh" in text and GOOD_SQL in text
    _, clean = G.gold_spec(tmp_dbt).render_artifact(prop(model("fresh")))
    assert "No name collisions" in clean


# ---- plumbing ----

def test_lazy_spark_not_started_by_spec_promote_render(tmp_dbt, monkeypatch):
    import pipeline.spark as S

    def boom(*a, **k):
        raise AssertionError("Spark started")
    monkeypatch.setattr(S, "get_spark", boom)
    spec = G.gold_spec(tmp_dbt)
    spec.render_artifact(prop())
    spec.promote_decided(prop(model("zzz_new")), {"by": "c"})


def test_spec_builds_without_contract(settings, tmp_path):
    G.gold_spec(dataclasses.replace(settings, config_dir=tmp_path / "nope"))


def test_registered_and_context_matches_prompt(spark, silver, cfg_settings, monkeypatch):
    assert AGENT_SPECS["gold"] is G.gold_spec
    save_contract(CONTRACT.model_copy(update={"columns": [col("ticket_id"), col("assigned_to", sensitivity="pii")]}),
                  cfg_settings.config_dir / "silver_schema.yml")  # PII column must exist in the fixture silver
    ctx = G.gold_spec(cfg_settings).build_context()
    assert "assigned_to" not in ctx["silver_columns"] and "ticket_id: string" in ctx["silver_columns"]
    assert sorted(ctx) == sorted(prompt_tokens("gold", "generate"))
    assert "profile" in ctx
    render(load_prompt("gold", "generate"), **ctx)
    spark.catalog.dropTempView("bronze_agent")


def test_prompt_snapshot():
    ctx = {"profile": '{"row_count": 100}', "contract": "version: 1\n", "silver_columns": "status: string\n",
           "existing_models": "dim_vendor: select 1\n", "domain": "# Domain\n",
           "output_schema": json.dumps(G.GoldProposal.model_json_schema(), indent=2)}
    assert sorted(ctx) == sorted(prompt_tokens("gold", "generate"))
    assert_snapshot("gold_generate", render(load_prompt("gold", "generate"), **ctx))


def test_domain_md_has_headings_only():
    from pathlib import Path
    text = (Path(G.__file__).resolve().parents[1] / "config" / "domain.md").read_text()
    assert "## Users" in text and "## Decisions" in text
