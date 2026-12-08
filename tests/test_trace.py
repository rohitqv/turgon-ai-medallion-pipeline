import csv

import pytest

from pipeline.orchestration.run_pipeline import main
from pipeline.common.trace import format_trace, trace_ticket
from conftest import pg_reset
from pipeline.common.db import write_tables_atomic
from test_run_pipeline import FIXTURE, _fresh


@pytest.fixture(scope="module")
def traced(tmp_path_factory, spark, settings):
    s, sp = _fresh(tmp_path_factory.mktemp("trace"), settings)
    assert main(s) == 0
    with open(FIXTURE / "data" / "raw" / "tickets.csv", newline="") as f:
        ordinal = {r["ticket_id"]: i for i, r in enumerate(csv.DictReader(f), start=1)}
    return dict(spark=sp, settings=s, ordinal=ordinal)


def test_trace_silver_ticket(traced):
    r = trace_ticket(traced["spark"], "TKT-4", settings=traced["settings"])
    assert r.silver_status == "silver"
    assert r.source_file.endswith("tickets.csv")
    assert r.source_row == traced["ordinal"]["TKT-4"]
    assert r.bronze_row_hash and r.bronze_run_id
    assert isinstance(r.rules_applied, list) and r.quarantine_reason is None
    assert "gold.fct_tickets" in r.gold_tables
    assert not hasattr(r, "silver_delta_version")
    text = format_trace(r)
    assert "TKT-4" in text and "gold.fct_tickets" in text


def test_trace_format_has_no_delta_version(traced):
    text = format_trace(trace_ticket(traced["spark"], "TKT-4", settings=traced["settings"]))
    assert "silver     : kept" in text and "delta v" not in text


def test_trace_quarantined_ticket(traced):
    r = trace_ticket(traced["spark"], "TKT-43", settings=traced["settings"])
    assert r.silver_status == "quarantined"
    assert r.source_row == traced["ordinal"]["TKT-43"]
    assert r.quarantine_reason
    assert r.gold_tables == []
    assert "quarantine" in format_trace(r).lower()


def test_trace_unknown(traced):
    r = trace_ticket(traced["spark"], "TKT-NOPE", settings=traced["settings"])
    assert r.silver_status == "not_found"
    assert "not found" in format_trace(r).lower()


def test_trace_duplicate_bronze_rows(spark, tmp_path):
    cfg = tmp_path / "config"
    cfg.mkdir()
    (cfg / "silver_schema.yml").write_text(
        "version: 1\nsource: dupsrc\nkey: id\ncolumns:\n- name: id\n  type: string\n  semantic_type: identifier\n"
    )
    spark.sql("DROP TABLE IF EXISTS bronze.dupsrc")
    spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    import dataclasses
    from pipeline.common.settings import get_settings
    s = dataclasses.replace(get_settings(), config_dir=cfg, agent_config_dir=cfg)
    pg_reset(s)
    spark.createDataFrame(
        [("A1", "f1.csv", 1, "h1", "r1"), ("A1", "f2.csv", 5, "h2", "r2")],
        "id STRING, _source_file STRING, _source_row BIGINT, _row_hash STRING, _run_id STRING",
    ).write.format("delta").saveAsTable("bronze.dupsrc")
    write_tables_atomic(spark, s, "silver", {
        "dupsrc": spark.createDataFrame(
            [("A1", "h1", "r2", ["rule_a"])],
            "id STRING, _bronze_row_hash STRING, _run_id STRING, _rules_applied ARRAY<STRING>",
        ),
        "dupsrc_quarantine": spark.createDataFrame(
            [("h2", "rq", "dup", "r2")],
            "_bronze_row_hash STRING, _rule_id STRING, _reason STRING, _run_id STRING",
        ),
    })
    try:
        r = trace_ticket(spark, "A1", settings=s)
        assert (r.source_file, r.source_row, r.silver_status) == ("f1.csv", 1, "silver")
        assert r.rules_applied == ["rule_a"]
        assert len(r.duplicates) == 1
        d = r.duplicates[0]
        assert (d.source_file, d.source_row, d.silver_status) == ("f2.csv", 5, "quarantined")
        assert "rq" in d.quarantine_reason
        assert "duplicate bronze row" in format_trace(r)
    finally:
        spark.sql("DROP TABLE IF EXISTS bronze.dupsrc")
        pg_reset(s)


def test_trace_identical_duplicates_by_record_not_hash(spark, tmp_path):
    """Identical records share a row hash; dedup kept one and quarantined the other."""
    cfg = tmp_path / "config"
    cfg.mkdir()
    (cfg / "silver_schema.yml").write_text(
        "version: 1\nsource: idsrc\nkey: id\ncolumns:\n- name: id\n  type: string\n  semantic_type: identifier\n"
    )
    spark.sql("DROP TABLE IF EXISTS bronze.idsrc")
    spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    import dataclasses
    from pipeline.common.settings import get_settings
    s = dataclasses.replace(get_settings(), config_dir=cfg, agent_config_dir=cfg)
    pg_reset(s)
    spark.createDataFrame(
        [("A1", "f1.csv", 1, "same", "r1"), ("A1", "f2.csv", 5, "same", "r2")],
        "id STRING, _source_file STRING, _source_row BIGINT, _row_hash STRING, _run_id STRING",
    ).write.format("delta").saveAsTable("bronze.idsrc")
    write_tables_atomic(spark, s, "silver", {
        "idsrc": spark.createDataFrame(
            [("A1", "same", "f1.csv", 1, "r2", ["rule_a"])],
            "id STRING, _bronze_row_hash STRING, _source_file STRING, _source_row BIGINT, _run_id STRING, "
            "_rules_applied ARRAY<STRING>",
        ),
        "idsrc_quarantine": spark.createDataFrame(  # quarantine keeps every column as STRING
            [("same", "f2.csv", "5", "dedup", "duplicate", "r2")],
            "_bronze_row_hash STRING, _source_file STRING, _source_row STRING, _rule_id STRING, _reason STRING, _run_id STRING",
        ),
    })
    try:
        r = trace_ticket(spark, "A1", settings=s)
        assert (r.source_file, r.source_row, r.silver_status) == ("f1.csv", 1, "silver")
        d = r.duplicates[0]
        assert (d.source_file, d.source_row, d.silver_status) == ("f2.csv", 5, "quarantined")
        assert "dedup" in d.quarantine_reason
    finally:
        spark.sql("DROP TABLE IF EXISTS bronze.idsrc")
        pg_reset(s)
