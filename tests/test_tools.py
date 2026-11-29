import dataclasses
import json
import re
import time
from pathlib import Path

import pytest
from pyspark.sql import Row

from agents import tools as T
from agents.profiler import masked_bronze
from agents.tools import ToolGuardError, guard_select, make_tools
from pipeline.silver.contracts import ContractError, Rule, validate_rule

SRC = "bronze.tools_fixture"


@pytest.fixture
def view(spark):
    rows = [
        Row(
            ticket_id=f"TKT-{i}",
            created_at=("2024-01-15 10:00:00" if i % 4 else "garbage"),
            cost=("$12.50" if i % 5 else "n/a" if i % 2 else "abc"),
            status="Open" if i % 2 else "N/A",
            note="x" * 200 if i == 0 else f"note {i}",
            submitted_by=f"Person {i}",
            _run_id="r",
        )
        for i in range(120)
    ]
    spark.createDataFrame(rows).write.mode("overwrite").saveAsTable(SRC)
    masked_bronze(spark, ["submitted_by"], source_table=SRC)
    yield
    spark.catalog.dropTempView("bronze_agent")
    spark.sql(f"DROP TABLE IF EXISTS {SRC}")


@pytest.fixture
def tools(spark, view):
    return {t.name: t for t in make_tools(spark, None)}


@pytest.mark.parametrize(
    "sql",
    [
        "DROP TABLE x",
        "DELETE FROM bronze_agent",
        "INSERT INTO bronze_agent VALUES (1)",
        "SELECT 1; DROP TABLE x",
        "CREATE TABLE t AS SELECT 1",
        "ALTER TABLE bronze_agent ADD COLUMNS (a int)",
        "SET spark.sql.shuffle.partitions=1",
        "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x",
        "SELECT * FROM bronze_agent WHERE a IN (SELECT 1); SELECT 2",
        "SELEC FROM",
        "",
    ],
)
def test_guard_rejects_ddl_dml(sql):
    with pytest.raises(ToolGuardError):
        guard_select(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM bronze.tickets",
        "SELECT * FROM tickets",
        "SELECT * FROM bronze_agent a JOIN silver.tickets b ON 1=1",
        "SELECT * FROM parquet.`/etc/passwd`",
        "SELECT * FROM read_files('/x')",
        "SELECT input_file_name() FROM bronze_agent",
        "SELECT reflect('java.lang.System','getenv') FROM bronze_agent",
        "SELECT * FROM bronze_agent WHERE x IN (SELECT y FROM other)",
    ],
)
def test_guard_rejects_other_tables(sql):
    with pytest.raises(ToolGuardError):
        guard_select(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM bronze_agent",
        "select * from BRONZE_AGENT limit 3",
        "WITH c AS (SELECT * FROM bronze_agent) SELECT * FROM c",
        "SELECT 1 FROM bronze_agent UNION ALL SELECT 2 FROM silver_agent",
        "SELECT 1",
        "SELECT * FROM bronze_agent;",
    ],
)
def test_guard_accepts(sql):
    assert re.search(r"LIMIT\s+50\s*$", guard_select(sql), re.I)


def test_guard_forces_limit(tools):
    sql = guard_select("SELECT * FROM bronze_agent LIMIT 1000")
    assert re.search(r"LIMIT\s+50\s*$", sql, re.I)
    out = tools["run_sql"].invoke({"query": "SELECT ticket_id FROM bronze_agent LIMIT 1000"})
    assert len([l for l in out.splitlines() if l.startswith("{")]) == 50


def test_run_sql_truncates_output(tools):
    out = tools["run_sql"].invoke({"query": "SELECT * FROM bronze_agent"})
    assert len(out) <= 4000
    assert out.endswith("[truncated]")


def test_run_sql_small_result_not_truncated(tools):
    out = tools["run_sql"].invoke({"query": "SELECT count(*) AS n FROM bronze_agent"})
    assert '"n": 120' in out and "[truncated]" not in out


def test_run_sql_errors_are_strings(tools):
    assert tools["run_sql"].invoke({"query": "DROP TABLE x"}).startswith("ERROR:")
    assert tools["run_sql"].invoke({"query": "SELECT nope FROM bronze_agent"}).startswith("ERROR:")


def test_run_sql_timeout(spark, view, monkeypatch):
    monkeypatch.setattr(T, "TIMEOUT_S", 0.5)
    t = {x.name: x for x in make_tools(spark, None)}
    slow = (
        "SELECT sum(length(sha2(concat(a.ticket_id, b.ticket_id, c.ticket_id, d.ticket_id), 512))) "
        "FROM bronze_agent a CROSS JOIN bronze_agent b CROSS JOIN bronze_agent c CROSS JOIN bronze_agent d"
    )
    out = t["run_sql"].invoke({"query": slow})
    assert out == "ERROR: query timed out after 0.5s"
    # session still healthy afterwards
    monkeypatch.setattr(T, "TIMEOUT_S", 5.0)
    # cancelled tasks may take a moment to unwind in local mode; the session must recover
    deadline = time.time() + 120
    out = ""
    while time.time() < deadline:
        out = t["run_sql"].invoke({"query": "SELECT count(*) AS n FROM bronze_agent"})
        if '"n": 120' in out:
            break
        time.sleep(2)
    assert '"n": 120' in out


def test_profile_column(tools):
    out = tools["profile_column"].invoke({"column": "status"})
    d = json.loads(out)
    assert d["name"] == "status" and d["distinct"] == 2
    assert tools["profile_column"].invoke({"column": "nope"}).startswith("ERROR:")


def test_profile_column_pii_has_no_values(tools):
    d = json.loads(tools["profile_column"].invoke({"column": "submitted_by"}))
    assert d["top_values"] == [] and d["shapes"] == []


def test_test_cast_reports_rate(tools):
    out = tools["test_cast"].invoke(
        {"column": "created_at", "target_type": "timestamp", "formats": ["yyyy-MM-dd HH:mm:ss"]}
    )
    # 30 of 120 rows are 'garbage'
    assert "failed=30" in out and "total=120" in out and "success_rate=0.75" in out
    assert "garbage" in out


def test_test_cast_double_and_int(tools):
    out = tools["test_cast"].invoke({"column": "cost", "target_type": "double", "formats": []})
    assert "success_rate=" in out and "abc" in out
    assert tools["test_cast"].invoke({"column": "cost", "target_type": "int", "formats": []}).startswith("tested")


def test_test_cast_errors(tools):
    assert tools["test_cast"].invoke({"column": "cost", "target_type": "date", "formats": []}).startswith("ERROR:")
    assert tools["test_cast"].invoke({"column": "zzz", "target_type": "double", "formats": []}).startswith("ERROR:")


def test_test_rule_counts_affected(tools):
    rule = {
        "id": "ts1", "type": "parse_timestamp", "columns": ["created_at"],
        "params": {"formats": ["yyyy-MM-dd HH:mm:ss"]}, "action": "nullify",
        "why": "t", "proposed_by": "test",
    }
    out = tools["test_rule"].invoke({"rule_json": json.dumps(rule)})
    assert "affected=30" in out and "total=120" in out and "rate=0.25" in out
    assert "garbage" in out and "unparseable" in out


def test_test_rule_fills_missing_metadata_and_rejects_bad(tools):
    ok = {"id": "n1", "type": "null_tokens", "columns": ["status"], "action": "nullify"}
    assert tools["test_rule"].invoke({"rule_json": json.dumps(ok)}).startswith("rule n1")
    for bad in [
        "not json",
        json.dumps({**ok, "type": "nope"}),
        json.dumps({**ok, "columns": ["missing_col"]}),
        json.dumps({**ok, "action": "explode"}),
    ]:
        assert tools["test_rule"].invoke({"rule_json": bad}).startswith("ERROR:")


def test_test_rule_enum_seed(spark, view, tmp_path):
    (tmp_path / "st.csv").write_text("key,value\nopen,OPEN\nn/a,UNKNOWN\n")
    t = {x.name: x for x in make_tools(spark, None, seeds_dir=tmp_path)}
    rule = {"id": "e1", "type": "enum_map", "columns": ["status"], "params": {"seed": "st"}, "action": "flag"}
    out = t["test_rule"].invoke({"rule_json": json.dumps(rule)})
    assert out.startswith("rule e1")
    missing = {**rule, "params": {"seed": "absent"}}
    assert t["test_rule"].invoke({"rule_json": json.dumps(missing)}).startswith("ERROR:")


def test_make_tools_filters_by_name(spark):
    assert [t.name for t in make_tools(spark, None, names=["profile_column", "test_cast"])] == ["profile_column", "test_cast"]
    assert {t.name for t in make_tools(spark, None)} == {"profile_column", "run_sql", "test_cast", "test_rule"}
    with pytest.raises(ValueError):
        make_tools(spark, None, names=["bogus"])


def test_validate_rule_pure():
    r = Rule(id="a", type="null_tokens", columns=["x"], action="nullify", why="w", proposed_by="p")
    validate_rule(r, None, {"x"})
    with pytest.raises(ContractError):
        validate_rule(r, None, {"y"})


def test_tools_module_has_no_write_apis():
    src = Path(T.__file__).read_text()
    code = "\n".join(l for l in src.splitlines() if not l.strip().startswith(("#", '"""')))
    for forbidden in ("saveAsTable", "insertInto", ".write", "INSERT INTO", "CREATE TABLE", "DROP TABLE", "DELETE FROM", "writeTo", "saveAsTextFile"):
        assert forbidden.lower() not in code.lower(), forbidden
