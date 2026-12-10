import json
import re
import time
from pathlib import Path

import pytest
from pyspark.sql import Row

from agents.evidence import profiler
from agents.evidence import tools as T
from agents.evidence.profiler import masked_bronze
from agents.evidence import dry_run, sql_guard
from agents.evidence.errors import ToolGuardError
from agents.evidence.sql_guard import guard_select
from agents.evidence.tools import make_tools
from pipeline.silver.contracts import ContractError, Rule, validate_rule

SRC = "bronze.tools_fixture"


@pytest.fixture(scope="module")
def _fixture_table(spark):
    """The expensive Delta write, done once per module; tests only read it."""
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
    # masked_bronze runs one Spark job per distinct PII value (slow): do it once per module.
    masked = masked_bronze(spark, ["submitted_by"], source_table=SRC)
    yield masked, profiler._MASKED[profiler.VIEW]
    spark.sql(f"DROP TABLE IF EXISTS {SRC}")


@pytest.fixture
def view(spark, _fixture_table):
    """Per-test temp view (some tests drop it), re-registered from the module's masked frame."""
    masked, pii = _fixture_table
    masked.createOrReplaceTempView(profiler.VIEW)
    profiler._MASKED[profiler.VIEW] = pii
    yield
    spark.catalog.dropTempView("bronze_agent")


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
        "SELECT * FROM silver_agent",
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
        "SELECT 1 FROM bronze_agent UNION ALL SELECT 2 FROM bronze_agent",
        "SELECT 1",
        "SELECT * FROM bronze_agent;",
        "SELECT status, count(*) c, substr(note, 1, 5), regexp_replace(note, 'a', 'b'), cast(cost AS int) FROM bronze_agent GROUP BY status, note, cost HAVING count(*) > 0 ORDER BY c DESC",
        "SELECT a.ticket_id FROM bronze_agent a JOIN bronze_agent b ON a.ticket_id = b.ticket_id",
        "SELECT a.ticket_id FROM bronze_agent a JOIN bronze_agent b ON A.ticket_id = b.ticket_id",
        "SELECT a.ticket_id FROM bronze_agent a LEFT JOIN bronze_agent b ON (a.ticket_id = b.ticket_id AND a.status <> b.status)",
        "SELECT b.ticket_id FROM bronze_agent JOIN bronze_agent b ON bronze_agent.ticket_id = b.ticket_id",
        "SELECT a.ticket_id FROM bronze_agent a JOIN (SELECT ticket_id FROM bronze_agent) s ON a.ticket_id = s.ticket_id",
        "SELECT year(created_at), month(created_at), to_timestamp(created_at, 'yyyy-MM-dd'), to_date(created_at), "
        "date_format(created_at, 'yyyy'), datediff(created_at, created_at), approx_count_distinct(status), "
        "unix_timestamp(created_at), from_unixtime(1), dayofweek(created_at), instr(note, 'x'), size(split(note, ' ')), "
        "sha1(note), var_pop(cost), percentile_approx(cost, 0.5), date_trunc('day', created_at), hour(created_at) "
        "FROM bronze_agent GROUP BY ALL",
        "SELECT sum(cost) OVER (PARTITION BY status ORDER BY ticket_id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM bronze_agent",
        "SELECT * FROM bronze_agent WHERE EXISTS (SELECT 1 FROM bronze_agent WHERE status = 'Open')",
        "SELECT * FROM bronze_agent WHERE note RLIKE 'a' AND NOT (cost IS NULL)",
        "SELECT ticket_id, row_number() OVER (PARTITION BY status ORDER BY ticket_id) rn FROM bronze_agent",
        "SELECT * FROM (SELECT * FROM bronze_agent WHERE status IN ('Open') AND note LIKE 'n%') s",
    ],
)
def test_guard_accepts(sql):
    assert re.search(r"LIMIT\s+50\s*$", guard_select(sql), re.I)


BYPASSES = [
    # comment escape: PII / other tables hidden from a naive reader
    "SELECT * FROM bronze_agent /* */ , other",
    "SELECT * FROM bronze_agent -- x\n, other",
    # TRANSFORM ... USING runs a shell command
    "SELECT TRANSFORM(ticket_id) USING 'cat /etc/passwd' FROM bronze_agent",
    # qualified / catalog / unknown UDFs and generators
    "SELECT my_db.evil(ticket_id) FROM bronze_agent",
    "SELECT evil(ticket_id) FROM bronze_agent",
    "SELECT explode(sequence(1, 100000000)) FROM bronze_agent",
    "SELECT * FROM bronze_agent LATERAL VIEW explode(array(1,2)) t AS x",
    "SELECT repeat('x', 1000000000) FROM bronze_agent",
    # trivial / non-equi / OR ON clauses are cartesian in disguise
    "SELECT count(*) FROM bronze_agent a JOIN bronze_agent b ON a.ticket_id <> b.ticket_id JOIN bronze_agent c ON a.ticket_id <> c.ticket_id",
    "SELECT count(*) FROM bronze_agent a LEFT JOIN bronze_agent b ON TRUE OR a.ticket_id = b.ticket_id",
    "SELECT count(*) FROM bronze_agent a JOIN bronze_agent b ON a.status IS NOT NULL",
    "SELECT count(*) FROM bronze_agent a JOIN bronze_agent b ON a.ticket_id = b.ticket_id JOIN bronze_agent c ON c.status = c.status",
    # alias comparison is case-insensitive in Spark
    "SELECT count(*) FROM bronze_agent a JOIN bronze_agent b ON B.ticket_id = b.ticket_id JOIN bronze_agent c ON C.ticket_id = c.ticket_id",
    "SELECT count(*) FROM bronze_agent a JOIN bronze_agent b ON `B`.ticket_id = b.ticket_id",
    "SELECT count(*) FROM bronze_agent a JOIN bronze_agent B ON b.ticket_id = B.ticket_id",
    "SELECT count(*) FROM bronze_agent a JOIN bronze_agent b ON z.ticket_id = b.ticket_id",
    # unaliased joined side / unqualified ON columns resolve to the outer side (tautology)
    "SELECT count(*) FROM bronze_agent a JOIN (SELECT ticket_id AS t FROM bronze_agent) ON a.status = status",
    "SELECT count(*) FROM bronze_agent a JOIN (SELECT ticket_id FROM bronze_agent) ON a.ticket_id = ticket_id",
    "SELECT count(*) FROM bronze_agent a JOIN (SELECT ticket_id AS t FROM bronze_agent) ON a.ticket_id = a.ticket_id",
    "SELECT count(*) FROM bronze_agent a JOIN bronze_agent b ON a.ticket_id = ticket_id",
    # Spark variable substitution exfiltrates env / system properties
    "SELECT '${env:PATH}' AS x FROM bronze_agent",
    "SELECT * FROM bronze_agent WHERE note = '${system:user.name}'",
    # parser blow-ups are rejections, not crashes
    "SELECT MAP(x) USING 'cat' FROM bronze_agent",
    "SELECT TRANSFORM(a, b) USING 'cat' AS (c) FROM bronze_agent",
    # CTE
    "WITH c AS (SELECT * FROM bronze_agent) SELECT * FROM c",
    # cartesian joins
    "SELECT * FROM bronze_agent a, bronze_agent b",
    "SELECT * FROM bronze_agent a CROSS JOIN bronze_agent b",
    "SELECT * FROM bronze_agent a JOIN bronze_agent b ON 1 = 1",
    "SELECT * FROM bronze_agent a JOIN bronze_agent b ON a.ticket_id = b.ticket_id "
    "JOIN bronze_agent c ON a.ticket_id = c.ticket_id JOIN bronze_agent d ON a.ticket_id = d.ticket_id",
]


@pytest.mark.parametrize("sql", BYPASSES)
def test_guard_rejects_bypasses(sql):
    with pytest.raises(ToolGuardError):
        guard_select(sql)


def test_run_sql_disables_variable_substitution_and_restores(spark, view, monkeypatch):
    seen = {}

    def fake(sp, sql):
        seen["during"] = sp.conf.get(T.SUBST_CONF)
        return ["x"], []

    spark.conf.set(T.SUBST_CONF, "true")
    monkeypatch.setattr(T, "_collect_sql", fake)
    t = {x.name: x for x in make_tools(spark, None)}
    t["run_sql"].invoke({"query": "SELECT 1"})
    assert seen["during"] == "false"
    assert spark.conf.get(T.SUBST_CONF) == "true"


def test_tools_fail_closed_without_temp_view(spark):
    spark.catalog.dropTempView("bronze_agent")
    t = {x.name: x for x in make_tools(spark, None)}
    assert t["run_sql"].invoke({"query": "SELECT 1"}).startswith("ERROR: temporary view bronze_agent")
    assert t["profile_column"].invoke({"column": "x"}).startswith("ERROR: temporary view bronze_agent")


def test_guard_output_has_no_comments():
    out = guard_select("SELECT /* hidden */ ticket_id FROM bronze_agent -- tail")
    assert "/*" not in out and "--" not in out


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


def _slow_job(spark):
    import time as _t

    def slow(_):
        _t.sleep(60)
        return 1

    return spark.sparkContext.parallelize([1], 1).map(slow).collect()


def test_with_timeout_cancels_and_recovers(spark):
    t0 = time.time()
    with pytest.raises(ToolGuardError, match="timed out after 1s"):
        T._with_timeout(spark, lambda: _slow_job(spark), 1.0)
    assert time.time() - t0 < 30
    assert spark.range(3).count() == 3  # session healthy, job group cleared


def test_run_sql_timeout_is_converted(spark, view, monkeypatch):
    monkeypatch.setattr(T, "TIMEOUT_S", 1.0)
    monkeypatch.setattr(T, "_collect_sql", lambda sp, sql: (["x"], _slow_job(sp)))
    t = {x.name: x for x in make_tools(spark, None)}
    assert t["run_sql"].invoke({"query": "SELECT 1"}) == "ERROR: query timed out after 1s"


def test_analysis_tools_are_bounded(spark, view, monkeypatch):
    monkeypatch.setattr(T, "TOOL_TIMEOUT_S", 1.0)
    monkeypatch.setattr(T, "profile_one", lambda df, name: _slow_job(spark))
    t = {x.name: x for x in make_tools(spark, None)}
    assert t["profile_column"].invoke({"column": "status"}).startswith("ERROR: profile_column timed out")


def test_run_sql_empty_result_has_columns(tools):
    out = tools["run_sql"].invoke({"query": "SELECT ticket_id, status FROM bronze_agent WHERE 1 = 0"})
    assert out.startswith("columns: ticket_id, status; rows: 0")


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


def test_test_rule_dedup_runs_without_lineage_columns(tools):
    """The masked view has no `_row_hash`/`_ingested_at`; dedup (default order_by) still dry-runs."""
    rule = {"id": "dd", "type": "dedup", "columns": ["status"], "params": {"key": "status"},
            "action": "quarantine", "why": "t", "proposed_by": "test"}
    out = tools["test_rule"].invoke({"rule_json": json.dumps(rule)})
    assert "affected=118" in out and "total=120" in out, out  # two statuses: all but one row per value lose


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


def test_test_rule_resolves_contract_aliases(spark, view, tmp_path):
    from pipeline.silver.contracts import ColumnSpec, SchemaContract

    contract = SchemaContract(
        version=1, source="t", key="id",
        columns=[
            ColumnSpec(name="id", aliases=["ticket_id"], type="string", semantic_type="identifier"),
            ColumnSpec(name="state", aliases=["status"], type="string", semantic_type="enum"),
        ],
    )
    t = {x.name: x for x in make_tools(spark, contract)}
    ok = {"id": "n1", "type": "null_tokens", "columns": ["state"], "action": "nullify"}
    assert "affected=60" in t["test_rule"].invoke({"rule_json": json.dumps(ok)})
    bad = {**ok, "columns": ["not_in_contract"]}
    assert t["test_rule"].invoke({"rule_json": json.dumps(bad)}).startswith("ERROR:")
    # `cost` is a column of the view but not of the contract: rejected like load_rules would
    in_view_only = {**ok, "columns": ["cost"]}
    assert "not a contract column" in t["test_rule"].invoke({"rule_json": json.dumps(in_view_only)})


def test_test_rule_enrichment_output_is_valid_but_not_dry_runnable(spark, view):
    from pipeline.silver.contracts import ColumnSpec, EnrichmentSpec, SchemaContract

    contract = SchemaContract(
        version=1, source="t", key="id",
        columns=[ColumnSpec(name="id", aliases=["ticket_id"], type="string", semantic_type="identifier")],
        enrichments=[EnrichmentSpec(seed="s", source_column="id", key_kind="normalized_hash", seed_key="k", columns=["vendor"])],
    )
    t = {x.name: x for x in make_tools(spark, contract)}
    rule = {"id": "v1", "type": "null_tokens", "columns": ["vendor"], "action": "nullify"}
    out = t["test_rule"].invoke({"rule_json": json.dumps(rule)})
    assert out.startswith("rule v1 is valid but cannot be dry-run") and "ERROR" not in out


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


@pytest.mark.parametrize("mod", [T, dry_run, sql_guard, profiler], ids=lambda m: m.__name__)
def test_evidence_modules_have_no_write_apis(mod):
    src = Path(mod.__file__).read_text()
    code = "\n".join(l for l in src.splitlines() if not l.strip().startswith(("#", '"""')))
    for forbidden in ("saveAsTable", "insertInto", ".write", "INSERT INTO", "CREATE TABLE", "DROP TABLE", "DELETE FROM", "writeTo", "saveAsTextFile"):
        assert forbidden.lower() not in code.lower(), forbidden
