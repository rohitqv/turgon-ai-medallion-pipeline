import re
import shutil
from datetime import date
from pathlib import Path

import pytest

from pipeline.common.db import columns, read_table, table_oid, connect
from pipeline.silver.contracts import RuleSet, load_contract, load_rules
from pipeline.silver.engine import CircuitBreakerTripped, RowConservationError, build_silver, effective_rules
from pipeline.silver.enrich import SeedMissingError, entity_values

FIX = Path(__file__).parent / "fixtures"
SILVER, QUAR, BRONZE = "silver.engine_fx", "silver.engine_fx_quarantine", "bronze.engine_fx"
COLS = ["created", "resolved_at", "ticket_id", "cost", "category", "description", "notes"]  # `created` is an alias
ROWS = [
    ("2024-03-01 10:00:00", "2024-03-02 10:00:00", "T-1", "$100.50", "Plumbing", "Leaky tap", "Called 3 times"),
    ("03/05/2024", None, "T-2", "-1", "hvac", "No heat", "Called 5 times"),
    ("2024-03-06 09:00:00", None, "N/A", "10", "hvac", "Anonymous", None),
    ("2024-03-07 09:00:00", None, "T-4", "10", "hvac", "test building", None),
    ("2024-03-08 09:00:00", None, "T-5", "20", "hvac", "Unseen problem", "Called 9 times"),
    ("2024-03-09 09:00:00", None, "T-6", "$100.50", "Plumbing", "Leak again, see T-1", None),
    ("2024-03-10 09:00:00", None, "T-7", "$7", "electrical", "Worse, see T-2", None),
    ("2024-03-11 09:00:00", None, "T-8", "5", "hvac", "see T-9", None),
    ("2024-03-12 09:00:00", None, "T-9", "5", "hvac", "see T-8", None),
    ("2024-04-02 10:00:00", "2024-04-01 10:00:00", "T-10", "1", "plumbing", "Order issue", None),
    ("2024-04-03 10:00:00", None, "T-11", "2", "Gas leak", "Smell of gas", None),
    ("garbage", None, "T-12", "3", "plumbing", "Bad date", None),
]


@pytest.fixture(scope="module")
def contract():
    return load_contract(FIX / "silver" / "schema.yml")


@pytest.fixture(scope="module")
def ruleset(contract):
    return load_rules(FIX / "silver" / "rules.yml", contract)


@pytest.fixture(autouse=True)
def bronze(spark):
    df = spark.createDataFrame(ROWS, ",".join(f"{c} STRING" for c in COLS))
    from pyspark.sql import functions as F

    df = (
        df.withColumn("_row_hash", F.sha2(F.concat_ws("|", F.col("ticket_id"), F.col("description")), 256))
        .withColumn("_source_file", F.lit("fx.csv"))
        .withColumn("_source_row", F.monotonically_increasing_id())
        .withColumn("_run_id", F.lit("bronze-run"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    spark.sql(f"DROP TABLE IF EXISTS {BRONZE}")
    df.write.format("delta").saveAsTable(BRONZE)


def _build(spark, settings, contract, ruleset, rate=0.5, run_id="r1", seeds=FIX / "seeds"):
    return build_silver(spark, contract, ruleset, seeds, run_id, date(2024, 6, 1), rate, settings)


def _silver(spark, settings):
    return read_table(spark, settings, "silver", "engine_fx")


def _quar(spark, settings):
    return read_table(spark, settings, "silver", "engine_fx_quarantine")


def _state(spark, settings):
    """Identity + content of both live tables (oid changes on every swap)."""
    hashes = lambda df: sorted(r[0] for r in df.select("_bronze_row_hash", "_run_id").collect())
    return (
        table_oid(settings, "silver", "engine_fx"), table_oid(settings, "silver", "engine_fx_quarantine"),
        hashes(_silver(spark, settings)), hashes(_quar(spark, settings)),
    )


def _by_id(spark, settings):
    return {r.ticket_id: r for r in _silver(spark, settings).collect()}


def test_no_row_lost(spark, settings, contract, ruleset):
    res = _build(spark, settings, contract, ruleset)
    assert res.rows_in == len(ROWS)
    assert res.rows_out + res.rows_quarantined == res.rows_in
    assert _silver(spark, settings).count() == res.rows_out and _quar(spark, settings).count() == res.rows_quarantined
    lineage = {r.ticket_id for r in _silver(spark, settings).collect()}
    assert "T-1" in lineage and "N/A" not in lineage


def test_quarantine_reasons(spark, settings, contract, ruleset):
    _build(spark, settings, contract, ruleset)
    q = {r.ticket_id: r for r in _quar(spark, settings).collect()}
    missing = q[None]  # the null token is nullified first, then the key rule quarantines the empty key
    assert missing._reason == "missing_key" and missing._rule_id == "default.identifier.ticket_id.key"
    assert q["T-4"]._reason == "test_data" and q["T-4"]._rule_id == "test_rows"
    assert q["T-4"]._run_id == "r1" and q["T-4"]._bronze_row_hash


def test_rules_applied_lineage(spark, settings, contract, ruleset):
    _build(spark, settings, contract, ruleset)
    r = _by_id(spark, settings)["T-2"]
    assert "money_cost" in r._rules_applied and r.cost is None and "negative" in r.cost_flag
    assert r._run_id == "r1" and r._bronze_row_hash


def test_explicit_rule_overrides_default(contract, ruleset):
    ids = [r.id for r in effective_rules(contract, ruleset)]
    assert "money_cost" in ids and not any(i.startswith("default.money.cost.parse_money") for i in ids)
    assert any(i.startswith("default.money.cost.null_tokens") for i in ids)  # other types keep their default
    # only the contract key gets the key default
    assert sum(1 for i in ids if ".key" in i) == 1 and "default.identifier.ticket_id.key" in ids


def test_configured_dedup_preserves_rows_and_rerun_winners(spark, settings, contract, ruleset):
    """Exercise the submission's actual dedup policy through publishing and quarantine."""
    from pyspark.sql import functions as F

    root = Path(__file__).resolve().parents[1]
    configured = load_rules(root / "config/agent/silver_rules.yml", load_contract(root / "config/agent/silver_schema.yml",
                                                                     root / "config/human/silver_wiring.yml"),
                            root / "config/human/silver_rules_manual.yml")
    dedup, = [r for r in configured.rules if r.type == "dedup"]
    # The fixture has fewer source fields; retain the policy over those it provides.
    fields = {c.name for c in contract.columns}
    dedup = dedup.model_copy(update={"params": {
        **dedup.params,
        "completeness_columns": [c for c in dedup.params["completeness_columns"] if c in fields],
    }})
    ruleset = RuleSet(rules=[*ruleset.rules, dedup])
    source = spark.table(BRONZE)
    recent = F.col("_ingested_at") + F.expr("INTERVAL 1 DAY")
    incomplete = source.where("ticket_id = 'T-1'").withColumns({
        "cost": F.lit(None).cast("string"), "_row_hash": F.lit("incomplete"), "_ingested_at": recent,
    })
    newer = source.where("ticket_id = 'T-2'").withColumns({
        "_row_hash": F.lit("newer"), "_ingested_at": recent,
    })
    identical = source.where("ticket_id = 'T-5'").withColumn("_source_file", F.lit("zz-copy.csv"))
    combined = source.unionByName(incomplete).unionByName(newer).unionByName(identical).localCheckpoint(eager=True)
    combined.write.format("delta").mode("overwrite").saveAsTable(BRONZE)
    first = _build(spark, settings, contract, ruleset)
    winners = {r.ticket_id: (r._bronze_row_hash, r._source_file) for r in _silver(spark, settings).collect()}
    assert winners["T-1"][0] != "incomplete"  # completeness beats recency
    assert winners["T-2"][0] == "newer"
    assert winners["T-5"][1] == "zz-copy.csv"  # identical content still has stable file lineage
    assert first.rows_in == len(ROWS) + 3
    assert first.rows_out + first.rows_quarantined == first.rows_in
    assert first.rule_counts[dedup.id] == 3
    losers = _quar(spark, settings).where(F.col("_rule_id") == dedup.id).collect()
    assert len(losers) == 3 and all(r._reason.startswith("duplicate_of:") for r in losers)
    assert _silver(spark, settings).select("ticket_id").distinct().count() == first.rows_out
    second = _build(spark, settings, contract, ruleset, run_id="r2")
    assert {r.ticket_id: (r._bronze_row_hash, r._source_file) for r in _silver(spark, settings).collect()} == winners
    assert (second.rows_out, second.rows_quarantined) == (first.rows_out, first.rows_quarantined)


def _with_rule(contract, ruleset, **kw):
    from pipeline.silver.contracts import Rule
    rule = Rule(why="t", proposed_by="t", **kw)
    return RuleSet(rules=[r for r in ruleset.rules if (r.type, r.columns) != (rule.type, rule.columns)] + [rule])


@pytest.mark.parametrize("action", ["flag", "quarantine"])
def test_non_converting_parse_rule_keeps_a_converter(contract, ruleset, action):
    # a flag/quarantine parse rule leaves the value as a string; without a converter the final
    # cast silently nulls every non-ISO value (e.g. 03/05/2024) with no flag
    rs = _with_rule(contract, ruleset, id="ts", type="parse_timestamp", columns=["created_at"],
                    params={"formats": ["MM/dd/yyyy", "yyyy-MM-dd HH:mm:ss"]}, action=action)
    rules = effective_rules(contract, rs)
    ids = [r.id for r in rules]
    i = ids.index("ts")
    conv = rules[i + 1]
    assert conv.id == "ts.convert" and conv.type == "parse_timestamp" and conv.action == "nullify"
    assert conv.columns == ["created_at"] and conv.params == rules[i].params
    assert not any(x.startswith("default.timestamp.created_at.parse_timestamp") for x in ids)


def test_writing_parse_rule_needs_no_converter(contract, ruleset):
    rs = _with_rule(contract, ruleset, id="ts", type="parse_timestamp", columns=["created_at"],
                    params={"formats": ["MM/dd/yyyy"]}, action="nullify")
    assert "ts.convert" not in [r.id for r in effective_rules(contract, rs)]


def test_quarantine_parse_rule_still_types_non_iso_dates(spark, settings, contract, ruleset):
    rs = _with_rule(contract, ruleset, id="ts", type="parse_timestamp", columns=["created_at"],
                    params={"formats": ["MM/dd/yyyy", "yyyy-MM-dd HH:mm:ss"]}, action="quarantine")
    _build(spark, settings, contract, rs)
    rows = _by_id(spark, settings)
    assert rows["T-2"].created_at is not None and rows["T-2"].created_at.date() == date(2024, 3, 5)
    assert "T-12" not in rows  # unparseable "garbage" is quarantined by the explicit rule


def test_unseen_description_pending(spark, settings, contract, ruleset):
    _build(spark, settings, contract, ruleset)
    rows = _by_id(spark, settings)
    assert rows["T-5"].issue_type is None and rows["T-5"].enrichment_status == "pending"
    assert rows["T-1"].issue_type == "leak" and rows["T-1"].notes_sentiment == "neutral"
    assert rows["T-1"].enrichment_status == "complete"


def test_incident_id_confirmed_only(spark, settings, contract, ruleset):
    _build(spark, settings, contract, ruleset)
    rows = _by_id(spark, settings)
    assert rows["T-6"].related_tier == "confirmed" and rows["T-6"].incident_id == "T-1"
    assert rows["T-7"].related_tier == "unsupported" and rows["T-7"].incident_id == "T-7"
    for k in ("T-8", "T-9"):
        assert rows[k].incident_id == k and rows[k].incident_id_flag == "duplicate_chain_cycle"
    assert rows["T-1"].incident_id == "T-1" and rows["T-1"].incident_id_flag is None


def test_other_rules_and_rates(spark, settings, contract, ruleset):
    res = _build(spark, settings, contract, ruleset)
    rows = _by_id(spark, settings)
    assert "resolved_before_created" in rows["T-10"].resolved_at_flag
    assert rows["T-11"].category == "Unknown" and "unmapped" in rows["T-11"].category_flag
    assert rows["T-1"].category == "Plumbing" and rows["T-2"].category == "HVAC"
    assert rows["T-12"].created_at is None
    assert 0 < res.parse_rates["created_at"] < 1
    assert res.parse_rates["cost"] == 1.0  # -1 is nullified as negative, not a parse failure
    assert 0 < res.unmapped_rates["category"] < 0.2
    assert res.rule_counts["test_rows"] == 1 and res.rule_counts["money_cost"] >= 1


def test_silver_comments_in_postgres(spark, settings, contract, ruleset):
    _build(spark, settings, contract, ruleset)
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute("select col_description('silver.engine_fx'::regclass, "
                    "(select attnum from pg_attribute where attrelid='silver.engine_fx'::regclass and attname='ticket_id'))")
        assert cur.fetchone()[0] == "Primary key"


def test_comments_and_tags(spark, settings, contract, ruleset):
    _build(spark, settings, contract, ruleset)
    tags = spark.table("meta.column_tags").where(f"table_name = '{SILVER}'")
    assert tags.count() == len(contract.columns)
    _build(spark, settings, contract, ruleset)
    assert spark.table("meta.column_tags").where(f"table_name = '{SILVER}'").count() == len(contract.columns)


def test_missing_seed_error(spark, settings, contract, ruleset, tmp_path):
    d = tmp_path / "seeds"
    shutil.copytree(FIX / "seeds", d)
    (d / "category_map.csv").unlink()
    with pytest.raises(SeedMissingError, match="category_map"):
        _build(spark, settings, contract, ruleset, seeds=d)


def test_conflicting_enrichment_seed_raises(spark, settings, contract, ruleset, tmp_path):
    d = tmp_path / "seeds"
    shutil.copytree(FIX / "seeds", d)
    f = d / "description_enrichment.csv"
    lines = f.read_text().splitlines()
    key = lines[1].split(",")[0]
    f.write_text("\n".join(lines + [f"{key},other,low", lines[1]]) + "\n")  # conflicting + identical duplicate
    with pytest.raises(ValueError, match=r"description_enrichment.*conflicting"):
        _build(spark, settings, contract, ruleset, seeds=d)


def test_identical_duplicate_seed_rows_ok(spark, settings, contract, ruleset, tmp_path):
    d = tmp_path / "seeds"
    shutil.copytree(FIX / "seeds", d)
    f = d / "description_enrichment.csv"
    lines = f.read_text().splitlines()
    f.write_text("\n".join(lines + [lines[1]]) + "\n")
    assert _build(spark, settings, contract, ruleset, seeds=d).rows_out == 10


def test_row_conservation_guard(spark, settings, contract, ruleset, monkeypatch):
    from pipeline.silver.contracts import Rule
    from pipeline.silver import engine
    from pipeline.silver.rule_types import RULE_TYPES, RuleOutput
    from pyspark.sql import functions as F

    class FanOut:
        def apply(self, df, rule, ctx):
            return RuleOutput(df.unionByName(df), F.lit(False))

    _build(spark, settings, contract, ruleset)
    before = _state(spark, settings)
    monkeypatch.setitem(RULE_TYPES, "fan_out", FanOut())
    bad = RuleSet(rules=[*ruleset.rules, Rule(id="dup", type="fan_out", action="flag", why="x", proposed_by="test")])
    with pytest.raises(RowConservationError):
        _build(spark, settings, contract, bad, run_id="r2")
    assert _state(spark, settings) == before


def test_entity_values(spark, settings, contract):
    from pipeline.silver.engine import _resolve_aliases

    ev = entity_values(_resolve_aliases(spark.table(BRONZE), contract), contract)
    assert "Gas leak" in ev["category"] and "description" not in ev


def test_circuit_breaker(spark, settings, contract, ruleset):
    _build(spark, settings, contract, ruleset)
    before = _state(spark, settings)
    content = sorted(_silver(spark, settings).select("_bronze_row_hash").collect())
    with pytest.raises(CircuitBreakerTripped) as e:
        _build(spark, settings, contract, ruleset, rate=0.05, run_id="r2")
    assert e.value.result.rows_quarantined == 2
    assert _state(spark, settings) == before
    assert sorted(_silver(spark, settings).select("_bronze_row_hash").collect()) == content


def test_rebuild_is_deterministic(spark, settings, contract, ruleset):
    def snap():
        return _silver(spark, settings).drop("_run_id").orderBy("_bronze_row_hash").collect()

    _build(spark, settings, contract, ruleset, run_id="a")
    first = snap()
    _build(spark, settings, contract, ruleset, run_id="b")
    assert snap() == first and _silver(spark, settings).select("_run_id").distinct().first()[0] == "b"


def test_engine_has_no_ticket_literals():
    bad = re.compile(r"ticket|tkt|pestpro|\bsla\b", re.I)
    hits = [
        f"{p.name}:{n}: {line.strip()}"
        for p in sorted((Path(__file__).parent.parent / "pipeline" / "silver").glob("*.py"))
        for n, line in enumerate(p.read_text().splitlines(), 1)
        if bad.search(line)
    ]
    assert not hits, hits


def test_alias_and_canonical_both_present_coalesce_per_row(spark, settings, contract):
    """mergeSchema over old (canonical) and new (alias) files yields both columns."""
    from pipeline.silver.engine import resolve_aliases
    spec = next(c for c in contract.columns if c.aliases)
    alias = spec.aliases[0]
    df = spark.createDataFrame([("old", None), (None, "new")], f"`{spec.name}` STRING, `{alias}` STRING")
    out = [r[spec.name] for r in resolve_aliases(df, contract).collect()]
    assert out == ["old", "new"]


def test_dbt_proposal_reads_only_non_pii_silver_columns(spark, settings, contract, ruleset):
    import psycopg2.errors

    cols = [c.model_copy(update={"sensitivity": "pii"}) if c.name == "description" else c for c in contract.columns]
    tagged = contract.model_copy(update={"columns": cols})
    _build(spark, settings, tagged, ruleset)

    def as_proposal(stmt):
        conn = connect(settings, "dbt_proposal")
        try:
            with conn.cursor() as cur:
                cur.execute(stmt)
                return cur.fetchall()
        finally:
            conn.close()

    assert as_proposal(f"select ticket_id, cost, _run_id from {SILVER} where ticket_id = 'T-1'")
    for stmt in (f"select description from {SILVER}", f"select t from {SILVER} t", f"select count(*) from {QUAR}"):
        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            as_proposal(stmt)


def test_proposal_grants_are_an_allow_list(spark, settings, contract, ruleset, tmp_path, monkeypatch):
    """Fail closed: dbt_proposal gets contract non-PII columns, gold's declared silver interface and
    the engine's lineage columns; an unclassified column (drift pass-through, undeclared rule output)
    gets no grant, since it may hold PII."""
    import dataclasses

    import psycopg2.errors
    import yaml

    from pipeline.silver import engine

    models = tmp_path / "dbt" / "models"
    models.mkdir(parents=True)
    (models / "sources.yml").write_text(yaml.safe_dump({"version": 2, "sources": [{
        "name": "silver", "schema": "silver", "tables": [{"name": "engine_fx", "columns": [
            {"name": "ticket_id", "meta": {"provided_by": "contract"}},
            {"name": "resolved_at_flag", "meta": {"provided_by": "rules"}}]}]}]}))
    s = dataclasses.replace(settings, dbt_dir=tmp_path / "dbt")
    real = engine._lineage

    def with_mystery(df, run_id, keep):
        from pyspark.sql import functions as F
        return real(df.withColumn("mystery_col", F.lit("x")), run_id, keep + ["mystery_col"])
    monkeypatch.setattr(engine, "_lineage", with_mystery)
    _build(spark, s, contract, ruleset)

    def as_proposal(stmt):
        conn = connect(s, "dbt_proposal")
        try:
            with conn.cursor() as cur:
                cur.execute(stmt)
                return cur.fetchall()
        finally:
            conn.close()

    assert as_proposal(f"select ticket_id, cost, resolved_at_flag, _run_id, _source_row, _rules_applied "
                       f"from {SILVER} where ticket_id = 'T-1'")
    for col in ("mystery_col", "related_ref"):
        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            as_proposal(f"select {col} from {SILVER}")
