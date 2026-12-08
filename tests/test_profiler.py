import shutil
from pathlib import Path

import pytest
from pyspark.sql import Row

from agents.evidence.profiler import masked_bronze, profile, resolve_pii

SRC = "bronze.prof_fixture"


@pytest.fixture
def fixture_view(spark):
    rows = []
    for i in range(30):
        dup = i < 10
        rows.append(
            Row(
                ticket_id=f"TKT-{100 + i}",
                created_at=f"2024-01-{(i % 9) + 10} 10:00:00",
                resolved_at=(f"2024-01-{(i % 9) + 10} 09:00:00" if i < 3 else f"2024-02-{(i % 9) + 10} 10:00:00"),
                status="Resolved" if i % 2 else "Open",
                notes=(f"Duplicate of ticket #{3000 + i}. Closing." if dup else f"Technician replaced part number {i} on site today ok"),
                submitted_by="Lisa Chen" if i % 3 else None,
                _run_id="r1",
            )
        )
    spark.createDataFrame(rows).write.mode("overwrite").saveAsTable(SRC)
    masked_bronze(spark, ["submitted_by"], source_table=SRC)
    yield "bronze_agent"
    spark.catalog.dropTempView("bronze_agent")
    spark.sql(f"DROP TABLE IF EXISTS {SRC}")


def test_masks_pii(spark, fixture_view):
    df = spark.table("bronze_agent")
    assert not [c for c in df.columns if c.startswith("_")]
    vals = [r[0] for r in df.select("submitted_by").collect()]
    assert sum(v is None for v in vals) == 10
    assert all(len(v) == 64 and int(v, 16) >= 0 for v in vals if v is not None)


def test_column_profile_basic(spark, fixture_view):
    p = profile(spark, text_columns=["notes"])
    col = {c.name: c for c in p.columns}
    assert p.row_count == 30
    assert col["submitted_by"].null_rate == round(10 / 30, 4)
    assert col["status"].distinct == 2
    assert col["status"].top_values == [("Open", 15), ("Resolved", 15)]
    assert any(s == "9999-99-99 99:99:99" for s, _ in col["created_at"].shapes)


def test_template_mining_finds_duplicate_reference(spark, fixture_view):
    p = profile(spark, text_columns=["notes"])
    tpl = dict(p.cross_row.templates["notes"])
    assert tpl["duplicate of ticket ##. closing."] == 10
    assert ("notes", "duplicate of ticket ##. closing.", 10) in p.cross_row.reference_candidates


def test_cross_column_order_check(spark, fixture_view):
    p = profile(spark, timestamp_order_pairs=[("created_at", "resolved_at")], presence_vs_enum=[("status", "submitted_by")])
    order = p.cross_column[0]
    assert (order.numerator, order.denominator) == (3, 30)
    assert len(order.examples) == 3
    pres = {c.name: c for c in p.cross_column[1:]}
    assert sum(c.denominator for c in pres.values()) == 30


def test_key_duplicates_and_determinism(spark, fixture_view):
    assert profile(spark, key="ticket_id").cross_row.key_duplicates_after_null_tokens == 0
    assert profile(spark).cross_row.key_duplicates_after_null_tokens == 0
    a = profile(spark, key="status").model_dump_json()
    assert profile(spark, key="status").model_dump_json() == a
    assert profile(spark, key="status").cross_row.key_duplicates_after_null_tokens == 28


PII_SRC = "bronze.prof_pii_fixture"


@pytest.fixture
def pii_table(spark):
    rows = [
        Row(
            ticket_id=f"T{i}",
            status="Open" if i % 2 else "Closed",
            SUBMITTER="Lisa Chen" if i % 2 else "Omar Haddad",
            notes=f"Lisa Chen called from +1 (555) 123-4567 on 2024-10-24 14:32:10; mail lisa.chen@example.com or omar haddad about leak {i}",
            _run_id="r",
        )
        for i in range(20)
    ]
    spark.createDataFrame(rows).write.mode("overwrite").saveAsTable(PII_SRC)
    yield PII_SRC
    spark.catalog.dropTempView("bronze_agent")
    spark.sql(f"DROP TABLE IF EXISTS {PII_SRC}")


def test_alias_and_case_insensitive_masking_and_redaction(spark, pii_table):
    masked_bronze(spark, [["submitted_by", "submitter"]], source_table=pii_table)
    df = spark.table("bronze_agent")
    toks = [r[0] for r in df.select("SUBMITTER").collect()]
    assert all(len(t) == 64 for t in toks) and len(set(toks)) == 2
    notes = [r[0] for r in df.select("notes").collect()]
    n = notes[0]
    assert "Lisa" not in n and "lisa.chen" not in n and "555" not in n and "haddad" not in n.lower()
    assert "<person>" in n and "<email>" in n and "<phone>" in n
    assert "2024-10-24 14:32:10" in n  # dates are not phone numbers
    p = profile(spark)
    sub = next(c for c in p.columns if c.name == "SUBMITTER")
    assert sub.top_values == [] and sub.shapes == [] and sub.distinct == 2
    assert "SUBMITTER" not in p.entity_columns + p.text_columns
    out = p.model_dump_json()
    for raw in ["Lisa", "Chen", "Omar", "haddad", "example.com", "4567", *toks]:
        assert raw.lower() not in out.lower(), raw


def test_fail_closed_masking(spark, pii_table):
    with pytest.raises(ValueError):
        masked_bronze(spark, ["no_such_column"], source_table=pii_table)
    with pytest.raises(ValueError):
        masked_bronze(spark, [], source_table=pii_table)
    with pytest.raises(ValueError):
        masked_bronze(spark, [["nope", "nada"]], source_table=pii_table)


def test_pii_cannot_be_check_column(spark, pii_table):
    masked_bronze(spark, ["submitter"], source_table=pii_table)
    with pytest.raises(ValueError):
        profile(spark, presence_vs_enum=[("SUBMITTER", "status")])


E2E_CFG = Path(__file__).parent / "fixtures" / "e2e" / "config" / "agent" / "silver_schema.yml"


def test_resolve_pii(tmp_path):
    from pipeline.silver.contracts import ContractError

    missing = tmp_path / "none.yml"
    assert resolve_pii(missing, None) == (["submitted_by"], None)
    assert resolve_pii(missing, ["x"]) == (["x"], None)
    items, free = resolve_pii(E2E_CFG, ["extra"])
    assert items == ["extra", ["submitted_by"]]
    assert ["resolution_notes"] in free and ["submitted_by"] not in free and ["assigned_to"] not in free
    bad = tmp_path / "silver_schema.yml"
    bad.write_text("columns:\n  - name: status\n")
    with pytest.raises(ContractError):
        resolve_pii(bad, None)


def test_pii_guard_case_insensitive(spark, pii_table):
    masked_bronze(spark, ["submitter"], source_table=pii_table)
    with pytest.raises(ValueError):
        profile(spark, presence_vs_enum=[("submitter", "status")])
    with pytest.raises(ValueError):
        profile(spark, timestamp_order_pairs=[("SUBMITTER", "status")])


@pytest.fixture
def mixed_table(spark):
    t = "bronze.prof_mixed_fixture"
    rows = [
        Row(
            submitted_by="Lisa Chen",
            assigned_to="Lisa Chen" if i % 2 else "Lisa\u2003Chen" if i == 2 else "Acme HVAC",
            created_at="1712345678",
            cost="12345678.50",
            notes="Lisa  Chen\x01 said call back, the pipe in the lobby is leaking again " + str(i)
            if i < 8
            else "Lisa\u00a0Chen said call 555-123-4567, the pipe in the lobby is leaking again",
        )
        for i in range(10)
    ]
    spark.createDataFrame(rows).write.mode("overwrite").saveAsTable(t)
    yield t
    spark.catalog.dropTempView("bronze_agent")
    spark.sql(f"DROP TABLE IF EXISTS {t}")


def test_person_email_everywhere_phone_only_free_text(spark, mixed_table):
    masked_bronze(spark, ["submitted_by"], source_table=mixed_table)
    rows = spark.table("bronze_agent").collect()
    assert all(r.created_at == "1712345678" and r.cost == "12345678.50" for r in rows)
    assert {r.assigned_to for r in rows} == {"<person>", "Acme HVAC"}  # incl. U+2003-separated
    assert all("Lisa" not in r.notes and "Chen" not in r.notes for r in rows)  # incl. NBSP-separated
    assert all(r.notes.startswith("<person> said") for r in rows)
    assert sum("<phone>" in r.notes for r in rows) == 2 and not any("555" in r.notes for r in rows)
    shapes = {c.name: dict(c.shapes) for c in profile(spark).columns}
    assert shapes["created_at"] == {"9999999999": 10}
    assert shapes["cost"] == {"99999999.99": 10}


def test_declared_free_text_unions_auto_and_fails_closed(spark, mixed_table):
    # declared column is added to (not replacing) auto-detected long text; notes stay redacted
    masked_bronze(spark, ["submitted_by"], source_table=mixed_table, text_columns=[["ASSIGNED_TO"]])
    assert all("Lisa" not in r.notes for r in spark.table("bronze_agent").collect())
    with pytest.raises(ValueError):
        masked_bronze(spark, ["submitted_by"], source_table=mixed_table, text_columns=["nope"])
    with pytest.raises(ValueError):
        masked_bronze(spark, ["submitted_by"], source_table=mixed_table, text_columns=[["nope", "nada"]])


NEAR_SRC = "bronze.prof_near_fixture"


@pytest.fixture
def near_view(spark):
    rows = [Row(submitted_by="Pat Doe", ticket_id=f"T{i}", status="Open" if i % 2 else "Closed", notes=f"unique long free text note number {i} about the leak") for i in range(16)]
    rows += [
        Row(submitted_by="Pat Doe", ticket_id="D1", status="Open", notes="Radiator   leaking in the main lobby, please send someone"),
        Row(submitted_by="Pat Doe", ticket_id="D2", status="Open", notes="radiator leaking in the MAIN lobby, please send someone"),
        Row(submitted_by="Pat Doe", ticket_id="D3", status="Closed", notes="Light flickering in stairwell B on the third floor again"),
        Row(submitted_by="Pat Doe", ticket_id="D4", status="Closed", notes="light flickering in stairwell b on the third floor again "),
        Row(submitted_by="Pat Doe", ticket_id="D5", status="Open", notes="Light flickering in stairwell B on the third floor again"),  # other status
    ]
    spark.createDataFrame(rows).write.mode("overwrite").saveAsTable(NEAR_SRC)
    masked_bronze(spark, ["submitted_by"], source_table=NEAR_SRC)
    yield "bronze_agent"
    spark.catalog.dropTempView("bronze_agent")
    spark.sql(f"DROP TABLE IF EXISTS {NEAR_SRC}")


def test_near_duplicates_and_autodetection(spark, near_view):
    p = profile(spark)
    assert p.cross_row.near_duplicate_groups == 2
    assert p.text_columns == ["ticket_id", "notes"]
    assert p.entity_columns == ["status"]
    assert profile(spark, text_columns=["notes"], entity_columns=["status"]).cross_row.near_duplicate_groups == 2
    assert profile(spark, text_columns=["ticket_id"]).cross_row.near_duplicate_groups == 0


def test_control_chars_stripped(spark):
    spark.createDataFrame([Row(v="a\x01b\nc")] * 3).createOrReplaceTempView("ctl_view")
    try:
        out = profile(spark, view="ctl_view", pii_columns=[]).model_dump_json()
    finally:
        spark.catalog.dropTempView("ctl_view")
    assert "\\u0001" not in out and "\\n" not in out and "a b c" in out


@pytest.mark.real_data
def test_profile_size_budget(spark, tmp_path):
    from pipeline.bronze.ingest import ingest
    from pipeline.common.meta import ensure_meta_tables

    raw = Path(__file__).parent.parent / "data" / "raw" / "raw_tickets.csv"
    if not raw.exists():
        pytest.skip("raw_tickets.csv absent")
    ensure_meta_tables(spark)
    spark.sql("DROP TABLE IF EXISTS bronze.tickets")
    spark.sql("DELETE FROM meta.file_manifest")
    d = tmp_path / "raw"
    d.mkdir()
    shutil.copy(raw, d / raw.name)
    ingest(spark, d, "rt")
    try:
        masked_bronze(spark, ["submitted_by"])
        p = profile(spark, timestamp_order_pairs=[("created_at", "resolved_at")], presence_vs_enum=[("status", "resolution_notes")], key="ticket_id")
        assert "submitted_by" in {c.name for c in p.columns}
        out = p.model_dump_json()
    finally:
        spark.catalog.dropTempView("bronze_agent")
        spark.sql("DROP TABLE IF EXISTS bronze.tickets")
        spark.sql("DELETE FROM meta.file_manifest")
    assert len(out) < 20000, len(out)


WS_SRC = "bronze.prof_ws_fixture"


@pytest.mark.parametrize("sep", ["\x85", "\x1c", " ", " ", "⁠"])
def test_person_redacted_across_whitespace_differentials(spark, sep):
    rows = [
        Row(
            submitted_by="Lisa Chen",
            category=f"Lisa{sep}Chen",
            notes=f"Technician replaced the part after Lisa{sep}Chen reported the leak yesterday",
        ),
        Row(submitted_by="Omar Haddad", category="plain", notes="Technician replaced the part after the visit ok"),
    ]
    spark.createDataFrame(rows).write.mode("overwrite").saveAsTable(WS_SRC)
    try:
        masked_bronze(spark, ["submitted_by"], source_table=WS_SRC)
        r = spark.table("bronze_agent").where("category LIKE '%<person>%' OR category = 'plain'").collect()
        got = {x["category"] for x in r}
        assert "<person>" in got
        notes = [x["notes"] for x in spark.table("bronze_agent").collect()]
        assert any("<person>" in n for n in notes)
        assert not any("Lisa" in n or "Chen" in n for n in notes)
    finally:
        spark.catalog.dropTempView("bronze_agent")
        spark.sql(f"DROP TABLE IF EXISTS {WS_SRC}")


def test_profile_one_matches_profile_and_masks_pii(spark, fixture_view):
    from agents.evidence.profiler import profile_one

    df = spark.table("bronze_agent")
    p = profile(spark, text_columns=["notes"])
    for c in p.columns:
        assert profile_one(df, c.name) == c
    sub = profile_one(df, "submitted_by")
    assert sub.top_values == [] and sub.shapes == []
    assert profile_one(df, "submitted_by", pii=[]).top_values != []
