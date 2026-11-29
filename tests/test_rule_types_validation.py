from datetime import date

from pyspark.sql import functions as F

from pipeline.silver.contracts import Rule
from pipeline.silver.rule_types import RULE_TYPES, RuleContext

CTX = RuleContext(run_date=date(2026, 11, 29))


def apply(spark, data, schema, type_, params=None, action="flag", columns=None, flag=None, ctx=CTX):
    df = spark.createDataFrame(data, schema)
    rule = Rule(id="r1", type=type_, columns=columns or [], params=params or {}, action=action,
                flag=flag, why="t", proposed_by="test")
    out = RULE_TYPES[type_].apply(df, rule, ctx)
    return out.df.withColumn("_aff", out.affected)


def test_registry():
    assert {"enum_map", "range", "field_order", "conditional_presence", "pattern", "test_record", "key",
            "dedup", "reference_extract", "corroborate", "candidate_duplicates"} <= set(RULE_TYPES)


def test_enum_map_unknown_and_null(spark):
    df = apply(spark, [("hi",), ("urgent!!!",), (None,), (" HIGH ",)], "v string", "enum_map",
               {"mapping": {"hi": "High", "high": "High"}}, action="fix", columns=["v"])
    assert [tuple(r) for r in df.select("v", "v_flag", "_aff").collect()] == [
        ("High", None, True), ("Unknown", "unmapped", True), (None, None, False), ("High", None, True)]


def test_enum_map_seed_output_column(spark):
    seed = spark.createDataFrame([("Hi ", "High")], "k string, c string")
    ctx = RuleContext(run_date=date(2026, 11, 29), seeds={"prio": seed})
    df = apply(spark, [("hi",), ("zzz",)], "v string", "enum_map",
               {"seed": "prio", "seed_key": "k", "seed_value": "c", "output_column": "v_clean"},
               columns=["v"], ctx=ctx)
    assert [tuple(r) for r in df.select("v", "v_clean", "v_flag").collect()] == [
        ("hi", "High", None), ("zzz", "Unknown", "unmapped")]


def test_range_sentinel(spark):
    df = apply(spark, [(5.0,), (999.0,), (-1.0,), (None,)], "v double", "range",
               {"min": 0, "max": 100, "sentinels": [999]}, action="nullify", columns=["v"])
    assert [tuple(r) for r in df.select("v", "v_flag", "_aff").collect()] == [
        (5.0, None, False), (None, "sentinel", True), (None, "out_of_range", True), (None, None, False)]


def test_pattern(spark):
    df = apply(spark, [("TKT-1",), ("bad",)], "v string", "pattern", {"regex": r"^TKT-\d+$"}, columns=["v"])
    assert [tuple(r) for r in df.select("v", "v_flag", "_aff").collect()] == [
        ("TKT-1", None, False), ("bad", "pattern_mismatch", True)]


def test_field_order_flags(spark):
    df = apply(spark, [("2026-01-02 00:00:00", "2026-01-01 00:00:00"), ("2026-01-01 00:00:00", "2026-01-02 00:00:00")],
               "created_at string, resolved_at string", "field_order",
               {"before": "created_at", "after": "resolved_at", "flag_column": "date_order_flag",
                "flag_value": "resolved_before_created"})
    assert [tuple(r) for r in df.select("created_at", "date_order_flag", "_aff").collect()] == [
        ("2026-01-02 00:00:00", "resolved_before_created", True), ("2026-01-01 00:00:00", None, False)]


def test_conditional_presence(spark):
    df = apply(spark, [("Open", "2026-01-01"), ("open", None), ("Closed", "2026-01-01")],
               "status string, resolved_at string", "conditional_presence",
               {"if_column": "status", "in_values": ["Open"], "then_column": "resolved_at", "expect": "absent",
                "flag_column": "status_date_conflict", "flag_value": "date_on_open_ticket"})
    assert [r[0] for r in df.select("status_date_conflict").collect()] == ["date_on_open_ticket", None, None]
    present = apply(spark, [("Closed", None)], "status string, resolved_at string", "conditional_presence",
                    {"if_column": "status", "in_values": ["closed"], "then_column": "resolved_at",
                     "expect": "present", "flag_column": "f", "flag_value": "missing"})
    assert present.select("f", "_aff").collect()[0] == ("missing", True)


def test_test_record(spark):
    df = apply(spark, [("Test building A",), ("real issue",), ("TEST",)], "d string", "test_record",
               {"columns": ["d"]}, columns=["d"])
    assert [tuple(r) for r in df.select("d_flag", "_aff").collect()] == [
        ("test_data", True), (None, False), ("test_data", True)]


def test_key_missing(spark):
    df = apply(spark, [("N/A",), ("  ",), ("NULL",), (None,), ("TKT-1",)], "id string", "key",
               {"column": "id"}, action="quarantine")
    assert [tuple(r) for r in df.select("id_flag", "_aff").collect()] == [("missing_key", True)] * 4 + [(None, False)]
    pat = apply(spark, [("x",), ("TKT-1",)], "id string", "key", {"column": "id", "pattern": r"^TKT-"}, action="quarantine")
    assert [r[0] for r in pat.select("_aff").collect()] == [True, False]


def test_dedup_keeps_most_complete_then_latest(spark):
    data = [("TKT-1", "a", None, "2026-01-01", "2026-02-01", "h1"),   # fewer fields -> loses
            ("TKT-1", "a", "x", "2026-01-01", "2026-02-01", "h2"),    # most complete -> wins
            ("TKT-2", "a", "x", "2026-01-01", "2026-02-01", "h3"),    # tie, earlier -> loses
            ("TKT-2", "a", "x", "2026-01-02", "2026-02-01", "h4"),    # tie, later -> wins
            (None, "a", "x", "2026-01-01", "2026-02-01", "h5"),
            (None, "a", "x", "2026-01-01", "2026-02-01", "h6")]       # null keys never grouped
    df = apply(spark, data, "id string, a string, b string, created_at string, _ingested_at string, _row_hash string",
               "dedup", {"key": "id"}, action="quarantine")
    got = {r["_row_hash"]: (r["id_flag"], r["_aff"]) for r in df.collect()}
    assert got == {"h1": ("duplicate_of:h2", True), "h2": (None, False), "h3": ("duplicate_of:h4", True),
                   "h4": (None, False), "h5": (None, False), "h6": (None, False)}
    assert "_dd_rn" not in df.columns


def test_reference_extract_and_dangling(spark):
    df = apply(spark, [("TKT-12", "Duplicate of ticket #12. Closing."), ("TKT-13", "Duplicate of ticket #99"),
                       ("TKT-14", "nothing here")],
               "id string, note string", "reference_extract",
               {"source_column": "note", "regex": r"ticket #(\d+)", "output_column": "ref", "key_column": "id",
                "prefix": "TKT-"}, columns=["note"])
    got = {r["id"]: (r["ref"], r["note_flag"], r["_aff"]) for r in df.collect()}
    assert got == {"TKT-12": ("TKT-12", None, False), "TKT-13": ("TKT-99", "dangling_reference", True),
                   "TKT-14": (None, None, False)}


def test_corroborate_tiers(spark):
    data = [("TKT-1", None, "net down", "A", "2026-01-01 00:00:00", "h1"),
            ("TKT-2", "TKT-1", "net down", "A", "2026-01-01 05:00:00", "h2"),   # 3 signals
            ("TKT-3", "TKT-1", "printer", "B", "2026-03-01 00:00:00", "h3"),    # 0..1
            ("TKT-4", "TKT-1", "net down now", "A", "2026-03-01 00:00:00", "h4"),  # 2 signals
            ("TKT-5", "TKT-404", "x", "A", "2026-01-01 00:00:00", "h5")]
    df = apply(spark, data, "id string, ref string, d string, site string, created_at string, _row_hash string",
               "corroborate",
               {"reference_column": "ref", "key_column": "id", "confirmed_min": 3, "plausible_min": 2,
                "output_column": "tier",
                "signals": [{"kind": "equal", "column": "site"},
                            {"kind": "within_hours", "column": "created_at", "value": 24},
                            {"kind": "jaccard_at_least", "column": "d", "value": 0.5}]})
    got = {r["id"]: (r["tier"], r["_aff"]) for r in df.collect()}
    assert got == {"TKT-1": (None, False), "TKT-2": ("confirmed", True), "TKT-3": ("unsupported", True),
                   "TKT-4": ("plausible", True), "TKT-5": ("unsupported", True)}


def test_candidate_duplicates_window(spark):
    data = [("u1", "t", "2026-01-01 00:00:00"), ("u1", "t", "2026-01-01 10:00:00"),
            ("u2", "t", "2026-01-01 00:00:00"), ("u2", "t", "2026-01-05 04:00:00"),
            (None, "t", "2026-01-01 00:00:00")]
    df = apply(spark, data, "u string, t string, ts string", "candidate_duplicates",
               {"keys": ["u", "t"], "time_column": "ts", "window_hours": 72, "output_column": "grp"})
    got = {(r["u"], r["ts"]): (r["grp"], r["_aff"]) for r in df.collect()}
    g1, g2 = got[("u1", "2026-01-01 00:00:00")], got[("u1", "2026-01-01 10:00:00")]
    assert g1[0] is not None and g1 == g2 == (g1[0], True)
    for k in [("u2", "2026-01-01 00:00:00"), ("u2", "2026-01-05 04:00:00"), (None, "2026-01-01 00:00:00")]:
        assert got[k] == (None, False)


def test_corroborate_deterministic_on_repeated_keys(spark):
    data = [("TKT-1", None, "a", "h1"), ("TKT-1", None, "b", "h2"), ("TKT-2", "TKT-1", "a", "h3")]
    params = {"reference_column": "ref", "key_column": "id", "confirmed_min": 1, "plausible_min": 1,
              "output_column": "tier", "signals": [{"kind": "equal", "column": "d"}]}
    runs = [apply(spark, data[::step], "id string, ref string, d string, _row_hash string", "corroborate", params)
            .where("id = 'TKT-2'").select("tier").collect()[0][0] for step in (1, -1)]
    assert runs == ["confirmed", "confirmed"]  # lowest hash (d='a') wins both times


def _dedup(spark, data, schema, params):
    df = spark.createDataFrame(data, schema)
    rule = Rule(id="r1", type="dedup", params=params, action="quarantine", why="t", proposed_by="test")
    out = RULE_TYPES["dedup"].apply(df, rule, CTX).df
    return {r["_row_hash"]: r["id_flag"] for r in out.collect()}


def test_dedup_ignores_flag_columns(spark):
    # identical data columns; the flagged row is earlier. Counting x_flag would make it win on completeness.
    data = [("TKT-1", "a", None, "2026-01-02", "h1"), ("TKT-1", "a", "f", "2026-01-01", "h2")]
    got = _dedup(spark, data, "id string, a string, x_flag string, created_at string, _row_hash string",
                 {"key": "id", "order_by": ["created_at"]})
    assert got == {"h1": None, "h2": "duplicate_of:h1"}


def test_dedup_explicit_completeness_columns(spark):
    data = [("TKT-1", None, "v", "2026-01-02", "h1"), ("TKT-1", "a", None, "2026-01-01", "h2")]
    schema = "id string, a string, b string, created_at string, _row_hash string"
    # default: equal null counts -> later created (h1) wins
    assert _dedup(spark, data, schema, {"key": "id", "order_by": ["created_at"]}) == {
        "h1": None, "h2": "duplicate_of:h1"}
    # only `a` counts -> h2 is more complete and wins despite being earlier
    assert _dedup(spark, data, schema, {"key": "id", "order_by": ["created_at"], "completeness_columns": ["a"]}) == {
        "h1": "duplicate_of:h2", "h2": None}


def test_enum_map_seed_collision_raises(spark):
    import pytest
    seed = spark.createDataFrame([("Hi ", "High"), ("hi", "Low")], "k string, c string")
    ctx = RuleContext(run_date=date(2026, 11, 29), seeds={"prio": seed})
    with pytest.raises(ValueError, match="prio.*'hi'"):
        apply(spark, [("hi",)], "v string", "enum_map", {"seed": "prio", "seed_key": "k", "seed_value": "c"},
              columns=["v"], ctx=ctx)


def test_reason_columns_are_per_rule(spark):
    df = spark.createDataFrame([("N/A", "h1"), ("TKT-1", "h2"), ("TKT-1", "h3")], "id string, _row_hash string")
    r1 = Rule(id="key-r", type="key", params={"column": "id"}, action="quarantine", why="t", proposed_by="t")
    r2 = Rule(id="dd", type="dedup", params={"key": "id", "order_by": ["_row_hash"]}, action="quarantine",
              why="t", proposed_by="t")
    o1 = RULE_TYPES["key"].apply(df, r1, CTX)
    o2 = RULE_TYPES["dedup"].apply(o1.df, r2, CTX)
    got = {r["_row_hash"]: (r["_reason_key_r"], r["_reason_dd"]) for r in o2.df.collect()}
    assert got == {"h1": ("missing_key", None), "h2": (None, "duplicate_of:h3"), "h3": (None, None)}


def test_reason_for_computed_types(spark):
    df = apply(spark, [("TKT-1", "see ticket #9")], "id string, note string", "reference_extract",
               {"source_column": "note", "regex": r"#(\d+)", "output_column": "ref", "key_column": "id",
                "prefix": "TKT-"}, columns=["note"])
    assert df.select("_reason_r1").collect()[0][0] == "dangling_reference"
    c = apply(spark, [("A", None, "h1"), ("B", "A", "h2")], "id string, ref string, _row_hash string", "corroborate",
              {"reference_column": "ref", "key_column": "id", "confirmed_min": 1, "plausible_min": 1,
               "output_column": "tier", "signals": [{"kind": "equal", "column": "id"}]})
    assert {r["id"]: r["_reason_r1"] for r in c.collect()} == {"A": None, "B": "corroboration:unsupported"}


def test_enum_map_seed_null_value_collision_raises(spark):
    import pytest
    seed = spark.createDataFrame([("hi", None), ("Hi ", "Low")], "k string, c string")
    ctx = RuleContext(run_date=date(2026, 11, 29), seeds={"prio": seed})
    with pytest.raises(ValueError, match="prio.*'hi'"):
        apply(spark, [("hi",)], "v string", "enum_map", {"seed": "prio", "seed_key": "k", "seed_value": "c"},
              columns=["v"], ctx=ctx)
