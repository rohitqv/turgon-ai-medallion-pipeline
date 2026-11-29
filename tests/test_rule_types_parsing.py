from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from pipeline.silver.contracts import Rule
from pipeline.silver.rule_types import GLOBAL_NULL_TOKENS, RULE_TYPES, RuleContext
from pipeline.text import normalized_hash_col, template_col

FIXTURE = Path(__file__).parent / "fixtures" / "adversarial.csv"
CTX = RuleContext(run_date=date(2026, 11, 29))
TS_FORMATS = [
    "yyyy-MM-dd'T'HH:mm:ss",
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd",
    "dd-MMM-yyyy HH:mm",
    "MM/dd/yyyy hh:mm a",
]


def run(spark, values, type_, params=None, action="nullify", col="v"):
    df = spark.createDataFrame([(v,) for v in values], f"{col} string")
    rule = Rule(id="r1", type=type_, columns=[col], params=params or {}, action=action,
                why="t", proposed_by="test")
    out = RULE_TYPES[type_].apply(df, rule, CTX)
    return out.df.withColumn("_aff", out.affected)


def rows(df, value_expr=None):
    value = value_expr if value_expr is not None else F.col("v")
    cols = [value.alias("val"), "v_flag"] if "v_flag" in df.columns else [value.alias("val")]
    return [tuple(r) for r in df.select(*cols).collect()]


def test_registry():
    assert {"null_tokens", "text_sanitize", "parse_timestamp", "parse_money", "parse_number"} <= set(RULE_TYPES)


def test_null_tokens_global_and_extra(spark):
    df = run(spark, GLOBAL_NULL_TOKENS + [" N/A ", "#N/A", "   ", "keep"], "null_tokens")
    got = [r[0] for r in rows(df)]
    assert got == [None] * (len(GLOBAL_NULL_TOKENS) + 3) + ["keep"]
    assert df.select("_aff").collect()[-1][0] is False

    assert rows(run(spark, ["error"], "null_tokens")) == [("error",)]
    assert rows(run(spark, ["error"], "null_tokens", {"extra_tokens": ["error"]})) == [(None,)]


def test_text_sanitize(spark):
    df = run(spark, ["a b", "a​b", "“q”", "=cmd()", "plain"], "text_sanitize",
             {"escape_formula": True}, action="fix")
    assert rows(df) == [
        ("a b", None), ("ab", None), ('"q"', None), ("=cmd()", "formula_injection"), ("plain", None)
    ]
    assert [r[0] for r in df.select("_aff").collect()] == [True, True, True, True, False]
    # without escape_formula nothing is flagged
    assert "v_flag" not in run(spark, ["=cmd()"], "text_sanitize", action="fix").columns


def test_parse_money(spark):
    assert rows(run(spark, ["$1,234.50", "1e3", "-1", "TBD", "error", "€ 5"], "parse_money")) == [
        (1234.5, None), (1000.0, None), (None, "negative"), (None, None), (None, "unparseable"), (5.0, None)
    ]
    assert rows(run(spark, ["1.234,50"], "parse_money", {"decimal": ","})) == [(1234.5, None)]
    assert rows(run(spark, ["-1"], "parse_money", {"allow_negative": True})) == [(-1.0, None)]


def test_parse_number(spark):
    got = rows(run(spark, ["12", "-3.5", "1.5", "x"], "parse_number", {"integer": True}))
    assert got == [(12, None), (None, "not_integer"), (None, "not_integer"), (None, "unparseable")]
    assert rows(run(spark, ["-3.5"], "parse_number")) == [(-3.5, None)]


def test_flag_action_keeps_value_and_appends_flags(spark):
    df = spark.createDataFrame([("-1", "prior")], "v string, v_flag string")
    rule = Rule(id="r2", type="parse_money", columns=["v"], action="flag", why="t", proposed_by="t")
    out = RULE_TYPES["parse_money"].apply(df, rule, CTX)
    row = out.df.select("v", "v_flag", out.affected.alias("a")).collect()[0]
    assert tuple(row) == ("-1", "prior,negative", True)


def _ts(df):
    ts = F.date_format("v", "yyyy-MM-dd HH:mm:ss")
    return rows(df, ts)


def test_parse_timestamp_formats(spark):
    inputs = {
        "2025-03-04T09:15:30": "2025-03-04 09:15:30",
        "2025-03-04 09:15:30": "2025-03-04 09:15:30",
        "2025-03-04": "2025-03-04 00:00:00",
        "28-Feb-2024 17:03": "2024-02-28 17:03:00",
        "02/14/2025 08:16 AM": "2025-02-14 08:16:00",
        "1712345678": "2024-04-05 19:34:38",
        "1712345678123": "2024-04-05 19:34:38",
        "45123": "2023-07-16 00:00:00",  # brief said 2023-07-17; Excel serial 45123 is 2023-07-16
        "2025-01-01T10:00:00Z": "2025-01-01 10:00:00",
        "2025-01-01T10:00:00+05:30": "2025-01-01 04:30:00",
    }
    got = _ts(run(spark, list(inputs), "parse_timestamp", {"formats": TS_FORMATS}))
    assert got == [(v, None) for v in inputs.values()]


def test_parse_timestamp_range_and_unparseable(spark):
    got = _ts(run(spark, ["2099-01-01", "1990-05-05", "asap", "00/00/0000", "N/A"], "parse_timestamp",
                  {"formats": TS_FORMATS}))
    assert got == [
        (None, "out_of_range"), (None, "out_of_range"), (None, "unparseable"),
        (None, "unparseable"), (None, None),
    ]


def test_parse_timestamp_on_adversarial_fixture(spark):
    df = spark.read.csv(str(FIXTURE), header=True).select(F.col("timestamp").alias("v"))
    df = df.where(F.col("v").isNotNull())
    rule = Rule(id="ts", type="parse_timestamp", columns=["v"], params={"formats": TS_FORMATS},
                action="nullify", why="t", proposed_by="t")
    out = RULE_TYPES["parse_timestamp"].apply(df, rule, CTX).df
    flags = sorted(r[0] for r in out.where("v_flag is not null").select("v_flag").collect())
    assert flags == ["out_of_range", "out_of_range", "unparseable", "unparseable"]
    assert out.where("v is not null").count() == 10


def test_template_col(spark):
    df = spark.createDataFrame(
        [("Duplicate of ticket #3098. Closing.",), ("Resolved by PestPro Services.",),
         ("Call back on Monday",)], "t string")
    got = [r[0] for r in df.select(template_col(F.col("t"), {"vendor": ["PestPro Services"]})).collect()]
    assert got[0] == "duplicate of ticket ##. closing."
    assert "<vendor>" in got[1]
    assert got[2] == "call back on <day>"


def test_normalized_hash_stable(spark):
    df = spark.createDataFrame([("  Pipe  burst ",), ("pipe burst",), ("pipe ​burst",)], "t string")
    hashes = {r[0] for r in df.select(normalized_hash_col(F.col("t"))).collect()}
    assert len(hashes) == 1
