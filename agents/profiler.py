"""Deterministic profiler: compact evidence over a PII-masked bronze view for LLM prompts.

Three evidence levels (spec 7.3): per-column, cross-column, cross-row/template.
No LLM calls and no ticket-specific column names live here; ticket knowledge is
passed in as arguments (`timestamp_order_pairs`, `presence_vs_enum`, `key`).

Determinism: every top-N list is sorted by (count desc, value asc), so the
serialized profile is byte-stable for identical data.

Scale note: all counts are exact (groupBy / countDistinct) because the data is
small. For large tables swap `countDistinct` for `approx_count_distinct` and the
top-N groupBys for `approx_top_k`/sampling; ordering rules stay the same.
"""
from __future__ import annotations

import argparse
from typing import Iterable

from pydantic import BaseModel
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from pipeline.silver.rule_types import is_null_token
from pipeline.text import normalize_text_col, normalized_hash_col, template_col

VIEW = "bronze_agent"
TOP_VALUES = 15
TOP_SHAPES = 10
TOP_TEMPLATES = 20
MAX_REFERENCE_CANDIDATES = 20
VALUE_TRUNC = 80
SHAPE_TRUNC = 60
TEMPLATE_TRUNC = 120
REFERENCE_MIN_RATE = 0.01
LONG_TEXT_AVG_LEN = 30
TEXT_DISTINCT_RATIO = 0.3
MIN_ENTITY_VALUE_LEN = 3
EXAMPLES = 5


class ColumnProfile(BaseModel):
    name: str
    null_rate: float
    null_token_rate: float
    distinct: int
    top_values: list[tuple[str, int]]
    min_len: int | None
    max_len: int | None
    shapes: list[tuple[str, int]]


class Check(BaseModel):
    name: str
    numerator: int
    denominator: int
    examples: list[str]


class CrossRow(BaseModel):
    key_duplicates_after_null_tokens: int
    templates: dict[str, list[tuple[str, int]]]
    reference_candidates: list[tuple[str, str, int]]
    near_duplicate_groups: int


class Profile(BaseModel):
    row_count: int
    columns: list[ColumnProfile]
    cross_column: list[Check]
    cross_row: CrossRow


def masked_bronze(
    spark: SparkSession, pii_columns: list[str], source_table: str = "bronze.tickets"
) -> DataFrame:
    """Register temp view `bronze_agent`: lineage (`_*`) columns dropped, PII -> sha2(col, 256)."""
    pii = set(pii_columns)
    cols: list[Column] = []
    for name in spark.table(source_table).columns:
        if name.startswith("_"):
            continue
        c = F.col(f"`{name}`")
        cols.append(F.sha2(c.cast("string"), 256).alias(name) if name in pii else c)
    df = spark.table(source_table).select(*cols)
    df.createOrReplaceTempView(VIEW)
    return df


def _q(name: str) -> Column:
    return F.col(f"`{name}`")


def _trunc(s: str, n: int) -> str:
    return s if len(s) <= n else s[:n]


def _top(df: DataFrame, expr: Column, n: int, trunc: int) -> list[tuple[str, int]]:
    rows = (
        df.where(expr.isNotNull())
        .groupBy(expr.alias("v"))
        .count()
        .orderBy(F.desc("count"), F.asc("v"))
        .limit(n)
        .collect()
    )
    return [(_trunc(r["v"], trunc), int(r["count"])) for r in rows]


def _shape(c: Column) -> Column:
    """Digits -> 9 (each digit), letter runs -> A."""
    return F.regexp_replace(F.regexp_replace(c, "[0-9]", "9"), "[A-Za-z]+", "A")


def _stats(df: DataFrame, cols: list[str]) -> dict[str, dict]:
    aggs: list[Column] = []
    for i, name in enumerate(cols):
        c = _q(name)
        aggs += [
            F.sum(c.isNull().cast("int")).alias(f"n{i}"),
            F.sum((c.isNotNull() & is_null_token(c)).cast("int")).alias(f"t{i}"),
            F.countDistinct(c).alias(f"d{i}"),
            F.min(F.length(c)).alias(f"lo{i}"),
            F.max(F.length(c)).alias(f"hi{i}"),
            F.avg(F.length(c)).alias(f"avg{i}"),
        ]
    row = df.agg(F.count(F.lit(1)).alias("total"), *aggs).first()
    total = int(row["total"])
    out: dict[str, dict] = {"__total__": {"total": total}}
    for i, name in enumerate(cols):
        out[name] = {
            "nulls": int(row[f"n{i}"] or 0),
            "tokens": int(row[f"t{i}"] or 0),
            "distinct": int(row[f"d{i}"] or 0),
            "lo": row[f"lo{i}"],
            "hi": row[f"hi{i}"],
            "avg": float(row[f"avg{i}"]) if row[f"avg{i}"] is not None else 0.0,
        }
    return out


def _rate(n: int, total: int) -> float:
    return round(n / total, 4) if total else 0.0


def _order_check(df: DataFrame, before: str, after: str) -> Check:
    """Rows where both columns parse as timestamps and `after` < `before`.

    Unparseable values (other formats) are excluded from the denominator.
    """
    b, a = F.to_timestamp(_q(before)), F.to_timestamp(_q(after))
    both = df.where(b.isNotNull() & a.isNotNull())
    bad = both.where(a < b)
    ex = (
        bad.select(_q(before).alias("b"), _q(after).alias("a"))
        .orderBy("b", "a")
        .limit(EXAMPLES)
        .collect()
    )
    return Check(
        name=f"order:{after}>={before}",
        numerator=bad.count(),
        denominator=both.count(),
        examples=[_trunc(f"{r['b']} > {r['a']}", VALUE_TRUNC) for r in ex],
    )


def _presence_checks(df: DataFrame, enum_col: str, other: str) -> list[Check]:
    """Per enum value (top 15 by count): rows where `other` is present (non-null, non-token)."""
    present = (_q(other).isNotNull() & ~is_null_token(_q(other))).cast("int")
    rows = (
        df.where(_q(enum_col).isNotNull())
        .groupBy(_q(enum_col).alias("v"))
        .agg(F.count(F.lit(1)).alias("n"), F.sum(present).alias("p"))
        .orderBy(F.desc("n"), F.asc("v"))
        .limit(TOP_VALUES)
        .collect()
    )
    return [
        Check(
            name=f"presence:{other}|{enum_col}={_trunc(r['v'], VALUE_TRUNC)}",
            numerator=int(r["p"] or 0),
            denominator=int(r["n"]),
            examples=[],
        )
        for r in rows
    ]


def profile(
    spark: SparkSession,
    view: str = VIEW,
    entity_columns: list[str] | None = None,
    text_columns: list[str] | None = None,
    max_distinct_for_entities: int = 50,
    timestamp_order_pairs: Iterable[tuple[str, str]] = (),
    presence_vs_enum: Iterable[tuple[str, str]] = (),
    key: str | None = None,
) -> Profile:
    """Profile `view`.

    Auto-detection (when `entity_columns` / `text_columns` are None), on string columns:
      * entity columns: distinct non-null values <= `max_distinct_for_entities`
        and not text columns;
      * text columns: average length > 30 OR distinct ratio (distinct / non-null) > 0.3.
    Entity values are folded into templates as <column>. `near_duplicate_groups` hashes
    only the long free-text columns (avg length > 30) when text columns are auto-detected
    (a unique id column would otherwise make every row distinct); an explicit
    `text_columns` is used whole.
    """
    df = spark.table(view).cache()
    cols = df.columns
    st = _stats(df, cols)
    total = st["__total__"]["total"]
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]

    def nonnull(n: str) -> int:
        return total - st[n]["nulls"]

    def is_text(n: str) -> bool:
        nn = nonnull(n)
        return st[n]["avg"] > LONG_TEXT_AVG_LEN or (nn > 0 and st[n]["distinct"] / nn > TEXT_DISTINCT_RATIO)

    auto_text = text_columns is None
    texts = [c for c in string_cols if is_text(c)] if auto_text else list(text_columns)
    entities = (
        [c for c in string_cols if c not in texts and 0 < st[c]["distinct"] <= max_distinct_for_entities]
        if entity_columns is None
        else list(entity_columns)
    )

    columns = []
    for name in cols:
        c = _q(name).cast("string")
        s = st[name]
        columns.append(
            ColumnProfile(
                name=name,
                null_rate=_rate(s["nulls"], total),
                null_token_rate=_rate(s["tokens"], total),
                distinct=s["distinct"],
                top_values=_top(df, c, TOP_VALUES, VALUE_TRUNC),
                min_len=s["lo"],
                max_len=s["hi"],
                shapes=_top(df, _shape(c), TOP_SHAPES, SHAPE_TRUNC),
            )
        )

    cross_column = [_order_check(df, b, a) for b, a in timestamp_order_pairs]
    for enum_col, other in presence_vs_enum:
        cross_column += _presence_checks(df, enum_col, other)

    # Templates: fold entity values to <col>, digit runs to #.
    entity_values: dict[str, list[str]] = {}
    for e in entities:
        vals = [
            r["v"]
            for r in df.where(_q(e).isNotNull()).select(_q(e).cast("string").alias("v")).distinct().collect()
        ]
        entity_values[e] = sorted(v for v in vals if len(v.strip()) >= MIN_ENTITY_VALUE_LEN)
    templates: dict[str, list[tuple[str, int]]] = {}
    refs: list[tuple[str, str, int]] = []
    min_ref = max(1.0, REFERENCE_MIN_RATE * total)
    for t in texts:
        rows = (
            df.where(_q(t).isNotNull())
            .groupBy(template_col(_q(t), entity_values).alias("tpl"))
            .count()
            .orderBy(F.desc("count"), F.asc("tpl"))
            .collect()
        )
        templates[t] = [(_trunc(r["tpl"], TEMPLATE_TRUNC), int(r["count"])) for r in rows[:TOP_TEMPLATES]]
        refs += [
            (t, _trunc(r["tpl"], TEMPLATE_TRUNC), int(r["count"]))
            for r in rows
            if "#" in r["tpl"] and r["count"] >= min_ref
        ]
    refs.sort(key=lambda x: (-x[2], x[0], x[1]))
    refs = refs[:MAX_REFERENCE_CANDIDATES]

    # Key duplicates: surplus rows among keys that repeat once null tokens are excluded.
    key_dups = 0
    if key is not None:
        nk = normalize_text_col(_q(key))
        dup = (
            df.where(_q(key).isNotNull() & ~is_null_token(_q(key)))
            .groupBy(nk.alias("k"))
            .count()
            .where(F.col("count") > 1)
            .agg(F.sum(F.col("count") - 1))
            .first()[0]
        )
        key_dups = int(dup or 0)

    # Near duplicates: groups (>=2 rows) sharing all entity values + normalized hash of each text col.
    near_texts = texts if not auto_text else [t for t in texts if st[t]["avg"] > LONG_TEXT_AVG_LEN]
    group_cols = [_q(e) for e in entities] + [normalized_hash_col(_q(t)) for t in near_texts]
    near = 0
    if near_texts:
        near = (
            df.groupBy(*group_cols).count().where(F.col("count") >= 2).count()
        )

    df.unpersist()
    return Profile(
        row_count=total,
        columns=columns,
        cross_column=cross_column,
        cross_row=CrossRow(
            key_duplicates_after_null_tokens=key_dups,
            templates=templates,
            reference_candidates=refs,
            near_duplicate_groups=near,
        ),
    )


def _pii_from_config(path) -> list[str] | None:
    import yaml

    if not path.exists():
        return None
    found: list[str] = []

    def walk(node):
        if isinstance(node, dict):
            if node.get("sensitivity") == "pii" and isinstance(node.get("name"), str):
                found.append(node["name"])
            for k, v in node.items():
                if isinstance(v, dict) and v.get("sensitivity") == "pii":
                    found.append(str(k))
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    walk(yaml.safe_load(path.read_text()))
    return sorted(set(found))


def main(argv: list[str] | None = None) -> None:
    from pipeline.settings import get_settings
    from pipeline.spark import get_spark

    ap = argparse.ArgumentParser(description="Print the deterministic profile of masked bronze.")
    ap.add_argument("--pii", nargs="*", default=None, help="PII columns (default: config/silver_schema.yml, else submitted_by)")
    ap.add_argument("--source-table", default="bronze.tickets")
    ap.add_argument("--key", default=None)
    args = ap.parse_args(argv)
    settings = get_settings()
    pii = args.pii
    if pii is None:
        pii = _pii_from_config(settings.config_dir / "silver_schema.yml") or ["submitted_by"]
    spark = get_spark(settings, app="profiler")
    masked_bronze(spark, pii, args.source_table)
    print(profile(spark, key=args.key).model_dump_json(indent=2))


if __name__ == "__main__":
    main()
