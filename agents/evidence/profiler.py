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
import re
import secrets
import sys
from typing import Iterable

from pydantic import BaseModel
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from agents.evidence.errors import ToolGuardError
from pipeline.silver.rule_types import is_null_token
from pipeline.common.text import normalize_text_col, normalized_hash_col, template_col

VIEW = "bronze_agent"
TOP_VALUES = 15
TOP_SHAPES = 10
TOP_TEMPLATES = 20
MAX_REFERENCE_CANDIDATES = 20
VALUE_TRUNC = 80
SHAPE_TRUNC = 60
TEMPLATE_TRUNC = 80
REFERENCE_MIN_RATE = 0.01
LONG_TEXT_AVG_LEN = 30
TEXT_DISTINCT_RATIO = 0.3
MIN_ENTITY_VALUE_LEN = 3
EXAMPLES = 5
MIN_PERSON_LEN = 3
PERSON_CHUNK = 100

# Per-process random salt: tokens are stable within a run (distinct counts, joins) but
# unsalted-dictionary attacks are impossible and the salt/tokens are never emitted.
_SALT = secrets.token_hex(16)
# view name -> PII columns masked into it (profile() keeps those columns evidence-free).
_MASKED: dict[str, frozenset[str]] = {}

_EMAIL = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"
# 7+ digits with optional single separators / leading +; dates and decimals are excluded.
_PHONE = (
    r"(?<![\w.:/-])(?!\d{4}-\d{2}-\d{2})(?!\d{1,2}[-/]\d{1,2}[-/]\d{2,4})"
    r"\+?\d(?:[\s()-]{0,2}\d){6,}(?!\.?\d)"
)
# C0 + DEL + C1 controls: replaced by a space (both sides) BEFORE whitespace collapsing.
_CONTROL = r"[\x00-\x1f\x7f-\x9f]"
# ONE whitespace class for Python and Java: every code point listed explicitly, no `\s`
# (Python's `\s` includes \x1c-\x1f/\x85, Java's is ASCII-only: a parser differential).
_WS = r"[\x09-\x0d\x20\x85\xa0\u1680\u2000-\u200d\u2028\u2029\u202f\u205f\u2060\u3000\ufeff]+"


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
    entity_columns: list[str]
    text_columns: list[str]
    columns: list[ColumnProfile]
    cross_column: list[Check]
    cross_row: CrossRow


def _resolve_pii(requested: list, columns: list[str]) -> set[str]:
    """Map requested PII names to real column names, case-insensitively.

    Each item is a name (must match a column) or a list of a name plus aliases (at least
    one must match; every matching column is masked). Fails closed.
    """
    if not requested:
        raise ValueError("no PII columns given: refusing to build an unmasked view")
    by_lower: dict[str, list[str]] = {}
    for c in columns:
        by_lower.setdefault(c.lower(), []).append(c)
    out: set[str] = set()
    for item in requested:
        names = [item] if isinstance(item, str) else list(item)
        hit = [c for n in names for c in by_lower.get(n.lower(), [])]
        if not hit:
            raise ValueError(f"PII column {names} matches no column of the source table")
        out.update(hit)
    return out


def _redact(c: Column, person_values: list[str], phone: bool) -> Column:
    """Replace known person names -> <person> and emails -> <email>; phone-like runs -> <phone>
    only when `phone` (free-text columns: bare digit runs elsewhere are epochs, costs, ids)."""
    vals = sorted(set(person_values), key=lambda v: (-len(v), v))
    for i in range(0, len(vals), PERSON_CHUNK):
        alt = "|".join(_WS.join(re.escape(t) for t in v.split(" ")) for v in vals[i : i + PERSON_CHUNK])
        c = F.regexp_replace(c, rf"(?iu)(?<![\w])(?:{alt})(?![\w])", "<person>")
    c = F.regexp_replace(c, _EMAIL, "<email>")
    return F.regexp_replace(c, _PHONE, "<phone>") if phone else c


def _squash(c: Column) -> Column:
    """Strip control chars and collapse whitespace (one shared class): what profile() emits."""
    return F.trim(F.regexp_replace(_clean(c), _WS, " "))


def masked_bronze(
    spark: SparkSession,
    pii_columns: list,
    source_table: str = "bronze.tickets",
    text_columns: list | None = None,
    keep_lineage: tuple[str, ...] = (),
) -> DataFrame:
    """Register temp view `bronze_agent` safe to show an LLM.

    * Lineage (`_*`) columns are dropped, except those named in `keep_lineage` (passed through
      verbatim; callers use them to join masked text back to raw rows).
    * `pii_columns` (names or [name, *aliases] groups, case-insensitive; unknown names raise
      ValueError, an empty list raises) become per-process HMAC tokens
      sha2(salt || value); NULL stays NULL and null tokens (n/a, ...) are kept as-is.
    * EVERY non-PII string column is normalized (control chars, one shared whitespace class)
      and redacted of every distinct raw PII value (captured before tokenising) and email
      address. Phone-like digit runs are redacted only in free-text columns = declared
      `text_columns` (names or [name, *aliases] groups, case-insensitive; a declared name
      matching no column raises ValueError) UNION auto-detected long text (avg length > 30),
      so epochs and costs elsewhere stay discoverable.
    """
    src = spark.table(source_table)
    pii = _resolve_pii(pii_columns, src.columns)
    people: list[str] = []
    for name in sorted(pii):
        for r in src.where(_q(name).isNotNull()).select(_q(name).cast("string").alias("v")).distinct().collect():
            v = re.sub(_WS, " ", re.sub(_CONTROL, " ", r["v"])).strip()
            if len(v) >= MIN_PERSON_LEN:
                people.append(v)
    if people:  # one Spark job for all candidates, not one per value
        tokens = spark.createDataFrame([(v,) for v in set(people)], "v string")
        null_like = {r["v"] for r in tokens.where(is_null_token(F.col("v"))).collect()}
        people = [v for v in people if v not in null_like]
    string_cols = [f.name for f in src.schema.fields if isinstance(f.dataType, StringType)]
    cand = [n for n in string_cols if n not in pii and not n.startswith("_")]
    avgs = src.agg(*[F.avg(F.length(_q(n))).alias(f"a{i}") for i, n in enumerate(cand)]).first() if cand else None
    free_text = {n for i, n in enumerate(cand) if (avgs[f"a{i}"] or 0) > LONG_TEXT_AVG_LEN}
    by_lower: dict[str, list[str]] = {}
    for n in string_cols:
        by_lower.setdefault(n.lower(), []).append(n)
    for item in text_columns or []:
        names = [item] if isinstance(item, str) else list(item)
        hit = [n for x in names for n in by_lower.get(x.lower(), [])]
        if not hit:
            raise ValueError(f"declared free-text column {names} matches no string column of the source table")
        free_text.update(n for n in hit if n not in pii)
    cols: list[Column] = []
    for name in src.columns:
        if name.startswith("_") and name not in keep_lineage:
            continue
        c = _q(name)
        if name.startswith("_"):
            cols.append(c)
        elif name in pii:
            raw = c.cast("string")
            token = F.sha2(F.concat(F.lit(_SALT), raw), 256)
            cols.append(F.when(is_null_token(raw), raw).otherwise(token).alias(name))
        elif name in string_cols:
            cols.append(_redact(_squash(c), people, phone=name in free_text).alias(name))
        else:
            cols.append(c)
    df = src.select(*cols)
    df.createOrReplaceTempView(VIEW)
    _MASKED[VIEW] = frozenset(n for n in pii if not n.startswith("_"))
    return df


def bronze_view(spark: SparkSession) -> DataFrame:
    """The registered masked temp view `bronze_agent`. Fails closed (ToolGuardError) unless it is
    registered as a temporary view: a same-named table never counts."""
    try:
        registered = bool(spark.catalog.getTable(VIEW).isTemporary)  # temp views shadow tables
    except Exception:
        registered = False
    if not registered:
        raise ToolGuardError(f"temporary view {VIEW} is not registered")
    return spark.table(VIEW)


def _q(name: str) -> Column:
    return F.col(f"`{name}`")


def _trunc(s: str, n: int) -> str:
    s = re.sub(_CONTROL, " ", s)
    return s if len(s) <= n else s[:n]


def _clean(c: Column) -> Column:
    return F.regexp_replace(c, _CONTROL, " ")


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


def profile_one(
    df: DataFrame,
    name: str,
    pii: Iterable[str] | None = None,
    stats: dict[str, dict] | None = None,
) -> ColumnProfile:
    """Per-column evidence for `name`. PII columns (case-insensitive; default: those masked into
    `bronze_agent`) get counts and length stats only: no top values or shapes.

    `stats` is a precomputed `_stats(df, ...)` result containing `name` (reused by `profile`).
    """
    pii_l = frozenset(n.lower() for n in (pii if pii is not None else _MASKED.get(VIEW, ())))
    st = stats if stats is not None else _stats(df, [name])
    s, total = st[name], st["__total__"]["total"]
    c = _clean(_q(name).cast("string"))
    is_pii = name.lower() in pii_l
    return ColumnProfile(
        name=name,
        null_rate=_rate(s["nulls"], total),
        null_token_rate=_rate(s["tokens"], total),
        distinct=s["distinct"],
        top_values=[] if is_pii else _top(df, c, TOP_VALUES, VALUE_TRUNC),
        min_len=s["lo"],
        max_len=s["hi"],
        shapes=[] if is_pii else _top(df, _shape(c), TOP_SHAPES, SHAPE_TRUNC),
    )


def profile(
    spark: SparkSession,
    view: str = VIEW,
    entity_columns: list[str] | None = None,
    text_columns: list[str] | None = None,
    max_distinct_for_entities: int = 50,
    timestamp_order_pairs: Iterable[tuple[str, str]] = (),
    presence_vs_enum: Iterable[tuple[str, str]] = (),
    key: str | None = None,
    pii_columns: Iterable[str] | None = None,
) -> Profile:
    """Profile `view`.

    Auto-detection (when `entity_columns` / `text_columns` are None), on string columns:
      * entity columns: distinct non-null values <= `max_distinct_for_entities`
        and not text columns;
      * text columns: average length > 30 OR distinct ratio (distinct / non-null) > 0.3.
    Entity values are folded into templates as <column>. `near_duplicate_groups` counts
    groups of >= 2 rows sharing all entity values and the normalized hash of every long
    free-text column (avg length > 30) among the text columns, in BOTH auto and explicit
    modes (a unique id column would otherwise make every row distinct).

    PII columns (default: those `masked_bronze` masked into `view`; override with
    `pii_columns`) get only null_rate, null_token_rate, distinct and length stats: no top
    values, shapes, templates or entity folding. They are never text/entity columns.
    """
    pii = frozenset(n.lower() for n in (pii_columns if pii_columns is not None else _MASKED.get(view, ())))
    timestamp_order_pairs = list(timestamp_order_pairs)
    presence_vs_enum = list(presence_vs_enum)
    # Checks that emit raw values (enum values, timestamp examples) must not touch PII;
    # counting presence of a PII column or its duplicate key emits no values.
    for named in [c for pair in timestamp_order_pairs for c in pair] + [e for e, _ in presence_vs_enum]:
        if named.lower() in pii:
            raise ValueError(f"PII column {named!r} cannot be used in a value-emitting check")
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
    texts = [c for c in string_cols if c.lower() not in pii and is_text(c)] if auto_text else [c for c in text_columns if c.lower() not in pii]
    entities = (
        [c for c in string_cols if c.lower() not in pii and c not in texts and 0 < st[c]["distinct"] <= max_distinct_for_entities]
        if entity_columns is None
        else [c for c in entity_columns if c.lower() not in pii]
    )

    columns = [profile_one(df, name, pii, stats=st) for name in cols]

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
            .groupBy(template_col(_clean(_q(t)), entity_values).alias("tpl"))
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
    near_texts = [t for t in texts if st[t]["avg"] > LONG_TEXT_AVG_LEN]
    group_cols = [_q(e) for e in entities] + [normalized_hash_col(_q(t)) for t in near_texts]
    near = 0
    if near_texts:
        near = (
            df.groupBy(*group_cols).count().where(F.col("count") >= 2).count()
        )

    df.unpersist()
    return Profile(
        row_count=total,
        entity_columns=entities,
        text_columns=texts,
        columns=columns,
        cross_column=cross_column,
        cross_row=CrossRow(
            key_duplicates_after_null_tokens=key_dups,
            templates=templates,
            reference_candidates=refs,
            near_duplicate_groups=near,
        ),
    )


def resolve_pii(config_path, explicit: list[str] | None,
                source_columns: list[str] | None = None) -> tuple[list, list | None]:
    """(pii items, free-text items) from the schema contract plus explicit PII names.

    The contract is read with `load_contract` (malformed -> ContractError, fail closed).
    PII groups are [name, *aliases] of sensitivity == "pii" columns; free text = columns with
    semantic_type free_text or sensitivity may_contain_pii (None = auto-detect, no contract).
    Default ["submitted_by"] only if there is no contract and no explicit names.
    With `source_columns` and a contract, every non-lineage source column matching no contract
    name/alias (case-insensitive) is also PII: bronze accepts extra columns with only a warning,
    and nobody has classified them yet, so their values must not reach a profile or an LLM.
    """
    from pathlib import Path

    from pipeline.silver.contracts import load_contract

    if not Path(config_path).exists():
        return (list(explicit) if explicit else ["submitted_by"]), None
    contract = load_contract(config_path)
    groups = [[c.name, *c.aliases] for c in contract.columns if c.sensitivity == "pii"]
    if source_columns is not None:
        known = {n.lower() for c in contract.columns for n in [c.name, *c.aliases]}
        groups += [n for n in sorted(source_columns) if not n.startswith("_") and n.lower() not in known]
    if not groups and not explicit:
        raise ValueError(f"{config_path} declares no pii columns; pass --pii explicitly")
    free = [
        [c.name, *c.aliases]
        for c in contract.columns
        if c.semantic_type == "free_text" or c.sensitivity == "may_contain_pii"
    ]
    return list(explicit or []) + groups, free


def main(argv: list[str] | None = None) -> None:
    from pipeline.common.settings import get_settings
    from pipeline.common.spark import get_spark

    ap = argparse.ArgumentParser(description="Print the deterministic profile of masked bronze.")
    ap.add_argument(
        "--pii", nargs="+", default=None,
        help="PII columns, in addition to config/agent/silver_schema.yml (default when no config: submitted_by)",
    )
    ap.add_argument("--source-table", default="bronze.tickets")
    ap.add_argument("--key", default=None)
    args = ap.parse_args(argv)
    settings = get_settings()
    spark = get_spark(settings, app="profiler")
    items, free_text = resolve_pii(settings.contract_path, args.pii,
                                   spark.table(args.source_table).columns)
    masked_bronze(spark, items, args.source_table, text_columns=free_text)
    print(f"masked PII columns: {sorted(_MASKED[VIEW])}", file=sys.stderr)
    print(profile(spark, key=args.key).model_dump_json(indent=2))


if __name__ == "__main__":
    main()
