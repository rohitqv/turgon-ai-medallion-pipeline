"""Cross-row rule types: dedup, reference_extract, corroborate, candidate_duplicates."""

from __future__ import annotations

from typing import Literal

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from pipeline.silver.contracts import Rule
from pipeline.silver.rule_types import RuleContext, RuleOutput, StrictParams, emit, register
from pipeline.common.text import normalize_text_col


class DedupParams(StrictParams):
    key: str
    order_by: list[str] = ["created_at", "_ingested_at"]
    completeness_columns: list[str] | None = None


@register("dedup")
class Dedup:
    """Keep first per key: fewest nulls over non-underscore columns, then order_by desc, then _row_hash.

    Completeness counts nulls over `completeness_columns`, default: non-underscore columns excluding
    `*_flag` (so engine-added flags do not make a row look more complete).

    Rows with a null key never group together. Losers get flag `duplicate_of:<winner _row_hash>`
    (prefix = rule.flag or "duplicate_of") in `<key>_flag`.
    """

    params_model = DedupParams

    def apply(self, df: DataFrame, rule: Rule, ctx: RuleContext) -> RuleOutput:
        p = self.params_model.model_validate(rule.params)
        nulls = F.lit(0)
        counted = p.completeness_columns
        if counted is None:
            counted = [n for n in df.columns if not n.startswith("_") and not n.endswith("_flag")]
        for name in counted:
            nulls = nulls + F.col(name).isNull().cast("int")
        part = F.coalesce(F.col(p.key).cast("string"), F.concat(F.lit("\0null:"), F.col("_row_hash")))
        order = [F.col("_dd_nulls").asc()] + [F.col(c).desc_nulls_last() for c in p.order_by] + [F.col("_row_hash")]
        w = Window.partitionBy("_dd_part").orderBy(*order)
        wf = w.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
        df = df.withColumns({"_dd_nulls": nulls, "_dd_part": part})
        df = df.withColumns({"_dd_rn": F.row_number().over(w), "_dd_winner": F.first("_row_hash").over(wf)})
        loser = F.col("_dd_rn") > 1
        label = F.concat(F.lit(f"{rule.flag or 'duplicate_of'}:"), F.col("_dd_winner"))
        out = emit(df, rule, touched=loser, flags=[(f"{p.key}_flag", loser, label)])
        return RuleOutput(out.df.drop("_dd_nulls", "_dd_part", "_dd_rn", "_dd_winner"), out.affected)


class ReferenceExtractParams(StrictParams):
    source_column: str
    regex: str
    output_column: str
    key_column: str
    prefix: str = ""


@register("reference_extract")
class ReferenceExtract:
    """Capture group 1 of regex in source_column, stored as prefix+capture in output_column (always written).

    Dangling (capture not among key_column values) -> flag in `<source_column>_flag`; affected = dangling.
    """

    params_model = ReferenceExtractParams

    def apply(self, df: DataFrame, rule: Rule, ctx: RuleContext) -> RuleOutput:
        p = self.params_model.model_validate(rule.params)
        cap = F.regexp_extract(F.col(p.source_column).cast("string"), p.regex, 1)
        ref = F.when(cap != "", F.concat(F.lit(p.prefix), cap))
        keys = df.select(F.col(p.key_column).cast("string").alias("_rx_key")).where(F.col("_rx_key").isNotNull())
        keys = keys.distinct().withColumn("_rx_found", F.lit(True))
        df = df.withColumn("_rx_ref", ref).join(keys, F.col("_rx_ref") == F.col("_rx_key"), "left")
        dangling = F.col("_rx_ref").isNotNull() & F.col("_rx_found").isNull()
        out = emit(
            df, rule, touched=dangling,
            flags=[(f"{p.source_column}_flag", dangling, rule.flag or "dangling_reference")],
            values={p.output_column: F.col("_rx_ref")},
        )
        return RuleOutput(out.df.drop("_rx_ref", "_rx_key", "_rx_found"), out.affected)


class Signal(StrictParams):
    kind: Literal["equal", "within_hours", "jaccard_at_least"]
    column: str
    value: float | None = None


class CorroborateParams(StrictParams):
    reference_column: str
    key_column: str
    signals: list[Signal]
    confirmed_min: int
    plausible_min: int
    output_column: str


def _tokens(c: Column) -> Column:
    return F.filter(F.split(normalize_text_col(c), r"\W+"), lambda t: t != "")


def _signal_met(s: Signal, own: Column, other: Column) -> Column:
    if s.kind == "equal":
        met = normalize_text_col(own) == normalize_text_col(other)
    elif s.kind == "within_hours":
        met = F.abs(own.cast("timestamp").cast("long") - other.cast("timestamp").cast("long")) <= s.value * 3600
    else:
        a, b = _tokens(own), _tokens(other)
        union = F.size(F.array_union(a, b))
        met = (union > 0) & (F.size(F.array_intersect(a, b)) / union >= s.value)
    return F.coalesce(met, F.lit(False))


@register("corroborate")
class Corroborate:
    """Self-join reference_column -> key_column; tier from number of signals met (output_column always written).

    NULL reference -> NULL tier; unresolvable reference -> score 0. affected = reference is non-null.
    """

    params_model = CorroborateParams

    def apply(self, df: DataFrame, rule: Rule, ctx: RuleContext) -> RuleOutput:
        p = self.params_model.model_validate(rule.params)
        other = df.select(
            F.col(p.key_column).cast("string").alias("_co_key"),
            F.col("_row_hash").alias("_co_hash"),
            *[F.col(s.column).alias(f"_co_s{i}") for i, s in enumerate(p.signals)],
        ).where(F.col("_co_key").isNotNull())
        # repeated keys (e.g. dedup losers still present): deterministically take the lowest _row_hash
        other = other.withColumn(
            "_co_rn", F.row_number().over(Window.partitionBy("_co_key").orderBy("_co_hash"))
        ).where("_co_rn = 1").drop("_co_rn", "_co_hash")
        ref = F.col(p.reference_column)
        df = df.join(other, ref.cast("string") == F.col("_co_key"), "left")
        score = F.lit(0)
        for i, s in enumerate(p.signals):
            score = score + _signal_met(s, F.col(s.column), F.col(f"_co_s{i}")).cast("int")
        tier = (
            F.when(ref.isNull(), None)
            .when(score >= p.confirmed_min, "confirmed")
            .when(score >= p.plausible_min, "plausible")
            .otherwise("unsupported")
        )
        out = emit(df, rule, touched=ref.isNotNull(), values={p.output_column: tier},
                   reason=F.concat(F.lit("corroboration:"), tier))
        return RuleOutput(out.df.drop("_co_key", *[f"_co_s{i}" for i in range(len(p.signals))]), out.affected)


class CandidateDuplicatesParams(StrictParams):
    keys: list[str]
    time_column: str
    window_hours: int
    output_column: str


@register("candidate_duplicates")
class CandidateDuplicates:
    """Group id = sha2(normalized keys + cluster start) for >=2 rows sharing keys within window_hours.

    Clusters chain: a row joins the cluster when within window of the previous row (by time). Rows with a
    null key or time get NULL. affected = row is in a group.

    Groups are chains: each consecutive pair (by time) is within window_hours, so a group can span longer
    than the window. Group id = sha2(keys + chain start) and is stable for a fixed input. Candidates are only
    flagged, never merged.
    """

    params_model = CandidateDuplicatesParams

    def apply(self, df: DataFrame, rule: Rule, ctx: RuleContext) -> RuleOutput:
        p = self.params_model.model_validate(rule.params)
        t = F.col(p.time_column).cast("timestamp").cast("long")
        norm = [normalize_text_col(F.col(k)) for k in p.keys]
        usable = t.isNotNull()
        for n in norm:
            usable = usable & n.isNotNull()
        df = df.withColumns({"_cd_t": t, "_cd_ok": usable})
        for i, n in enumerate(norm):
            df = df.withColumn(f"_cd_k{i}", F.when(F.col("_cd_ok"), n))
        kcols = [f"_cd_k{i}" for i in range(len(norm))]
        w1 = Window.partitionBy(*kcols).orderBy("_cd_t")
        prev = F.lag("_cd_t").over(w1)
        new = (prev.isNull() | (F.col("_cd_t") - prev > p.window_hours * 3600)).cast("int")
        df = df.withColumn("_cd_n", F.sum(new).over(w1.rowsBetween(Window.unboundedPreceding, 0)))
        w2 = Window.partitionBy(*kcols, "_cd_n")
        df = df.withColumns({"_cd_size": F.count(F.lit(1)).over(w2), "_cd_start": F.min("_cd_t").over(w2)})
        gid = F.sha2(F.concat_ws("|", *[F.col(k) for k in kcols], F.col("_cd_start").cast("string")), 256)
        group = F.when(F.col("_cd_ok") & (F.col("_cd_size") >= 2), gid)
        out = emit(df, rule, touched=group.isNotNull(), values={p.output_column: group},
                   reason="candidate_duplicate")
        return RuleOutput(out.df.drop("_cd_t", "_cd_ok", *kcols, "_cd_n", "_cd_size", "_cd_start"), out.affected)
