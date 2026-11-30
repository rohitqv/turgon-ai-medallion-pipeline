"""Seed loading and enrichment joins (driven entirely by the contract's EnrichmentSpecs)."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.silver.contracts import EnrichmentSpec, Rule, SchemaContract
from pipeline.common.text import normalized_hash_col, template_col

ENRICHMENT_STATUS = "enrichment_status"


class SeedMissingError(ValueError):
    pass


def load_seeds(spark: SparkSession, seeds_dir: Path) -> dict[str, DataFrame]:
    """Every existing `<name>.csv` under seeds_dir as an all-STRING DataFrame."""
    seeds: dict[str, DataFrame] = {}
    for path in sorted(Path(seeds_dir).glob("*.csv")):
        seeds[path.stem] = spark.read.csv(
            str(path), header=True, inferSchema=False, multiLine=True, escape='"', quote='"'
        )
    return seeds


def check_seeds(seeds: dict[str, DataFrame], rules: list[Rule], contract: SchemaContract, seeds_dir: Path) -> None:
    wanted = {e.seed: "enrichment" for e in contract.enrichments}
    wanted.update({r.params["seed"]: f"rule {r.id}" for r in rules if isinstance(r.params.get("seed"), str)})
    for name, who in wanted.items():
        if name not in seeds:
            raise SeedMissingError(f"seed {name!r} (needed by {who}) not found: expected {Path(seeds_dir) / (name + '.csv')}")


def entity_values(df: DataFrame, contract: SchemaContract, max_distinct: int = 50) -> dict[str, list[str]]:
    cols = [c.name for c in contract.columns if c.semantic_type in ("enum", "org_name", "location") and c.name in df.columns]
    if not cols:
        return {}
    counts = df.agg(*[F.countDistinct(c).alias(c) for c in cols]).first().asDict()
    out: dict[str, list[str]] = {}
    for c in cols:
        if 0 < counts[c] <= max_distinct:
            out[c] = sorted(r[0] for r in df.select(c).where(F.col(c).isNotNull()).distinct().collect())
    return out


def _key_expr(spec: EnrichmentSpec, ev: dict[str, list[str]]):
    src = F.col(spec.source_column)
    if spec.key_kind == "normalized_hash":
        return normalized_hash_col(src)
    return F.sha2(template_col(src, ev), 256)


def join_enrichments(df: DataFrame, contract: SchemaContract, seeds: dict[str, DataFrame], ev: dict[str, list[str]]) -> DataFrame:
    """Left-join each seed; unmatched rows get NULL enrichment columns and status 'pending'."""
    if not contract.enrichments:
        return df
    matched = []
    for i, spec in enumerate(contract.enrichments):
        if spec.source_column not in df.columns:
            raise ValueError(f"enrichment {spec.seed!r}: source column {spec.source_column!r} is not available before rules run")
        k, m = f"_en_key{i}", f"_en_hit{i}"
        seed = seeds[spec.seed].select(F.col(spec.seed_key).alias(k), *[F.col(c) for c in spec.columns])
        dups = seed.groupBy(k).agg(F.countDistinct(F.struct(*spec.columns)).alias("_n")).where("_n > 1")
        if dups.limit(1).count():
            keys = sorted(str(r[k]) for r in dups.limit(10).collect())
            raise ValueError(f"enrichment seed {spec.seed!r} has conflicting rows for key(s) {keys} in column {spec.seed_key!r}")
        seed = seed.dropDuplicates([k]).withColumn(m, F.lit(True))
        df = df.withColumn(k + "_row", _key_expr(spec, ev))
        df = df.join(F.broadcast(seed), F.col(k + "_row") == F.col(k), "left").drop(k, k + "_row")
        matched.append(F.col(m))
    complete = matched[0].isNotNull()
    for m in matched[1:]:
        complete = complete & m.isNotNull()
    df = df.withColumn(ENRICHMENT_STATUS, F.when(complete, "complete").otherwise("pending"))
    return df.drop(*[f"_en_hit{i}" for i in range(len(matched))])
