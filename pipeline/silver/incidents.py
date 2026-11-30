"""Incident resolution: follow confirmed references to a root key (generic, contract-driven)."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.silver.contracts import IncidentSpec

MAX_HOPS = 10
CYCLE_FLAG = "duplicate_chain_cycle"


def resolve_incidents(df: DataFrame, key: str, spec: IncidentSpec) -> DataFrame:
    """Add `spec.output_column` = root of the confirmed-reference chain (else own key).

    A chain that does not terminate within MAX_HOPS (cycle or too long) resolves to the row's own
    key and sets `<output_column>_flag` = duplicate_chain_cycle.
    """
    out, flag = spec.output_column, f"{spec.output_column}_flag"
    k = F.col(key).cast("string")
    confirmed = F.col(spec.tier_column) == spec.confirmed_value
    parent = F.when(confirmed & F.col(spec.reference_column).isNotNull(), F.col(spec.reference_column).cast("string"))
    par = (
        df.select(k.alias("_in_k"), parent.alias("_in_p")).where(F.col("_in_k").isNotNull())
        .groupBy("_in_k").agg(F.min("_in_p").alias("_in_p"))
    )
    nodes = par.select(F.col("_in_k").alias("_in_start"), F.col("_in_k").alias("_in_cur"))
    for _ in range(MAX_HOPS):
        nodes = (
            nodes.join(par, F.col("_in_cur") == F.col("_in_k"), "left")
            .select("_in_start", F.coalesce(F.col("_in_p"), F.col("_in_cur")).alias("_in_cur"))
        )
    unresolved = (
        nodes.join(par, F.col("_in_cur") == F.col("_in_k"), "left")
        .select("_in_start", F.col("_in_cur"), F.col("_in_p").isNotNull().alias("_in_cycle"))
    )
    df = df.join(F.broadcast(unresolved), k == F.col("_in_start"), "left")
    cyc = F.coalesce(F.col("_in_cycle"), F.lit(False))
    root = F.when(cyc, k).otherwise(F.coalesce(F.col("_in_cur"), k))
    return df.withColumns({out: root, flag: F.when(cyc, F.lit(CYCLE_FLAG))}).drop("_in_start", "_in_cur", "_in_cycle")
