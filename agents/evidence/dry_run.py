"""Dry runs of silver rules and casts on the masked `bronze_agent` view.

Deterministic, read-only. The same functions back the `test_cast` / `test_rule` agent tools and
the code validators of the schema and DQ agents (and the eval harness), so the numbers the model
sees while drafting are the numbers its proposal is judged by. Unlike the tools, these raise:
ToolGuardError / ContractError for invalid input, CannotDryRun for rules reading enrichment outputs.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from agents.evidence.errors import ToolGuardError
from agents.evidence.profiler import bronze_view
from pipeline.silver.contracts import _REF_PARAMS, Rule, SchemaContract, _check_output_names, _referenced, validate_rule
from pipeline.silver.engine import resolve_aliases
from pipeline.silver.enrich import load_seeds
from pipeline.silver.rule_types import RULE_TYPES, RuleContext, is_null_token, reason_name

EXAMPLES = 10
CAST_TYPES = ("timestamp", "double", "int")


def _examples(df: DataFrame, affected, cols: list[str], reason: str | None) -> list[dict]:
    """Up to EXAMPLES affected rows: raw input values (`_raw_<col>`) plus the rule's reason."""
    sel = [F.col(f"_raw_{c}").alias(c) for c in cols]
    if reason and reason in df.columns:
        sel.append(F.col(reason).alias("reason"))
    rows = df.where(F.coalesce(affected, F.lit(False))).select(*sel).limit(EXAMPLES).collect()
    return [r.asDict() for r in rows]


def _apply_rule(rule: Rule, ctx: RuleContext, df: DataFrame, cols: list[str]) -> tuple[int, int, list[dict]]:
    raw = df.withColumns({f"_raw_{c}": F.col(c) for c in cols})
    out = RULE_TYPES[rule.type].apply(raw, rule, ctx)
    out_df = out.df.cache()
    try:
        affected = out_df.where(F.coalesce(out.affected, F.lit(False))).count()
        total = out_df.count()
        ex = _examples(out_df, out.affected, cols, reason_name(rule.id))
    finally:
        out_df.unpersist()
    return affected, total, ex


@dataclass
class CastStats:
    rule_type: str
    total: int
    considered: int
    ok: int
    failed: int
    rate: float
    examples: list[dict]


def cast_stats(df: DataFrame, column: str, target_type: str, formats: list[str]) -> CastStats:
    """Success of casting `column` of `df` to `target_type` via the silver rule types. Shared by the
    `test_cast` tool and by code validators (no text parsing). Raises ToolGuardError on bad input."""
    if target_type not in CAST_TYPES:
        raise ToolGuardError(f"target_type must be one of {list(CAST_TYPES)}, got {target_type!r}")
    if column not in df.columns:
        raise ToolGuardError(f"unknown column {column!r}; columns: {df.columns}")
    if target_type == "timestamp":
        if not formats:
            raise ToolGuardError("timestamp cast needs at least one format")
        rtype, params = "parse_timestamp", {"formats": list(formats)}
    elif target_type == "int":
        rtype, params = "parse_number", {"integer": True}
    elif list(formats) == ["money"]:
        rtype, params = "parse_money", {"allow_negative": True}
    else:
        rtype, params = "parse_number", {}
    rule = Rule(id="cast_test", type=rtype, columns=[column], params=params, action="flag",
                why="cast test", proposed_by="agent:test_cast")
    ctx = RuleContext(run_date=datetime.now(timezone.utc).date())
    considered = df.where(F.col(f"`{column}`").isNotNull() & ~is_null_token(F.col(f"`{column}`"))).count()
    failed, total, ex = _apply_rule(rule, ctx, df, [column])
    ok = considered - failed
    rate = round(ok / considered, 4) if considered else 0.0
    return CastStats(rtype, total, considered, ok, failed, rate, ex)


class CannotDryRun(Exception):
    """The rule is valid but reads columns that bronze_agent does not have (enrichment outputs)."""

    def __init__(self, columns: list[str]):
        super().__init__(f"cannot dry-run: columns {columns} are not in bronze_agent")
        self.columns = columns


@dataclass
class RuleStats:
    rule_id: str
    affected: int
    total: int
    examples: list[dict]

    @property
    def rate(self) -> float:
        return round(self.affected / self.total, 4) if self.total else 0.0


def _prepare_rule(spark: SparkSession, contract: SchemaContract | None, rule: Rule,
                  seeds_dir: Path | None) -> tuple[DataFrame, list[str], RuleContext]:
    """Validate `rule` against the masked view and return (view df, columns it reads, context)."""
    if contract is not None:
        _check_output_names(contract)  # load_rules-level contract checks
    df = bronze_view(spark)
    if contract is None:
        available = set(df.columns)
    else:
        df = resolve_aliases(df, contract)
        available = {c.name for c in contract.columns} | {c for e in contract.enrichments for c in e.columns}
    validate_rule(rule, contract, available)
    df = _lineage_standins(df, rule)
    cols = list(dict.fromkeys([*rule.columns, *_referenced(rule.params)]))
    absent = [c for c in cols if c not in df.columns]
    if absent:
        raise CannotDryRun(absent)
    seeds = {}
    seed = rule.params.get("seed")
    if isinstance(seed, str):
        if seeds_dir is not None:
            sdir = seeds_dir
        else:
            from pipeline.common.settings import get_settings

            sdir = get_settings().seeds_dir
        seeds = load_seeds(spark, sdir)
        if seed not in seeds:
            raise ToolGuardError(f"seed {seed!r} not found in {sdir}")
    ctx = RuleContext(run_date=datetime.now(timezone.utc).date(), entity_values={}, seeds=seeds)
    return df, cols, ctx


def _lineage_standins(df: DataFrame, rule: Rule) -> DataFrame:
    """The masked view drops lineage (`_*`) columns, yet cross-row rule types read them: dedup and
    corroborate break ties on `_row_hash`, and dedup's `order_by` defaults to `_ingested_at`. Add
    stand-ins so those rules can still be dry-run: `_row_hash` hashes the masked row, any other
    lineage column a param names is NULL. Affected counts do not depend on which duplicate wins,
    and every stand-in is derived from the masked view, so the agent learns nothing new."""
    add: dict[str, Column] = {}
    if "_row_hash" not in df.columns:
        add["_row_hash"] = F.sha2(F.to_json(F.struct(*[F.col(f"`{c}`") for c in df.columns])), 256)
    params = RULE_TYPES[rule.type].params_model.model_validate(rule.params).model_dump() \
        if rule.type in RULE_TYPES else rule.params  # with defaults, e.g. dedup's order_by
    for key, value in params.items():
        if key not in _REF_PARAMS:
            continue
        for name in [value] if isinstance(value, str) else value if isinstance(value, list) else []:
            if isinstance(name, str) and name.startswith("_") and name not in df.columns and name not in add:
                add[name] = F.lit(None).cast("string")
    return df.withColumns(add) if add else df


def rule_stats(spark: SparkSession, contract: SchemaContract | None, rule: Rule,
               seeds_dir: Path | None = None) -> RuleStats:
    """Dry-run ONE rule on the masked `bronze_agent` view (no default rules). Shared by the `test_rule`
    tool and by code validators (no text parsing). Raises ContractError / ToolGuardError on invalid
    rules and CannotDryRun for rules reading enrichment outputs."""
    df, cols, ctx = _prepare_rule(spark, contract, rule, seeds_dir)
    affected, total, ex = _apply_rule(rule, ctx, df, cols)
    return RuleStats(rule.id, affected, total, ex)


def rule_affected_ids(spark: SparkSession, contract: SchemaContract | None, rule: Rule, id_column: str,
                      seeds_dir: Path | None = None) -> set[str]:
    """Values of `id_column` for the rows ONE rule affects on the view (same dry-run as `rule_stats`).
    Used by the evaluation harness to compare a rule's footprint with planted rows."""
    df, cols, ctx = _prepare_rule(spark, contract, rule, seeds_dir)
    raw = df.withColumns({f"_raw_{c}": F.col(c) for c in cols})
    out = RULE_TYPES[rule.type].apply(raw, rule, ctx)
    rows = out.df.where(F.coalesce(out.affected, F.lit(False))).select(F.col(id_column).cast("string")).collect()
    return {r[0] for r in rows}

