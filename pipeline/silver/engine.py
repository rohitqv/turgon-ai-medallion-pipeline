"""Generic silver engine: executes the YAML contract + rules over bronze. No domain knowledge here."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.common.db import write_tables_atomic
from pipeline.common.meta import ensure_meta_tables
from pipeline.common.settings import Settings
from pipeline.silver.contracts import ContractError, Rule, RuleSet, SchemaContract
from pipeline.silver.interface import ENGINE_COLUMNS, interface_path, load_gold_interface
from pipeline.silver.defaults import DEFAULT_RULES_BY_SEMANTIC_TYPE, rule_targets
from pipeline.silver.enrich import check_seeds, entity_values, join_enrichments, load_seeds
from pipeline.silver.incidents import resolve_incidents
from pipeline.silver.rule_types import RULE_TYPES, RuleContext, _is_null_token, marker_name, reason_name

__all__ = ["build_silver", "SilverResult", "CircuitBreakerTripped", "RowConservationError", "DEFAULT_RULES_BY_SEMANTIC_TYPE", "effective_rules"]

_SPARK_TYPES = {"string": "string", "timestamp": "timestamp", "double": "double", "int": "int"}
_HIDDEN_PREFIXES = ("_affected_", "_reason_")
_STAT = "_stat_"


@dataclass
class SilverResult:
    rows_in: int
    rows_out: int
    rows_quarantined: int
    rule_counts: dict[str, int] = field(default_factory=dict)
    parse_rates: dict[str, float] = field(default_factory=dict)
    unmapped_rates: dict[str, float] = field(default_factory=dict)


class CircuitBreakerTripped(Exception):
    def __init__(self, message: str, result: SilverResult | None = None):
        super().__init__(message)
        self.result = result


class RowConservationError(Exception):
    """rows_out + rows_quarantined != rows_in: a rule lost or duplicated rows."""


_CONVERTING = {"parse_timestamp", "parse_money", "parse_number"}


def _converter(rule: Rule) -> Rule:
    """nullify copy of a flag/quarantine parse rule: those actions keep the raw string, which the final
    contract cast would otherwise null silently (e.g. every non-ISO date), so convert right after it."""
    return rule.model_copy(update={"id": f"{rule.id}.convert", "action": "nullify", "flag": None})


def effective_rules(contract: SchemaContract, ruleset: RuleSet) -> list[Rule]:
    """Defaults (contract column order) minus those replaced by an explicit rule, then explicit rules in
    file order. An explicit flag/quarantine parse rule is followed by its nullify converter."""
    replaced = {(r.type, c) for r in ruleset.rules for c in rule_targets(r)}
    out: list[Rule] = []
    for spec in contract.columns:
        for make in DEFAULT_RULES_BY_SEMANTIC_TYPE.get(spec.semantic_type, []):
            rule = make(spec)
            if rule.type == "key" and spec.name != contract.key:
                continue  # only the contract key is quarantined when missing
            if (rule.type, spec.name) not in replaced:
                out.append(rule)
    for rule in ruleset.rules:
        out.append(rule)
        if rule.type in _CONVERTING and rule.action in ("flag", "quarantine"):
            out.append(_converter(rule))
    return out


def resolve_aliases(df: DataFrame, contract: SchemaContract) -> DataFrame:
    """Project onto contract column names. When files merged with mergeSchema carry both the
    canonical name and an alias (older files `status`, newer `state`), each row takes the first
    non-null of canonical, then aliases in contract order, so no file's values are lost."""
    resolved, keep = {}, []
    for spec in contract.columns:
        present = [n for n in [spec.name, *spec.aliases] if n in df.columns]
        if present and present != [spec.name]:
            cols = [F.col(f"`{n}`") for n in present]
            resolved[spec.name] = cols[0] if len(cols) == 1 else F.coalesce(*cols)
        keep.append(spec.name)
    if resolved:
        df = df.withColumns(resolved)
    known = set(keep)
    df = df.select(*[c for c in df.columns if c in known or c.startswith("_")])
    missing = {n: F.lit(None).cast("string") for n in keep if n not in df.columns}
    return df.withColumns(missing) if missing else df


_resolve_aliases = resolve_aliases  # back-compat name


def _quarantine_part(df: DataFrame, rule: Rule, aff) -> DataFrame:
    reason = F.coalesce(F.col(reason_name(rule.id)), F.lit(rule.flag or "quarantined"))
    q = df.where(aff).withColumns({"_rule_id": F.lit(rule.id), "_reason": reason})
    return q.drop(*[c for c in q.columns if (c.startswith(_HIDDEN_PREFIXES) and c != "_reason") or c == "_rule_aff"])


def _stringify(df: DataFrame, run_id: str) -> DataFrame:
    """Quarantine rows keep every column as STRING so parts from different rules union cleanly."""
    cols = [
        (F.col(c) if c == "_rules_applied" else F.col(c).cast("string")).alias(c)
        for c in df.columns
        if not c.startswith(_STAT) and c not in ("_run_id", "_corrupt_record")
    ]
    return df.select(*cols).withColumn("_run_id", F.lit(run_id))


def _lineage(df: DataFrame, run_id: str, keep: list[str]) -> DataFrame:
    df = df.withColumn("_bronze_row_hash", F.col("_row_hash")).withColumn("_run_id", F.lit(run_id))
    # file + row identify one record; the content hash alone is shared by identical duplicates
    return df.select(*keep, "_rules_applied", "_bronze_row_hash", "_source_file", "_source_row", "_run_id")


def _stat_columns(df: DataFrame, rule: Rule, ctx: RuleContext) -> dict:
    """Per-column inputs for parse rates, taken from the parse rule itself (pre-rule values)."""
    rt = RULE_TYPES[rule.type]
    if rule.type not in ("parse_timestamp", "parse_money") or not hasattr(rt, "column"):
        return {}
    p = rt.params_model.model_validate(rule.params)
    out = {}
    for name in rule.columns:
        c = F.col(name)
        res = rt.column(c, p, ctx, rule.action)
        bad = F.lit(False)
        for cond, label in res.flags:
            if label == "unparseable":
                bad = bad | F.coalesce(cond, F.lit(False))
        out[f"{_STAT}prs_{name}"] = c.isNotNull() & ~_is_null_token(c)
        out[f"{_STAT}unp_{name}"] = bad
    return out


def _rates(main: DataFrame) -> tuple[dict, dict]:
    cols = main.columns
    parse_cols = [c[len(_STAT + "prs_"):] for c in cols if c.startswith(_STAT + "prs_")]
    unm_cols = [c[len(_STAT + "unm_"):] for c in cols if c.startswith(_STAT + "unm_")]
    aggs = []
    for c in parse_cols:
        aggs += [F.count(F.when(F.col(f"{_STAT}prs_{c}"), 1)).alias(f"p_{c}"), F.count(F.when(F.col(f"{_STAT}unp_{c}"), 1)).alias(f"b_{c}")]
    for c in unm_cols:
        aggs += [F.count(F.when(F.col(f"{_STAT}nn_{c}"), 1)).alias(f"n_{c}"), F.count(F.when(F.col(f"{_STAT}unm_{c}"), 1)).alias(f"u_{c}")]
    row = main.agg(*aggs).first().asDict() if aggs else {}
    parse = {c: (1 - row[f"b_{c}"] / row[f"p_{c}"] if row[f"p_{c}"] else 1.0) for c in parse_cols}
    unm = {c: (row[f"u_{c}"] / row[f"n_{c}"] if row[f"n_{c}"] else 0.0) for c in unm_cols}
    return parse, unm


def build_silver(
    spark: SparkSession,
    contract: SchemaContract,
    rules: RuleSet,
    seeds_dir: Path,
    run_id: str,
    run_date: date,
    quarantine_fail_rate: float,
    settings: Settings,
) -> SilverResult:
    bronze_t, silver_t = f"bronze.{contract.source}", f"silver.{contract.source}"
    quarantine_t = f"{silver_t}_quarantine"
    all_rules = effective_rules(contract, rules)
    seeds = load_seeds(spark, seeds_dir)
    check_seeds(seeds, all_rules, contract, seeds_dir)

    bronze = spark.table(bronze_t)
    rows_in = bronze.count()
    df = resolve_aliases(bronze, contract)
    ev = entity_values(df, contract)
    ctx = RuleContext(run_date=run_date, entity_values=ev, seeds=seeds)
    df = join_enrichments(df, contract, seeds, ev)
    df = df.withColumn("_rules_applied", F.array().cast("array<string>"))

    parts: list[DataFrame] = []
    for rule in all_rules:
        pre = _stat_columns(df, rule, ctx)
        if rule.type == "enum_map":
            pre[f"{_STAT}nn_{rule.columns[0]}"] = F.col(rule.columns[0]).isNotNull()
        df = df.withColumns(pre) if pre else df
        out = RULE_TYPES[rule.type].apply(df, rule, ctx)
        aff = F.coalesce(out.affected, F.lit(False))
        empty = F.array().cast("array<string>")
        cols = {
            "_rules_applied": F.concat(F.col("_rules_applied"), F.when(aff, F.array(F.lit(rule.id))).otherwise(empty)),
            "_rule_aff": aff,
        }
        if rule.type == "enum_map":
            cols[f"{_STAT}unm_{rule.columns[0]}"] = F.col(reason_name(rule.id)).isNotNull()
        # single materialization per rule (also truncates the plan: long rule chains are very heavy to plan);
        # the quarantine split reads from this one checkpoint so every row lands on exactly one side
        df = out.df.withColumns(cols).localCheckpoint()
        if rule.action == "quarantine":
            parts.append(_stringify(_quarantine_part(df, rule, F.col("_rule_aff")), run_id).localCheckpoint())
            df = df.where(~F.col("_rule_aff"))
        df = df.drop(marker_name(rule.id), reason_name(rule.id), "_rule_aff")
    main = df.drop(*[c for c in df.columns if c.startswith(_HIDDEN_PREFIXES)])

    parse_rates, unmapped_rates = _rates(main)

    if contract.incidents:
        main = resolve_incidents(main, contract.key, contract.incidents)
    main = main.drop(*[c for c in main.columns if c.startswith(_STAT)])
    typed = main.withColumns({c.name: F.col(c.name).cast(_SPARK_TYPES[c.type]) for c in contract.columns})
    contract_cols = [c.name for c in contract.columns]
    extra = [c for c in typed.columns if not c.startswith("_") and c not in contract_cols]
    silver_df = _lineage(typed, run_id, contract_cols + extra)

    if parts:
        q_df = parts[0]
        for p in parts[1:]:
            q_df = q_df.unionByName(p, allowMissingColumns=True)
    else:
        q_df = _stringify(main.limit(0), run_id).withColumns({"_rule_id": F.lit(None).cast("string"), "_reason": F.lit(None).cast("string")})
    q_df = q_df.withColumn("_bronze_row_hash", F.col("_row_hash")).drop("_row_hash").localCheckpoint()

    rows_out, rows_q = silver_df.count(), q_df.count()
    counts = {r.id: 0 for r in all_rules}
    both = silver_df.select("_rules_applied").unionByName(q_df.select("_rules_applied"))
    for r in both.select(F.explode("_rules_applied").alias("id")).groupBy("id").count().collect():
        counts[r["id"]] = r["count"]
    result = SilverResult(rows_in, rows_out, rows_q, counts, parse_rates, unmapped_rates)

    if rows_out + rows_q != rows_in:
        raise RowConservationError(
            f"row conservation violated: {rows_in} in, {rows_out} out + {rows_q} quarantined (a rule lost or duplicated rows)"
        )
    if rows_in and rows_q / rows_in > quarantine_fail_rate:
        raise CircuitBreakerTripped(
            f"quarantine rate {rows_q / rows_in:.3f} exceeds {quarantine_fail_rate:.3f} ({rows_q}/{rows_in})", result
        )

    comments = {c.name: c.description for c in contract.columns if c.description}
    write_tables_atomic(
        spark, settings, "silver",
        {contract.source: silver_df, f"{contract.source}_quarantine": q_df},
        comments={contract.source: comments},
        column_grants={contract.source: {"dbt_proposal": proposal_columns(
            contract, silver_df.columns, _interface_names(settings, contract.source))}},
    )
    _write_tags(spark, contract, silver_t)
    return result


def _interface_names(settings: Settings, source: str) -> set[str]:
    """Columns gold's silver interface declares for `silver.<source>`; none if it declares none."""
    try:
        return {r.name for r in load_gold_interface(interface_path(settings), source)}
    except ContractError:
        return set()  # fail closed: no interface, no interface grants


def proposal_columns(contract: SchemaContract, columns: list[str], interface: set[str]) -> list[str]:
    """Allow-list of the silver columns the gold-proposal role may read (fail closed): contract
    columns not tagged `sensitivity: pii`, gold's declared silver interface (rule flags, enrichment)
    minus PII, and the engine's lineage columns. Any other column (drift pass-through, undeclared
    rule output) may hold PII and gets no grant; quarantine gets no grant at all."""
    pii = {n.lower() for c in contract.columns if c.sensitivity == "pii" for n in [c.name, *c.aliases]}
    allowed = {c.name for c in contract.columns} | set(interface) | set(ENGINE_COLUMNS)
    return [c for c in columns if c in allowed and c.lower() not in pii]


def _write_tags(spark: SparkSession, contract: SchemaContract, table: str) -> None:
    ensure_meta_tables(spark)
    spark.sql("DELETE FROM meta.column_tags WHERE table_name = '" + table.replace("'", "''") + "'")
    rows = [(table, c.name, c.semantic_type, c.sensitivity, contract.version) for c in contract.columns]
    spark.createDataFrame(
        rows, "table_name STRING, column_name STRING, semantic_type STRING, sensitivity STRING, contract_version INT"
    ).write.format("delta").mode("append").saveAsTable("meta.column_tags")
