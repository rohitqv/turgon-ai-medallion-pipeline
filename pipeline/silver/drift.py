"""Schema drift detection between a bronze file/table and the schema contract."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.silver.contracts import SchemaContract
from pipeline.silver.rule_types import RULE_TYPES, RuleContext, _is_null_token

PARSE_RATE_DROP_THRESHOLD = 0.10


@dataclass
class DriftReport:
    missing: list[str] = field(default_factory=list)  # required contract columns absent (after aliases)
    extra: list[str] = field(default_factory=list)  # file columns unknown to the contract (warn only)
    renamed: dict[str, str] = field(default_factory=dict)  # alias found in file -> contract name
    parse_rate_drops: dict[str, float] = field(default_factory=dict)  # column -> absolute drop vs baseline

    @property
    def has_blocking_drift(self) -> bool:
        return bool(self.missing)


def _parse_rate(df: DataFrame, col: str, ctype: str, formats: list[str]) -> float | None:
    """Share of non-null, non-null-token values that parse, via the silver rule type's own logic."""
    if ctype == "timestamp":
        rt = RULE_TYPES["parse_timestamp"]
        p = rt.params_model.model_validate({"formats": formats})
    else:
        rt = RULE_TYPES["parse_money"]
        p = rt.params_model.model_validate({})
    c = F.col(col)
    res = rt.column(c, p, RuleContext(run_date=date.today()), "flag")
    present = c.isNotNull() & ~_is_null_token(c)
    row = df.agg(
        F.count(F.when(present, 1)).alias("n"),
        F.count(F.when(present & res.value.isNotNull(), 1)).alias("ok"),
    ).first()
    return None if not row["n"] else row["ok"] / row["n"]


def check_drift(
    spark: SparkSession,
    bronze_df: DataFrame,
    contract: SchemaContract,
    baseline_parse_rates: dict[str, float] | None,
) -> DriftReport:
    file_cols = [c for c in bronze_df.columns if not c.startswith("_")]
    present = set(file_cols)
    report = DriftReport()
    known: set[str] = set()
    rename_to_name: dict[str, str] = {}
    for spec in contract.columns:
        known.add(spec.name)
        known.update(spec.aliases)
        if spec.name in present:
            continue
        alias = next((a for a in spec.aliases if a in present), None)
        if alias:
            report.renamed[alias] = spec.name
            rename_to_name[spec.name] = alias
        elif spec.required:
            report.missing.append(spec.name)
    report.extra = [c for c in file_cols if c not in known]

    if baseline_parse_rates:
        for spec in contract.columns:
            base = baseline_parse_rates.get(spec.name)
            if base is None or spec.semantic_type not in ("timestamp", "money"):
                continue
            actual = rename_to_name.get(spec.name, spec.name)
            if actual not in present:
                continue
            rate = _parse_rate(bronze_df, actual, spec.semantic_type, spec.formats)
            if rate is not None and base - rate > PARSE_RATE_DROP_THRESHOLD:
                report.parse_rate_drops[spec.name] = round(base - rate, 4)
    return report
