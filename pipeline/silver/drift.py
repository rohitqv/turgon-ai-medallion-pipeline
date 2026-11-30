"""Schema drift detection between a bronze file/table and the schema contract."""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.bronze.ingest import read_strings
from pipeline.common.settings import get_settings
from pipeline.silver.contracts import ContractError, SchemaContract, load_contract
from pipeline.silver.rule_types import RULE_TYPES, RuleContext, _is_null_token
from pipeline.common.spark import LazySpark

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


def baseline_parse_rates(spark: SparkSession, df: DataFrame, contract: SchemaContract) -> dict[str, float]:
    """Parse rate per timestamp/money contract column present in `df` (a known-good file as baseline)."""
    present = {c for c in df.columns if not c.startswith("_")}
    out: dict[str, float] = {}
    for spec in contract.columns:
        if spec.semantic_type in ("timestamp", "money") and spec.name in present:
            rate = _parse_rate(df, spec.name, spec.semantic_type, spec.formats)
            if rate is not None:
                out[spec.name] = rate
    return out


def _main(argv: list[str] | None = None) -> int:
    """Read-only CLI: header/parse-rate drift of a candidate CSV vs the approved contract."""
    ap = argparse.ArgumentParser(prog="pipeline.silver.drift")
    ap.add_argument("--file", required=True, help="candidate CSV")
    ap.add_argument("--contract", help="contract YAML (default: config/silver_schema.yml)")
    ap.add_argument("--baseline", help="known-good CSV whose parse rates are the baseline (optional)")
    args = ap.parse_args(argv)

    for label, f in (("--file", args.file), ("--baseline", args.baseline)):
        if f and not Path(f).is_file():
            print(f"{label}: no such file: {f}", file=sys.stderr)
            return 1
    settings = get_settings()
    contract_path = Path(args.contract) if args.contract else settings.config_dir / "silver_schema.yml"
    if not contract_path.exists():
        print(
            "no approved contract at config/silver_schema.yml — run the schema agent and approve its proposal first",
            file=sys.stderr,
        )
        return 1
    try:
        contract = load_contract(contract_path)
        spark = LazySpark(settings, "drift_cli")
        baseline = None
        if args.baseline:
            baseline = baseline_parse_rates(spark, read_strings(spark, Path(args.baseline)), contract)
        report = check_drift(spark, read_strings(spark, Path(args.file)), contract, baseline)
    except (ContractError, ValueError, OSError) as e:
        print(f"drift check failed: {e}", file=sys.stderr)
        return 1
    print(f"missing: {report.missing}")
    print(f"extra: {report.extra}")
    print(f"renamed: {report.renamed}")
    print(f"parse-rate drops: {report.parse_rate_drops}")
    print("blocking: " + ("yes (file would not be ingested)" if report.has_blocking_drift else "no"))
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
