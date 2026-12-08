"""End-to-end lineage for one record: CSV file:row -> bronze -> silver rules / quarantine -> gold tables."""
from __future__ import annotations

import sys
from dataclasses import dataclass, field
from typing import Literal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.common.db import list_tables, read_table
from pipeline.common.settings import Settings, get_settings
from pipeline.silver.contracts import ContractError, load_contract
from pipeline.common.spark import get_spark

Status = Literal["silver", "quarantined", "not_found"]


@dataclass
class TraceReport:
    source_file: str
    source_row: int
    bronze_row_hash: str
    bronze_run_id: str
    silver_status: Status
    rules_applied: list[str]
    quarantine_reason: str | None
    gold_tables: list[str]
    key: str = ""
    key_value: str = ""
    # Other bronze rows with the same key (duplicates / re-ingested files); the first by
    # (file, row) is the primary report. Each entry is a full TraceReport with no duplicates of its own.
    duplicates: list["TraceReport"] = field(default_factory=list)


def _gold_tables(spark: SparkSession, settings: Settings, key: str, key_value: str, incident_col: str, incident_id) -> list[str]:
    found: list[str] = []
    for name in list_tables(settings, "gold"):
        df = read_table(spark, settings, "gold", name, role="dbt_gold")
        hit = False
        if key in df.columns and df.where(F.col(key) == F.lit(key_value)).limit(1).count():
            hit = True
        elif incident_id and incident_col in df.columns and df.where(F.col(incident_col) == F.lit(incident_id)).limit(1).count():
            hit = True
        if hit:
            found.append(f"gold.{name}")
    return sorted(found)


def _match(df, b):
    """Rows of `df` for bronze record `b`. Match on (file, row): identical duplicate records share a
    content hash, and dedup may keep one and quarantine the other. Tables written before silver
    carried `_source_file`/`_source_row` fall back to the hash."""
    if {"_source_file", "_source_row"} <= set(df.columns):
        return df.where((F.col("_source_file") == F.lit(b["_source_file"]))
                        & (F.col("_source_row").cast("long") == F.lit(int(b["_source_row"]))))
    return df.where(F.col("_bronze_row_hash") == F.lit(b["_row_hash"]))


def trace_ticket(spark: SparkSession, ticket_id: str, settings: Settings | None = None) -> TraceReport:
    settings = settings or get_settings()
    contract = load_contract(settings.contract_path, settings.wiring_path)
    key = contract.key
    bronze_t = f"bronze.{contract.source}"
    silver_name = contract.source
    quarantine_name = f"{silver_name}_quarantine"
    incident_col = contract.incidents.output_column if contract.incidents else "incident_id"

    def empty() -> TraceReport:
        return TraceReport("", 0, "", "", "not_found", [], None, [], key, ticket_id)

    if not spark.catalog.tableExists(bronze_t):
        return empty()
    rows = (
        spark.table(bronze_t)
        .where(F.col(f"`{key}`") == F.lit(ticket_id))
        .orderBy("_source_file", "_source_row")
        .collect()
    )
    if not rows:
        return empty()

    pg_tables = set(list_tables(settings, "silver"))
    silver_df = read_table(spark, settings, "silver", silver_name) if silver_name in pg_tables else None
    quarantine_df = read_table(spark, settings, "silver", quarantine_name) if quarantine_name in pg_tables else None
    reports: list[TraceReport] = []
    for b in rows:
        h = b["_row_hash"]
        status: Status = "not_found"
        rules: list[str] = []
        reason: str | None = None
        gold: list[str] = []
        s = _match(silver_df, b).limit(1).collect() if silver_df is not None else []
        if s:
            status = "silver"
            rules = list(s[0]["_rules_applied"] or [])
            incident_id = s[0][incident_col] if incident_col in s[0].asDict() else None
            gold = _gold_tables(spark, settings, key, ticket_id, incident_col, incident_id)
        elif quarantine_df is not None:
            q = _match(quarantine_df, b).limit(1).collect()
            if q:
                status = "quarantined"
                reason = f"{q[0]['_rule_id']}: {q[0]['_reason']}"
        reports.append(
            TraceReport(
                b["_source_file"], int(b["_source_row"]), h, b["_run_id"], status,
                rules, reason, gold, key, ticket_id,
            )
        )
    primary, primary.duplicates = reports[0], reports[1:]
    return primary


def _lines(r: TraceReport) -> list[str]:
    out = [
        f"  source     : {r.source_file} (data row {r.source_row})",
        f"  bronze     : row_hash={r.bronze_row_hash[:12]}... run_id={r.bronze_run_id}",
    ]
    if r.silver_status == "silver":
        out.append(f"  silver     : kept; rules applied: {', '.join(r.rules_applied) or 'none'}")
        out.append(f"  gold       : {', '.join(r.gold_tables) or 'not present in any gold table'}")
    elif r.silver_status == "quarantined":
        out.append(f"  silver     : QUARANTINED ({r.quarantine_reason})")
        out.append("  gold       : not propagated (quarantined rows never reach gold)")
    else:
        out.append("  silver     : no silver or quarantine row for this bronze row")
    return out


def format_trace(r: TraceReport) -> str:
    if r.silver_status == "not_found" and not r.source_file:
        return f"{r.key or 'key'} {r.key_value!r}: not found in bronze"
    out = [f"Lineage for {r.key}={r.key_value}"] + _lines(r)
    for i, d in enumerate(r.duplicates, start=1):
        out.append(f"  duplicate bronze row {i} of {len(r.duplicates)}:")
        out += ["  " + ln for ln in _lines(d)]
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) != 1:
        print("usage: python -m pipeline.common.trace <key value>", file=sys.stderr)
        return 2
    settings = get_settings()
    try:
        report = trace_ticket(get_spark(settings), argv[0], settings)
    except ContractError as e:
        print(f"config error: {e}", file=sys.stderr)
        return 2
    print(format_trace(report))
    return 1 if report.silver_status == "not_found" and not report.source_file else 0


if __name__ == "__main__":
    sys.exit(main())
