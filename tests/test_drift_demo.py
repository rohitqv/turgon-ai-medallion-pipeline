import subprocess
import sys
from pathlib import Path

import pytest

from pipeline.bronze.ingest import header, read_strings
from pipeline.silver.contracts import ColumnSpec, SchemaContract
from pipeline.silver.drift import baseline_parse_rates, check_drift

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw" / "raw_tickets.csv"
SAMPLE = ROOT / "data" / "samples" / "drift" / "raw_tickets_drift_sample.csv"
SCRIPT = ROOT / "scripts" / "make_drift_sample.py"

TS_FORMATS = [
    "yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd'T'HH:mm:ss", "dd-MMM-yyyy HH:mm", "yyyy-MM-dd",
    "MM/dd/yyyy hh:mm a", "MM/dd/yyyy", "MM-dd-yyyy HH:mm:ss",
]


def _contract() -> SchemaContract:
    cols = []
    for name in header(RAW):
        if name == "created_at":
            cols.append(ColumnSpec(name=name, type="timestamp", semantic_type="timestamp", formats=TS_FORMATS))
        elif name == "sla_hours":
            cols.append(ColumnSpec(name=name, type="double", semantic_type="duration_hours"))
        else:
            cols.append(ColumnSpec(name=name, type="string", semantic_type="free_text"))
    return SchemaContract(version=1, source="tickets", key="ticket_id", columns=cols)


def test_drift_demo_report(spark):
    contract = _contract()
    baseline = baseline_parse_rates(spark, read_strings(spark, RAW), contract)
    rep = check_drift(spark, read_strings(spark, SAMPLE), contract, baseline)
    # no alias yet: the renamed column is unknown to the contract, so it is "extra" as well as missing
    assert rep.extra == ["sla_hrs", "channel"]
    assert rep.renamed == {}
    assert rep.missing == ["sla_hours"]
    assert rep.has_blocking_drift
    assert rep.parse_rate_drops["created_at"] > 0.1


def test_sample_regenerates_byte_identical(tmp_path):
    out = tmp_path / "s.csv"
    subprocess.run([sys.executable, str(SCRIPT), "--out", str(out)], check=True, cwd=ROOT)
    assert out.read_bytes() == SAMPLE.read_bytes()


def test_cli_missing_contract_fails_cleanly(tmp_path):
    r = subprocess.run(
        [sys.executable, "-m", "pipeline.silver.drift", "--file", str(SAMPLE), "--contract", str(tmp_path / "nope.yml")],
        capture_output=True, text=True, cwd=ROOT,
    )
    assert r.returncode == 1
    assert "no approved contract" in r.stderr and "Traceback" not in r.stderr


def test_cli_missing_file_fails_cleanly(tmp_path):
    contract = tmp_path / "c.yml"
    contract.write_text("version: 1\n")
    r = subprocess.run(
        [sys.executable, "-m", "pipeline.silver.drift", "--file", str(tmp_path / "nope.csv"), "--contract", str(contract)],
        capture_output=True, text=True, cwd=ROOT,
    )
    assert r.returncode == 1 and "no such file" in r.stderr and "Traceback" not in r.stderr
