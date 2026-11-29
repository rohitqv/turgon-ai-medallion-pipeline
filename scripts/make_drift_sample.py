"""Generate the committed synthetic drift sample (deterministic, seed 42) from the raw tickets file.

200 rows; `sla_hours` renamed `sla_hrs`; new `channel` column; 20% of `created_at` values
reformatted to `YYYY/MM/DD HH:mm`. Never modifies the raw file.
"""
import argparse
import csv
import random
import re
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw" / "raw_tickets.csv"
OUT = ROOT / "data" / "samples" / "drift" / "raw_tickets_drift_sample.csv"
N, SEED, SHARE = 200, 42, 0.2
CHANNELS = ["email", "phone", "portal"]
ISO = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}$")


def build(raw: Path, out: Path) -> None:
    with raw.open("r", encoding="utf-8", newline="") as f:
        rows = list(csv.reader(f))
    head, data = rows[0], rows[1:]
    rng = random.Random(SEED)
    sample = [data[i] for i in sorted(rng.sample(range(len(data)), N))]
    ci = head.index("created_at")
    eligible = [i for i, r in enumerate(sample) if ISO.match(r[ci])]
    for i in sorted(rng.sample(eligible, int(N * SHARE))):
        dt = datetime.fromisoformat(sample[i][ci].replace("T", " "))
        sample[i][ci] = dt.strftime("%Y/%m/%d %H:%M")
    new_head = ["sla_hrs" if c == "sla_hours" else c for c in head] + ["channel"]
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(new_head)
        for r in sample:
            w.writerow(r + [rng.choice(CHANNELS)])


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, default=OUT)
    build(RAW, ap.parse_args().out)
