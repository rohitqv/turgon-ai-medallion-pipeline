"""Run the gold dbt project in-process against Postgres."""
from __future__ import annotations

import os
from contextlib import contextmanager
from dataclasses import dataclass, field

from dbt.cli.main import dbtRunner

from pipeline.common.settings import Settings


@dataclass
class DbtRunResult:
    success: bool
    failures: list[str] = field(default_factory=list)


@contextmanager
def _pg_env(settings: Settings):
    """Set the DBT_PG_* variables profiles.yml reads, restoring the previous values on exit."""
    pg = settings.pg
    new = {
        "DBT_PG_HOST": pg.host, "DBT_PG_PORT": str(pg.port), "DBT_PG_DB": pg.db,
        "DBT_PG_GOLD_PASSWORD": pg.passwords["dbt_gold"],
        "DBT_PG_PROPOSAL_PASSWORD": pg.passwords["dbt_proposal"],
    }
    old = {k: os.environ.get(k) for k in new}
    os.environ.update(new)
    try:
        yield
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def run_dbt(settings: Settings, args: list[str], target: str = "prod") -> DbtRunResult:
    """Invoke dbt with `args` against Postgres as the `prod` (dbt_gold) or `proposal` target."""
    dbt_dir = str(settings.dbt_dir)
    full = [
        *args,
        "--target", target,
        "--project-dir", dbt_dir,
        "--profiles-dir", dbt_dir,
        "--target-path", str(settings.state_dir / "dbt_target"),
        "--log-path", str(settings.state_dir / "dbt_logs"),
    ]
    with _pg_env(settings):
        res = dbtRunner().invoke(full)
    failures: list[str] = []
    if res.exception is not None:
        failures.append(str(res.exception))
    inner = res.result
    for r in getattr(inner, "results", None) or []:
        if str(getattr(r.status, "value", r.status)) in ("error", "fail"):
            failures.append(f"{r.node.name}: {r.message}")
    return DbtRunResult(success=bool(res.success) and not failures, failures=failures)


if __name__ == "__main__":  # `make docs`: generate then serve dbt docs on :8080
    import sys

    from pipeline.common.settings import get_settings

    if sys.argv[1:] != ["docs"]:
        raise SystemExit("usage: python -m pipeline.orchestration.dbt_runner docs")
    _settings = get_settings()
    if run_dbt(_settings, ["docs", "generate"]).success:
        run_dbt(_settings, ["docs", "serve", "--port", "8080", "--host", "0.0.0.0"])
