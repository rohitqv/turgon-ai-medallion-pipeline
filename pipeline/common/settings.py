from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class PgSettings:
    host: str
    port: int
    db: str
    admin_user: str
    admin_password: str = field(repr=False)
    passwords: dict[str, str] = field(repr=False)  # keyed by role name; never in repr/logs


@dataclass(frozen=True)
class Settings:
    root: Path
    raw_dir: Path
    state_dir: Path
    warehouse_dir: Path
    config_dir: Path
    seeds_dir: Path
    agent_db: Path
    dbt_dir: Path
    pg: PgSettings


def _pg_from_env() -> PgSettings:
    env = os.environ.get
    return PgSettings(
        host=env("PG_HOST", "postgres"),
        port=int(env("PG_PORT", "5432")),
        db=env("PG_DB", "warehouse"),
        admin_user=env("PG_ADMIN_USER", "postgres"),
        admin_password=env("PG_ADMIN_PASSWORD", "postgres"),
        passwords={
            "pipeline": env("PG_PIPELINE_PASSWORD", "pipeline"),
            "dbt_gold": env("PG_DBT_GOLD_PASSWORD", "dbt_gold"),
            "dbt_proposal": env("PG_DBT_PROPOSAL_PASSWORD", "dbt_proposal"),
            "agent": env("PG_AGENT_PASSWORD", "agent"),
        },
    )


def get_settings(root: Path | None = None) -> Settings:
    """Build Settings from `root`, else the PROJECT_ROOT env var, else cwd."""
    if root is None:
        root = Path(os.environ.get("PROJECT_ROOT", Path.cwd()))
    root = Path(root).resolve()
    state = root / "state"
    config = root / "config"
    return Settings(
        root=root,
        raw_dir=root / "data" / "raw",
        state_dir=state,
        warehouse_dir=state / "warehouse",
        config_dir=config,
        seeds_dir=config / "seeds",
        agent_db=state / "agents.db",
        dbt_dir=root / "pipeline" / "gold_dbt",
        pg=_pg_from_env(),
    )
