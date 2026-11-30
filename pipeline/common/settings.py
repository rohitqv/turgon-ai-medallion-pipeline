from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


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
    )
