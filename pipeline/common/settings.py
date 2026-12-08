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
    config_dir: Path        # config/human: thresholds, llm, domain, manual rules, wiring, dbt seed; agents never write here
    agent_config_dir: Path  # config/agent: agent outputs, written only when a human approves a proposal
    seeds_dir: Path         # config/agent/seeds: approved seeds read by the silver engine
    dbt_dir: Path
    pg: PgSettings

    @property
    def contract_path(self) -> Path:
        return self.agent_config_dir / "silver_schema.yml"

    @property
    def rules_path(self) -> Path:
        return self.agent_config_dir / "silver_rules.yml"

    @property
    def manual_rules_path(self) -> Path:
        return self.config_dir / "silver_rules_manual.yml"

    @property
    def wiring_path(self) -> Path:
        """Human-owned enrichment/incident wiring, merged into the contract on load."""
        return self.config_dir / "silver_wiring.yml"

    @property
    def labels_path(self) -> Path:
        return self.agent_config_dir / "labels.yml"

    @property
    def thresholds_path(self) -> Path:
        return self.config_dir / "thresholds.yml"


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
    config = root / "config" / "human"
    agent_config = root / "config" / "agent"
    return Settings(
        root=root,
        raw_dir=root / "data" / "raw",
        state_dir=state,
        warehouse_dir=state / "warehouse",
        config_dir=config,
        agent_config_dir=agent_config,
        seeds_dir=agent_config / "seeds",
        dbt_dir=root / "pipeline" / "gold_dbt",
        pg=_pg_from_env(),
    )
