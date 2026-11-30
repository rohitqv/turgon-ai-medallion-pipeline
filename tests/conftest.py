import dataclasses
from pathlib import Path

import pytest

from pipeline.common.settings import Settings, get_settings
from pipeline.common.spark import get_spark


@pytest.fixture(scope="session")
def settings(tmp_path_factory) -> Settings:
    """Settings whose state/warehouse live in a tmp dir, never repo state/."""
    state = tmp_path_factory.mktemp("state")
    return dataclasses.replace(
        get_settings(),
        state_dir=state,
        warehouse_dir=state / "warehouse",
        agent_db=state / "agents.db",
    )


# Test-only tuning: tiny fixture data, so minimise per-job scheduling/shuffle overhead.
# Never applied to production get_spark() defaults.
TEST_SPARK_CONF = {
    "spark.sql.shuffle.partitions": "1",
    "spark.default.parallelism": "1",
    "spark.sql.adaptive.enabled": "false",
    "spark.databricks.delta.snapshotPartitions": "1",
    "spark.databricks.delta.stats.collect": "false",
    "spark.ui.showConsoleProgress": "false",
}


@pytest.fixture(scope="session")
def spark(settings):
    session = get_spark(settings, app="tests", extra_conf=TEST_SPARK_CONF)
    yield session
    session.stop()
