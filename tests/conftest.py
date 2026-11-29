import dataclasses
from pathlib import Path

import pytest

from pipeline.settings import Settings, get_settings
from pipeline.spark import get_spark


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


@pytest.fixture(scope="session")
def spark(settings):
    session = get_spark(settings, app="tests")
    yield session
    session.stop()
