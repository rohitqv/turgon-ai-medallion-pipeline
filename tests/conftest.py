import dataclasses
import os
import uuid
from pathlib import Path

import psycopg2
import pytest
from psycopg2 import sql

from pipeline.common.db import bootstrap, reset_schema
from pipeline.common.settings import Settings, get_settings
from pipeline.common.spark import get_spark


@pytest.fixture(scope="session")
def settings(tmp_path_factory):
    """Settings whose state/warehouse live in a tmp dir and whose Postgres db is a throwaway
    `t_<hex>` database; never repo state/ or the `warehouse` db."""
    state = tmp_path_factory.mktemp("state")
    base = get_settings()
    dbname = f"t_{uuid.uuid4().hex[:8]}"
    prev = os.environ.get("PG_DB")

    def admin():
        conn = psycopg2.connect(
            host=base.pg.host, port=base.pg.port, dbname="postgres",
            user=base.pg.admin_user, password=base.pg.admin_password,
        )
        conn.autocommit = True
        return conn

    conn = admin()
    with conn.cursor() as cur:
        cur.execute(sql.SQL("create database {}").format(sql.Identifier(dbname)))
    conn.close()
    # get_settings() called directly by tests/code must land in the test db too.
    os.environ["PG_DB"] = dbname
    s = dataclasses.replace(
        base,
        state_dir=state,
        warehouse_dir=state / "warehouse",
        agent_db=state / "agents.db",
        pg=dataclasses.replace(base.pg, db=dbname),
    )
    bootstrap(s)
    try:
        yield s
    finally:
        if prev is None:
            os.environ.pop("PG_DB", None)
        else:
            os.environ["PG_DB"] = prev
        conn = admin()
        with conn.cursor() as cur:
            cur.execute(sql.SQL("drop database if exists {} with (force)").format(sql.Identifier(dbname)))
        conn.close()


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


def pg_reset(settings) -> None:
    """Empty the silver, gold and gold_proposal schemas (admin), re-applying grants."""
    for schema in ("silver", "gold", "gold_proposal"):
        reset_schema(settings, schema)


@pytest.fixture
def agent_settings(settings):
    """The session settings with an empty `agent` schema."""
    reset_schema(settings, "agent")
    return settings
