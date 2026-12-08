from __future__ import annotations

import threading
from contextlib import contextmanager
from pathlib import Path

from pyspark.sql import SparkSession

from pipeline.common.settings import Settings
from pipeline.common.spark_jars import local_jars, packages

SCHEMAS = ("bronze", "silver", "gold", "meta")
# Driver console logging: keeps Spark/Delta warnings, drops start-up noise (see the file).
LOG4J_CONFIG = Path(__file__).with_name("log4j2.properties")
SUBST_CONF = "spark.sql.variable.substitute"
_SUBST_LOCK = threading.RLock()


@contextmanager
def no_variable_substitution(spark):
    """Spark expands `${env:X}` inside SQL text; turn that off while LLM-written SQL runs. One
    shared (re-entrant) lock so restores of the session-global conf can never interleave."""
    with _SUBST_LOCK:
        prev = spark.conf.get(SUBST_CONF, "true")
        spark.conf.set(SUBST_CONF, "false")
        try:
            yield
        finally:
            spark.conf.set(SUBST_CONF, prev)


def get_spark(
    settings: Settings, app: str = "medallion", extra_conf: dict[str, str] | None = None
) -> SparkSession:
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    settings.warehouse_dir.mkdir(parents=True, exist_ok=True)
    derby_home = str(settings.state_dir)
    # Event logs outlive the session so the history server (`make spark-ui`) can replay finished runs.
    events_dir = settings.state_dir / "spark-events"
    events_dir.mkdir(parents=True, exist_ok=True)
    builder = (
        SparkSession.builder.appName(app)
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", str(settings.warehouse_dir))
        # JVM default timezone UTC too, so nothing (JDBC timestamp binding included) depends on the host TZ
        .config(
            "spark.driver.extraJavaOptions",
            f"-Dderby.system.home={derby_home} -Duser.timezone=UTC"
            f" -Dlog4j2.configurationFile={LOG4J_CONFIG.resolve().as_uri()}",
        )
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", events_dir.resolve().as_uri())
        .config("spark.sql.shuffle.partitions", "4")
        .enableHiveSupport()
    )
    # Jars baked into the image load from disk; otherwise Spark resolves (and downloads) them via Ivy.
    jars = local_jars()
    if jars:
        builder = builder.config("spark.jars", ",".join(jars))
    else:
        builder = builder.config("spark.jars.packages", ",".join(packages()))
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    for schema in SCHEMAS:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    return spark


class LazySpark:
    """Stands in for a SparkSession; the real one is created on first attribute access."""

    def __init__(self, settings: Settings, app: str = "medallion"):
        self._settings, self._app, self._session = settings, app, None

    def __getattr__(self, name):
        if self._session is None:
            self._session = get_spark(self._settings, self._app)
        return getattr(self._session, name)
