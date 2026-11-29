from __future__ import annotations

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from pipeline.settings import Settings

SCHEMAS = ("bronze", "silver", "gold", "meta")


def get_spark(settings: Settings, app: str = "medallion") -> SparkSession:
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    settings.warehouse_dir.mkdir(parents=True, exist_ok=True)
    derby_home = str(settings.state_dir)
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
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={derby_home}")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .enableHiveSupport()
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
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
