"""Spark's extra jars (Delta, Postgres JDBC): resolved once when the image is built, read from disk at run time.

`python -m pipeline.common.spark_jars DIR` resolves `packages()` with Ivy, copies the jars to DIR and
records which packages they are. get_spark() loads them as `spark.jars` when SPARK_JARS_DIR names
such a directory, so a run neither resolves nor downloads anything. If the directory is missing or
was filled for other packages (an image built before a version bump), Spark resolves the packages
itself, as it does on the host.

Kept free of pipeline imports: the Dockerfile copies this file alone before the source is mounted.
"""
from __future__ import annotations

import importlib.metadata
import os
import shutil
import sys
import tempfile
from pathlib import Path

ENV = "SPARK_JARS_DIR"
MANIFEST = "packages.txt"
EXTRA_PACKAGES = ["org.postgresql:postgresql:42.7.4"]


def packages() -> list[str]:
    """Maven coordinates Spark needs: the Delta jar matching the installed delta-spark, plus extras.

    Same coordinate delta.configure_spark_with_delta_pip builds; that helper only accepts a real builder.
    """
    return [f"io.delta:delta-spark_2.12:{importlib.metadata.version('delta_spark')}", *EXTRA_PACKAGES]


def local_jars() -> list[str]:
    """Jar paths under $SPARK_JARS_DIR, or [] unless they were fetched for exactly `packages()`."""
    root = os.environ.get(ENV)
    if not root:
        return []
    manifest = Path(root) / MANIFEST
    try:
        recorded = manifest.read_text().split()
    except OSError:
        return []
    if recorded != packages():
        return []
    return sorted(str(p) for p in Path(root).glob("*.jar"))


def fetch(dest: Path) -> list[Path]:
    """Resolve `packages()` (and their dependencies) with Ivy and copy the jars into `dest`."""
    from pyspark.sql import SparkSession

    wanted = packages()
    with tempfile.TemporaryDirectory() as ivy:
        spark = (
            SparkSession.builder.master("local[1]")
            .appName("fetch-jars")
            .config("spark.jars.packages", ",".join(wanted))
            .config("spark.jars.ivy", ivy)
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        spark.stop()
        dest.mkdir(parents=True, exist_ok=True)
        copied = []
        for jar in sorted(Path(ivy, "jars").glob("*.jar")):
            copied.append(Path(shutil.copy2(jar, dest / jar.name)))
    if not copied:
        raise RuntimeError(f"Ivy resolved no jars for {wanted}")
    (dest / MANIFEST).write_text("\n".join(wanted) + "\n")
    return copied


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(f"usage: python -m {__spec__.name} DIR")
    for path in fetch(Path(sys.argv[1])):
        print(path)
