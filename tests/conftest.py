"""Shared pytest fixtures: a single local Spark session for the suite."""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


def _java_available() -> bool:
    return shutil.which("java") is not None


def _delta_jars() -> list[Path]:
    """Downloaded Delta jars, if present (see scripts/fetch_delta_jars.py)."""
    jar_dir = REPO_ROOT / ".delta-jars"
    if not jar_dir.is_dir():
        return []
    jars = sorted(jar_dir.glob("delta-*.jar"))
    return jars if jars and any("delta-spark" in j.name for j in jars) else []


@pytest.fixture(scope="session")
def spark():
    """A local Spark session with Delta support, shared by all Spark tests."""
    pytest.importorskip("pyspark")
    if not _java_available():
        pytest.skip("Java is not installed; Spark tests need a JVM")

    # Workers must use the same interpreter as this process (the venv
    # Python with PySpark installed). Without this, the JVM launches the
    # Python daemon with the system `python`, which has no PySpark and
    # dies immediately ("Broken pipe" from PythonWorkerFactory).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    from pyspark.sql import SparkSession

    spark_tmp = REPO_ROOT / ".spark-tmp"
    spark_tmp.mkdir(parents=True, exist_ok=True)

    builder = (
        SparkSession.builder.appName("streaming-lakehouse-tests")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.local.dir", str(spark_tmp))
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    jars = _delta_jars()
    if jars:
        classpath = ":".join(str(j) for j in jars)
        builder = (
            builder.config("spark.driver.extraClassPath", classpath)
                   .config("spark.executor.extraClassPath", classpath)
        )
        session = builder.getOrCreate()
    else:
        from delta import configure_spark_with_delta_pip

        session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
