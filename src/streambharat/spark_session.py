"""Spark session factory for local mode or the bundled standalone Spark cluster."""
from __future__ import annotations

import os
import socket


def create_spark(app_name: str, extra_packages: list[str] | None = None):
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:  # pragma: no cover - depends on runtime environment
        raise RuntimeError(
            "PySpark is required. Install the project extras and configure Java 17."
        ) from exc

    master = os.getenv("SPARK_MASTER", "local[*]")
    packages = [
        value.strip()
        for value in os.getenv("SPARK_EXTRA_PACKAGES", "").split(",")
        if value.strip()
    ]
    if extra_packages:
        packages.extend(extra_packages)
    packages = list(dict.fromkeys(packages))

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        # Source timestamps without an explicit offset are treated as wall-clock
        # values. UTC avoids silently shifting them by the host's local offset
        # when Spark converts between JVM timestamps and Python datetimes.
        .config("spark.sql.session.timeZone", os.getenv("SPARK_SESSION_TIMEZONE", "UTC"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "1500m"))
        # Standalone-cluster sizing knobs. The bundled acceptance worker
        # advertises 2 cores / 2,048 MiB. With the historical default of
        # spark.executor.cores=1 the master requests two 1-core executors and
        # only one fits in the advertised memory (1500m + 384m overhead each),
        # which silently halves available parallelism and starves the jobs.
        # Setting SPARK_EXECUTOR_CORES=2 (optionally with SPARK_CORES_MAX=2)
        # produces exactly one 2-core executor that fits the worker, which is
        # what the live pipeline launcher configures. Both keys stay unset by
        # default so existing batch jobs keep their historical behavior.
    )
    executor_cores = os.getenv("SPARK_EXECUTOR_CORES")
    if executor_cores:
        builder = builder.config("spark.executor.cores", executor_cores)
    cores_max = os.getenv("SPARK_CORES_MAX")
    if cores_max:
        builder = builder.config("spark.cores.max", cores_max)
    builder = (
        builder
        # Use the canonical Maven Central endpoint explicitly. Some CI/network
        # environments cannot resolve repo1.maven.org even when the artifact
        # is publicly available from Maven Central.
        .config(
            "spark.jars.repositories",
            os.getenv(
                "SPARK_JARS_REPOSITORIES",
                "https://repo.maven.apache.org/maven2",
            ),
        )
    )

    if master.startswith("spark://"):
        driver_host = os.getenv("SPARK_DRIVER_HOST", socket.gethostname())
        builder = (
            builder
            .config("spark.driver.host", driver_host)
            .config("spark.driver.bindAddress", "0.0.0.0")
            .config("spark.executorEnv.PYTHONPATH", os.getenv("SPARK_EXECUTOR_PYTHONPATH", os.getenv("PYTHONPATH", "")))
        )

    # The Docker Spark image already contains the exact Kafka, Delta and
    # PostgreSQL connector jars. CI and non-Docker development use the Delta
    # helper and Maven coordinates instead.
    if os.getenv("SPARK_USE_PREINSTALLED_JARS", "").lower() == "true":
        spark = builder.getOrCreate()
    else:
        try:
            from delta import configure_spark_with_delta_pip
        except ImportError as exc:  # pragma: no cover
            raise RuntimeError(
                "delta-spark is required. Install the project dependencies."
            ) from exc
        spark = configure_spark_with_delta_pip(
            builder, extra_packages=packages or None
        ).getOrCreate()

    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark
