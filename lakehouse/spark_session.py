from __future__ import annotations

import os
from typing import Optional

from lakehouse.settings import settings

_SPARK = None
_SPARK_REF: Optional[str] = None


def _configure_submit_args() -> None:
    if "PYSPARK_SUBMIT_ARGS" not in os.environ:
        os.environ["PYSPARK_SUBMIT_ARGS"] = (
            f"--driver-memory {settings.spark_driver_memory} pyspark-shell"
        )


def get_spark(session_ref: str = "main"):
    global _SPARK, _SPARK_REF
    if _SPARK is not None and _SPARK_REF == session_ref:
        return _SPARK
    if _SPARK is not None:
        _SPARK.stop()
        _SPARK = None
        _SPARK_REF = None

    _configure_submit_args()
    from pyspark.sql import SparkSession

    jars = ",".join([
        f"{settings.jars_dir}/iceberg-spark-runtime-3.5_2.12-1.12.0.jar",
        f"{settings.jars_dir}/iceberg-aws-bundle-1.12.0.jar",
    ])
    catalog = settings.catalog_name
    builder = (
        SparkSession.builder.master(settings.spark_master)
        .appName(f"dlh15-lakehouse-{session_ref}")
        .config("spark.jars", jars)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{catalog}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{catalog}.type", "rest")
        .config(f"spark.sql.catalog.{catalog}.cache-enabled", "false")
        .config(f"spark.sql.catalog.{catalog}.uri", f"{settings.nessie_uri}/iceberg/{session_ref}/")
        .config(f"spark.sql.catalog.{catalog}.warehouse", settings.warehouse_location)
        .config(f"spark.sql.catalog.{catalog}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{catalog}.s3.endpoint", settings.s3_endpoint)
        .config(f"spark.sql.catalog.{catalog}.s3.path-style-access", "true")
        .config(f"spark.sql.catalog.{catalog}.s3.access-key-id", settings.s3_access_key)
        .config(f"spark.sql.catalog.{catalog}.s3.secret-access-key", settings.s3_secret_key)
        .config(f"spark.sql.catalog.{catalog}.s3.region", settings.s3_region)
        .config("spark.sql.defaultCatalog", catalog)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.local.dir", "/tmp/spark-local")
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse")
    )
    _SPARK = builder.getOrCreate()
    _SPARK.sparkContext.setLogLevel("WARN")
    _SPARK_REF = session_ref
    return _SPARK


def split_statements(sql_text: str) -> list[str]:
    statements = []
    for chunk in sql_text.split(";"):
        cleaned = chunk.strip()
        if cleaned:
            statements.append(cleaned)
    return statements
