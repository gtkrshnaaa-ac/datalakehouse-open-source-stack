from __future__ import annotations

import shutil
from pathlib import Path

from lakehouse.dataset_generator import generate_raw_batches
from lakehouse.settings import settings
from lakehouse.storage import download_prefix, ensure_buckets, list_objects, put_bytes

LANDING_DIR = Path("/tmp/dlh15/landing")
RAW_TABLES = {
    "customers": "customers_raw",
    "orders": "orders_raw",
    "order_items": "order_items_raw",
}


def publish_raw_landing() -> dict:
    created = ensure_buckets()
    payload = generate_raw_batches()
    manifest = payload["manifest"]
    for path, content in payload["batch1"].items():
        put_bytes(settings.landing_bucket, path, content)
    objects = list_objects(settings.landing_bucket, "raw/")
    return {
        "created_buckets": created,
        "file_count": len(manifest["files"]),
        "object_count": len(objects),
        "row_counts": manifest["row_counts"],
        "manifest": manifest,
    }


def download_landing() -> Path:
    if LANDING_DIR.exists():
        shutil.rmtree(LANDING_DIR)
    LANDING_DIR.mkdir(parents=True, exist_ok=True)
    download_prefix(settings.landing_bucket, "raw/", str(LANDING_DIR))
    return LANDING_DIR


def write_bronze() -> dict:
    from pyspark.sql import functions as F

    from lakehouse.spark_session import get_spark

    spark = get_spark()
    landing = download_landing()
    for namespace in ("bronze", "silver", "gold", "sandbox"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{namespace}")

    counts = {}
    for entity, table in RAW_TABLES.items():
        frames = []
        for batch in (1, 2):
            csv_path = landing / "raw" / f"batch={batch}" / f"{entity}.csv"
            frame = (
                spark.read.option("header", True)
                .option("inferSchema", False)
                .option("multiLine", False)
                .csv(str(csv_path))
                .withColumn("_source_file", F.lit(f"raw/batch={batch}/{entity}.csv"))
                .withColumn("_batch_id", F.lit(batch).cast("int"))
            )
            frames.append(frame)
        combined = frames[0].unionByName(frames[1]).withColumn("_ingested_at", F.current_timestamp())
        view = f"_bronze_{entity}"
        combined.createOrReplaceTempView(view)
        spark.sql(
            f"CREATE OR REPLACE TABLE lakehouse.bronze.{table} USING iceberg "
            f"TBLPROPERTIES ('format-version'='2') AS SELECT * FROM {view}"
        )
        counts[table] = spark.table(f"lakehouse.bronze.{table}").count()
    return counts
