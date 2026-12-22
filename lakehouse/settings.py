from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    s3_endpoint: str = os.getenv("S3_ENDPOINT", "http://seaweedfs:8333")
    s3_region: str = os.getenv("S3_REGION", "us-east-1")
    s3_access_key: str = os.getenv("S3_ACCESS_KEY", "")
    s3_secret_key: str = os.getenv("S3_SECRET_KEY", "")
    landing_bucket: str = os.getenv("LANDING_BUCKET", "landing")
    warehouse_bucket: str = os.getenv("WAREHOUSE_BUCKET", "warehouse")
    nessie_uri: str = os.getenv("NESSIE_URI", "http://nessie:19120").rstrip("/")
    trino_url: str = os.getenv("TRINO_URL", "http://trino:8080").rstrip("/")
    warehouse_location: str = os.getenv("WAREHOUSE_LOCATION", "s3://warehouse/")
    spark_driver_memory: str = os.getenv("SPARK_DRIVER_MEMORY", "512m")
    spark_master: str = os.getenv("SPARK_MASTER", "local[2]")
    evidence_dir: str = os.getenv("EVIDENCE_DIR", "/workspace/docs/evidence")
    catalog_name: str = os.getenv("LAKEHOUSE_CATALOG", "lakehouse")
    jars_dir: str = os.getenv("LAKEHOUSE_JARS_DIR", "/opt/lakehouse/jars")


settings = Settings()

VALID_ORDER_STATUSES = ("pending", "paid", "shipped", "completed", "cancelled")
REVENUE_STATUSES = ("paid", "shipped", "completed")
