# Architecture

## Service Topology

| Service | Image or build | Ports bound to 127.0.0.1 | Role |
| --- | --- | --- | --- |
| `seaweedfs` | Built from `chrislusf/seaweedfs:4.59` | 8333 S3, 8888 Filer UI | Object storage for `landing` and `warehouse` buckets |
| `nessie` | `ghcr.io/projectnessie/nessie:0.110.2` | 19120 | Iceberg REST Catalog, namespaces, tables, branches, commits |
| `trino` | `trinodb/trino:484` | 8080 | Single-node SQL coordinator and Web UI |
| `dagster` | Built from Spark 3.5.10 Java 17 Python 3 image plus Dagster 1.13.29, boto3, Iceberg 1.12.0 JARs | 3000 | Asset orchestrator executing PySpark steps in container subprocesses |
| `playwright` | Built from `node:24-alpine` plus Chromium and Playwright-core 1.65.2 | none | Tools profile browser evidence capture |

All services run on the internal bridge network `dlh15-net`. No host runtime, database, Java, Python, or Node package is installed on the host.

## Data Flow

1. Dagster materializes `raw_landing`, which deterministically generates six CSV files in two batches plus `raw/manifest.json` and uploads them to `s3://landing/raw/` through the S3 API.
2. Dagster materializes `bronze_tables`. The pipeline container downloads landing objects, Spark reads the CSV batches with string columns, adds `_source_file`, `_batch_id`, and `_ingested_at`, and writes three bronze Iceberg tables through the Nessie REST Catalog into SeaweedFS.
3. Dagster materializes `silver_tables`. Spark deduplicates by business key, keeps the latest `updated_at`, validates statuses, customers, and order items, quarantines rejected rows, and MERGEs clean orders and customers into silver Iceberg tables.
4. Dagster materializes `gold_tables`. Spark writes `gold.daily_category_revenue` partitioned by `month(order_date)` and `gold.customer_lifetime_value`.
5. Dagster materializes `lakehouse_audit`, which queries silver and gold tables through Trino to confirm the independent engine sees the same data.
6. `./test.sh` re-materializes assets for idempotency, collects JSON and browser evidence, runs `tests/verify.py`, captures screenshots with Playwright, and validates the screenshot manifest.

## Protocol Boundaries

| Boundary | Protocol | Configuration |
| --- | --- | --- |
| Spark or Trino to SeaweedFS | S3 API SigV4, path-style | Endpoint `http://seaweedfs:8333`, region `us-east-1`, local keys from `.env` |
| Spark to Nessie | Iceberg REST Catalog API | Catalog `lakehouse`, type `rest`, URI `http://nessie:19120/iceberg/{ref}/`, warehouse `s3://warehouse/`, S3FileIO, cache disabled |
| Trino to Nessie | Iceberg REST Catalog API | `iceberg.catalog.type=rest`, `iceberg.rest-catalog.uri=http://nessie:19120/iceberg/main/`, warehouse `s3://warehouse/`, metadata cache disabled |
| Spark and Trino to Iceberg files | Iceberg table specification v2 | Metadata JSON, manifest list Avro, manifest Avro, Parquet data files, delete files for updates |
| Dagster to Spark | Python in container subprocess | `local[2]`, driver memory from `.env`, JARs preinstalled in image |
| Dagster to Trino | Trino REST statement API | `http://trino:8080/v1/statement` |
| Evidence scripts | HTTP REST and S3 API | Trino statement API, Nessie REST v2, SeaweedFS S3 API |

## Table Locations and Metadata

Nessie assigns UUID-suffixed base locations under the warehouse: `s3://warehouse/<namespace>/<table>_<uuid>/`. Each table has `metadata/` with JSON metadata files, Avro manifest lists and manifests, and `data/` with Parquet files. Gold revenue data is partitioned by `order_date_month=YYYY-MM`.

## Nessie REST History Behavior

Nessie intentionally returns only the current Iceberg snapshot for the selected commit through its Iceberg REST Catalog. Table history lives in the Nessie commit graph. The lab therefore verifies versioning and rollback through Nessie branches and reference reassignment, not through Trino `FOR VERSION AS OF snapshot_id`. This is documented in README section 3.4 and verified by `docs/evidence/iceberg_versioning.json`.

## Resource Model

`scripts/detect-resources.sh` samples idle CPU and available memory, requires at least 4 idle cores and 6144 MB free RAM, and allocates 50 percent of free capacity: SeaweedFS 8 percent, Nessie 12 percent, Trino 24 percent, pipeline 42 percent, Playwright 14 percent. JVM heap sizes are percentage-based within container limits, and Spark driver memory is derived from the pipeline allocation. Compose uses `restart: "no"` and all state volumes are disposable.
