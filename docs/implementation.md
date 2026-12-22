# Implementation Notes

## Dataset

`lakehouse/dataset_generator.py` uses a deterministic LCG with seed 15 and produces two batches:

- Batch 1: 220 customers, 1150 orders before 2026-03-15, and their order items, plus duplicate rows and dirty rows.
- Batch 2: 24 customer updates, 30 new customers, 450 new orders, updates to 25 existing orders, 8 stale duplicate order rows with older `updated_at`, duplicates, and dirty rows.

Raw files are uploaded to `s3://landing/raw/batch=<n>/{customers,orders,order_items}.csv` with `raw/manifest.json` containing SHA-256 digests and row counts.

## Layer Contracts

| Layer | Tables | Logic |
| --- | --- | --- |
| Bronze | `customers_raw`, `orders_raw`, `order_items_raw` | Read CSV as strings, add `_source_file`, `_batch_id`, `_ingested_at`, write via `CREATE OR REPLACE TABLE ... USING iceberg` |
| Silver | `customers`, `orders`, `order_items` | Deduplicate by business key with `ROW_NUMBER`, cast dates, timestamps, decimals, keep latest `updated_at`, MERGE customers and orders idempotently, rebuild items from valid deduped rows |
| Silver quarantine | `orders_rejected`, `order_items_rejected` | Record missing keys, unknown customer, invalid status, invalid date, unknown order, invalid quantity, invalid unit price |
| Gold | `daily_category_revenue`, `customer_lifetime_value` | Revenue from orders with status `paid`, `shipped`, or `completed`; monthly hidden partition on `order_date`; customer LTV left join over all customers |

Observed counts: bronze 275 customers, 1650 orders, 4024 order items; silver 250 customers, 1600 orders, 4001 order items, 7 rejected orders, 5 rejected order items; gold 520 revenue rows, 250 LTV rows, total revenue 543002.50, units sold 7360.

## Spark Configuration

The pipeline image is built from `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu` with checksum-verified `iceberg-spark-runtime-3.5_2.12-1.12.0.jar` and `iceberg-aws-bundle-1.12.0.jar`, plus Dagster 1.13.29 and boto3 1.45.6. Spark uses catalog `lakehouse`, type `rest`, URI `http://nessie:19120/iceberg/{ref}/`, warehouse `s3://warehouse/`, `io-impl` S3FileIO, path-style SeaweedFS endpoint, `local[2]`, cache disabled, and driver memory derived from `.env`.

## Dagster Assets

| Asset | Group | Dependency | Observed result |
| --- | --- | --- | --- |
| `raw_landing` | landing | none | 6 raw files and manifest uploaded |
| `bronze_tables` | bronze | raw_landing | 275 / 1650 / 4024 rows |
| `silver_tables` | silver | bronze_tables | 250 / 1600 / 4001 rows plus quarantine |
| `gold_tables` | gold | silver_tables | 520 revenue rows, 250 LTV rows |
| `lakehouse_audit` | audit | gold_tables | Trino confirms silver orders count and gold totals |

## Evidence Demonstrations

- `run_versioning_and_rollback`: creates `sandbox.version_demo` baseline, branch `history-baseline`, Trino UPDATE changes note to `updated`, Spark reads updated state, branch Spark session reads baseline, Nessie reference assignment restores main to baseline, Trino reads baseline.
- `run_schema_evolution`: creates baseline branch `history-schema-evolution`, adds `loyalty_tier`, updates C0001 to `gold`, confirms 250 total rows with 1 populated, historical branch exposes old schema and same 250 row count.
- `run_branch_merge`: creates `sandbox.branch_demo` on main (1 row), branch `feature-price-correction` inserts second row, main remains at 1 row, merge advances main to 2 rows.
- `collect_metadata_tables`: queries `$snapshots`, `$files`, `$partitions`, `$manifests` for gold daily category revenue; 4 Parquet files and 4 month partitions.

## Verification Suite

`tests/verify.py` reads raw CSV objects from SeaweedFS, recomputes expected silver and gold results with `lakehouse/reference.py` pure Python, and compares them row by row with live Trino queries. It also validates storage objects, SHA-256 manifest, versioning and rollback evidence, schema evolution evidence, metadata tables, partition filtering, Nessie branch isolation and merge, catalog table inventory, and version pins. Final result: 38/38 checks passed.

## Browser Evidence

`tests/capture-evidence.mjs` runs Playwright-core with Chromium in the Playwright container, logs into Trino UI with user `dlh15`, captures 10 screenshots at 1920x1080 JPEG quality 80 across SeaweedFS, Nessie, Dagster, and Trino query detail pages. `tests/verify-screenshots.mjs` validates dimensions, minimum size, JPEG format, and SHA-256 manifest entries: 10/10 valid.
