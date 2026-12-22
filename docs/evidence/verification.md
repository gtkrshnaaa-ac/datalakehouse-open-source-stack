# Verification Report

- Total checks: 38
- Passed: 38
- Failed: 0
- Result: PASS

| # | Check | Result | Detail |
| ---: | --- | --- | --- |
| 1 | SeaweedFS buckets landing and warehouse exist | PASS | ['landing', 'warehouse'] |
| 2 | Landing raw files are present | PASS | objects=7 |
| 3 | Warehouse contains Parquet data files | PASS | {'.avro': 42, '.json': 22, '.parquet': 36} |
| 4 | Warehouse contains Iceberg metadata JSON | PASS | {'.avro': 42, '.json': 22, '.parquet': 36} |
| 5 | Warehouse contains Iceberg manifests Avro | PASS | {'.avro': 42, '.json': 22, '.parquet': 36} |
| 6 | Landing files match SHA-256 manifest | PASS | files=6 |
| 7 | Bronze row counts equal raw CSV row counts | PASS | actual={'customers_raw': 275, 'orders_raw': 1650, 'order_items_raw': 4024} expected={'customers_raw': 275, 'orders_raw': 1650, 'order_items_raw': 4024} |
| 8 | Silver customers row count matches independent reference | PASS | actual=250 expected=250 |
| 9 | Silver orders row count matches independent reference | PASS | actual=1600 expected=1600 |
| 10 | Silver order_items row count matches independent reference | PASS | actual=4001 expected=4001 |
| 11 | Silver orders_rejected row count matches independent reference | PASS | actual=7 expected=7 |
| 12 | Silver order_items_rejected row count matches independent reference | PASS | actual=5 expected=5 |
| 13 | Silver business keys are unique | PASS | {'customers': 0, 'orders': 0, 'order_items': 0} |
| 14 | Silver has no null or empty business keys | PASS | invalid=0 |
| 15 | Silver order statuses are valid | PASS |  |
| 16 | Gold daily category revenue matches independent reference row by row | PASS | actual_rows=520 expected_rows=520 |
| 17 | Gold customer lifetime value matches independent reference row by row | PASS | actual_rows=250 expected_rows=250 |
| 18 | Gold revenue and units totals match reference | PASS | actual={'revenue': '543002.50', 'units': 7360} expected=543002.50/7360 |
| 19 | Trino UPDATE advances Nessie main commit | PASS | 530a1038c8b3 -> d45b35b26d60 |
| 20 | Trino UPDATE changed current row note | PASS | actual=updated |
| 21 | Spark reads Trino-written state from main | PASS | spark=updated |
| 22 | Historical Nessie branch preserves pre-update value | PASS | branch_note=baseline branch_count=1 |
| 23 | Nessie reference assignment rolls main back to baseline state | PASS | note_after_rollback=baseline |
| 24 | Schema evolution adds loyalty_tier column while historical branch keeps old schema | PASS | before=['customer_id', 'name', 'city', 'created_at', 'updated_at'] after=['customer_id', 'name', 'city', 'created_at', 'updated_at', 'loyalty_tier'] historical=['customer_id', 'name', 'city', 'created_at', 'updated_at'] |
| 25 | Schema evolution updated new column for C0001 and left other rows null | PASS | {'populated_loyalty_tier': 1, 'total': 250} |
| 26 | Historical branch row count matches pre-evolution table | PASS | historical_count=250 |
| 27 | Spark version is 3.5.10 | PASS | 3.5.10 |
| 28 | Trino version is 484 | PASS | 484 |
| 29 | Iceberg snapshots metadata table is populated | PASS | snapshots=1 |
| 30 | Iceberg files metadata table lists Parquet files under s3://warehouse | PASS | files=4 |
| 31 | Gold table hidden partitioning creates one partition per active month | PASS | partitions=4 months=['2026-01', '2026-02', '2026-03', '2026-04'] |
| 32 | Partition-filtered revenue query matches reference | PASS | actual={'rows': 153, 'revenue': '154426.10'} expected={'rows': 153, 'revenue': Decimal('154426.10')} |
| 33 | Nessie branch isolated write from main | PASS | main_before=1 branch=2 main_while=1 |
| 34 | Nessie merge makes branch write visible on main | PASS | main_after=2 |
| 35 | Nessie references include main and feature branch | PASS | ['feature-price-correction', 'history-baseline', 'history-schema-evolution', 'main'] |
| 36 | Nessie main hash advanced after merge | PASS | before=411556ada56b after=8730c70b035c |
| 37 | Nessie Iceberg REST config exposes warehouse | PASS | specVersion=2.2.0 |
| 38 | Catalog lists expected bronze, silver, and gold tables | PASS | {'bronze': ['customers_raw', 'order_items_raw', 'orders_raw'], 'gold': ['customer_lifetime_value', 'daily_category_revenue'], 'silver': ['customers', 'order_items', 'order_items_rejected', 'orders', 'orders_rejected']} |
