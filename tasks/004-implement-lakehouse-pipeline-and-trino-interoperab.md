---
id: "004"
title: "Implement lakehouse pipeline and Trino interoperability"
type: "feature"
status: "done"
created_at: "2026-12-22"
updated_at: "2026-12-22"
---

# [Feature] Implement lakehouse pipeline and Trino interoperability

## Description
Implement the deterministic e-commerce dataset, landing upload, Spark bronze/silver/gold Iceberg pipeline, Dagster asset graph, Nessie catalog operations, and Trino read/write interoperability evidence.

## Acceptance Criteria
- [x] Deterministic generator produces two batches and SHA-256 manifest uploaded to SeaweedFS landing bucket
- [x] Bronze append-style tables preserve raw row counts
- [x] Silver layers type, deduplicate, quarantine invalid records, and MERGE latest records idempotently
- [x] Gold marts compute daily category revenue with hidden month partition and customer lifetime value
- [x] Dagster materializes raw_landing, bronze_tables, silver_tables, gold_tables, lakehouse_audit successfully
- [x] Trino reads the same Iceberg tables through Nessie REST Catalog and native S3
- [x] Trino UPDATE and Spark read prove multi-engine write interoperability, with Nessie branch history, rollback, and schema evolution evidence
- [x] Independent reference calculation matches Spark results row by row for gold tables

## Context / Notes
- Target files: lakehouse/, tests/verify.py evidence inputs
- Dependencies: task-002
- Observed result: bronze 275/1650/4024 rows, silver 250/1600/4001 rows, rejected 7/5 rows, gold 520 revenue rows and 250 LTV rows, revenue total 543002.50
