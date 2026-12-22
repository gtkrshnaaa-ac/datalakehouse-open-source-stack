# Software Selection

## Selected Stack

| Layer | Software | Version | License | Why selected |
| --- | --- | --- | --- | --- |
| Object storage | SeaweedFS | 4.59 | Apache-2.0 | Actively maintained S3-compatible object storage, single-binary lab deployment, Filer UI for evidence |
| Table format | Apache Iceberg | 1.12.0 | Apache-2.0 | Open table format with ACID commits, schema and partition evolution, hidden partitioning, broad engine support |
| Catalog and versioning | Project Nessie | 0.110.2 | Apache-2.0 | Iceberg REST Catalog, namespaces and tables, Git-like branches, commits, merges, reference rollback |
| Batch compute | Apache Spark | 3.5.10 | Apache-2.0 | Mature batch ETL, PySpark SQL and DataFrame APIs, native Iceberg runtime, MERGE and DDL support |
| Interactive query | Trino | 484 | Apache-2.0 | Distributed SQL, Iceberg REST connector, native S3, metadata tables, Web UI, independent engine proof |
| Orchestration | Dagster | 1.13.29 | Apache-2.0 | Asset-centric graph matches medallion layers, typed resources, local development mode, run metadata UI |

All six are free and open source under Apache-2.0. Version pins were checked against official registries on 2026-12-22. Dagster is pinned to 1.13.29 because 1.13.30 and later require Python 3.11 while the official Spark 3.5.10 Python image ships Python 3.10.

## Why Not a Single Software

| Candidate | Verdict | Main reason |
| --- | --- | --- |
| Databricks Lakehouse | Rejected | Proprietary, fails the free/open-source requirement |
| Apache Doris | Rejected as full lakehouse | Integrated analytical database with internal storage, not an open object-storage table format stack; external Iceberg access is federation rather than full lakehouse management |
| StarRocks | Rejected as full lakehouse | Similar MPP analytical database trade-off; not an open table format and catalog layer |
| DuckDB | Rejected as main stack | Excellent embedded OLAP with Iceberg and S3 extensions, but single-process oriented and lacks a server catalog and orchestration layer |
| Apache Spark alone | Rejected | Compute only; needs storage, catalog, and table format |
| Apache Iceberg alone | Rejected | Table format and metadata specification only; no storage bytes, compute, or SQL service |
| SeaweedFS alone | Rejected | Object storage only |
| Trino alone | Rejected | Query engine only |
| Dagster alone | Rejected | Orchestrator only |

A composable six-layer stack is the honest answer for this assignment.

## Rejected Alternatives by Layer

| Layer | Rejected alternatives | Reason |
| --- | --- | --- |
| Object storage | MinIO | Public Docker Hub repository returned 404 and Quay manifest access returned 401 during live check on 2026-12-22; latest GitHub release was October 2025; also AGPL-3.0 |
| Object storage | Ceph, HDFS, local filesystem | Ceph requires many daemons and memory; HDFS is not S3 native; local filesystem lacks S3 contract |
| Object storage | RustFS, VersityGW | Newer Apache-2.0 S3 gateways with less deployment evidence for this lab |
| Table format | Delta Lake | Strong Spark ecosystem, but Iceberg has broader multi-engine REST catalog support for Spark and Trino |
| Table format | Apache Hudi | Upsert and incremental focused; adds table service concepts beyond lab scope |
| Table format | Apache Paimon | Streaming lakehouse focused with Flink; lab is batch medallion pipeline |
| Table format | Plain Parquet with Hive partitions | No ACID commits, snapshot history, field-ID schema evolution, or safe multi-engine concurrency |
| Catalog | Hive Metastore | Mature but lacks Git-like branches, commits, merge, and reference rollback; Thrift service heavier |
| Catalog | Apache Polaris | REST catalog with RBAC, but requires PostgreSQL and bootstrap credentials for a heavier lab |
| Catalog | Lakekeeper | Lightweight Rust REST catalog, but no branch and merge demonstration |
| Catalog | Hadoop or JDBC catalog | No shared transactional versioning service for the proof |
| Compute | Apache Flink | Streaming-first; batch lab does not need stateful streaming complexity |
| Compute | DuckDB, Dask, MapReduce | Embedded or smaller analytics ecosystem; MapReduce is legacy |
| Query | PrestoDB, Dremio, ClickHouse | Fork or vendor-driven or not Iceberg REST focused; Trino provides needed connector and UI |
| Orchestration | Apache Airflow | Task-centric and heavier: scheduler, webserver, metadata database, worker |
| Orchestration | Prefect, Luigi, shell scripts | Less asset-centric warehouse lineage or older tooling |

## MinIO Evaluation Note

Live registry checks on 2026-12-22 found the MinIO Docker Hub repository returning 404, Quay manifest access returning 401, and the latest GitHub release dated 2025-10-15. SeaweedFS 4.59 was selected because it is actively maintained, Apache-2.0, supports the core S3 operations used by Iceberg, and provides a Filer UI for evidence capture. SeaweedFS unsupported operations such as bucket notifications, bucket replication, and `SelectObjectContent` are not used by the lab.

## Nessie REST Catalog Behavior Note

Nessie intentionally exposes only the Iceberg snapshot corresponding to the selected Nessie commit through `/iceberg`. Table history is held in the Nessie commit graph and references. In this lab, historical state is queried through a Nessie branch such as `http://nessie:19120/iceberg/history-baseline/`, and rollback is performed by reassigning the main reference to an earlier commit hash. Iceberg native snapshot-ID time travel is a feature of catalogs that return full snapshot lists, which Nessie's REST catalog deliberately does not.
