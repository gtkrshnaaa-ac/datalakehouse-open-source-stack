# Open-Source Data Lakehouse Reference Stack with SeaweedFS, Apache Iceberg, Project Nessie, Apache Spark, Trino, and Dagster

**Course:** Data Lakehouse, Week 15<br>
**Program:** Magister Teknologi Informasi, Universitas Teknologi Digital Indonesia<br>
**Author:** gtkrshnaaa<br>
**Repository:** https://github.com/gtkrshnaaa-ac/datalakehouse-open-source-stack<br>
**Document status:** Implemented and verified (v1.0). The containerized stack runs end to end. The independent verification suite passes 38 of 38 checks, and 10 of 10 browser screenshots pass dimension, size, and SHA-256 manifest validation.

## Abstract

The week 15 assignment asks which free and open-source software would be used to build a data lakehouse, and requires either a single software that covers every lakehouse component or several software components whose relationships are clearly understood. This repository answers that question with a defensible multi-software design and a reproducible containerized laboratory plan.

The selected stack is **SeaweedFS** for object storage, **Apache Iceberg** for the open table format, **Project Nessie** for the Iceberg REST catalog and Git-like branching, **Apache Spark** for batch ETL, **Trino** for interactive SQL, and **Dagster** for orchestration. Every component is licensed under Apache-2.0, pinned to a live-verified release, and connected through open protocols: the S3 API, the Iceberg REST Catalog API, and the Iceberg table specification.

The implemented laboratory generates a deterministic two-batch e-commerce dataset and materializes 520 gold revenue rows and 250 customer lifetime value rows. The verification suite reports 38 of 38 checks passing, including row-by-row agreement with an independent Python reference, ACID commit and Nessie reference versioning, rollback, schema evolution, hidden month partitioning, cross-engine Spark and Trino consistency, Nessie branch isolation and merge, and SHA-256 landing manifests. Ten 1920x1080 browser screenshots document SeaweedFS, Nessie, Dagster, and Trino evidence.

This document is the final implementation report for week 15. It contains the assignment answer, six inside-out software deep dives, integration contracts, observed results, verification evidence, limitations, and reproduction instructions. All reported values were produced by executed tests inside Docker.

## Table of Contents

- [1. Assignment Question and Direct Answer](#1-assignment-question-and-direct-answer)
- [2. Why Several Software Components Instead of One](#2-why-several-software-components-instead-of-one)
- [3. Components and Relationships](#3-components-and-relationships)
  - [3.1 Software Specification Summary](#31-software-specification-summary)
  - [3.2 SeaweedFS Deep Dive](#32-seaweedfs-deep-dive)
  - [3.3 Apache Iceberg Deep Dive](#33-apache-iceberg-deep-dive)
  - [3.4 Project Nessie Deep Dive](#34-project-nessie-deep-dive)
  - [3.5 Apache Spark Deep Dive](#35-apache-spark-deep-dive)
  - [3.6 Trino Deep Dive](#36-trino-deep-dive)
  - [3.7 Dagster Deep Dive](#37-dagster-deep-dive)
  - [3.8 Integration Lifecycles and Protocol Contracts](#38-integration-lifecycles-and-protocol-contracts)
  - [3.9 Alternatives Comparison Matrix](#39-alternatives-comparison-matrix)
  - [3.10 Presentation Defense Notes](#310-presentation-defense-notes)
- [4. Architecture at a Glance](#4-architecture-at-a-glance)
- [5. What the Laboratory Proves and Observed Results](#5-what-the-laboratory-proves-and-observed-results)
- [6. Product Requirements Summary](#6-product-requirements-summary)
- [7. Implementation Status and Task History](#7-implementation-status-and-task-history)
- [8. Repository Structure](#8-repository-structure)
- [9. Reproduction Interface](#9-reproduction-interface)
- [10. Scope and Limitations](#10-scope-and-limitations)
- [11. References](#11-references)

## 1. Assignment Question and Direct Answer

The assignment question is:

> If assigned to build a data lakehouse, which software would be used?
> 1. The software must be free/open source.
> 2. Either one software may cover every lakehouse component, or more than one software may be combined. If more than one is used, the relationships between the software must be understood. If only one is used, the components inside that software that form the lakehouse must be understood.

The direct answer is a **six-software open-source stack**:

| Lakehouse component | Selected software | License | Role in the stack |
| --- | --- | --- | --- |
| Object storage | SeaweedFS 4.59 | Apache-2.0 | Stores raw landing files, Parquet data files, Iceberg manifests, and metadata under an S3-compatible API |
| Table format | Apache Iceberg 1.12.0 | Apache-2.0 | Provides table schemas, snapshots, ACID commits, schema evolution, hidden partitioning, and time travel |
| Catalog and versioning | Project Nessie 0.110.2 | Apache-2.0 | Exposes an Iceberg REST Catalog, registers namespaces and tables, and adds Git-like branches, commits, and merges |
| Batch compute | Apache Spark 3.5.10 | Apache-2.0 | Runs PySpark jobs that ingest raw files and produce bronze, silver, and gold Iceberg tables |
| Interactive query engine | Trino 484 | Apache-2.0 | Queries the same Iceberg tables through SQL and proves multi-engine interoperability |
| Orchestration | Dagster 1.13.29 | Apache-2.0 | Materializes pipeline assets in dependency order and records lineage and run evidence |

The design deliberately separates storage, table semantics, catalog state, compute, query, and orchestration. Each layer can be replaced independently, and every boundary between layers uses an open interface rather than a vendor-specific integration.

## 2. Why Several Software Components Instead of One

A single software option was evaluated first, because the assignment explicitly allows it. The analysis rejects a single component for this use case for the following reasons:

| Candidate single software | Verdict | Reasoning |
| --- | --- | --- |
| Databricks Lakehouse Platform | Rejected | Not free/open source; fails condition 1 |
| Apache Doris or StarRocks | Rejected as a full lakehouse | Integrated analytical database, but the storage and table layer is internal rather than an open object-storage table format; external Iceberg/Hudi/Delta access is primarily federation, not a complete open lakehouse stack |
| DuckDB | Rejected as the main stack | Excellent embedded OLAP engine with Iceberg and S3 extensions, but single-process oriented, without a server-side catalog, orchestration, or multi-user service layer |
| Apache Spark alone | Rejected | Compute only; needs a storage layer, catalog, and table format such as Iceberg or Delta Lake |
| Apache Iceberg alone | Rejected | Table format and metadata specification only; does not store bytes, schedule jobs, or serve SQL |
| SeaweedFS alone | Rejected | Object storage only; no table semantics, catalog, or query engine |
| Trino alone | Rejected | Query engine only; no storage, ingestion, table management, or orchestration |

The honest engineering answer is that no single open-source project covers all lakehouse layers with production maturity while preserving open storage and open table formats. A composable stack is therefore used. The detailed comparison, including rejected alternatives for each layer, is documented in section 3.9 and in [`docs/software-selection.md`](docs/software-selection.md). The product requirements are captured in [`PRD.md`](PRD.md).

A secondary practical finding from live registry checks on 2026-12-22: MinIO is often listed as the default local S3 service, but its public container image was not pullable from Docker Hub (404) or Quay (401), and its latest GitHub release was dated October 2025. SeaweedFS 4.59 was selected instead because it is actively maintained, Apache-2.0 licensed, and provides an S3 gateway plus a filer UI suitable for evidence capture.

## 3. Components and Relationships

The assignment requires understanding how multiple software components relate. The relationships are concrete protocol-level dependencies:

| From | To | Protocol or interface | Purpose |
| --- | --- | --- | --- |
| Dagster | Spark | Python asset functions and SparkSession | Starts PySpark work in dependency order |
| Spark | Project Nessie | Iceberg REST Catalog API over HTTP | Creates namespaces and tables, commits snapshots, reads current table metadata |
| Spark | SeaweedFS | S3 API | Writes Parquet files, manifest files, and Iceberg metadata JSON |
| Trino | Project Nessie | Iceberg REST Catalog API over HTTP | Resolves current namespace, table, and snapshot metadata |
| Trino | SeaweedFS | S3 API with native S3 file system | Reads and writes table data and metadata files |
| Trino | Browser / SQL client | HTTP and JDBC | Serves interactive SQL and the Trino Web UI |
| Dagster | Browser | HTTP UI | Shows asset graph, materializations, and run logs |
| Nessie | Browser | HTTP UI | Shows catalog contents, branches, commits, and merges |
| SeaweedFS | Browser | Filer UI over HTTP | Shows bucket layout and physical Parquet and metadata files |

End-to-end flow for a table creation and query:

1. Dagster triggers the bronze asset in its dependency graph.
2. Spark asks the Nessie Iceberg REST Catalog to create or load a table under a namespace such as `bronze`.
3. Spark writes Parquet data files and Iceberg metadata files to the `warehouse` bucket in SeaweedFS using the S3 API.
4. Spark commits the new snapshot through Nessie. A commit is atomic: readers see either the previous snapshot or the new snapshot.
5. Trino resolves the same table through Nessie and reads the referenced metadata and Parquet files directly from SeaweedFS.
6. A branch in Nessie isolates a Spark write. Main remains unchanged until the branch is merged, after which Trino sees the new state on main.

What breaks when one component is removed:

| Missing component | Consequence |
| --- | --- |
| SeaweedFS | No durable storage for raw files, Parquet, or Iceberg metadata |
| Apache Iceberg | No ACID snapshots, schema evolution, hidden partitioning, or time travel on object storage |
| Project Nessie | No shared catalog state, no branch isolation, and no atomic pointer update for table metadata |
| Apache Spark | No batch ETL path to transform raw landing files into curated tables |
| Trino | No low-latency interactive SQL layer or independent query engine to validate table interoperability |
| Dagster | No dependency-aware pipeline execution, lineage, or orchestrator run evidence |

### 3.1 Software Specification Summary

| Software | Language and runtime | Architectural style | Main internal modules | Lab deployment | Primary reason for selection |
| --- | --- | --- | --- | --- | --- |
| SeaweedFS 4.59 | Go | Distributed object and file store with separate control, data, metadata, and gateway planes | Master, volume server, filer, S3 gateway, admin and worker, `weed` CLI | Single all-in-one container with named data volume, S3 on 8333, filer UI on 8888 | Apache-2.0, actively maintained, S3-compatible, lightweight single-node footprint, filer UI for evidence |
| Apache Iceberg 1.12.0 | Java library and open specification | Open table format with immutable metadata tree and catalog-managed atomic commit pointer | Table metadata JSON, manifest list, manifests, data files, delete files, snapshots and refs, catalog API, engine runtimes | Embedded library in Spark and Trino; no standalone Iceberg server | Engine-neutral ACID tables, schema and partition evolution, time travel, strong multi-engine support |
| Project Nessie 0.110.2 | Java on Quarkus | Transactional catalog with Git-like references, commits, and merges | Nessie server, Iceberg REST Catalog endpoint, version store, reference and content model, warehouse and credential service, web UI, GC | Single container on 19120 with `main` branch and feature branch proof; in-memory version store in lab | Iceberg REST Catalog, branch isolation, multi-table atomic commits, no data copying, Apache-2.0 |
| Apache Spark 3.5.10 | Scala and JVM with Python API through PySpark | Distributed batch compute engine using driver, executors, DAG scheduling, and Catalyst/Tungsten SQL execution | Driver, executors, DAG scheduler, task scheduler, shuffle manager, block manager, Catalyst optimizer, Tungsten, DataFrame and SQL APIs, DataSource V2, Spark UI | Runs in local mode inside the Dagster pipeline container with capacity derived from container limits | Mature batch ETL, SQL and DataFrame transformations, native Iceberg Spark runtime, MERGE and DDL support |
| Trino 484 | Java | Distributed SQL query engine with coordinator, workers, and pluggable connectors | Coordinator, workers, connector SPI, Iceberg connector, native S3 file system, query planner and optimizer, resource groups, Web UI, JDBC and CLI clients | Single-node coordinator container on 8080 with `lakehouse` Iceberg catalog pointing to Nessie and SeaweedFS | Fast interactive SQL, second engine for interoperability proof, Iceberg REST catalog, metadata tables and time travel SQL |
| Dagster 1.13.29 | Python | Asset-centric orchestrator with web UI, daemon, and instance metadata store | Definitions and code location, software-defined assets, asset checks, resources, I/O managers, Dagster instance, webserver, daemon, run launchers, CLI | Single development container on 3000 using `dagster dev`, SQLite instance storage, executes PySpark assets in-process | Asset graph maps directly to bronze, silver, and gold tables; strong local UI and lineage evidence; Apache-2.0 |

### 3.2 SeaweedFS Deep Dive

**Identity.** SeaweedFS is an Apache-2.0 distributed storage system written in Go. It exposes an S3-compatible object API, a POSIX-like filer, and lower-level blob APIs. The lab pins SeaweedFS 4.59. SeaweedFS is not a table format and not a query engine; it is the object storage foundation that holds raw landing files, Parquet data files, Iceberg Avro manifests, and Iceberg JSON metadata.

**Internal components and functions.**

| Component | Function | How it works | Lab usage |
| --- | --- | --- | --- |
| Master server | Cluster control plane | One master or a Raft quorum of masters tracks cluster topology, assigns volume IDs and file IDs, and records which volume lives on which volume server. It is not on the data read path after a client caches the volume location. Default HTTP port 9333, gRPC 19333 | Single master inside the all-in-one `weed` process; stores topology in the named data volume |
| Volume server | Data plane | Stores blobs as needles in append-only volume files (`.dat`) with an index (`.idx`) mapping needle keys to offsets for O(1) reads. Handles replication and erasure coding at volume level. Default HTTP port 8080, gRPC 18080 | Stores actual bytes for `landing` and `warehouse` buckets |
| Filer | Metadata plane | Maps paths and directories to chunks and organizes them as a filesystem over the blob store. Metadata is kept in a pluggable store such as LevelDB, RocksDB, SQLite, Redis, MongoDB, or distributed databases. HTTP port 8888 with a browser UI | Runs in the same container; filer UI provides visual evidence of Parquet and metadata layout |
| S3 gateway | Protocol adapter | Translates S3 API calls into filer and volume operations, handles SigV4 credentials and bucket policies, and supports multipart uploads, versioning, object lock, lifecycle, tagging, CORS, and presigned URLs | Endpoint `http://seaweedfs:8333` used by Spark, Trino, and verification tools with path-style access |
| Admin and worker | Maintenance plane | Runs background jobs such as vacuum, volume balancing, garbage collection, and erasure coding | Not configured as separate services in the lab; cleanup is handled by full stack teardown |
| `weed` CLI and shell | Operations | Single binary that can run individual services or an all-in-one server; `weed shell` offers cluster operations | Used by bootstrap scripts to create credentials and buckets, and by evidence scripts to list objects |
| FUSE, WebDAV, and CSI | Additional access interfaces | Mounts or exposes the filer as filesystem or storage API | Out of scope for the lab |

**Write and read mechanics.** On write, the client asks the master for a file ID and volume location, streams data to volume servers, and records the path mapping through the filer. On read, the client resolves the path through the filer, then fetches bytes directly from volume servers. The master does not carry object payloads, and filers carry metadata rather than object bytes, so storage throughput scales with volume servers.

**S3 capability boundary.** SeaweedFS supports core object operations, multipart upload, bucket and object tagging, versioning, Object Lock with retention and legal hold, lifecycle configuration, CORS, bucket policies, IAM, and STS. Known unsupported operations include `SelectObjectContent`, bucket notifications, bucket replication, and S3 Object Lambda; several analytics, inventory, and metrics configuration APIs are stubs. The lab relies only on core bucket, object, list, delete, and multipart operations, which keeps the compatibility surface small and testable.

**Strengths.**

- Simple Go deployment with a single binary and modest memory footprint for a lab.
- O(1) blob lookup through volume indexes and append-only volumes, suitable for many objects.
- Real S3-compatible gateway so Spark, Trino, and Python S3 clients use standard APIs.
- Filer UI and filesystem abstraction make physical layout inspectable for evidence.
- Horizontal scaling path through additional volume servers, replication, and erasure coding.
- Apache-2.0 license and active maintenance in 2026.

**Weaknesses and lab mitigations.**

| Weakness | Impact | Lab mitigation |
| --- | --- | --- |
| S3 compatibility is broad but not complete; notifications, bucket replication, and Select are unsupported | Some S3-dependent tools may fail | Use only core object APIs required by Iceberg and S3 clients |
| Default replication code in a single-node lab gives no redundancy | Node loss loses data | Lab is disposable and reproducible; named volume persists only during verification |
| Single master is a single point of failure | Control plane outage stops writes | Accepted for local lab; production requires three masters |
| Filer metadata durability depends on configured store | Default local LevelDB is not a clustered HA store | Named volume plus full bootstrap; production uses external metadata store |
| Operational tasks such as vacuum, balancing, and garbage collection need planning | Disk can retain deleted data until vacuum | Clean teardown removes volumes; production runs admin workers |
| Community and ecosystem are smaller than MinIO or Ceph | Fewer third-party guides | Pin version, test exact S3 operations in verification suite |

**Why not MinIO, Ceph, RustFS, or HDFS.** MinIO is the common local S3 choice, but live registry checks on 2026-12-22 found its public Docker Hub repository returning 404, Quay returning 401 for manifest access, and the latest GitHub release dated October 2025. MinIO is also AGPL-3.0 licensed while selected components are Apache-2.0. Ceph provides production-grade object storage but requires many daemons and far more memory, which conflicts with the 50 percent laptop budget. RustFS and VersityGW are newer Apache-2.0 S3 alternatives with less deployment evidence for this lab. HDFS is a distributed filesystem, not S3 native, and heavyweight for a single laptop.

**Lab configuration intent.** SeaweedFS runs as one container using a named data volume. Bootstrap creates two buckets: `landing` for immutable raw CSV files and checksums, and `warehouse` for Iceberg data and metadata. Access uses a locally generated access key and secret with SigV4, path-style addressing, and endpoint `http://seaweedfs:8333`. The filer UI is published only on `127.0.0.1:8888` for screenshot capture.

### 3.3 Apache Iceberg Deep Dive

**Identity.** Apache Iceberg is an Apache-2.0 open table format specification with Java reference libraries and engine integrations. The lab pins Iceberg 1.12.0 and uses format version 2. Iceberg does not store bytes and does not execute queries; it defines how table state, schemas, partitions, snapshots, and file manifests are represented so that multiple engines can read and write the same table safely on object storage.

**Internal architecture and metadata hierarchy.**

| Layer or artifact | Function | Format and contents | Produced or used by |
| --- | --- | --- | --- |
| Catalog entry | Maps a table identifier to the current table metadata file location | Catalog implementation specific; in this lab Nessie REST Catalog stores table content pointers | Spark, Trino, Nessie |
| Table metadata file | Root of a table version | JSON containing table UUID, format version, schema list and schema IDs, partition specs, sort orders, table properties, snapshot log, current snapshot ID, refs, and statistics | Iceberg library on commit and load |
| Snapshot | Immutable description of table content at a point in time | Snapshot ID, parent snapshot ID, sequence number, timestamp, operation summary, manifest list location | Each write or delete operation |
| Manifest list | Index of manifests that make up one snapshot | Avro file with manifest paths, partition field summaries, added and existing file counts, sequence bounds | Snapshot commit and scan planning |
| Manifest file | List of data and delete files with metadata for pruning | Avro rows with file status, partition tuple, file path, file size, record count, column-level lower and upper bounds, null counts | Written on commit; read during planning |
| Data file | Actual table rows | Parquet by default; ORC and Avro supported | Spark and Trino writers; readers scan only selected files |
| Delete file | Row-level deletion representation | Position delete files and equality delete files in format v2; v3 adds deletion vectors and row lineage, which Trino 484 marks experimental | Spark and Trino writers for UPDATE, DELETE, MERGE |
| References | Named pointers to snapshots | `main` branch, optional branches, tags stored in table metadata refs | Time travel queries and rollback |

**Commit path.** A writer first writes new data files to object storage. It then writes manifest files, a manifest list, and a new table metadata JSON file. Finally it asks the catalog to atomically swap the table pointer from the old metadata file to the new metadata file using optimistic concurrency. If another writer committed first, the commit fails and the engine retries against the newer metadata. Because data files and metadata files are immutable, readers that already loaded a snapshot continue reading that snapshot without seeing partial writes. Iceberg documents this atomic pointer swap as the basis for serializable isolation.

**Read and scan planning path.** A reader loads table metadata from the catalog, selects a snapshot, reads the manifest list, and prunes manifests using partition value summaries. It then reads candidate manifests and prunes data files using partition tuples and column statistics such as min and max values and null counts. Only matching data files become scan tasks. This is why Iceberg avoids listing object storage directories during planning and why partition evolution does not require rewriting old files.

**Feature map.**

| Feature | Mechanism | How the lab proves it |
| --- | --- | --- |
| ACID commits and snapshot isolation | Immutable files plus atomic catalog pointer swap with optimistic retry | Trino UPDATE advances the Nessie commit; Spark reads the committed state; Iceberg snapshot metadata is inspected |
| Schema evolution | Columns tracked by stable field IDs, not by position; ADD, DROP, RENAME, and reorder operations do not rewrite data files | `ALTER TABLE ADD COLUMN loyalty_tier` updates current schema, old rows return null, new value populates C0001, and the historical Nessie branch keeps the old schema |
| Hidden partitioning | Partition specs use transforms on source columns: identity, bucket, truncate, year, month, day, hour, void | `gold.daily_category_revenue` partitioned by `month(order_date)`; `$partitions` shows 4 month partitions and `$files` shows 4 Parquet files |
| Partition evolution | New partition spec applies to new writes; old files keep old spec and remain readable | Documented design capability; optional extension test |
| Time travel and history | Iceberg snapshot IDs and timestamps on catalogs with full snapshot history; in this Nessie REST stack, Nessie commits and references are the history mechanism | Historical branch `history-baseline` returns baseline while main returns updated; branch isolation and rollback verified |
| Rollback | Set table pointer back to an earlier snapshot or reassign a Nessie branch to an earlier commit | Nessie `PUT` reassigns main from updated commit to baseline commit; Trino reads restored baseline value |
| Metadata tables | Expose snapshots, manifests, files, partitions, refs, history, and entries as SQL tables | Trino queries `$snapshots`, `$files`, `$partitions`, `$manifests`; 520 revenue rows, 4 files, 4 month partitions observed |
| Row-level changes | `table_changes` table function in Trino; MERGE, UPDATE, DELETE support | Trino UPDATE on version demo table; evidence records new commit and changed value |
| Sort orders and statistics | Optional sorted write layout and column statistics | Gold tables rely on partition pruning; `ANALYZE` may be used for join statistics |

**Strengths.**

- Engine-neutral open specification with Spark, Trino, Flink, Hive, Presto, and other integrations.
- True SQL-like table semantics on object storage: atomic commits, snapshot isolation, schema evolution, partition evolution, and time travel.
- Hidden partitioning prevents user mistakes such as wrong partition columns or duplicate partition columns.
- Column-level statistics and manifest pruning reduce files scanned and improve planning.
- Stable field IDs make schema changes safe across engines and historical snapshots.
- Broad open-source community and active release cadence.

**Weaknesses and lab mitigations.**

| Weakness | Impact | Lab mitigation |
| --- | --- | --- |
| Not a storage engine or compute engine | Needs object storage, catalog, and engines around it | Explicit six-component architecture documents the surrounding tools |
| Small files accumulate after frequent incremental writes | Planning and scan overhead grows | Small batch count in lab; document compaction via `rewrite_data_files` or Trino `optimize` |
| Snapshots and metadata files accumulate | Metadata and storage grow | Document `expire_snapshots`, `remove_orphan_files`, and manifest rewrite procedures |
| Commit conflicts under concurrent writers | Writers must retry and merge conflicting changes | Lab serializes writes through Dagster; concurrency behavior explained conceptually |
| Delete files add read overhead and engine differences | Some features such as `table_changes` do not support delete files in Trino | Keep row-level demo isolated; document engine limits |
| Spec version 3 features are still maturing in engines | Feature parity differs across engines | Pin format version 2 for the lab; mention v3 as future work |
| Requires catalog and maintenance discipline | Misconfiguration causes lost pointers or orphan files | Nessie catalog pinned and verified; maintenance documented in operations docs |

**Why not Delta Lake, Apache Hudi, or Apache Paimon.** Delta Lake is Apache-2.0 and strong in the Spark ecosystem, with Delta Kernel and UniForm improving interoperability, but Iceberg has broader multi-engine adoption for the exact Spark and Trino pair used here and a mature REST catalog ecosystem. Apache Hudi is Apache-2.0 and excels at upsert-heavy and incremental pipelines on Spark and Flink, but its table services and write patterns add operational concepts beyond this lab's focus on open table semantics and multi-engine reads. Apache Paimon is Apache-2.0 and designed for streaming lakehouse workloads with Flink, while this lab focuses on batch medallion pipelines with Spark and Trino. Plain Parquet with Hive-style partitions is simple but lacks atomic commits, schema evolution by field ID, snapshot isolation, and reliable multi-engine concurrency.

**Lab configuration intent.** Iceberg format version 2 tables use Parquet data files, compressed with Snappy or Zstandard as pinned in table properties, stored under `s3://warehouse/<namespace>/<table>/`. Table metadata, manifests, and manifest lists live under the table `metadata/` prefix. Spark uses the Iceberg Spark runtime with catalog type `rest`, and Trino uses the Iceberg connector with `iceberg.catalog.type=rest` and native S3 file system access.

### 3.4 Project Nessie Deep Dive

**Identity.** Project Nessie is an Apache-2.0 transactional catalog for data lakes with Git-like semantics, written in Java on Quarkus. The lab pins Nessie 0.110.2. Nessie is not a storage engine and not a query engine. It is the catalog and version-control layer that stores table pointers, namespaces, commits, branches, and tags, and it exposes both the Iceberg REST Catalog API and the native Nessie REST API.

**Internal components and functions.**

| Component | Function | How it works | Lab usage |
| --- | --- | --- | --- |
| Nessie server | REST API and UI process | Lightweight Java Quarkus service serving `/api/v2` native Nessie API, `/iceberg` Iceberg REST Catalog API, and a browser UI on port 19120 | Single container; published on `127.0.0.1:19120` |
| Version store | Persistence of commit history and references | Pluggable backend. Options include `IN_MEMORY` for development, `ROCKSDB` for single-node production, `JDBC2` for PostgreSQL production, `MONGODB2`, `CASSANDRA2`, `DYNAMODB`, and `BIGTABLE`. In-memory and H2 are development only | Lab uses in-memory version store for disposable reproducibility; persisted catalog is a documented production requirement |
| Reference model | Branches, tags, and commit graph | References point to commit IDs in a commit log. Default branch is `main`. Each commit records operations, author, timestamp, and expected hash | `main` plus one feature branch for isolation and merge proof |
| Content model | Stores catalog objects per commit | Tree content keys include namespaces, Iceberg tables, and views. For Iceberg tables, content values include metadata location, snapshot ID, schema ID, spec ID, sort order ID, and table location | Tracks `bronze`, `silver`, `gold` namespaces and all tables |
| Catalog and warehouse service | Iceberg REST Catalog behavior and object storage configuration | Requires at least one warehouse such as `s3://warehouse` and object store settings such as endpoint, region, path-style access, and credentials. Can vend storage configuration and credentials to clients | Configured with SeaweedFS endpoint and `warehouse` bucket; shared by Spark and Trino |
| Optimistic transaction engine | Conflict detection and atomic commits | Each operation sends expected state hash; server commits atomically across one or many tables and rejects stale commits with conflict responses for retry | Guarantees multi-table atomic catalog updates and branch isolation |
| Garbage collection service | Cleans unreferenced objects and old content values | Nessie GC identifies unreferenced content and metadata for removal based on retention configuration | Documented; optional in disposable lab |
| Auth layer | Authentication and authorization | Lab runs without auth on loopback; production supports bearer, OIDC, and related configurations | No auth only because ports bind to `127.0.0.1` in an isolated lab network |
| Client integrations | Engine and tool connectivity | Any Iceberg REST client can connect to `/iceberg`; Spark can additionally use Nessie Spark extensions for branch operations; CLI and REST calls manage references | Spark and Trino use REST Catalog; evidence scripts use Nessie REST API |

**Reference and branch behavior.** A branch is a named reference to a commit. Creating a branch is a metadata operation and does not copy data files. A Spark session connected to `http://nessie:19120/iceberg/feature-branch/` writes new Iceberg metadata and data for that branch. Main points to its own commit and stays unchanged. Merging the feature branch into main updates the main reference to a new commit if there is no conflict, so readers of main immediately see the merged table state. Because only metadata pointers change, branch and merge operations are fast and storage overhead is limited to newly written data and metadata files.

**Strengths.**

- Git-like data workflow: branch, commit, merge, tag, history, and diff at catalog level.
- Multi-table atomic commits, useful for pipelines that must update several tables consistently.
- No data copying for branches, because only metadata references are versioned.
- Standard Iceberg REST Catalog endpoint means engines do not need proprietary connectors.
- Warehouse configuration and credential vending can centralize object store settings.
- Supports optimistic isolation levels and conflict detection across concurrent writers.
- Apache-2.0 license and active 2026 releases.

**Weaknesses and lab mitigations.**

| Weakness | Impact | Lab mitigation |
| --- | --- | --- |
| Additional service to deploy and operate | More moving parts than a filesystem catalog | Single container with healthcheck; documented production persistence requirement |
| In-memory version store loses catalog state on restart | Tables disappear from catalog even if files remain in storage | Deploy/bootstrap always materializes pipeline fresh; production uses `JDBC2` with PostgreSQL or RocksDB |
| Catalog only, not a full governance platform | No rich lineage, PII discovery, or policy engine | Document OpenMetadata or DataHub as production extension, out of lab scope |
| Iceberg-centric content model | Non-Iceberg formats have limited or no catalog support | All lab tables are Iceberg tables |
| REST Catalog and credential vending features are newer than legacy Nessie catalog client | Configuration details may differ by client version | Pin exact Spark, Trino, Nessie versions and validate in integration gate M2/M4 |
| Merge conflicts require workflow discipline | Concurrent branch edits can conflict | Demo uses isolated single-writer branch; conflict handling documented |
| Smaller community than Hive Metastore | Fewer operational references | Pin version and capture configuration in repository |
| Java process memory overhead | Consumes part of 50 percent budget | Cap container memory and derive JVM heap percentage from container limit |

**Why not Hive Metastore, Apache Polaris, Lakekeeper, or a Hadoop catalog.** Hive Metastore is mature and widely supported, but it stores table and partition metadata in a relational schema without Git-like branches, commits, merge, or multi-table atomic versioning, and its Thrift service is heavier to integrate in a modern REST-first stack. Apache Polaris is an Apache incubating REST catalog with RBAC and multi-warehouse features, but it requires PostgreSQL, bootstrap credentials, and more moving parts for a week 15 lab. Lakekeeper is an Apache-2.0 Rust REST catalog backed by PostgreSQL with a lighter footprint, but Nessie adds the branch, tag, merge, and commit history demonstration that directly supports the proof of work. An Iceberg Hadoop catalog uses filesystem paths as metadata pointers and lacks a shared transactional catalog service, so concurrent writers cannot be coordinated safely.

**Lab configuration intent.** Nessie runs as `ghcr.io/projectnessie/nessie:0.110.2` with a healthcheck. It is configured with a default warehouse located at `s3://warehouse` and S3 settings pointing to `http://seaweedfs:8333` with path-style access and locally generated credentials. Spark uses `http://nessie:19120/iceberg/main/` and Trino uses the same base URI with warehouse `s3://warehouse/`. The branch proof creates branches from main and uses branch names in the Iceberg REST URI such as `http://nessie:19120/iceberg/feature-price-correction/`. Authentication is disabled only because the lab binds ports to loopback and runs on an isolated Compose network.

**Important observed behavior: Nessie Iceberg REST exposes one snapshot per commit.** This is an intentional Nessie design decision, not a defect in the lab. Nessie versions the whole catalog through its commit graph; to keep branch, tag, and cross-table consistency guarantees, the REST catalog returns only the Iceberg snapshot that corresponds to the selected Nessie commit. Snapshot history is therefore represented by Nessie commits and references rather than by an ever-growing Iceberg `snapshots` list inside each table metadata file. Practical consequences verified in this repository:

- Trino `$snapshots` on a Nessie-managed table shows the current snapshot, while the full history lives in Nessie commit history (`/api/v2/trees/<ref>/history`) and the Nessie UI.
- Time travel is performed by creating or using a Nessie branch or tag at an earlier commit and querying the table through that reference, for example `http://nessie:19120/iceberg/history-baseline/`. The lab verifies that the historical branch returns the baseline value while main returns the updated value.
- Rollback is performed by reassigning the main reference to the earlier commit hash. The lab verifies a `PUT /api/v2/trees/main@<currentHash>` operation restores the baseline state, after which Trino reads the baseline value again.
- Schema evolution is verified across references: the main branch gains `loyalty_tier` and populates C0001, while the historical branch still exposes the old schema and 250 rows.
- Table directories created through the Nessie warehouse receive a UUID-suffixed location such as `s3://warehouse/gold/daily_category_revenue_<uuid>/`, and a Nessie commit points to one current metadata file for each table.

The evidence is stored in `docs/evidence/iceberg_versioning.json`, `docs/evidence/iceberg_schema_evolution.json`, `docs/evidence/nessie_branch.json`, and `docs/evidence/iceberg_metadata_tables.json`. This nuance is also highlighted in the defense notes because it distinguishes superficial Iceberg feature memorization from real integration understanding.

### 3.5 Apache Spark Deep Dive

**Identity.** Apache Spark is an Apache-2.0 unified analytics engine for large-scale data processing, implemented primarily in Scala on the JVM with APIs for Python, SQL, R, and Java. The lab pins Spark 3.5.10 with Scala 2.12 and Python 3, using PySpark in local mode inside the Dagster pipeline container. Spark is the batch compute engine in this architecture.

**Internal components and functions.**

| Component | Function | How it works | Lab relevance |
| --- | --- | --- | --- |
| Driver program | Application control process | Runs the main function and creates `SparkContext` and `SparkSession`; translates actions into jobs, builds DAGs, schedules stages and tasks, tracks failures, and hosts Spark UI on port 4040 | Pipeline Python process runs driver in local mode |
| Cluster manager | Worker resource allocation | Standalone, YARN, or Kubernetes in distributed deployments; local mode uses the same JVM and threads instead of a cluster manager | Local mode avoids separate master and worker containers |
| Executors | Task execution and caching | JVM processes with task threads and memory storage; in local mode tasks execute in the driver JVM | Shares container memory cap with Dagster |
| DAG scheduler | Splits jobs into stages | Walks the RDD and DataFrame lineage graph, creates stages at shuffle boundaries, and submits stages as task sets | Explains why actions trigger work and transformations stay lazy |
| Task scheduler | Assigns tasks to executors | Schedules tasks by data locality, retries failed tasks, supports speculative execution | Single-process scheduler in lab |
| Shuffle manager | Redistributes data across partitions | Groups and sorts records by key for joins, aggregations, and window operations; spills to local disk when memory is insufficient | Keep shuffle partitions modest for small dataset |
| Block manager and memory manager | Caching and memory partitioning | Stores cached blocks, broadcast variables, and shuffle data; manages execution and storage memory regions and spills | Container memory cap limits cache and shuffle |
| Catalyst optimizer | SQL and DataFrame query optimization | Parses SQL or DataFrame plans into unresolved logical plans, resolves columns and tables against the catalog, applies rule-based optimizations such as predicate pushdown and column pruning, then creates physical plans with join selection and whole-stage code generation | Pushes Iceberg partition and column filters into scan planning |
| Tungsten execution engine | Low-level execution efficiency | Manages off-heap memory, binary data layout, cache-friendly sorting and aggregation, and generated Java code for whole-stage execution | Transparent to pipeline code; improves SQL efficiency |
| Spark SQL and DataFrame APIs | High-level programming interface | `DataFrame`, `Dataset`, SQL statements, built-in functions, and catalog operations such as `MERGE INTO`, `ALTER TABLE`, and `CALL` procedures | Used for bronze, silver, and gold jobs |
| PySpark bridge | Python API to JVM | Python driver communicates with JVM through Py4J; DataFrame operations run in the JVM; Python UDFs serialize data between Python workers and JVM | Pipeline code uses native SQL and DataFrame functions to minimize UDF overhead |
| DataSource V2 and Iceberg runtime | Pluggable table and catalog integration | Iceberg Spark runtime implements catalog, table, scan, write, and commit APIs; AWS bundle provides S3 file I/O | Spark writes Iceberg tables through Nessie REST Catalog |
| Libraries | Optional specialized APIs | Structured Streaming, MLlib, GraphX, Spark Connect | Out of scope for batch medallion pipeline |

**Execution flow.** DataFrame transformations are lazy and only build a logical plan. An action such as `count`, `write`, or `collect` triggers a job. Catalyst optimizes the plan, the DAG scheduler splits it into stages separated by shuffles, and the task scheduler runs one task per partition. If a task fails, the scheduler retries it; if an executor or task loses data, lineage recomputes lost partitions. In local mode all stages execute as threads in one JVM, which is why container memory and CPU caps directly govern Spark capacity.

**Strengths.**

- Mature, battle-tested batch processing engine with strong fault tolerance and scale-out path.
- Unified SQL, DataFrame, and Dataset API with rich built-in functions and window operations.
- Catalyst and Tungsten provide strong query optimization and code generation without manual tuning for simple workloads.
- Native Iceberg integration with MERGE, UPDATE, DELETE, ALTER TABLE, procedures, and metadata tables.
- PySpark allows pipeline code and Dagster asset code to share one Python language.
- Local mode runs in a single container, ideal for a laptop lab.

**Weaknesses and lab mitigations.**

| Weakness | Impact | Lab mitigation |
| --- | --- | --- |
| JVM memory overhead and tuning complexity | OOM or spills under low limit | Derive driver memory from container budget, use local[2], small deterministic dataset, low shuffle partitions |
| Startup latency is high compared with embedded engines | Slow interactive iteration and tests | Keep one SparkSession per pipeline run and avoid per-asset cluster startup where possible |
| Python UDFs incur serialization overhead | Slower transforms than native expressions | Use Spark SQL and built-in functions; avoid arbitrary Python UDFs in hot paths |
| Small-file production pattern from frequent writes | Slow scans later | Write a bounded number of batches; document Iceberg compaction |
| Dependency alignment across Spark, Scala, Iceberg, and AWS bundle | Runtime classpath errors | Pin exact artifact coordinates and checksum-verify JARs in image build |
| Not designed for low-latency high-concurrency serving | Poor fit for interactive dashboards under many users | Trino handles interactive SQL; Spark handles batch ETL |
| Python and JVM coexist in one container with Dagster | Higher memory pressure | Set Spark driver heap and Dagster process limits inside the container budget |

**Why not Flink, DuckDB, Dask, or MapReduce.** Apache Flink is excellent for event-time streaming and stateful stream processing, but the lab is a batch medallion pipeline and Flink adds streaming state and checkpoint complexity. DuckDB is an embedded analytical engine that is fast for local SQL, but it does not provide distributed batch processing or Spark-scale ecosystem breadth. Dask is a Python parallel computing framework with a smaller SQL and lakehouse ecosystem than Spark. MapReduce and Hive on MapReduce are legacy execution models with far higher latency and weaker DataFrame ergonomics. Spark is selected because it remains the most widely used open-source batch ETL engine with first-class Iceberg support.

**Lab configuration intent.** Spark runs inside the pipeline container built from the official Apache Spark 3.5.10 Scala 2.12 Java 17 Python 3 image, with Iceberg runtime `iceberg-spark-runtime-3.5_2.12:1.12.0` and `iceberg-aws-bundle:1.12.0` added and checksum-verified. The Spark catalog is named `lakehouse`, type `rest`, URI `http://nessie:19120/iceberg/main/`, warehouse `s3://warehouse/`, with S3 file I/O pointing to SeaweedFS. Driver memory and local cores are derived from the container allocation in `.env`. The Spark UI is optional evidence and runs only inside the pipeline container.

### 3.6 Trino Deep Dive

**Identity.** Trino is an Apache-2.0 distributed SQL query engine for data lakes and data warehouses, written in Java and formerly known as PrestoSQL. The lab pins Trino 484 and runs a single-node coordinator and worker in one container. Trino is the interactive SQL and interoperability layer; it does not own storage or table state.

**Internal components and functions.**

| Component | Function | How it works | Lab relevance |
| --- | --- | --- | --- |
| Coordinator | Query entry point and control plane | Receives SQL over HTTP or JDBC, parses SQL, analyzes names and types, performs metadata calls through connectors, plans and optimizes the distributed query, schedules stages and splits, and serves the Web UI on port 8080 | Single-node container handles both coordinator and worker roles |
| Worker | Query execution data plane | Executes tasks, drivers, and operators such as scans, filters, joins, aggregations, and exchanges; fetches split data from connectors and exchanges pages with other workers over HTTP | Same process as coordinator in single-node mode |
| Connector SPI | Pluggable integration layer | Defines metadata, transaction, split manager, page source, and page sink interfaces for each connector | Iceberg connector connects catalog and object storage |
| Iceberg connector | Table format adapter | Reads Iceberg metadata through REST catalog, plans splits using manifests and statistics, reads Parquet, and writes new data files and snapshots; supports DDL, schema evolution, MERGE, UPDATE, DELETE, and procedures | Catalog file `etc/catalog/lakehouse.properties` with `connector.name=iceberg` |
| Native S3 file system | Object storage client | Built-in S3 client with endpoint, region, path-style access, credentials, and optional caching; replaces legacy Hive-hadoop S3 dependencies | Reads and writes `s3://warehouse` on SeaweedFS |
| Query optimizer and planner | Plan improvement | Applies predicate pushdown, projection pruning, join reordering, decorrelation, and connector-specific pushdown such as Iceberg partition and column statistics pruning | Uses Iceberg metadata for efficient scans |
| Resource management | Query admission and limits | Resource groups and query limits control concurrency and memory; spill to disk can be enabled | Minimal single-user lab configuration; caps derived from container memory |
| Client interfaces | Access protocols | HTTP/HTTPS client protocol, JDBC, ODBC, command line client, and Web UI | Evidence scripts use REST statement API; screenshots use Web UI |
| Metadata and system tables | Introspection | `information_schema`, system runtime tables, and connector-specific metadata tables such as `$snapshots`, `$files`, and `$partitions` | Used heavily for proof evidence |

**Query lifecycle.** A SQL statement is parsed and analyzed, table metadata is fetched from the Iceberg connector which calls Nessie, and the planner creates a distributed plan. Splits are assigned to workers, which read selected Parquet files from SeaweedFS through the native S3 client, process pages in a pipeline of operators, and return result pages to the client. For writes, Trino writes new Parquet files and asks the Iceberg connector to commit new metadata through Nessie. The catalog pointer swap is atomic, so concurrent readers keep their snapshot.

**Iceberg connector capabilities relevant to the lab.**

| Capability | Details |
| --- | --- |
| Catalog types | Supports Hive metastore, AWS Glue, JDBC, REST, Nessie, and Snowflake catalogs; lab uses REST |
| Iceberg spec support | Supports spec versions 1 and 2; version 3 support is documented as experimental, so lab stays on version 2 |
| Data formats | Parquet default, ORC and Avro supported; lab uses Parquet |
| SQL writes | `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `CREATE TABLE`, `CREATE TABLE AS`, `ALTER TABLE`, `DROP TABLE` |
| Schema evolution | Add, drop, rename columns and change column types through `ALTER TABLE`; Iceberg field IDs preserve old files |
| Time travel | `FOR VERSION AS OF snapshot_id`, `FOR TIMESTAMP AS OF timestamp`, and named branch or tag references |
| Rollback | `ALTER TABLE ... EXECUTE rollback_to_snapshot(snapshot_id)` |
| Metadata tables | `$properties`, `$history`, `$metadata_log_entries`, `$snapshots`, `$manifests`, `$all_manifests`, `$partitions`, `$files`, `$entries`, `$all_entries`, `$refs` |
| Maintenance procedures | `optimize`, `optimize_manifests`, `expire_snapshots`, `remove_orphan_files`, `drop_extended_stats` |
| Partition transforms | `year`, `month`, `day`, `hour`, `bucket`, `truncate`, identity |
| Table functions | `table_changes` between snapshots, with documented limitation when delete files exist |
| Hidden metadata columns | `$path`, `$partition`, `$file_modified_time` |
| Materialized views | Supported with refresh and storage table maintenance; out of scope for lab proof |

**Strengths.**

- High-performance interactive SQL with separation of compute and storage.
- Federated query architecture can join multiple connectors without copying data.
- Iceberg connector supports rich SQL DDL, DML, time travel, metadata tables, and maintenance procedures.
- Native S3 support avoids legacy Hive dependency stacks.
- Stateless workers scale horizontally in production; single-node container is simple for lab.
- Web UI provides visible query history and results for academic evidence.
- Strong ANSI SQL semantics and broad connector ecosystem.

**Weaknesses and lab mitigations.**

| Weakness | Impact | Lab mitigation |
| --- | --- | --- |
| No storage or table ownership | Requires Iceberg and object storage | Explicitly paired with Iceberg and SeaweedFS |
| Single coordinator is a single point of failure in single-node lab | Downtime if container stops | Lab restart via `./deploy.sh`; production uses coordinator HA and multiple workers |
| JVM memory consumption is significant | Competes with Spark and Nessie under 50 percent cap | Derive heap from container limit, keep dataset small, cap concurrency |
| Limited procedural and iterative ETL capability | Complex transformations are awkward compared with Spark | Spark performs ETL; Trino performs SQL verification, analytics, and write proof |
| Write support depends on connector and catalog behavior | Some operations differ by connector | Use Iceberg connector with REST catalog and verify in integration test |
| Statistics needed for complex joins | Poor plans without `ANALYZE` | Small dataset; run `ANALYZE` on gold or documented tables where needed |
| Connector-specific features vary and version 3 is experimental | Not all Iceberg features available in every engine | Standardize on Iceberg v2 features validated in both Spark and Trino |

**Why not DuckDB, PrestoDB, Dremio, or ClickHouse.** DuckDB is excellent as an embedded analytical engine and supports Iceberg extensions, but it is single-process oriented and less suited to server-style multi-user SQL and connector federation in this lab. PrestoDB is a sibling fork of the same codebase; Trino has the Iceberg REST catalog, native S3, and Web UI features needed here. Dremio is not the open-source choice for this lab because community edition capabilities and governance features are vendor-driven. ClickHouse is a high-performance analytical database, but it is not a general Iceberg REST Catalog query engine with the same federated architecture. Trino is chosen for interactive SQL and as an independent second engine that proves Iceberg table interoperability.

**Lab configuration intent.** Trino runs as `trinodb/trino:484` with a single catalog file `etc/catalog/lakehouse.properties` containing `connector.name=iceberg`, `iceberg.catalog.type=rest`, `iceberg.rest-catalog.uri=http://nessie:19120/iceberg/main/`, `iceberg.rest-catalog.warehouse=s3://warehouse/`, `fs.native-s3.enabled=true`, and SeaweedFS endpoint, region, path-style, and local credentials. JVM heap is configured as a percentage of container memory. Port 8080 is bound to `127.0.0.1` only.

### 3.7 Dagster Deep Dive

**Identity.** Dagster is an Apache-2.0 data orchestrator built around software-defined assets. The lab pins Dagster 1.13.29 and runs it in development mode (`dagster dev`) inside the pipeline container on port 3000. Dagster is not a data processing engine; it schedules, orders, observes, and records the execution of Python functions that call Spark and Trino.

**Internal components and functions.**

| Component | Function | How it works | Lab relevance |
| --- | --- | --- | --- |
| Definitions and code location | Loads pipeline definitions | A Python module defines assets, jobs, resources, schedules, and sensors. Dagster loads it as a code location and exposes metadata through GraphQL | `lakehouse/definitions.py` loaded from mounted read-only source |
| Software-defined assets | Declarative data units | Each asset is a Python function with an asset key, upstream dependencies, and a materialization result. Dependencies form a directed acyclic graph | Bronze, silver, gold, and verification assets reflect medallion layers |
| Asset checks | Data quality assertions attached to assets | Check functions run against asset outputs and record pass or fail status in the UI | Can record row count and null key checks in run history |
| Resources | Typed external service clients | Configurable Python objects injected into assets, such as Spark session factory, S3 client, Nessie client, and Trino client; configuration schema validated with Pydantic | Centralizes endpoints, credentials, and memory settings |
| I/O managers | Optional input and output storage abstraction | Handle loading upstream values and storing downstream values. Lab assets write directly to Iceberg and return metadata, so heavy data does not flow through process memory | Avoids passing Spark DataFrames between assets |
| Dagster instance | Metadata and event persistence | Stores run records, event logs, materializations, schedules, and sensor ticks in configured storage such as SQLite or PostgreSQL, plus local artifact storage | SQLite inside named `DAGSTER_HOME` volume for lab |
| Webserver | User interface and GraphQL server | Serves asset graph, run history, logs, and metadata at port 3000 | Used for screenshots of asset lineage and successful runs |
| Daemon | Background control loop | Runs scheduler daemon, sensor daemon, run queue daemon, and run monitoring daemon | Started by `dagster dev` in same container; not production HA |
| Run launcher and executor | Starts and executes runs | In-process or multiprocess execution locally; production can use Docker, Kubernetes, Celery, or other launchers | In-process executor runs PySpark assets in the container |
| CLI and GraphQL API | Automation and evidence access | `dagster dev`, `dagster asset materialize`, and GraphQL queries inspect and trigger runs | Deploy script materializes assets; evidence script queries run status |

**Materialization flow.** Dagster resolves the asset graph and materializes assets in dependency order. Each asset function opens or reuses a Spark session, runs its Iceberg operation, and returns structured metadata such as row counts and table names. Dagster records start time, finish time, status, logs, and materialization metadata in the instance. Because assets are idempotent and write with MERGE or deterministic overwrite semantics, rerunning the graph produces the same business result. Asset lineage in the UI directly mirrors the lakehouse medallion layers, which is valuable evidence for the presentation.

**Strengths.**

- Asset-centric model maps naturally to tables, files, and medallion layers.
- Built-in lineage UI clearly shows bronze, silver, gold, and verification dependencies.
- Typed resources and config schemas reduce configuration drift.
- Python-native definition model shares language with PySpark pipeline code.
- Local development mode provides webserver and daemon with `dagster dev`.
- Asset checks, partitions, backfills, schedules, and sensors provide a growth path beyond the lab.
- Apache-2.0 license and active release cadence.

**Weaknesses and lab mitigations.**

| Weakness | Impact | Lab mitigation |
| --- | --- | --- |
| `dagster dev` is development mode, not production deployment | No HA, single process | Lab scope is single-node; production runbook notes separate webserver, daemon, and PostgreSQL |
| Running Spark inside Dagster container increases memory pressure | Potential OOM under tight caps | Spark driver heap derived from container allocation; local[2]; small dataset |
| Python-centric runtime lacks built-in Spark cluster management | Spark job distribution handled by SparkSession itself | Pipeline calls PySpark directly; Dagster only orchestrates |
| Smaller ecosystem than Apache Airflow | Fewer third-party operators | Direct Python calls to Spark and Trino are simple and version-pinned |
| Instance storage SQLite is single-node | Metadata loss if volume removed | Named volume during lab; production uses PostgreSQL |
| Asset model has a learning curve | Presenter must explain asset versus task | README and defense notes explain asset graph clearly |
| Extra container and UI overhead | Uses part of resource budget | Combined with Spark to avoid a separate compute service container |

**Why not Apache Airflow, Prefect, or Luigi.** Apache Airflow is the most widely known orchestrator and has a huge operator ecosystem, but a realistic Airflow deployment requires a scheduler, webserver, metadata database, and worker process, adding memory and operational overhead under the 50 percent cap. Airflow is task-centric, while this lab benefits from asset-centric lineage that visually matches lakehouse tables. Prefect is Python-native with dynamic workflows, but asset lineage and warehouse-oriented materialization are less direct than Dagster's asset graph. Luigi is older and simpler with less active UI and lineage capability. Dagster is selected because its asset graph is both an orchestrator and presentation evidence for the medallion architecture.

**Lab configuration intent.** Dagster runs in the same custom image as PySpark so assets execute Spark locally without a separate Spark cluster. `DAGSTER_HOME` points to a named volume with SQLite instance storage. The webserver is published on `127.0.0.1:3000`. Telemetry is disabled in configuration. The deploy script materializes all assets once through the Dagster CLI or GraphQL API so the UI immediately shows a successful run for screenshots.

### 3.8 Integration Lifecycles and Protocol Contracts

**Sequence of a Spark write and a Trino read.**

```mermaid
sequenceDiagram
    participant DG as Dagster
    participant SP as Spark
    participant NS as Nessie REST Catalog
    participant SW as SeaweedFS S3
    participant TR as Trino
    participant AN as Browser or SQL client
    DG->>SP: materialize bronze asset
    SP->>NS: load or create table metadata
    NS-->>SP: current metadata location and schema
    SP->>SW: write Parquet data files
    SP->>SW: write manifests, manifest list, metadata JSON
    SP->>NS: commit new snapshot with expected table state
    NS-->>SP: atomic pointer update accepted
    AN->>TR: SQL query on gold table
    TR->>NS: load table through Iceberg REST Catalog
    NS-->>TR: current metadata location and snapshot
    TR->>SW: read metadata JSON, manifests, and selected Parquet files
    TR-->>AN: query result rows
```

**Protocol contracts.**

| Boundary | Protocol and version | Operations used | Configuration keys and constraints |
| --- | --- | --- | --- |
| Spark or Trino to SeaweedFS | S3 API over HTTP with SigV4 signature | CreateBucket, PutObject, GetObject, HeadObject, DeleteObject, ListObjectsV2, multipart upload operations | Endpoint `http://seaweedfs:8333`, region `us-east-1`, path-style access enabled, local access and secret keys |
| Spark to Nessie | Iceberg REST Catalog API over HTTP | Config, list and create namespaces, load and create tables, commit table updates, drop tables | Base URI `http://nessie:19120/iceberg/main/`, catalog type `rest`, warehouse `s3://warehouse/` |
| Trino to Nessie | Iceberg REST Catalog API over HTTP | Metadata load, table commit through Iceberg connector, namespace listing | `iceberg.catalog.type=rest`, `iceberg.rest-catalog.uri=http://nessie:19120/iceberg/main/`, `iceberg.rest-catalog.warehouse=s3://warehouse/` |
| Spark or Trino to Iceberg files | Iceberg table specification version 2 over S3 | Metadata JSON read and write, manifest list and manifest read and write, Parquet read and write, delete file read and write | Format version 2, Parquet data files, partition transform `month(order_date)` on gold table |
| Dagster to Spark | Python API in same process | SparkSession creation and PySpark job functions | `local[2]`, driver memory derived from container memory cap, JARs preinstalled in image |
| Dagster to Trino | Trino REST statement API over HTTP | Verification SQL statements, metadata queries, evidence capture | HTTP endpoint `http://trino:8080`, no auth inside isolated network |
| Evidence scripts to Trino and Nessie | HTTP REST | Trino statement API, Nessie REST API v2 | Loopback published ports for host access only during local evidence capture |

**Compatibility constraints.**

- Spark 3.5.10 uses Scala 2.12 and requires `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0` plus `org.apache.iceberg:iceberg-aws-bundle:1.12.0` for S3 access through Iceberg S3FileIO. Both artifacts exist on Maven Central as checked on 2026-12-22.
- Trino 484 Iceberg connector supports Iceberg spec version 2 and REST catalog. Iceberg spec version 3 is experimental in Trino and must not be used by lab tables.
- Nessie 0.110.2 exposes the Iceberg REST Catalog under `/iceberg` and requires at least one configured warehouse and object store before clients can create tables.
- SeaweedFS 4.59 must accept path-style S3 requests with SigV4 from both Spark and Trino clients.
- Both engines use the same catalog name `lakehouse` in their session configuration and table identifiers of the form `lakehouse.<namespace>.<table>`.
- All services resolve each other by Docker Compose service name over the internal network: `seaweedfs`, `nessie`, `trino`, and `dagster`.

**Failure handling contracts.**

| Failure | Expected behavior | Verification approach |
| --- | --- | --- |
| Nessie unavailable during Spark write | Table creation or commit fails with error, no partial snapshot visible | Startup healthcheck prevents pipeline start; error logs inspected during scaffold smoke test |
| SeaweedFS unavailable during write | Spark or Trino task fails, no catalog commit completed | Healthcheck and retry policy in Spark; deploy fails fast if bucket check fails |
| Concurrent commit conflict | Iceberg commit retries or fails with conflict; no lost update | Documented from Iceberg optimistic concurrency; lab writes serialized |
| Trino query runs while Spark commits new snapshot | Trino keeps snapshot loaded for query duration | Snapshot isolation concept; tested with historical snapshot queries |
| Container resource pressure | Service healthcheck fails or process exits | Dynamic 50 percent cap, JVM percentage heaps, small dataset, restart policy `no` plus explicit deploy |
| Pipeline rerun | MERGE and deterministic outputs keep counts stable | Verification asserts counts, sums, and duplicate checks after rerun |

### 3.9 Alternatives Comparison Matrix

| Layer | Selected | Alternatives considered | Why the selected component wins for this assignment |
| --- | --- | --- | --- |
| Object storage | SeaweedFS 4.59 | MinIO, Ceph, RustFS, VersityGW, HDFS, local filesystem | MinIO public image unavailable at evaluation time and AGPL-3.0; Ceph too heavy for laptop; newer S3 gateways less proven; HDFS not S3 native; local filesystem lacks shared S3 contract |
| Table format | Apache Iceberg 1.12.0 | Delta Lake, Apache Hudi, Apache Paimon, plain Parquet plus Hive partitions | Broad multi-engine support for Spark and Trino, open specification, schema and partition evolution, hidden partitioning, time travel, REST catalog ecosystem |
| Catalog and versioning | Project Nessie 0.110.2 | Hive Metastore, Apache Polaris, Lakekeeper, Hadoop catalog, JDBC catalog | Git-like branch, tag, commit, merge, multi-table atomic commits, Iceberg REST endpoint, no data copying, single container footprint |
| Batch compute | Apache Spark 3.5.10 | Flink, DuckDB, Dask, Hive on MapReduce | Most mature open-source batch ETL engine with PySpark, SQL, MERGE, and native Iceberg runtime |
| Interactive query | Trino 484 | DuckDB, PrestoDB, Dremio, ClickHouse, Spark SQL serving | Distributed SQL architecture, Iceberg REST catalog, native S3, rich metadata tables, Web UI, independent engine interoperability proof |
| Orchestration | Dagster 1.13.29 | Apache Airflow, Prefect, Luigi, shell scripts | Asset-centric lineage matches medallion tables, local dev mode fits resource cap, typed resources, built-in materialization and asset checks |
| Governance and BI | Not deployed; documented production extensions | OpenMetadata, DataHub, Apache Atlas, Superset, Metabase | Out of lab scope; documenting production path shows awareness without exceeding resource budget |

### 3.10 Presentation Defense Notes

**1. Why not use just one software?**
No single open-source project covers object storage, open table semantics, catalog versioning, batch compute, interactive SQL, and orchestration with production maturity. Databricks is not open source. Apache Doris and StarRocks are integrated analytical databases rather than an open object-storage table format stack. DuckDB is embedded and lacks server-side catalog and orchestration. Spark, Iceberg, Trino, SeaweedFS, and Dagster each cover one layer well; together they form a layered lakehouse where each layer can be replaced independently.

**2. Why is this still a lakehouse and not a data warehouse?**
Storage is open object storage, data files are open Parquet, table state is open Iceberg metadata in a shared catalog, and multiple independent engines (Spark and Trino) read and write the same tables. There is no proprietary storage engine lock-in; compute is decoupled from storage.

**3. What is the difference between Iceberg and Nessie?**
Iceberg defines table state: schema, partition spec, snapshots, manifests, and data files. Nessie is the catalog that records which Iceberg metadata file is current for each table and adds Git-like branches, tags, commits, and merges across tables. Iceberg without a catalog has no shared atomic pointer; Nessie without Iceberg has no table format to version.

**4. Why both Spark and Trino?**
Spark is a batch ETL engine optimized for large transformations and MERGE pipelines. Trino is an interactive SQL query engine optimized for fast queries and federation. Using both also proves Iceberg's core claim: one open table format readable and writable by independent engines. If only Spark were present, the multi-engine interoperability claim would be untested.

**5. How does ACID work on object storage?**
Writers create immutable data, manifest, and metadata files, then atomically swap the table metadata pointer through the catalog. Readers load one snapshot and keep reading it even if a writer commits a new snapshot. Failed writers leave unreferenced files that maintenance procedures remove; readers never see partial writes.

**6. How does branching work without copying data?**
Nessie branches are named references to commits. Spark writes new data and metadata only for the branch, and main continues pointing to its previous commit. Merging the branch updates the main reference to the branch commit if there is no conflict, so only metadata pointers change and no data is copied.

**7. Why SeaweedFS instead of MinIO?**
MinIO is the default local S3 recommendation in many tutorials, but live checks on 2026-12-22 found its public container image unavailable on Docker Hub (404) and Quay (401), with the latest GitHub release from October 2025. SeaweedFS 4.59 is Apache-2.0, actively maintained, S3-compatible for all operations used here, and has a filer UI that gives strong visual evidence.

**8. Why Dagster instead of Airflow?**
Dagster's asset model directly represents tables and lineage from bronze to gold, which matches the medallion proof and gives clear UI evidence. It runs local webserver and daemon in one process (`dagster dev`), fitting the 50 percent resource cap better than Airflow's scheduler, webserver, metadata database, and worker topology. Airflow is a valid production alternative and is documented as such.

**9. What are the weaknesses of this architecture?**
It has more moving parts than a single database, needs catalog persistence and maintenance discipline, requires Iceberg snapshot expiry and compaction in production, and the lab is single-node without HA or RBAC. Nessie in-memory version store is disposable by design; production would use PostgreSQL (`JDBC2`) or RocksDB. Spark and Trino JVM processes need memory tuning. Small files and metadata growth must be managed with Iceberg maintenance procedures.

**10. What would change in production?**
Run three SeaweedFS masters with replicated or erasure-coded volumes and an external filer metadata store; persist Nessie with PostgreSQL and enable OIDC authentication; deploy Trino with coordinator HA and multiple workers; move Spark to a cluster manager; replace `dagster dev` with separate webserver, daemon, and PostgreSQL; add OpenMetadata or DataHub for governance, Superset for BI, Prometheus and Grafana for monitoring, and Kubernetes for orchestration.

**11. Why does Trino `$snapshots` show only one snapshot for a table?**
Nessie intentionally exposes only the Iceberg snapshot that corresponds to the selected Nessie commit through its Iceberg REST Catalog. Table history lives in the Nessie commit graph, not in a growing Iceberg snapshot list. Time travel is therefore done with Nessie branches or tags, and rollback is done by reassigning a Nessie reference to an earlier commit. The lab verifies this behavior with a historical branch that returns baseline data while main returns updated data, then restores main by reference reassignment. The evidence is in `docs/evidence/iceberg_versioning.json`.

## 4. Architecture at a Glance

```mermaid
flowchart LR
    A["Analyst / Lecturer<br/>Browser"] -->|"SQL and Web UI"| T["Trino 484<br/>Interactive SQL"]
    A -->|"asset lineage and run logs"| D["Dagster 1.13.29<br/>Orchestration"]
    D -->|"runs PySpark assets in order"| S["Apache Spark 3.5.10<br/>Batch compute"]
    S -->|"Iceberg REST Catalog API"| N["Project Nessie 0.110.2<br/>Catalog and versioning"]
    S -->|"S3 API: Parquet and metadata"| F["SeaweedFS 4.59<br/>Object storage"]
    T -->|"Iceberg REST Catalog API"| N
    T -->|"S3 API: read and write files"| F
```

| Service | Pinned version | Published port on 127.0.0.1 | Responsibility |
| --- | --- | --- | --- |
| `seaweedfs` | 4.59 | 8333 (S3), 8888 (Filer UI) | Object storage buckets `landing` and `warehouse` |
| `nessie` | 0.110.2 | 19120 | Iceberg REST Catalog and branching metadata |
| `trino` | 484 | 8080 | Single-node SQL coordinator and Web UI |
| `dagster` | 1.13.29 | 3000 | Asset graph, scheduler, run history, and Spark execution container |
| `playwright` | pinned browser image | none | Evidence screenshots at 1920x1080 JPEG quality 80 |

Operational design constraints:

- All runtime services, builds, tests, and browser captures execute in Docker containers. The host is used only for Git, shell orchestration, and HTTP clients.
- Container limits are derived at launch from 50 percent of currently free CPU and available RAM, written to `.env`, and split proportionally across services. No fixed core count or memory ceiling is hardcoded.
- Containers bind only to `127.0.0.1`, run as non-root where the image supports it, and never mount host credential directories or the Docker socket.
- Containers, networks, volumes, locally built images, and build cache are removed after verification with `docker compose down --volumes --remove-orphans --rmi local` and explicit residue checks.

## 5. What the Laboratory Proves and Observed Results

The proof of work runs on a deterministic e-commerce dataset with two batches. Batch 1 is the initial load; batch 2 contains new records plus updates that force a MERGE. Raw files include deliberate quality defects such as duplicate keys, null keys, invalid quantities, invalid statuses, unknown customers, and stale timestamps.

| Layer | Implemented Iceberg tables | Observed result |
| --- | --- | --- |
| Landing | Raw CSV files in `s3://landing/raw/batch=1/` and `batch=2/` plus manifest | 6 CSV files and 1 manifest object; all SHA-256 hashes match |
| Bronze | `bronze.customers_raw`, `bronze.orders_raw`, `bronze.order_items_raw` | 275 customers, 1650 orders, 4024 order items; equal to raw CSV row counts |
| Silver | `silver.customers`, `silver.orders`, `silver.order_items`, `silver.orders_rejected`, `silver.order_items_rejected` | 250 customers, 1600 orders, 4001 order items, 7 rejected orders, 5 rejected order items |
| Gold | `gold.daily_category_revenue`, `gold.customer_lifetime_value` | 520 revenue rows, 250 LTV rows, gross revenue 543002.50, units sold 7360 |
| Sandbox | Versioning, schema evolution, branch merge, and Trino write demo tables | All reference, merge, and rollback assertions passed |

Implemented verification matrix and observed evidence:

| Capability | Executed test and evidence | Result |
| --- | --- | --- |
| ACID commits and cross-engine read | Trino UPDATE advances Nessie main commit; Spark reads updated value | PASS |
| Nessie history and rollback | Historical branch returns baseline; main returns updated; reference reassignment restores baseline | PASS |
| Schema evolution | Column `loyalty_tier` added on main, C0001 populated, other 249 rows null, historical branch keeps old schema | PASS |
| Branch isolation and merge | Feature branch count 2 while main count stays 1; after merge main count 2 | PASS |
| Cross-engine consistency | Spark and Trino counts and gold sums match independent Python reference row by row | PASS |
| Partitioning and metadata | 4 month partitions, 4 Parquet files under `s3://warehouse/gold/...`, metadata tables populated | PASS |
| Partition-filtered query | January 2026 filter returns 153 rows and 154426.10 revenue matching reference | PASS |
| Ingestion quality | Independent Python reference reads landing objects and reproduces silver and gold results | PASS |
| Orchestration | Dagster materializes raw_landing, bronze_tables, silver_tables, gold_tables, lakehouse_audit | PASS |
| Idempotent rerun | `./test.sh` rematerializes all assets before evidence collection; all counts and sums remain stable | PASS |
| Evidence integrity | `docs/evidence/verification.json` reports 38/38 checks; screenshot manifest reports 10/10 valid 1920x1080 JPEG files | PASS |

The full verification report is `docs/evidence/verification.md`. Machine-readable results are under `docs/evidence/`, and visual evidence is indexed in `docs/evidence/screenshots.md` with SHA-256 hashes in `docs/evidence/screenshots/manifest.json`. No result in this section is projected or hardcoded from a plan; every value was produced by executed code inside Docker.

## 6. Product Requirements Summary

The full product requirements document is [`PRD.md`](PRD.md). Its core requirements are:

- **FR-01:** Document a clear answer to the assignment question, including the single-software versus multi-software analysis.
- **FR-02:** Provide a reproducible Docker Compose stack with pinned, live-verified, Apache-2.0 software versions.
- **FR-03:** Implement the medallion pipeline from landing through bronze, silver, and gold with Iceberg tables.
- **FR-04:** Demonstrate ACID snapshots, time travel, rollback, schema evolution, hidden partitioning, and catalog branching.
- **FR-05:** Prove cross-engine interoperability between Spark and Trino in both read and write directions.
- **FR-06:** Orchestrate the pipeline with Dagster and expose asset lineage and run evidence.
- **FR-07:** Provide automated verification with independent expected-value calculation, not mocked assertions.
- **FR-08:** Export structured evidence JSON, Markdown reports, and browser screenshots with a hashed manifest.
- **FR-09:** Provide one-command deploy, redeploy, test, and clean scripts with dynamic 50 percent resource caps.
- **FR-10:** Provide academic documentation, third-party notices, license, and citation metadata.

## 7. Implementation Status and Task History

| Task | Description | Status |
| --- | --- | --- |
| 001 | Publish PRD and README specification baseline | Done |
| 002 | Scaffold containerized lakehouse project source | Done |
| 003 | Expand software deep-dive specifications in README and PRD | Done |
| 004 | Implement lakehouse pipeline and Trino interoperability | Done |
| 005 | Build automated verification and browser screenshots | Done |
| 006 | Complete implementation documentation and release | Done |

Final observed verification status:

- `docs/evidence/verification.json`: **38 total checks, 38 passed, 0 failed**.
- `docs/evidence/screenshots/manifest.json`: **10 of 10 screenshots valid**, each 1920x1080 JPEG at quality 80 with SHA-256 digest.
- Dagster asset graph: 5 assets materialized successfully, including idempotent rerun.
- Named tables: 3 bronze, 5 silver, 2 gold, plus sandbox proof tables.

## 8. Repository Structure

```text
datalakehouse-open-source-stack/
├── README.md
├── PRD.md
├── LICENSE
├── CITATION.cff
├── THIRD_PARTY_NOTICES.md
├── .gitignore
├── deploy.sh
├── redeploy.sh
├── test.sh
├── clean.sh
├── docker-compose.yml
├── docker/
│   ├── pipeline/
│   │   ├── Dockerfile
│   │   └── requirements.txt
│   ├── seaweedfs/Dockerfile
│   ├── trino/
│   │   ├── config.properties
│   │   ├── node.properties
│   │   ├── jvm.config
│   │   ├── log.properties
│   │   └── healthcheck.sh
│   └── playwright/Dockerfile
├── lakehouse/
│   ├── __init__.py
│   ├── settings.py
│   ├── dataset_generator.py
│   ├── storage.py
│   ├── reference.py
│   ├── bootstrap.py
│   ├── spark_session.py
│   ├── ingest.py
│   ├── curate.py
│   ├── marts.py
│   ├── assets.py
│   ├── definitions.py
│   ├── trino_client.py
│   ├── nessie_client.py
│   └── evidence.py
├── scripts/
│   ├── detect-resources.sh
│   ├── render-config.sh
│   └── bootstrap-storage.sh
├── tests/
│   ├── verify.py
│   ├── capture-evidence.mjs
│   └── verify-screenshots.mjs
├── docs/
│   ├── assignment.md
│   ├── architecture.md
│   ├── software-selection.md
│   ├── implementation.md
│   ├── operations.md
│   └── evidence/
│       ├── storage.json
│       ├── catalog.json
│       ├── trino.json
│       ├── iceberg_versioning.json
│       ├── iceberg_schema_evolution.json
│       ├── iceberg_metadata_tables.json
│       ├── nessie_branch.json
│       ├── verification.json
│       ├── verification.md
│       ├── screenshots.md
│       └── screenshots/
│           ├── manifest.json
│           └── 01..10 JPEG files
└── tasks/
```

## 9. Reproduction Interface

Implemented lifecycle commands:

```bash
./deploy.sh              # sample resources, render configs, build, start services, bootstrap buckets, materialize assets
./redeploy.sh            # stop project stack, then run deploy again
./redeploy.sh --rebuild-images  # rebuild SeaweedFS, pipeline, and Playwright images without cache first
./test.sh                # re-materialize assets, collect evidence, run 38 checks, capture and validate screenshots
./clean.sh --force       # remove containers, networks, volumes, local images, generated runtime config, and .env
```

Host requirements: Docker Engine, Docker Compose v2, Git, `curl`, and `ss`. No Java, Python, Node.js, Spark, Trino, Nessie, or database runtime is installed on the host.

Resource behavior:

- `scripts/detect-resources.sh` samples idle CPU and `MemAvailable` from the host, requires at least 4 idle CPU cores and 6144 MB available RAM, and budgets 50 percent of current free capacity.
- The budget is split across SeaweedFS (8 percent), Nessie (12 percent), Trino (24 percent), pipeline (42 percent), and Playwright (14 percent).
- JVM heaps are percentage-based inside container limits, and Spark driver memory is derived from the pipeline allocation.
- All published ports bind to `127.0.0.1`: 3000 Dagster, 8080 Trino, 8333 SeaweedFS S3, 8888 SeaweedFS Filer UI, 19120 Nessie.

Local service URLs after `./deploy.sh`: Trino `http://127.0.0.1:8080/`, Dagster `http://127.0.0.1:3000/`, SeaweedFS Filer `http://127.0.0.1:8888/`, Nessie `http://127.0.0.1:19120/`, SeaweedFS S3 `http://127.0.0.1:8333/`.

After a verification session, run `./clean.sh --force` to return the host to a clean state. The repository keeps the generated evidence under `docs/evidence/` so results remain inspectable without running containers.

## 10. Scope and Limitations

In scope and implemented:

- Single-node local lakehouse on Docker Compose with dynamic 50 percent resource budgets.
- Deterministic two-batch e-commerce pipeline with bronze, silver, and gold Iceberg tables.
- Multi-engine reads and writes through Spark and Trino sharing Nessie and SeaweedFS.
- Nessie branch isolation, merge, commit history, reference-based time travel, and rollback.
- Schema evolution, hidden month partitioning, Iceberg metadata tables, and independent verification.
- Dagster asset lineage, query detail screenshots, and 38-check verification report.

Out of scope for this assignment:

- Multi-node high availability or Kubernetes deployment.
- Streaming ingestion, change data capture, and real-time processing.
- Production identity provider, RBAC, SSO, TLS, and secret manager integration.
- Performance benchmarks or claims that the lab is tuned for production scale.
- Proprietary managed lakehouse platforms.

Known limitations and engineering notes:

- **Nessie version store is in-memory in this lab.** Stopping or restarting the Nessie container loses catalog pointers while warehouse objects remain in SeaweedFS; `./deploy.sh` starts from a fresh volume and re-materializes everything. Production should use `JDBC2` with PostgreSQL or RocksDB.
- **Nessie Iceberg REST returns one snapshot per commit by design.** Historical table state is reached through Nessie branches, tags, commits, and reference reassignment rather than Iceberg snapshot-ID time travel. `$snapshots` therefore reports the current snapshot only. This behavior is documented in section 3.4 and verified by `iceberg_versioning.json` and `nessie_branch.json`.
- **SeaweedFS runs as a single master and volume node without replication.** This is suitable for a disposable lab but not for durable production storage; production needs three masters, replicated or erasure-coded volumes, and an external filer store.
- **Dagster runs in development mode (`dagster dev`) in one container.** It uses SQLite instance storage in a named volume and a multiprocess executor that launches each asset step in a subprocess; each Spark step creates a local SparkSession inside the container memory cap.
- **Dagster version is 1.13.29, not 1.13.35.** The official Apache Spark 3.5.10 Python image ships Python 3.10, while Dagster 1.13.30 and newer require Python 3.11 or newer. Dagster 1.13.29 is the latest release compatible with the pinned Spark image as verified from package metadata.
- **Trino Web UI is used for query details and runtime statistics.** Trino 484 Web UI exposes Dashboard, Workers, and Query details tabs; the SQL statements and result values are captured through the Trino REST API and stored in `trino.json`, while screenshots show query details and execution metrics.
- **Playwright image uses Playwright-core 1.65.2 with Alpine Chromium** instead of the larger branded browser image, keeping the build containerized while still producing 1920x1080 JPEG quality 80 screenshots with a validated manifest.
- **Synthetic dataset is small by design** (approximately 6,000 raw rows). It proves semantics and correctness, not throughput.
- **SeaweedFS S3 compatibility covers the operations used by Iceberg and S3 clients.** Notifications, bucket replication, SelectObjectContent, and some analytics APIs are not used and not supported.
- **MinIO was not used** because public image retrieval failed during live evaluation on 2026-12-22; see section 3.2.
- **No authentication on lab UIs.** Trino UI login accepts any username without a password; Nessie and Dagster run without auth on loopback only. Production should add Keycloak/OIDC, RBAC, TLS, and a secret manager.
- **Production extensions not deployed:** Apache Superset or Metabase for BI, OpenMetadata or DataHub for governance, Prometheus and Grafana for monitoring, and Kubernetes for orchestration.

## 11. References

- Armbrust et al., *Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics*, CIDR 2021.
- Apache Iceberg documentation: https://iceberg.apache.org/docs/latest/
- Project Nessie documentation and Iceberg REST guide: https://projectnessie.org/guides/iceberg-rest
- SeaweedFS repository and documentation: https://github.com/seaweedfs/seaweedfs
- Apache Spark documentation: https://spark.apache.org/docs/latest/
- Trino Iceberg connector documentation: https://trino.io/docs/current/connector/iceberg.html
- Trino object storage and metastore documentation: https://trino.io/docs/current/object-storage/metastores.html
- Dagster documentation: https://docs.dagster.io/

## License

The repository is released under the MIT License. Third-party software licenses and notices are listed in `THIRD_PARTY_NOTICES.md`. Verification evidence is stored in `docs/evidence/` with raw JSON results, a Markdown verification report, 10 browser screenshots, and a SHA-256 screenshot manifest.
