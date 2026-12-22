# Open-Source Data Lakehouse Reference Stack with SeaweedFS, Apache Iceberg, Project Nessie, Apache Spark, Trino, and Dagster

**Course:** Data Lakehouse, Week 15<br>
**Program:** Magister Teknologi Informasi, Universitas Teknologi Digital Indonesia<br>
**Author:** gtkrshnaaa<br>
**Repository:** https://github.com/gtkrshnaaa-ac/datalakehouse-open-source-stack<br>
**Document status:** Specification baseline (v0.1). PRD and README are published first; source scaffolding and verification evidence follow in the next milestone.

## Abstract

The week 15 assignment asks which free and open-source software would be used to build a data lakehouse, and requires either a single software that covers every lakehouse component or several software components whose relationships are clearly understood. This repository answers that question with a defensible multi-software design and a reproducible containerized laboratory plan.

The selected stack is **SeaweedFS** for object storage, **Apache Iceberg** for the open table format, **Project Nessie** for the Iceberg REST catalog and Git-like branching, **Apache Spark** for batch ETL, **Trino** for interactive SQL, and **Dagster** for orchestration. Every component is licensed under Apache-2.0, pinned to a live-verified release, and connected through open protocols: the S3 API, the Iceberg REST Catalog API, and the Iceberg table specification. The repository will demonstrate raw-to-gold pipelines, ACID snapshots, time travel, schema evolution, branch isolation and merge, cross-engine reads and writes, automated verification, and browser-captured evidence.

This document is the specification baseline for presentation in week 15. It defines the answer, the component relationships, the architecture, the proof-of-work plan, and the repository roadmap. Implementation status is stated explicitly, and no verification result is claimed before the tests execute.

## Table of Contents

- [1. Assignment Question and Direct Answer](#1-assignment-question-and-direct-answer)
- [2. Why Several Software Components Instead of One](#2-why-several-software-components-instead-of-one)
- [3. Components and Relationships](#3-components-and-relationships)
- [4. Architecture at a Glance](#4-architecture-at-a-glance)
- [5. What the Laboratory Will Prove](#5-what-the-laboratory-will-prove)
- [6. Product Requirements Summary](#6-product-requirements-summary)
- [7. Repository Status and Roadmap](#7-repository-status-and-roadmap)
- [8. Planned Repository Structure](#8-planned-repository-structure)
- [9. Planned Reproduction Interface](#9-planned-reproduction-interface)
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
| Orchestration | Dagster 1.13.35 | Apache-2.0 | Materializes pipeline assets in dependency order and records lineage and run evidence |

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

The honest engineering answer is that no single open-source project covers all lakehouse layers with production maturity while preserving open storage and open table formats. A composable stack is therefore used. The detailed comparison, including rejected alternatives for each layer, will live in `docs/software-selection.md` after source scaffolding. The product requirements are already captured in [`PRD.md`](PRD.md).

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

## 4. Architecture at a Glance

```mermaid
flowchart LR
    A["Analyst / Lecturer<br/>Browser"] -->|"SQL and Web UI"| T["Trino 484<br/>Interactive SQL"]
    A -->|"asset lineage and run logs"| D["Dagster 1.13.35<br/>Orchestration"]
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
| `dagster` | 1.13.35 | 3000 | Asset graph, scheduler, run history, and Spark execution container |
| `playwright` | pinned browser image | none | Evidence screenshots at 1920x1080 JPEG quality 80 |

Operational design constraints:

- All runtime services, builds, tests, and browser captures execute in Docker containers. The host is used only for Git, shell orchestration, and HTTP clients.
- Container limits are derived at launch from 50 percent of currently free CPU and available RAM, written to `.env`, and split proportionally across services. No fixed core count or memory ceiling is hardcoded.
- Containers bind only to `127.0.0.1`, run as non-root where the image supports it, and never mount host credential directories or the Docker socket.
- Containers, networks, volumes, locally built images, and build cache are removed after verification with `docker compose down --volumes --remove-orphans --rmi local` and explicit residue checks.

## 5. What the Laboratory Will Prove

The proof of work is designed around a deterministic e-commerce dataset with two batches. Batch 1 is the initial load; batch 2 contains new records plus updates that force a MERGE. Raw files include deliberate quality defects such as duplicate keys, null keys, invalid quantities, and stale timestamps.

| Layer | Planned Iceberg tables | Planned proof |
| --- | --- | --- |
| Landing | Raw CSV files in `s3://landing/raw/batch=...` | Deterministic generation, checksum manifest, batch isolation |
| Bronze | `bronze.customers_raw`, `bronze.orders_raw`, `bronze.order_items_raw` | Append-only ingestion with source file and ingest metadata; row counts match raw files |
| Silver | `silver.customers`, `silver.orders`, `silver.order_items`, `silver.orders_rejected` | Typed columns, deduplication by business key, latest `updated_at` wins, MERGE upsert, invalid rows quarantined |
| Gold | `gold.daily_category_revenue`, `gold.customer_lifetime_value` | Aggregated marts partitioned with Iceberg hidden partitioning on month of order date |
| Sandbox | Scratch table for rollback proof | Snapshot rollback restores previous state without affecting production tables |

Planned verification matrix, to be executed after source scaffolding:

| Capability | Planned test and evidence |
| --- | --- |
| ACID snapshots and time travel | Query historical snapshot IDs and compare pre-update and post-update values |
| Schema evolution | Add a column, verify old snapshots return null, new snapshots populate the column, and schema ID changes |
| Branch isolation and merge | Write a correction on a Nessie branch, verify main is unchanged, merge, verify main sees the correction |
| Cross-engine consistency | Compare row counts and checksums computed by Spark and Trino on the same Iceberg tables |
| Multi-engine write | Write through Trino, then read the new snapshot through Spark and inspect catalog metadata |
| Metadata and partitioning | Query `$snapshots`, `$files`, `$partitions`; verify Parquet paths under `s3://warehouse/...` and partition pruning |
| Ingestion quality | Independently compute expected cleaned counts and totals in Python from raw files and compare with Iceberg tables |
| Orchestration | Dagster materializes every asset successfully and exposes lineage and run logs |
| Evidence integrity | JSON results, logs, and 1920x1080 Playwright screenshots with SHA-256 manifest |
| Host hygiene | Teardown removes project containers, networks, volumes, images, and build cache |

No result in this table is claimed as complete in the specification baseline. Test counts and result values will be recorded only after execution.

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

## 7. Repository Status and Roadmap

| Task | Description | Status |
| --- | --- | --- |
| 001 | Publish PRD and README specification baseline | Done in this release |
| 002 | Scaffold containerized lakehouse project source | Planned, waiting for confirmation |
| 003 | Implement SeaweedFS, Nessie, Spark, and Dagster pipeline | Planned |
| 004 | Add Trino query layer and cross-engine proof | Planned |
| 005 | Build automated verification and browser evidence | Planned |
| 006 | Complete academic documentation and release | Planned |

Current repository contents:

- `README.md`: this specification and assignment answer.
- `PRD.md`: product requirements, functional and non-functional requirements, architecture, verification gates, risks, and milestones.
- `tasks/`: local task state for the repository workflow.

The next milestone will scaffold the runnable project: `docker-compose.yml`, service Dockerfiles and configs, `scripts/detect-resources.sh`, PySpark pipeline package, Dagster asset definitions, Trino catalog config, verification scripts, Playwright capture scripts, and orchestration bundles `deploy.sh`, `redeploy.sh`, `test.sh`, and `clean.sh`.

## 8. Planned Repository Structure

```text
datalakehouse-open-source-stack/
├── README.md
├── PRD.md
├── LICENSE
├── CITATION.cff
├── THIRD_PARTY_NOTICES.md
├── deploy.sh
├── redeploy.sh
├── test.sh
├── clean.sh
├── docker-compose.yml
├── docker/
│   ├── pipeline/Dockerfile
│   ├── trino/
│   └── playwright/Dockerfile
├── lakehouse/
│   ├── dataset/generator.py
│   ├── jobs/
│   │   ├── bronze.py
│   │   ├── silver.py
│   │   └── gold.py
│   ├── assets.py
│   ├── catalog.py
│   └── settings.py
├── scripts/
│   ├── detect-resources.sh
│   ├── bootstrap-storage.sh
│   └── export-evidence.py
├── tests/
│   ├── verify.py
│   ├── capture-evidence.mjs
│   └── verify-screenshots.mjs
├── docs/
│   ├── architecture.md
│   ├── software-selection.md
│   ├── lakehouse-concepts.md
│   ├── implementation.md
│   ├── operations.md
│   ├── assignment.md
│   └── evidence/
└── tasks/
```

Exact file names may be refined when scaffolding is confirmed, but the semantic boundaries stay: infrastructure, pipeline code, verification, evidence, and documentation remain separate.

## 9. Planned Reproduction Interface

Once source scaffolding lands, the target interface is:

```bash
./deploy.sh     # sample resources, build, start services, bootstrap buckets, materialize pipeline
./redeploy.sh   # rebuild and restart the full local stack
./test.sh       # run verification suite, export evidence, capture and validate screenshots
./clean.sh      # remove containers, networks, volumes, images, and build cache
```

Requirements on the host: Docker Engine with Compose v2, Git, and a browser only for viewing documentation. No Java, Python, Node.js, Spark, Trino, or database runtime is installed on the host.

## 10. Scope and Limitations

In scope:

- Single-node local lab on Docker Compose.
- Batch lakehouse pipeline with deterministic synthetic data.
- Open-source software only, with Apache-2.0 licenses.
- Reproducible verification evidence and academic documentation.

Out of scope for this assignment:

- Multi-node high availability or Kubernetes deployment.
- Streaming ingestion, CDC, and real-time processing.
- Production identity provider, RBAC, SSO, and secret manager integration.
- Performance benchmarks or claims that the lab is tuned for production scale.
- Proprietary managed lakehouse platforms.

Known lab limitations to document after implementation: single-node services, in-memory or local catalog persistence trade-offs, small data volumes, and resource caps suited to a personal laptop.

## 11. References

- Armbrust et al., *Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics*, CIDR 2021.
- Apache Iceberg documentation: https://iceberg.apache.org/docs/latest/
- Project Nessie documentation: https://projectnessie.org/
- SeaweedFS repository and documentation: https://github.com/seaweedfs/seaweedfs
- Apache Spark documentation: https://spark.apache.org/docs/latest/
- Trino Iceberg connector documentation: https://trino.io/docs/current/connector/iceberg.html
- Trino object storage and metastore documentation: https://trino.io/docs/current/object-storage/metastores.html
- Dagster documentation: https://docs.dagster.io/

## License

The repository is planned to be released under the MIT License. Third-party software licenses and notices will be listed in `THIRD_PARTY_NOTICES.md` when the source scaffold is added.
