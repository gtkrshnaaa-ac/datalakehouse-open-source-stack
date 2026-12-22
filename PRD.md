# Product Requirements Document: Open-Source Data Lakehouse Reference Stack

| Field | Value |
| --- | --- |
| Document ID | DLH-W15-PRD |
| Version | 0.1 (Specification Baseline) |
| Date | 2026-12-22 |
| Course | Data Lakehouse, Week 15 |
| Program | Magister Teknologi Informasi, Universitas Teknologi Digital Indonesia |
| Owner | gtkrshnaaa |
| Repository | https://github.com/gtkrshnaaa-ac/datalakehouse-open-source-stack |
| Status | Approved baseline for presentation; implementation pending confirmation |

## 1. Purpose and Background

The week 15 assignment asks which free/open-source software would be used to build a data lakehouse. The answer must satisfy two conditions:

1. All software must be free/open source.
2. The answer may use one software that covers every lakehouse component, or several software components whose relationships are understood. A single-software answer must explain which internal components form the lakehouse.

This document defines the product requirements for a public repository that answers the question with more than an opinion: it specifies a runnable, reproducible, containerized open-source lakehouse laboratory with real proof of work. The README is the presentation layer; this PRD is the engineering contract for the implementation that follows.

## 2. Problem Statement

An answer that only lists tools is weak because it does not show understanding of how the tools interact, what each tool is responsible for, or whether the combination actually works. A proof-of-work repository must:

- Justify the selected software against alternatives using license, maturity, and architecture criteria.
- Show concrete protocol-level relationships among components.
- Demonstrate table format features such as ACID snapshots, schema evolution, time travel, and partitioning.
- Demonstrate catalog and versioning behavior across engines.
- Produce verifiable evidence through automated tests and browser-captured screenshots.
- Remain reproducible on a laptop with bounded CPU and RAM and clean up after execution.

## 3. Goals and Non-Goals

### Goals

- **G1:** Provide a clear, defensible answer to the assignment question with both single-software and multi-software analysis.
- **G2:** Build a working lakehouse on Docker Compose using only Apache-2.0 open-source software.
- **G3:** Prove component relationships through an end-to-end pipeline, shared catalog, and shared storage.
- **G4:** Prove lakehouse properties with automated tests: ACID commits, time travel, rollback, schema evolution, hidden partitioning, and branch isolation and merge.
- **G5:** Prove multi-engine interoperability between Apache Spark and Trino on the same Iceberg tables.
- **G6:** Produce audit-ready evidence: JSON results, logs, generated reports, screenshots, and a SHA-256 manifest.
- **G7:** Keep the host clean: all runtime execution in containers, dynamic 50 percent resource caps, and verified teardown.

### Non-Goals

- Multi-node, high-availability, or Kubernetes deployment.
- Streaming ingestion, change data capture, or real-time processing.
- Production RBAC, SSO, OAuth, Keycloak, or secret manager integration.
- Performance benchmarking or capacity planning claims.
- Support for proprietary or managed lakehouse platforms.
- Building a general-purpose data platform outside the week 15 assignment scope.

## 4. Target Users

| Persona | Primary need | Success signal |
| --- | --- | --- |
| Lecturer and assessor | Evaluate whether the answer understands lakehouse components and relationships | README answers the question directly; evidence proves the claims |
| Student author | Present and defend the design, then reproduce the laboratory | One-command deploy and test; deterministic results |
| Peer reviewer or engineer | Clone the repository and inspect the implementation | Pinned versions, clear configs, automated verification, documented limitations |

## 5. Selected Stack and Scope

| Layer | Selected software | Version | License | Primary responsibility |
| --- | --- | --- | --- | --- |
| Object storage | SeaweedFS | 4.59 | Apache-2.0 | S3-compatible storage for buckets `landing` and `warehouse` |
| Table format | Apache Iceberg | 1.12.0 | Apache-2.0 | Table schemas, snapshots, manifests, ACID commits, evolution, partitioning |
| Catalog and versioning | Project Nessie | 0.110.2 | Apache-2.0 | Iceberg REST Catalog, namespaces, tables, branches, commits, merges |
| Batch compute | Apache Spark | 3.5.10 | Apache-2.0 | PySpark ETL jobs for landing, bronze, silver, and gold |
| Interactive query engine | Trino | 484 | Apache-2.0 | SQL queries, metadata inspection, cross-engine write proof |
| Orchestration | Dagster | 1.13.35 | Apache-2.0 | Asset graph, dependency order, materialization history, lineage UI |

Selection note: MinIO was evaluated and rejected for this lab because, during live registry checks on 2026-12-22, the public container image was unavailable on Docker Hub (404) and Quay (401), and the latest GitHub release was dated October 2025. SeaweedFS is actively maintained, Apache-2.0 licensed, and provides an S3 gateway and filer UI.

Explicitly out of scope: Apache Airflow, Superset, OpenMetadata, Keycloak, Kafka, Flink, Kubernetes, and multi-node storage. These may be discussed as production extensions in documentation but are not deployed in the lab.

## 6. Functional Requirements

| ID | Requirement | Priority | Acceptance criteria |
| --- | --- | --- | --- |
| FR-01 | Assignment answer | Must | README states the question, direct answer, component table, and why multi-software was chosen over single-software candidates |
| FR-02 | Software selection evidence | Must | Versions, licenses, and selection rationale documented; rejected alternatives explained |
| FR-03 | Object storage bootstrap | Must | SeaweedFS starts healthy; buckets `landing` and `warehouse` exist; raw and warehouse objects are visible in filer UI |
| FR-04 | Catalog bootstrap | Must | Nessie starts healthy; Iceberg REST Catalog responds; namespaces `bronze`, `silver`, and `gold` are listed |
| FR-05 | Deterministic raw dataset | Must | Generator uses a fixed seed and produces customers, orders, and order items for batch 1 and batch 2 with documented defects |
| FR-06 | Landing ingestion | Must | Raw CSV files are uploaded to `s3://landing/raw/batch=<n>/` with a SHA-256 manifest |
| FR-07 | Bronze layer | Must | Spark writes `bronze.customers_raw`, `bronze.orders_raw`, `bronze.order_items_raw` as Iceberg tables and preserves raw row counts |
| FR-08 | Silver layer | Must | Spark applies typing, deduplication by business key, latest `updated_at` selection, MERGE upsert, and quarantine of invalid rows |
| FR-09 | Gold layer | Must | Spark produces `gold.daily_category_revenue` and `gold.customer_lifetime_value` with correct aggregate values |
| FR-10 | ACID and time travel | Must | Historical snapshot queries return previous values while current queries return updated values; snapshot IDs are recorded |
| FR-11 | Rollback | Must | Rollback on a scratch table restores the previous snapshot state and is verified by query |
| FR-12 | Schema evolution | Must | Adding a column preserves old snapshots with null values for historical rows and populates new rows; schema ID changes |
| FR-13 | Partitioning and metadata | Must | Gold table uses Iceberg hidden partitioning; `$snapshots`, `$files`, `$partitions` show snapshots, files, and partition values |
| FR-14 | Branch isolation and merge | Must | Write on a Nessie branch leaves main unchanged; merge makes the change visible on main; commit history records both |
| FR-15 | Multi-engine read | Must | Trino reads Silver and Gold tables through the same Nessie catalog; counts and sums match Spark results |
| FR-16 | Multi-engine write | Must | A Trino write creates a new Iceberg snapshot that Spark reads; catalog metadata reflects the new snapshot |
| FR-17 | Orchestration | Must | Dagster materializes all assets in dependency order; UI shows lineage and successful run history |
| FR-18 | Verification suite | Must | Automated checks compare actual results with independently computed expectations; final suite reports all checks passing |
| FR-19 | Evidence export | Must | Evidence JSON, logs, and report are written under `docs/evidence/` with reproducible names |
| FR-20 | Browser screenshots | Must | Playwright captures at least eight 1920x1080 JPEG quality 80 screenshots, each hashed in `docs/evidence/screenshots/manifest.json` |
| FR-21 | Orchestration bundles | Must | `deploy.sh`, `redeploy.sh`, `test.sh`, and `clean.sh` implement the documented lifecycle |
| FR-22 | Resource caps | Must | Resource detector samples idle CPU and available RAM, budgets 50 percent, writes per-container limits to `.env`, and refuses start below documented floor |
| FR-23 | Teardown hygiene | Must | `clean.sh` removes containers, networks, volumes, local images, and build cache; final residue check passes |
| FR-24 | Academic documentation | Must | Final README and `docs/` cover architecture, software selection, theory, methodology, results, verification, limitations, and reproduction |

## 7. Non-Functional Requirements

- **NFR-01 Reproducibility:** Every container image is pinned to a tag or digest; downloaded artifacts such as Iceberg runtime JARs are checksum-verified; dataset generation is deterministic.
- **NFR-02 Supply-chain hygiene:** Dependencies and versions are verified against live registries before manifest authoring; lockfiles or pinned package versions are used; lifecycle scripts are avoided or reviewed; no host credential directories are mounted.
- **NFR-03 Security:** Services bind to `127.0.0.1`; database and S3 credentials are generated locally into `.env` with restrictive permissions; no secrets are committed; containers run as non-root where supported; the Docker socket is never mounted.
- **NFR-04 Resource safety:** No hardcoded CPU core count or memory ceiling; limits derive from runtime samples; JVM heaps are derived from container memory.
- **NFR-05 Reliability:** Every long-running service has a healthcheck; startup order uses `depends_on` with `condition: service_healthy`; failures stop the deployment with actionable messages.
- **NFR-06 Maintainability:** Source files follow single-responsibility boundaries with semantic folder structure; code comments are sparse and technical; scripts are POSIX/bash safe with `set -euo pipefail`.
- **NFR-07 Observability:** Pipeline runs emit structured logs and evidence JSON; screenshots and manifests are generated automatically.

## 8. Architecture

```mermaid
flowchart LR
    D["Dagster"] -->|"orchestrates assets"| S["Apache Spark"]
    S -->|"Iceberg REST Catalog API"| N["Project Nessie"]
    S -->|"S3 API"| F["SeaweedFS"]
    T["Trino"] -->|"Iceberg REST Catalog API"| N
    T -->|"S3 API"| F
    B["Browser"] -->|"SQL UI"| T
    B -->|"lineage UI"| D
    B -->|"catalog UI"| N
    B -->|"filer UI"| F
```

| Service | Image or build source | Ports | Memory and CPU limit source |
| --- | --- | --- | --- |
| `seaweedfs` | `chrislusf/seaweedfs:4.59` | `127.0.0.1:8333`, `127.0.0.1:8888` | Share of 50 percent budget in `.env` |
| `nessie` | `ghcr.io/projectnessie/nessie:0.110.2` | `127.0.0.1:19120` | Share of 50 percent budget in `.env` |
| `trino` | `trinodb/trino:484` | `127.0.0.1:8080` | Share of 50 percent budget in `.env` |
| `dagster` | Built from pinned Spark base image plus Dagster and Iceberg JARs | `127.0.0.1:3000` | Share of 50 percent budget in `.env` |
| `playwright` | Built from pinned Playwright image | none | Tools profile, share of budget in `.env` |

Network design:

- One internal bridge network for service-to-service traffic.
- Host port publishing is loopback only.
- Playwright and pipeline tools attach to the internal network for container-name DNS resolution.

Storage layout:

```text
s3://landing/raw/batch=1/customers.csv
s3://landing/raw/batch=1/orders.csv
s3://landing/raw/batch=1/order_items.csv
s3://landing/raw/batch=2/customers.csv
s3://landing/raw/batch=2/orders.csv
s3://landing/raw/batch=2/order_items.csv
s3://warehouse/<namespace>/<table>/metadata/*.json
s3://warehouse/<namespace>/<table>/metadata/*.avro
s3://warehouse/<namespace>/<table>/data/**/*.parquet
```

## 9. Data Model and Pipeline Specification

### 9.1 Entities

| Entity | Business key | Core fields |
| --- | --- | --- |
| Customer | `customer_id` | `name`, `email`, `city`, `created_at`, `updated_at` |
| Order | `order_id` | `customer_id`, `order_date`, `status`, `updated_at` |
| Order item | `order_id`, `product_id` | `category`, `quantity`, `unit_price` |

### 9.2 Quality rules

- Rows with null business keys are quarantined, not silently dropped.
- Duplicate business keys keep the record with the highest `updated_at`; ties resolved deterministically.
- Orders with unknown `customer_id` are quarantined.
- Order items must have `quantity > 0` and `unit_price >= 0`.
- Status must be one of `pending`, `paid`, `shipped`, `completed`, or `cancelled`.
- Silver MERGE is idempotent: rerunning the same batch must not duplicate rows or change gold totals.

### 9.3 Layer contracts

- **Landing:** immutable CSV files and checksum manifest.
- **Bronze:** append-only raw Iceberg tables with string columns plus `_source_file`, `_batch_id`, and `_ingested_at`.
- **Silver:** typed, deduplicated, current-state Iceberg tables plus a rejected-rows table with rejection reason.
- **Gold:** aggregate Iceberg tables partitioned by month of order date for `daily_category_revenue`; `customer_lifetime_value` keyed by customer.

### 9.4 Deterministic dataset rules

The generator uses a fixed seed and explicit volume parameters recorded in evidence. It produces two batches: batch 1 baseline and batch 2 with inserts and updates to at least one previously loaded order and customer. Exact row counts and expected aggregates are computed by the verification code from generated files, not hardcoded in tests.

## 10. Verification and Acceptance Gates

| Gate | Requirement | Evidence path |
| --- | --- | --- |
| G-01 | All containers healthy and pinned versions match configuration | `docs/evidence/verification.md` |
| G-02 | Buckets and raw landing files exist with checksum manifest | `docs/evidence/storage.json` |
| G-03 | Iceberg catalog lists expected namespaces and tables | `docs/evidence/catalog.json` |
| G-04 | Bronze, Silver, and Gold values match independent Python expectations | `docs/evidence/verification.md` |
| G-05 | Time travel, rollback, schema evolution, partitioning evidence recorded | `docs/evidence/iceberg.json` |
| G-06 | Branch isolation and merge commits recorded | `docs/evidence/nessie.json` |
| G-07 | Spark and Trino counts and checksums match; Trino write visible in Spark | `docs/evidence/interoperability.json` |
| G-08 | Dagster run and asset materializations successful | `docs/evidence/dagster.json` |
| G-09 | At least eight validated screenshots with SHA-256 manifest | `docs/evidence/screenshots/` |
| G-10 | Teardown check reports zero project residue | `docs/evidence/teardown.txt` |

Definition of done for the final release:

- All Must functional requirements pass in a fresh `./deploy.sh` followed by `./test.sh`.
- Verification suite exits zero and writes a report showing every check passed.
- README and docs reflect observed values from the final run, not planned values.
- No container, network, volume, local image, or build cache from the project remains after `./clean.sh`.
- Repository `devv` and `main` contain the final verified state.

## 11. Evidence Requirements

- Evidence root: `docs/evidence/`.
- Machine-readable JSON for storage, catalog, Iceberg, Nessie, interoperability, Dagster, and screenshot manifests.
- Human-readable `docs/evidence/verification.md` generated from the final run.
- Screenshot format: JPEG, 1920x1080, quality 80, chronological numbering, with SHA-256, dimensions, and file size in manifest.
- Planned screenshots: SeaweedFS filer warehouse view, Nessie tables view, Nessie branches and commits view, Dagster asset graph, Dagster run details, Trino Silver query, Trino Gold query, Trino time travel query, Trino `$files` metadata query.

## 12. Risks and Mitigations

| Risk | Likelihood | Impact | Mitigation |
| --- | --- | --- | --- |
| Version incompatibility among Spark, Iceberg runtime, Nessie, and Trino | Medium | High | Pin versions; verify Iceberg Spark runtime artifact and Trino Iceberg REST support before build; adjust pairings if integration test fails |
| S3 compatibility gaps in SeaweedFS for Spark and Trino clients | Medium | High | Use path-style access, SigV4, explicit region; test bucket create, put, list, delete, multipart early |
| JVM memory pressure under 50 percent resource cap | Medium | Medium | Use MaxRAMPercentage or derived heap flags; cap Spark driver heap; tune Trino and Nessie heaps; keep dataset small |
| Nessie catalog persistence across restarts | Medium | Medium | Decide persistence mode during scaffold; document lab limitation; deploy script always bootstraps catalog state |
| Trino write path to Iceberg via Nessie REST requires extra config | Medium | Medium | Validate `iceberg.rest-catalog` properties and warehouse configuration with a minimal smoke test before full pipeline |
| Browser screenshot instability or UI layout differences | Low | Medium | Deterministic readiness waits in Playwright, fixed 1920x1080 viewport, manifest validation |
| Scope creep from extra services such as Airflow or Superset | Medium | Medium | Enforce non-goals; mention production extensions only in documentation |
| MinIO or other image availability changes | Low | Medium | Already avoided for MinIO; pin SeaweedFS digest and check registry during deploy |

## 13. Milestones

| Milestone | Scope | Exit criteria |
| --- | --- | --- |
| M0 Specification baseline | README, PRD, task files, remote repository with week 15 description | Documents published to `devv` and `main` |
| M1 Source scaffold | Compose stack, Dockerfiles, configs, scripts, resource detector, empty pipeline modules | `./deploy.sh` starts healthy services and `./clean.sh` removes them |
| M2 Storage and catalog | SeaweedFS buckets, Nessie catalog, namespace bootstrap | Catalog and bucket evidence pass |
| M3 Pipeline and orchestration | Dataset generator, PySpark bronze/silver/gold, Dagster assets | Dagster materializes all assets; counts match independent expectations |
| M4 Query and interoperability | Trino catalog, cross-engine read and write checks | Spark and Trino results match; Trino write visible in Spark |
| M5 Verification and evidence | Full assertion suite, evidence exporter, Playwright screenshots, manifest validation | `./test.sh` exits zero with every check passing |
| M6 Documentation and release | Final README, docs set, third-party notices, license, citation, teardown verification | Fresh deploy and test pass; docs match observed results; branches pushed |

## 14. Success Metrics

- 100 percent of Must functional requirements demonstrated by executed evidence.
- Zero failed checks in final verification run.
- One-command deployment on a Docker host within the sampled 50 percent resource budget.
- At least eight validated screenshots with complete manifest.
- Public repository description references Data Lakehouse week 15 and the selected stack.
- Teardown residue check reports zero project containers, volumes, networks, local images, and build cache.

## 15. Decisions and Open Items

Resolved decisions:

- Repository name: `gtkrshnaaa-ac/datalakehouse-open-source-stack`.
- Local path: `~/academic/datalakehouse-open-source-stack`.
- Course context: Data Lakehouse week 15, UTDI MTI.
- Answer style: multi-software open-source stack with explicit component relationships.
- Orchestrator: Dagster included as a first-class component.
- Branching: specification baseline pushed to `devv` and `main` for immediate presentation.

Open items for source scaffolding confirmation:

- Confirm persistence mode for Nessie catalog in the lab.
- Confirm exact Dagster dev launch mode and healthcheck for the container.
- Confirm final third-party notice format and citation metadata.

## 16. Change Log

| Version | Date | Change |
| --- | --- | --- |
| 0.1 | 2026-12-22 | Initial specification baseline with selected stack, requirements, architecture, verification gates, risks, and milestones |
