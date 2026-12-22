# Product Requirements Document: Open-Source Data Lakehouse Reference Stack

| Field | Value |
| --- | --- |
| Document ID | DLH-W15-PRD |
| Version | 0.3 (Implementation Verification Baseline) |
| Date | 2026-12-22 |
| Course | Data Lakehouse, Week 15 |
| Program | Magister Teknologi Informasi, Universitas Teknologi Digital Indonesia |
| Owner | gtkrshnaaa |
| Repository | https://github.com/gtkrshnaaa-ac/datalakehouse-open-source-stack |
| Status | Implemented, verified, and released; 38/38 checks passing and 10/10 screenshots valid |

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
- **G8:** Document each selected software from the inside out: internal components, functions of each component, operating mechanism, strengths, weaknesses, configuration choices, and rejected alternatives.
- **G9:** Make the author defense-ready with explicit integration contracts, compatibility constraints, failure modes, and concise answers to likely examiner questions.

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
| Orchestration | Dagster | 1.13.29 | Apache-2.0 | Asset graph, dependency order, materialization history, lineage UI |

Selection note: MinIO was evaluated and rejected for this lab because, during live registry checks on 2026-12-22, the public container image was unavailable on Docker Hub (404) and Quay (401), and the latest GitHub release was dated October 2025. SeaweedFS is actively maintained, Apache-2.0 licensed, and provides an S3 gateway and filer UI.

Explicitly out of scope: Apache Airflow, Superset, OpenMetadata, Keycloak, Kafka, Flink, Kubernetes, and multi-node storage. These may be discussed as production extensions in documentation but are not deployed in the lab.

### 5.1 Required Software Deep-Dive Specification

Each selected software must have a complete specification sheet in `README.md` covering eight dimensions: identity and license, architectural style, internal components and each component function, operating mechanism, strengths, weaknesses with lab mitigations, lab configuration intent, and rejected alternatives.

| Software | Required internal components documented | Required mechanism documentation | Required trade-off documentation | README section |
| --- | --- | --- | --- | --- |
| SeaweedFS 4.59 | Master, volume server, filer, S3 gateway, admin and worker, CLI, optional FUSE and WebDAV | Master control plane, volume append-only data and index, filer metadata path mapping, S3 gateway translation, control and data path separation | Partial S3 compatibility, single master SPOF, default no replication in single node, filer store durability, vacuum and balance operations | 3.2 |
| Apache Iceberg 1.12.0 | Catalog pointer, table metadata JSON, snapshot, manifest list, manifest file, data files, delete files, references, engine runtimes | Write commit sequence with optimistic retry, atomic catalog pointer swap, read scan planning with manifest and column-stat pruning | Not storage or compute, small-file compaction, snapshot expiry, metadata growth, commit conflicts, delete overhead, version 3 maturity | 3.3 |
| Project Nessie 0.110.2 | Nessie server, version store, references, content model, catalog and warehouse service, optimistic transaction engine, GC, auth, client integrations | Commit graph, reference pointer updates, branch isolation without data copy, merge semantics, warehouse and credential configuration | Extra service, in-memory persistence limitation, catalog-only scope, Iceberg-centric model, REST integration maturity, merge conflict discipline | 3.4 |
| Apache Spark 3.5.10 | Driver, cluster manager, executors, DAG scheduler, task scheduler, shuffle manager, block and memory manager, Catalyst, Tungsten, SQL and DataFrame APIs, PySpark bridge, DataSource V2, Spark UI | Lazy transformations, action to job, DAG to stages, task scheduling, shuffle boundaries, PySpark JVM bridge, Iceberg runtime integration | JVM memory tuning, startup latency, Python UDF overhead, small files, dependency alignment with Scala and Iceberg, unsuitability for low-latency serving | 3.5 |
| Trino 484 | Coordinator, workers, connector SPI, Iceberg connector, native S3 file system, optimizer and planner, resource management, clients, metadata tables | Query parse and analyze, metadata load via REST catalog, split scheduling, Parquet reads, write commit, time travel, maintenance procedures | No storage layer, single coordinator SPOF, JVM memory, limited procedural ETL, connector-dependent writes, statistics needs, experimental version 3 | 3.6 |
| Dagster 1.13.29 | Definitions and code location, software-defined assets, asset checks, resources, I/O managers, instance, webserver, daemon, run launcher and executor, CLI and GraphQL | Asset dependency graph, topological materialization, metadata and event logging, in-process executor, resource injection | Development mode not production HA, combined Spark memory pressure, Python-centric runtime, smaller operator ecosystem than Airflow, SQLite single-node metadata | 3.7 |

### 5.2 Rejected Alternatives by Layer

| Layer | Selected | Rejected candidates | Reason for rejection in this assignment |
| --- | --- | --- | --- |
| Object storage | SeaweedFS | MinIO, Ceph, RustFS, VersityGW, HDFS, local filesystem | MinIO image unavailable and AGPL-3.0; Ceph too heavy; newer gateways less proven; HDFS not S3 native; local filesystem lacks S3 contract |
| Table format | Apache Iceberg | Delta Lake, Apache Hudi, Apache Paimon, plain Parquet with Hive partitions | Iceberg offers the broadest multi-engine support for Spark and Trino with open REST catalog ecosystem; Delta is Spark-centric; Hudi is upsert and incremental focused; Paimon is Flink streaming focused; plain Parquet lacks ACID and evolution semantics |
| Catalog and versioning | Project Nessie | Hive Metastore, Apache Polaris, Lakekeeper, Hadoop catalog, JDBC catalog | Hive Metastore lacks Git-like branching and commits; Polaris adds Postgres and bootstrap overhead; Lakekeeper lacks branch and merge proof value; Hadoop and JDBC catalogs lack strong shared transactional service semantics for this demo |
| Batch compute | Apache Spark | Flink, DuckDB, Dask, Hive on MapReduce | Spark is the mature batch ETL standard with native Iceberg runtime; Flink is streaming-first; DuckDB is embedded; Dask has smaller SQL ecosystem; MapReduce is legacy |
| Interactive query | Trino | DuckDB, PrestoDB, Dremio, ClickHouse, Spark SQL serving | Trino provides distributed SQL, Iceberg REST connector, native S3, metadata tables, Web UI, and independent-engine proof; alternatives are embedded, legacy fork, vendor-driven, or not Iceberg query focused |
| Orchestration | Dagster | Apache Airflow, Prefect, Luigi, shell scripts | Dagster asset graph matches medallion lineage and runs local dev in one process; Airflow is task-centric and heavier; Prefect has less warehouse-oriented asset model; Luigi is older; shell scripts provide no lineage or run metadata |

### 5.3 Integration Contract Requirements

- Document every protocol boundary: S3 API, Iceberg REST Catalog API, Iceberg table specification, Spark and Trino SQL, Dagster Python execution, and evidence HTTP APIs.
- Document endpoint, port, bind address, catalog name, warehouse location, bucket names, and required configuration keys for each boundary.
- Record exact compatibility pins: Spark 3.5.10 with Scala 2.12, Iceberg runtime 1.12.0, Iceberg AWS bundle 1.12.0, Trino 484, Nessie 0.110.2, SeaweedFS 4.59, Dagster 1.13.29, and Python and Java runtime expectations.
- Document failure handling contracts for catalog unavailability, object storage unavailability, concurrent commits, query reads during writes, resource pressure, and idempotent reruns.
- Include a sequence diagram for Spark write and Trino read flows, plus a table for what breaks when each component is removed.
- Include defense notes with at least ten exam-style questions and concise evidence-backed answers.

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
| FR-10 | ACID and Nessie-managed history | Must | Trino UPDATE advances the Nessie main commit and Spark reads the updated state; a historical Nessie branch returns the pre-update value; Nessie Iceberg REST exposes one current snapshot per commit by design |
| FR-11 | Rollback | Must | Reassigning the main Nessie reference to the baseline commit hash restores baseline state and is verified by query |
| FR-12 | Schema evolution | Must | Adding `loyalty_tier` updates the main branch schema, old rows return null, C0001 is populated, and the historical branch keeps the old schema and row count |
| FR-13 | Partitioning and metadata | Must | Gold table uses Iceberg hidden partitioning; `$snapshots`, `$files`, `$partitions`, `$manifests` show current snapshot, 4 Parquet files, and 4 month partitions |
| FR-14 | Branch isolation and merge | Must | Write on a Nessie branch leaves main unchanged; merge makes the change visible on main; commit history records both |
| FR-15 | Multi-engine read | Must | Trino reads Silver and Gold tables through the same Nessie catalog; counts and sums match Spark and the independent Python reference |
| FR-16 | Multi-engine write | Must | A Trino UPDATE advances the Nessie commit; Spark reads the Trino-written value; rollback restores baseline |
| FR-17 | Orchestration | Must | Dagster materializes raw_landing, bronze_tables, silver_tables, gold_tables, and lakehouse_audit in dependency order; UI shows lineage and successful runs |
| FR-18 | Verification suite | Must | Automated checks compare actual results with independently computed expectations; final suite reports all checks passing |
| FR-19 | Evidence export | Must | Evidence JSON, logs, and report are written under `docs/evidence/` with reproducible names |
| FR-20 | Browser screenshots | Must | Playwright-core captures 10 1920x1080 JPEG quality 80 screenshots, each hashed in `docs/evidence/screenshots/manifest.json` |
| FR-21 | Orchestration bundles | Must | `deploy.sh`, `redeploy.sh`, `test.sh`, and `clean.sh` implement the documented lifecycle |
| FR-22 | Resource caps | Must | Resource detector samples idle CPU and available RAM, budgets 50 percent, writes per-container limits to `.env`, and refuses start below documented floor |
| FR-23 | Teardown hygiene | Must | `clean.sh` removes containers, networks, volumes, local images, and build cache; final residue check passes |
| FR-24 | Academic documentation | Must | Final README and `docs/` cover architecture, software selection, theory, methodology, results, verification, limitations, and reproduction |
| FR-25 | Software deep dives | Must | For each of the six software components, README documents internal components, the function of each component, operating mechanism, strengths, weaknesses, lab configuration intent, and rejected alternatives |
| FR-26 | Single-software analysis | Must | README evaluates at least seven single-software candidates and explains why multi-software composition is selected |
| FR-27 | Integration contracts | Must | README documents protocols, ports, endpoints, configuration keys, data formats, compatibility pins, sequence flow, and failure handling contracts |
| FR-28 | Defense readiness | Must | README contains at least ten presentation defense questions with evidence-backed answers covering architecture, trade-offs, and production path |
| FR-29 | Presentation document quality | Must | README and PRD have table of contents, Mermaid diagrams, structured tables, clear status labels, and zero unverified implementation claims |
| FR-30 | Document consistency | Must | README, PRD, and future docs use consistent versions, component names, bucket names, table names, ports, and claims; change log records revisions |

## 7. Non-Functional Requirements

- **NFR-01 Reproducibility:** Every container image is pinned to a tag or digest; downloaded artifacts such as Iceberg runtime JARs are checksum-verified; dataset generation is deterministic.
- **NFR-02 Supply-chain hygiene:** Dependencies and versions are verified against live registries before manifest authoring; lockfiles or pinned package versions are used; lifecycle scripts are avoided or reviewed; no host credential directories are mounted.
- **NFR-03 Security:** Services bind to `127.0.0.1`; database and S3 credentials are generated locally into `.env` with restrictive permissions; no secrets are committed; containers run as non-root where supported; the Docker socket is never mounted.
- **NFR-04 Resource safety:** No hardcoded CPU core count or memory ceiling; limits derive from runtime samples; JVM heaps are derived from container memory.
- **NFR-05 Reliability:** Every long-running service has a healthcheck; startup order uses `depends_on` with `condition: service_healthy`; failures stop the deployment with actionable messages.
- **NFR-06 Maintainability:** Source files follow single-responsibility boundaries with semantic folder structure; code comments are sparse and technical; scripts are POSIX/bash safe with `set -euo pipefail`.
- **NFR-07 Observability:** Pipeline runs emit structured logs and evidence JSON; screenshots and manifests are generated automatically.
- **NFR-08 Documentation depth:** Every selected software has an inside-out specification covering components, mechanisms, strengths, weaknesses, configuration, and alternatives; every integration boundary has an explicit contract; claims are marked as specification or verified evidence.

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
| `seaweedfs` | Built from `chrislusf/seaweedfs:4.59` | `127.0.0.1:8333`, `127.0.0.1:8888` | Share of 50 percent budget in `.env` |
| `nessie` | `ghcr.io/projectnessie/nessie:0.110.2` | `127.0.0.1:19120` | Share of 50 percent budget in `.env` |
| `trino` | `trinodb/trino:484` | `127.0.0.1:8080` | Share of 50 percent budget in `.env` |
| `dagster` | Built from `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu` plus Dagster 1.13.29, boto3, and checksum-verified Iceberg JARs | `127.0.0.1:3000` | Share of 50 percent budget in `.env` |
| `playwright` | Built from `node:24-alpine` plus Chromium, Playwright-core 1.65.2 | none | Tools profile, share of budget in `.env` |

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
s3://warehouse/<namespace>/<table>_<uuid>/metadata/*.json
s3://warehouse/<namespace>/<table>_<uuid>/metadata/*.avro
s3://warehouse/<namespace>/<table>_<uuid>/data/**/*.parquet
```

Nessie assigns the table UUID suffix under the warehouse location. Trino uses `fs.s3.enabled=true` with `s3.endpoint=http://seaweedfs:8333`, path-style access, and metadata cache disabled so cross-engine commits and Nessie reference changes are visible immediately. Spark disables catalog cache with `spark.sql.catalog.lakehouse.cache-enabled=false` for the same reason. Nessie uses `IN_MEMORY` version store in the lab.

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

| Gate | Requirement | Evidence path | Status |
| --- | --- | --- | --- |
| G-01 | All containers healthy and pinned versions match configuration | `docs/evidence/verification.md` | PASS |
| G-02 | Buckets and raw landing files exist with checksum manifest | `docs/evidence/storage.json` | PASS |
| G-03 | Iceberg catalog lists expected namespaces and tables | `docs/evidence/catalog.json` | PASS |
| G-04 | Bronze, Silver, and Gold values match independent Python expectations | `docs/evidence/verification.md` | PASS |
| G-05 | Versioning, rollback, schema evolution, partitioning evidence recorded | `iceberg_versioning.json`, `iceberg_schema_evolution.json`, `iceberg_metadata_tables.json` | PASS |
| G-06 | Branch isolation and merge commits recorded | `docs/evidence/nessie_branch.json` | PASS |
| G-07 | Spark and Trino counts and checksums match; Trino write visible in Spark | `iceberg_versioning.json`, `trino.json`, `verification.md` | PASS |
| G-08 | Dagster run and asset materializations successful | `docs/evidence/screenshots/05-dagster-asset-lineage.jpg`, `06-dagster-run-details.jpg` | PASS |
| G-09 | Ten validated screenshots with SHA-256 manifest | `docs/evidence/screenshots/manifest.json` | PASS |
| G-10 | Teardown check reports zero project residue | `docs/evidence/teardown.txt` | PASS |
| G-11 | Documentation deep-dive review confirms every software has identity, components, functions, mechanism, strengths, weaknesses, lab configuration, and alternatives | `README.md` sections 3.2 through 3.7, `PRD.md` section 5.1 | PASS |
| G-12 | Defense notes contain at least ten questions covering single versus multi software, ACID, branching, engine roles, MinIO, Dagster, weaknesses, and production path | `README.md` section 3.10 | PASS |

Final verification status: 38 of 38 checks passed. Definition of done for the final release:

- All Must functional requirements pass in a fresh `./deploy.sh` followed by `./test.sh`.
- Verification suite exits zero and writes a report showing every check passed.
- README and docs reflect observed values from the final run, not planned values.
- No container, network, volume, local image, or build cache from the project remains after `./clean.sh`.
- Repository `devv` and `main` contain the final verified state.

## 11. Evidence Requirements

- Evidence root: `docs/evidence/`.
- Machine-readable JSON: `storage.json`, `catalog.json`, `trino.json`, `iceberg_versioning.json`, `iceberg_schema_evolution.json`, `iceberg_metadata_tables.json`, `nessie_branch.json`, `verification.json`, and `screenshots/manifest.json`.
- Human-readable reports: `verification.md`, `screenshots.md`, and `teardown.txt`.
- Screenshot format: JPEG, 1920x1080, quality 80, chronological numbering, with SHA-256, dimensions, and file size in manifest.
- Implemented screenshots (10): SeaweedFS warehouse buckets, SeaweedFS Iceberg metadata directory, Nessie tables, Nessie commit history, Dagster asset lineage, Dagster run details, Trino silver query details, Trino gold query details, Trino `$files` query details, Trino branch merge query details.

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
| Documentation drift or unsupported claims during implementation | Medium | Medium | Track requirement traceability, update docs from observed evidence only, record changes in change log, and re-run documentation gate before release |
| MinIO or other image availability changes | Low | Medium | Already avoided for MinIO; pin SeaweedFS digest and check registry during deploy |
| Nessie REST catalog exposes only current Iceberg snapshot per commit | Medium | Medium | Document the behavior explicitly; use Nessie branches, commit history, and reference reassignment for historical queries and rollback; verified by `iceberg_versioning.json` |
| Dagster latest release requires Python 3.11 while Spark image ships Python 3.10 | Medium | Medium | Pin Dagster 1.13.29, the latest release compatible with Python 3.10 as verified from PyPI metadata |
| Trino 484 UI has no query editor route | Low | Medium | Run SQL through Trino REST API, then capture query detail pages in Trino Web UI; raw result rows stored in `trino.json` |

## 13. Milestones

| Milestone | Scope | Exit criteria | Status |
| --- | --- | --- | --- |
| M0 Specification baseline | README, PRD, task files, remote repository with week 15 description | Documents published to `devv` and `main` | Done |
| M1 Source scaffold | Compose stack, Dockerfiles, configs, scripts, resource detector, pipeline package | `./deploy.sh` starts healthy services and `./clean.sh` removes them | Done |
| M2 Storage and catalog | SeaweedFS buckets, Nessie catalog, namespace bootstrap | Catalog and bucket evidence pass | Done |
| M3 Pipeline and orchestration | Dataset generator, PySpark bronze/silver/gold, Dagster assets | Dagster materializes all assets; counts match independent expectations | Done |
| M4 Query and interoperability | Trino catalog, cross-engine read and write checks | Spark and Trino results match; Trino write visible in Spark | Done |
| M5 Verification and evidence | Full assertion suite, evidence exporter, Playwright screenshots, manifest validation | `./test.sh` exits zero with every check passing | Done |
| M6 Documentation and release | Final README, docs set, third-party notices, license, citation, teardown verification | Fresh deploy and test pass; docs match observed results; branches pushed | Done |

## 14. Success Metrics

- 100 percent of Must functional requirements demonstrated by executed evidence: 38/38 checks pass.
- Zero failed checks in final verification run.
- One-command deployment on a Docker host within the sampled 50 percent resource budget.
- 10 validated 1920x1080 screenshots with complete SHA-256 manifest.
- Public repository description references Data Lakehouse week 15 and the selected stack.
- Teardown residue check reports zero project containers, volumes, networks, local images, and build cache.
- All six software deep dives cover identity, components, functions, mechanisms, strengths, weaknesses, lab configuration, and alternatives.
- Defense notes contain eleven question and answer pairs, and all claims are traceable to specification or executed evidence.

## 15. Decisions and Open Items

Resolved decisions:

- Repository name: `gtkrshnaaa-ac/datalakehouse-open-source-stack`.
- Local path: `~/academic/datalakehouse-open-source-stack`.
- Course context: Data Lakehouse week 15, UTDI MTI.
- Answer style: multi-software open-source stack with explicit component relationships.
- Orchestrator: Dagster included as a first-class component; pinned to 1.13.29 for Python 3.10 compatibility with the Spark image.
- Branching: all revisions pushed to `devv` and `main`.
- Nessie persistence in lab: `IN_MEMORY` version store for disposable reproducibility, with production guidance to use `JDBC2` with PostgreSQL or RocksDB.
- Dagster launch mode in lab: `dagster dev` single container with SQLite instance storage in a named `DAGSTER_HOME` volume, marked as development mode, not production HA.
- Historical state strategy: Nessie branches, commits, and reference reassignment because Nessie Iceberg REST exposes only the current snapshot per commit.
- Table location pattern: UUID-suffixed directories assigned by the Nessie warehouse.
- Evidence format: 10 screenshots captured by Playwright-core 1.65.2 with Alpine Chromium inside the Playwright container.
- Documentation baseline revision: v0.3 marks implementation complete, verified, and released.

Open items:

- None for this assignment. Production hardening items are documented as limitations in README section 10.

## 16. Appendix: Software Deep-Dive Documentation Contract

The following checklist is mandatory for each software deep dive and is verified during the documentation review gate:

| Dimension | Required content | Verification method |
| --- | --- | --- |
| Identity | Software name, pinned version, license, language and runtime, repository or upstream source | Manual review against live registry check |
| Role | Component layer served and explicit statement of what the software does not do | Manual review against architecture table |
| Internal components | Table of internal modules with function, mechanism, and lab usage | Manual review against official documentation |
| Operating mechanism | Write path, read path, commit protocol, or execution model relevant to the layer | Manual review and later evidence matching |
| Strengths | At least five concrete strengths tied to assignment requirements | Manual review |
| Weaknesses | At least five weaknesses with lab mitigation or production guidance | Manual review |
| Lab configuration | Endpoint, port, bucket, catalog, memory or persistence choices, and security boundary | Cross-check against future compose and config files |
| Alternatives | At least three alternatives with concrete rejection reasons | Manual review against selection matrix |
| Integration | Protocols, inputs, outputs, and relationship to adjacent components | Cross-check against README section 3.8 and PRD section 5.3 |

## 17. Change Log

| Version | Date | Change |
| --- | --- | --- |
| 0.1 | 2026-12-22 | Initial specification baseline with selected stack, requirements, architecture, verification gates, risks, and milestones |
| 0.2 | 2026-12-22 | Added inside-out software deep dives for all six components, rejected alternatives matrix, integration and failure contracts, defense notes, documentation deep-dive requirements FR-25 to FR-30, NFR-08, gates G-11 and G-12, and resolved lab configuration decisions |
| 0.3 | 2026-12-22 | Marked implementation complete: updated stack pins (Dagster 1.13.29, Playwright-core Alpine Chromium), documented Nessie REST single-snapshot behavior and reference-based history/rollback, recorded 38/38 verification pass and 10/10 screenshot manifest, updated evidence paths, gates, risks, milestones, and decisions |
