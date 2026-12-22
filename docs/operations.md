# Operations Guide

## Prerequisites

- Linux host with Docker Engine and Docker Compose v2.
- Git, `curl`, and `ss` on the host for orchestration checks.
- At least 4 idle CPU cores and 6144 MB available RAM at launch. The resource detector refuses to start below this floor.
- Ports 3000, 8080, 8333, 8888, and 19120 free on loopback.

## Commands

```bash
./deploy.sh
./redeploy.sh
./redeploy.sh --rebuild-images
./test.sh
./clean.sh --force
```

### deploy.sh

1. Samples host CPU and memory and writes `.env` with 50 percent budget shares and locally generated S3 credentials.
2. Renders `runtime/seaweedfs/s3.json` and `runtime/trino/catalog/lakehouse.properties` with mode 600.
3. Stops previous project containers and volumes.
4. Checks required ports.
5. Builds SeaweedFS and pipeline images, pulls pinned Nessie and Trino images.
6. Starts SeaweedFS, creates `landing` and `warehouse` buckets through `weed shell`, then starts Nessie, Trino, and Dagster with healthchecks.
7. Materializes all Dagster assets through `dagster asset materialize --select '*'`.

### test.sh

Requires the stack to be running or deploys it automatically. It re-materializes all assets to prove idempotency, runs `python3 -m lakehouse.evidence`, runs `/workspace/tests/verify.py`, builds the Playwright image if missing, captures 10 screenshots, and validates the screenshot manifest. It exits zero only when all checks and screenshots pass.

### clean.sh

`./clean.sh --force` runs `docker compose --profile tools down --remove-orphans --volumes --rmi local`, removes `runtime/` and `.env`, and verifies that no `dlh15-*` container, volume, network, or image remains.

## Service URLs

| Service | URL |
| --- | --- |
| Trino Web UI | http://127.0.0.1:8080/ |
| Dagster UI | http://127.0.0.1:3000/ |
| SeaweedFS Filer UI | http://127.0.0.1:8888/ |
| Nessie UI/API | http://127.0.0.1:19120/ |
| SeaweedFS S3 endpoint | http://127.0.0.1:8333/ |

Trino UI login accepts username `dlh15` with empty password. Nessie and Dagster have no auth in the loopback lab.

## Troubleshooting

| Symptom | Cause | Action |
| --- | --- | --- |
| Nessie unhealthy on first start | `warehouse` bucket not yet created | Ensure `./scripts/bootstrap-storage.sh` ran after SeaweedFS healthcheck; `./deploy.sh` does this automatically |
| Trino container started but queries return SERVER_STARTING_UP | Trino still initializing | Healthcheck waits for `state=ACTIVE` and `starting=false`; rerun deploy if startup fails |
| Spark `JAVA_GATEWAY_EXITED` with Ivy `?/.ivy2` error | Container user 1000 had no passwd home entry | Pipeline image creates user `lakehouse` uid 1000 with home `/opt/dagster/home` |
| `ModuleNotFoundError: pyspark` | Spark Python path missing from custom PYTHONPATH | Compose PYTHONPATH includes `/opt/spark/python` and py4j zip |
| `NessieError: Expected hash must be provided` | Nessie v2 requires hash suffix on reference path | Client uses `/trees/{ref}@{hash}` for delete, assign, and merge |
| Trino metadata stale after external change | Metadata cache enabled | Catalog sets `iceberg.metadata-cache.enabled=false`; Spark sets catalog cache disabled |
| Playwright Chromium fails with crashpad on Alpine | HOME points to nonexistent directory | Compose sets `HOME=/tmp` for Playwright container |
| Missing screenshots or data after restart | `clean.sh` removed `.env`, `runtime/`, and named volumes | Run `./deploy.sh` to regenerate and rematerialize |

## Known Lab Limitations

- Nessie uses `IN_MEMORY` version store; restart loses catalog pointers. Use PostgreSQL `JDBC2` or RocksDB in production.
- SeaweedFS uses one master and volume node without replication.
- Dagster runs `dagster dev` with SQLite and multiprocess executor; each asset step starts a local SparkSession inside the container memory cap.
- Synthetic data is small and intended for correctness, not throughput.
- No RBAC, SSO, TLS, or secret manager in the loopback lab.
