---
id: "002"
title: "Scaffold containerized lakehouse project source"
type: "feature"
status: "done"
created_at: "2026-12-22"
updated_at: "2026-12-22"
---

# [Feature] Scaffold containerized lakehouse project source

## Description
Scaffold the runnable project structure: Docker Compose stack, pinned service configs, dynamic resource detector, lifecycle bundles, and support metadata.

## Acceptance Criteria
- [x] Repository support files present: LICENSE, CITATION.cff, THIRD_PARTY_NOTICES.md, .gitignore
- [x] docker-compose.yml defines seaweedfs, nessie, trino, dagster, playwright with healthchecks and dynamic limits from .env
- [x] scripts/detect-resources.sh samples idle CPU and available RAM, budgets 50 percent, and writes .env with restrictive permissions
- [x] Dockerfiles and configs for pipeline, Trino, SeaweedFS, Nessie, and Playwright are pinned and checksum-verified where applicable
- [x] deploy.sh, redeploy.sh, test.sh, and clean.sh implement the documented lifecycle
- [x] Scaffold smoke check starts healthy services, verifies endpoints, and runs the materialization command inside Docker
- [x] Local teardown hygiene verified at release under task-006

## Context / Notes
- Target files: docker-compose.yml, docker/, scripts/, deploy.sh, redeploy.sh, test.sh, clean.sh
- Dependencies: task-001
- Result: stack reached healthy state with SeaweedFS, Nessie, Trino, and Dagster containers under dynamic limits (1600-3900 MB budget)
