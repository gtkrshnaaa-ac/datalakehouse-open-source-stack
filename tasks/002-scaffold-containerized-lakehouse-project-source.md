---
id: "002"
title: "Scaffold containerized lakehouse project source"
type: "feature"
status: "todo"
created_at: "2026-12-22"
updated_at: "2026-12-22"
---

# [Feature] Scaffold containerized lakehouse project source

## Description
Scaffold the runnable project structure after user confirmation: Docker Compose stack, pinned service configs, dynamic resource detector, pipeline package, Dagster assets, verification scripts, and lifecycle bundles.

## Acceptance Criteria
- [ ] Repository support files present: LICENSE, CITATION.cff, THIRD_PARTY_NOTICES.md, .gitignore
- [ ] docker-compose.yml defines seaweedfs, nessie, trino, dagster, tools, and playwright with healthchecks and dynamic limits from .env
- [ ] scripts/detect-resources.sh samples idle CPU and available RAM, budgets 50 percent, and writes .env with restrictive permissions
- [ ] Dockerfiles and configs for pipeline, Trino, SeaweedFS, Nessie, and Playwright are pinned and checksum-verified where applicable
- [ ] Lakehouse package scaffold exists for dataset generator, bronze, silver, gold, catalog, and Dagster assets
- [ ] deploy.sh, redeploy.sh, test.sh, and clean.sh implement the documented lifecycle
- [ ] Scaffold smoke check starts healthy services, verifies endpoints, and tears down with zero project residue

## Context / Notes
- Target files: docker-compose.yml, docker/, lakehouse/, scripts/, tests/, deploy.sh, redeploy.sh, test.sh, clean.sh
- Dependencies: task-001
- Scope boundary: scaffolding and empty or minimal runnable modules only; full pipeline implementation belongs to subsequent tasks
