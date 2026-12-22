---
id: "005"
title: "Build automated verification and browser screenshots"
type: "test"
status: "done"
created_at: "2026-12-22"
updated_at: "2026-12-22"
---

# [Test] Build automated verification and browser screenshots

## Description
Build independent verification, evidence collection, Playwright screenshot capture, screenshot manifest validation, and the idempotent test runner.

## Acceptance Criteria
- [x] `lakehouse/evidence.py` collects storage, catalog, Trino, versioning, schema evolution, metadata tables, and branch merge evidence
- [x] `tests/verify.py` computes expected silver and gold results independently from landing CSV objects and validates 38 checks
- [x] Three-layer data counts match: bronze 275/1650/4024, silver 250/1600/4001, rejected 7/5, gold 520/250
- [x] Gold totals match: revenue 543002.50 and units 7360
- [x] Trino and Spark interoperability, Nessie rollback/branch merge, schema evolution, and partition filtering pass
- [x] `tests/capture-evidence.mjs` captures 10 screenshots at 1920x1080 JPEG quality 80 from SeaweedFS, Nessie, Dagster, and Trino UIs
- [x] `tests/verify-screenshots.mjs` validates 10/10 screenshots with dimensions, minimum size, and SHA-256 manifest
- [x] `./test.sh` passes end to end after asset re-materialization on a fresh deployment

## Context / Notes
- Target files: tests/, lakehouse/evidence.py, docker-compose.yml Playwright HOME fix
- Dependencies: task-004
- Observed result: 38/38 checks passed, 10/10 screenshots valid
