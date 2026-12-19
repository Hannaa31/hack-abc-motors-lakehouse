# Testing report

All results below were produced in the build sandbox (Linux, 2 cores, Python 3.11, PySpark 3.5.4, Java 21, **local Parquet mode**). Nothing was run on AWS.

## Final results
| Suite | Command | Result |
|---|---|---|
| Fast (Bronze, Silver, hardening, integration) | `pytest -m "not slow"` | **44 passed** |
| Slow (Gold, KPIs, idempotent re-runs, audit, version order) | `pytest -m slow` | **12 passed** (11 earlier suite + 1 new, run in two parts - see `docs/silver_hardening_review.md`) |
| End-to-end CLI | `run_pipeline.py --all-sample` then `run_kpis.py` | 3 batches PASS (58 / 48 / 48 reconciliation checks, 0 failed, 0 warnings); all 10 KPIs returned |

## What the tests prove
| Area | Evidence |
|---|---|
| Bronze | all-string schema + metadata, file sha256 duplicate skip, empty/corrupt/unmapped files, `_corrupt_record`, manifest |
| Silver | typing, missing/invalid values quarantined with reasons, dedup (exact vs conflict), DELETE tombstones, stale-event ignore, column drift (quantity vs units_sold), money as Decimal(18,2) |
| Gold | exactly 7 tables, surrogate-key stability across reruns, unknown (-1) / No Defect (0) members, fact grain uniqueness, referential integrity, NULL (not 0) for uninspected quality, physical delete of cancelled facts |
| Counts vs README | production 18 -> ins 2/upd 1/del 0 -> ins 0/upd 2/del 1; sales 13 -> ins 2/upd 1/del 1 -> ins 2/upd 1/del 1 (all match `sample_data/expected_reconciliation.json`) |
| KPIs | each KPI compared to an independent pandas calculation on the same Gold data |
| Idempotency | re-running the latest batch AND an older batch: 0 inserted/updated/deleted, identical row hashes, still PASS; forced re-ingest changes nothing |
| Late-arriving data | fact referencing a not-yet-loaded dimension -> key -1, later back-filled |
| Reconciliation gate | tampered Gold -> `FAILED_RECONCILIATION` and the run raises |
| Contracts / security | `contracts/*.json` match code; generated `MERGE INTO` SQL shape; scan finds no credentials or account ids in the repo |

## Defects found by testing and fixed (honest log)
1. Python 3.13 driver vs 3.11 worker mismatch -> pinned interpreter in `spark_session.py`.
2. Reconciliation replay ordered snapshot rows after CDC rows -> null change timestamps now sort oldest.
3. Silver `INVALID_*` reasons were never raised (computed after typing) -> computed from raw values.
4. A heap OutOfMemory in the long idempotency test -> driver memory 3g, AQE off, cache clearing.
5. Reconciling an *older* batch after newer ones compared old source state with current Silver -> source replay now runs to the newest batch that reached Gold.

## Implemented vs verified
| Item | Implemented | Locally tested | Cloud tested | Not yet verified |
|---|---|---|---|---|
| Bronze / Silver / Gold / reconciliation / KPIs (Parquet) | yes | **yes** | no | |
| Iceberg store + `MERGE INTO` | yes | SQL text only | no | **execution** |
| Glue jobs, workflow, triggers, deploy scripts, IAM template | yes | `build_package.sh` only | no | **everything on AWS** |
| Athena DDL, KPI SQL in Athena dialect | yes | KPI SQL via Spark translation (`date_diff`) | no | Athena execution |
| Windows laptop | - | no | - | not verified |
| Data volume beyond sample (20-row tables) | - | no | no | not verified |

## Silver hardening (second review)
See `docs/silver_hardening_review.md`: 7 reported issues verified (all existed, issue 7 partly), fixed, covered by `tests/test_silver_hardening.py`.

## Final hardening (third review) - actual results
Environment: local PySpark 3.5.4 / Python 3.11 / Java 21, 2 CPU cores, Parquet mode. Run on 2026-12-19. **No AWS access; nothing here is cloud tested.**

| Command | Result |
|---|---|
| `python -m compileall -q src scripts tests glue_jobs` | OK, no errors |
| `pytest -m "not slow"` | 135 passed, 0 failed (147 collected, 12 deselected as slow) - includes `tests/test_final_hardening.py` (new) and the updated `test_duplicate_file_is_detected_across_batches_and_on_rerun` |
| `pytest -m slow` | 12 passed, 135 deselected, 413 s |
| `python scripts/run_pipeline.py --all-sample` (fresh root) | 3 batches, exit 0, reconciliation PASS: 58 / 48 / 48 checks, 0 failed, 0 warnings |
| `python scripts/run_kpis.py` on that root | all 10 KPIs produced (production volume 19, vehicles sold 15, net revenue INR 22,059,000.00, avg lead time 9.67 days) |
| Idempotency: rerun Day 3, then Day 2 on the same root (`--expected none`) | exit 0, reconciliation PASS (43 checks each); files skipped as same-batch duplicates; Gold audit 0 inserted / 0 updated / 0 deleted; facts still 19 / 15; 0 duplicate keys; tombstones still 1 production + 2 sales (no resurrection) |
| Full refresh (`--stages gold reconcile --full-refresh`, Day 3) | PASS; fact_production 19 unchanged, fact_sales 15 unchanged, 0 inserted / 0 updated / 0 deleted. The stale-fact removal is proven by `test_full_refresh_removes_stale_fact_and_counts_from_old_vs_new` |
| `bash deployment/build_package.sh` | "package verified: 31 .py files, byte-identical to src/abc_motors"; 0 `__pycache__`/`.pyc`/`.pyo` entries |
| `bash -n deployment/deploy.sh deployment/build_package.sh deployment/smoke_test.sh` | OK |

Note: the per-batch EXPECTED change-count checks describe the FIRST load of a batch. A rerun correctly reports zero changes, so rerun checks use `--expected none` (otherwise reconciliation fails by design).

### Confirmed counts (first load, then state after each batch)
| | Day 1 | Day 2 | Day 3 |
|---|---|---|---|
| fact_production rows | 18 | 20 | 19 |
| fact_sales rows | 13 | 14 | 15 |
| Gold production ins/upd/del | 18 / 0 / 0 | 2 / 1 / 0 | 0 / 2 / 1 |
| Gold sales ins/upd/del | 13 / 0 / 0 | 2 / 1 / 1 | 2 / 1 / 1 |

### What the new tests cover
Config prefix boundary and landing validation; mocked-S3 `exists`/`list_dirs`; data-vs-infrastructure failure classification and blocking of Silver; fault-injected publish failure keeps the old Bronze readable; uncommitted staging folders are never read; batch completeness contract; per-batch duplicate policy and row metrics; JSON array / JSONL / pretty / invalid; CSV header rejection (blank, duplicate, case/trim collision, reserved names); row-number uniqueness; TableStore key integrity and idempotent upsert; interrupted local swap recovery; provenance (SUPPLIED/SYNTHETIC/MIXED/UNKNOWN) in dim_defect, dim_vehicle and fact_production; per-FK unknown counts; special-member self-repair; dimension key stability and obsolete-member retention; dimension duplicate-key failure; full refresh (stale removal, tombstones, idempotent repeat); deployment args JSON, `idempotent_create` behaviour, smoke-test run-id parsing and Athena polling/timeout (fake `aws`); package contents and byte identity; Glue job scripts compile; expected-count loading; Athena DDL vs runtime quarantine schema.

### Not run / not verified
AWS deployment, Glue 5.0 execution, real Iceberg `MERGE`/`overwrite` (SQL shape only), real S3 semantics (mocked client only), Athena DDL execution, large-volume performance.
