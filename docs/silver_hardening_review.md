# Silver hardening review (7 reported issues + extra risks)

All results are from local runs (Linux, Python 3.11, PySpark 3.5.4, Parquet store). Nothing was run on AWS.

## A. Issues verified in the actual code
| # | Issue | Existed? | Evidence |
|---|---|---|---|
| 1 | Missing rework hours become 0 | **Yes** (aggregate only) | `quality.py` used `sum(coalesce(rework_hours, 0))`, and `first_pass_flag` became 0 (not unknown) when rework was NULL. Day 2/3 production CDC was already safe: `INCOMPLETE_QUALITY_MEASURES` quarantines INSERT/UPDATE rows with NULL quality fields. |
| 2 | DELETE validated like INSERT/UPDATE | **Yes** | production DELETE required `plant_code`/status/etc.; sales DELETE required `dealer_code`, `vin` and amounts. |
| 3 | Event version loses fractional seconds | **Yes, in 3 places** | `cdc.to_events` and `dedup` formatted `yyyy-MM-dd HH:mm:ss`; in addition `TS_RE` rejected any fractional timestamp as `INVALID_CHANGE_TIMESTAMP`, so such rows never reached versioning at all. Reconcile replay had the same second-level string ordering. |
| 4 | Malformed CSV text missing from quarantine | **Yes** | `_corrupt_record` was captured by Bronze (PERMISSIVE + `columnNameOfCorruptRecord`, no change needed) and carried through Silver, but `build_quarantine` selected only `raw_record` (parsed-field JSON). |
| 5 | `max(_record_origin)` provenance | **Yes** | lexicographic max: SUPPLIED + SYNTHETIC silently became SYNTHETIC. |
| 6 | No quality -> production referential check | **Yes** | `referential_report` had 5 checks, none for quality inspections. |
| 7 | Quality audit statistics | **Partly** | the detail upsert result *was* passed to the audit; the aggregate (`quality_by_order`) result went only into `extra` as a dict, with no audit record or `deleted` count, and `deleted` was hard-coded 0 for non-CDC sources. |

Extra risk found and fixed: **decimal precision** - values like `15.345` were silently rounded to `15.35` when cast to Decimal(18,2). They are now rejected as `INVALID_<COLUMN>` (up to 2 decimals, trailing zeros allowed).

## B. Changes (all additive / backward compatible)
| File | Change |
|---|---|
| `silver/quality.py` | rework_hours = SUM, or NULL if any inspection lacks it; first_pass_flag 1 / 0 / NULL logic (see docstring); provenance = SUPPLIED / SYNTHETIC / MIXED / UNKNOWN. |
| `silver/validate.py` | operation-aware production and sales validation (`_scrub_delete_images`, `_only_for_changes`); DELETE needs key + operation + version only; negative `change_sequence` rejected; null-safe `is_delete`. |
| `silver/cdc.py` | `version_expr`: fixed-width lossless `_version` = `<timestamp micro>|<sequence 20 digits>|<batch>`; optional `change_sequence` column in the event log. |
| `silver/dedup.py` | same version definition (microseconds + optional sequence). |
| `silver/standardize.py` | fractional seconds up to 6 digits accepted (more digits are rejected, never truncated); decimal regex; `change_sequence` type. |
| `silver/quarantine.py` | new `corrupt_record` column; `raw_record` kept. |
| `silver/referential.py` | `quality_inspection_order_vin_not_in_production_order` (distinct composite keys, tombstoned orders do not count, `None` when no quality dataset, `0` when empty). Nothing is discarded. |
| `silver/transform.py` | quality processing writes the detail audit (`silver__quality_inspection`) with both results in `extra`, plus a separate audit `silver__quality_by_order` with inserted/updated/unchanged/deleted; `_audit` takes `deleted` from the upsert result when not given. |
| `reconcile.py` | derived audit sources (not in `SOURCES`) are skipped by the Bronze-vs-Silver identity checks; replay ordering uses the same version definition. |
| `contracts.py`, `contracts/*.json`, `sql/athena/01_*.sql` | **shared contract change (additive)**: optional `change_sequence` on `production_cdc` and `sales_cdc` (accepted raw names `change_sequence`, `source_sequence`, `sequence_number`). Absent in all supplied files. Gold does not read it. |

### Interface notes (please tell Members A and C)
* Bronze: **unchanged** (no file or schema change).
* Gold: **unchanged code**. Silver `quality_by_order._record_origin` can now be `MIXED` / `UNKNOWN`, and `rework_hours` / `first_pass_flag` can be NULL where inspection data is incomplete - Gold already propagates NULL. Gold `dim_defect` still uses `max(_record_origin)` over defect codes (`gold/dimensions.py`); that is Gold-owned and was not touched - Member C may want the same MIXED rule there.
* Existing local Silver event logs / quarantine folders created before this change have no `change_sequence` / `corrupt_record` columns and an older `_version` text format. **Delete local `silver/` and `quarantine/` and re-run** (cloud tables do not exist yet).

## C. New tests (`tests/test_silver_hardening.py`, 22 tests)
Issue 1: zero / positive / NULL rework; unknown rework in one of several inspections and first-pass edge cases; rework optional but negative rejected; CDC quality fields stay mandatory.
Issue 2: production DELETE key-only and full image (and normal rows not weakened); missing production key / vin / timestamp / operation; sales DELETE key-only and full image; missing sales key / bad line / operation; key-only DELETE tombstones the row; stale DELETE ignored.
Issue 3: fractional seconds preserved; two updates in the same second ordered, not a conflict; identical timestamps with different content = conflict, exact copies = duplicates; source sequence orders ties and is never invented; stale events (also within one second, and an old snapshot) cannot overwrite; Day 1 -> Day 2 -> Day 3 version order (slow).
Issue 4: malformed row, missing fields, wrong delimiter, invalid numeric, valid row (+ clean file has no corrupt records).
Issue 5: supplied / synthetic / mixed (incl. non-lexicographic order) / missing metadata.
Issue 6: matching, unmatched, late-arriving production, empty and absent quality data, multiple inspections per order, tombstoned order.
Issue 7: audit counts for detail and aggregate on first run and on identical rerun.
Extra: decimal values with more than 2 places are rejected, not rounded.

## D. Test results (actual runs)
| Command | Result |
|---|---|
| `pytest tests/test_silver.py` | 10 passed |
| `pytest tests/test_silver_hardening.py -m "not slow"` | 21 passed |
| `pytest -m "not slow"` (whole fast suite) | **44 passed**, 12 deselected (4 min 28 s) |
| `pytest -m slow` | 11 passed, 1 failed on first run - the failing test was my own new test with a wrong expectation (20 Day-1 snapshot events, not 18); corrected and re-run: **1 passed** (the other 11 slow tests passed unchanged) |
| `run_pipeline.py --all-sample` (fresh root) | 3 batches PASS: 58 / 48 / 48 checks, 0 failed, 0 warnings |
| Day-by-day `--stages bronze silver` (persistent root) | Day 1: production 20 live, sales 13 live. Day 2: sales 14 live + 1 tombstone, production 20. Day 3: production 19 live + 1 tombstone, sales 15 live + 2 tombstones. Quarantine 0 rows (data is clean). |
| Re-running Day 3 and then Day 2 on top | 0 inserted / 0 updated, all unchanged; Day 2 rerun reports 1 stale event per source; tombstones stay (no resurrection); counts identical. |

Audit counts (Silver, per batch): Day 2 production_cdc read 3 / updated 3; sales_cdc read 4 / inserted 2 / updated 1 / deleted 1. Day 3 production_cdc updated 2 / deleted 1; sales_cdc inserted 2 / updated 1 / deleted 1 - these match the Gold counts and the supplied READMEs.

### Day-3 sales discrepancy (documented, not forced)
The README says Gold sales is 14 after Day 3 (README target 13 -> 14 -> 14). The data: Day 1 = 13; Day 2 = +2 inserts, -1 delete = 14; Day 3 = +2 inserts, -1 delete = **15**. Silver confirms it: 17 rows, 2 tombstones, 15 live. The pipeline follows the data.

## F. Remaining limitations
* Iceberg `MERGE`, Glue, Athena are not verified (Member C).
* No quality-inspection or defect-master file was supplied; quality logic is tested with clearly-labelled test fixtures only, so it is not exercised on real inspection data.
* `change_sequence` is supported but no supplied source has one; ordering of same-timestamp different-content events remains a CONFLICT (quarantined) unless a sequence is provided.
* VIN I/O/Q and check-digit rules are not enforced.
* Timestamps without a time zone are interpreted as UTC (session time zone is UTC).

## G. Verdict
**APPROVED** for local verification: every issue above is fixed and covered by passing tests, the full local pipeline reconciles, reruns are idempotent. Cloud behaviour is **not** verified.
