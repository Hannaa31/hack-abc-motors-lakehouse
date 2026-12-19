# Final production-hardening review

Status words used below: **Implemented** (code written) / **Locally tested** (an automated test ran green in the
local PySpark + Parquet environment) / **Cloud tested** (ran on AWS - NOTHING is cloud tested yet) / **Not verified**.

| # | Finding | Fix | Status |
|---|---|---|---|
| 2.1 | `startswith("s3://b/hack/automotive")` also accepted `.../automotiveevil` | `parse_s3_uri` + `_inside_prefix` (exact prefix or `/child`), normalisation, landing validation (same bucket, inside the prefix), rejects `..`, empty segments, `?`, `#`, backslash, bad bucket | Locally tested (parametrised) |
| 2.2 | `exists()` turned every error into "missing"; `list_dirs` read only page 1 | `exists()` is False only for 404/NoSuchKey/NotFound; `list_dirs` uses the paginator | Locally tested with a mocked S3 client; **Not verified on real S3** |
| 2.3 | One `except Exception` marked everything CORRUPT | `SourceDataError` family -> `CORRUPT` + `error_class=DATA_QUALITY`; everything else -> manifest `FAILED`, audit `INFRASTRUCTURE`, `BronzeOperationalError` stops the stage so Silver cannot run. Malformed CSV rows are still kept and flagged | Locally tested |
| 2.4 | A batch with a missing required file went on to Silver | `contracts.BATCH_CONTRACT` (baseline / incremental / optional) + `bronze.completeness.check_batch_completeness`; enforced by `run_batch(strict_batch=True)` (default) and therefore by the Glue jobs. `ingest_batch` itself stays permissive for single-file tests | Locally tested |
| 2.5 | Duplicate index was global: identical bytes in a later batch were skipped and that batch had no Bronze data | Index is per batch and keyed by source + sha256 + record_origin. Same batch re-run -> skipped; new batch -> ingested into its own path; same bytes with another origin in one batch -> explicit error | Locally tested |
| 2.6 | Skipped files always reported 0 rows | Row counts are stored in the index; skipped files report `rows_skipped_duplicate` (None when unknown, never invented). `records_read = inserted + skipped-with-known-count`, `records_duplicated` = FILE-level duplicates only (row-level duplicates are Silver's job) | Locally tested |
| 2.7 | JSON multi-line detection only looked for `[` | Layout detection on the first 64 KB (array / JSON Lines / pretty object), optional `json_format` override, all four cases tested. Floats are normalised by Spark's reader (`1.50` -> `1.5`); ints and text stay exact | Locally tested |
| 2.8 | Only blank headers were rejected | blank, duplicate, trim/case-colliding and reserved metadata names are CORRUPT (data error); nothing is renamed | Locally tested |
| 2.9 | Global single-partition `Window` for `_row_number` | partition id + position + per-partition offsets from a tiny broadcast table; a 1-based **ingestion ordinal** (not guaranteed to be the physical CSV line when fields contain embedded line breaks) | Locally tested (500 rows); scale on a big file **Not verified** |
| 2.10 | Forced re-ingest overwrote the live folder | Versioned publish: write to a new `pub=<id>` folder, verify (`_SUCCESS` + read-back count), then commit by writing the index entry. Readers (`read_bronze`, reconciliation) follow only committed entries. A failure deletes the uncommitted folder and the old data stays readable. No rename, so it works the same on S3 | Locally tested (fault injection); **S3 not verified** |
| 3 | `upsert` silently `dropDuplicates(keys)` | `prepare_incoming`: key columns exist and are non-null, exact duplicates collapse deterministically, conflicting rows fail (`KeyIntegrityError`) unless a version rule is given; existing target must be unique per key; `overwrite(keys=...)` validates too | Locally tested |
| 4.1 | "full refresh" only re-upserted | Facts are rebuilt from all of Silver and **replaced** (`TableStore.overwrite`); counts come from old-vs-new; unchanged rows keep their load stamps. Dimensions: key-preserving Type 1 refresh, obsolete members are **retained** (never removed, no key churn) and counted in `obsolete_members_retained` | Locally tested. Iceberg `overwrite` is **Not verified** (no Iceberg jars here) |
| 4.2 | Special members seeded only when the table was new | `_repair_special_members` runs every time: exactly one -1 (every dimension) and one 0/`NONE` (dim_defect); missing ones are restored, duplicates fail loudly | Locally tested |
| 4.3 | `MAX(_record_origin)` is lexicographic | `gold/provenance.py`: SUPPLIED / SYNTHETIC / MIXED / UNKNOWN for dim_defect, dim_vehicle (master + catalog) and fact_production (production + quality) | Locally tested |
| 4.4 | One broad `unknown_key_rows_in_batch` | per-FK counts (`unknown_vehicle_key_rows`, plant, dealer, date) plus `uninspected_defect_key_rows_expected`, `unresolved_observed_defect_code_rows`, `inspected_without_defect_code_rows` | Locally tested |
| 4.5 | Fan-out only prevented by convention | dimension business-key uniqueness is asserted before every fact join, error names dimension and key | Locally tested |
| 4.6 | Global `Window.orderBy` in key allocation | only NEW members are numbered: distributed sort + `zipWithIndex` (same deterministic order, no global window). Python-RDD based, fine for dimension-sized data | Locally tested |
| 5.1 | `expected_path` never passed to Glue | `deploy.sh` passes `--expected_path s3://<BUCKET>/hack/automotive/artifacts/glue/expected_reconciliation.json` (bucket comes from `$BUCKET`); `glue_entry.load_expected_counts` fails if the file is unreadable | Locally tested (args via a fake `aws`) |
| 5.2 | Zip contained `__pycache__`/`.pyc` | `build_package.sh` packs only `*.py`, then verifies byte-identity and the absence of `.pyc/.pyo/__pycache__` | Locally tested |
| 5.3 | `\| grep -v ... \|\| true` hid every error | `idempotent_create`: only known AlreadyExists errors are benign; AccessDenied, InvalidInput, missing role/region fail | Locally tested with a fake `aws` |
| 5.4 | Run id parsed from mixed stdout | `deploy.sh run` sends diagnostics to stderr; `smoke_test.sh` parses the last JSON object that has `RunId` | Locally tested |
| 5.5 | Fixed `sleep 10` before fetching Athena results | poll `get-query-execution` to SUCCEEDED/FAILED/CANCELLED with a timeout; results only after SUCCEEDED | Locally tested with a fake `aws` |
| 5.6 | Quarantine DDL lacked `corrupt_record` (and `row_number` was `int`) | DDL generated from `contracts.QUARANTINE_COLS`; a test compares it with the runtime schema | Locally tested |

## Obsolete dimension member policy
Dimension rows are never deleted by a refresh. A surrogate key, once issued, belongs to its business key for ever, so
historic facts never dangle and keys never churn. A member that disappears from Silver stays in the dimension
(audit field `obsolete_members_retained` shows how many). Fixing a wrong member is a deliberate manual action.

## Questions to put to the evaluators (exact wording)
1. **Day-3 sales count.** "We noticed a discrepancy in the Day 3 sales reconciliation instructions. The README specifies 14 final sales records, whereas applying the supplied Day 2 and Day 3 CDC operations to the initial 13 records results in 15 records. Should we follow the supplied CDC transactions and use 15 as the expected final count, or is an additional deletion or business rule missing from the supplied data?"
2. **Quality / defect data.** "The supplied data includes quality aggregates in the Day 2 and Day 3 production CDC files, but no Day 1 quality inspection JSON and no authoritative defect master. Should Day 1 quality attributes remain unknown, and will an official inspection or defect reference file be provided?"
3. **KPI 10 lead time.** "For production-to-sale lead time, should we continue using one production completion date and the first positive sale per VIN, or is there an invoice-to-production-order relationship or another business rule expected when a VIN has multiple production orders or resale/return transactions?"
4. **KPI 3 grain.** "First-Pass Yield is computed over completed, inspected production orders (one per VIN in the supplied data). Should the denominator be distinct VINs instead, and how should a VIN with several production orders (rework / re-production) be counted?"
5. **Supplier / inventory.** "The problem statement mentions supplier and inventory domains but no supplier or inventory source file was supplied. Are these domains out of scope, or will source data be provided? We have not fabricated any."

## Decisions that follow the data, not the README
* Day-3 sales is **15** (13 + 2 - 1 + 2 - 1), data driven; the README figure of 14 is documented, not forced.
* Day-1 quality attributes stay **NULL**; no UNCLASSIFIED/UNKNOWN category is invented for them. Synthetic fixtures are labelled `SYNTHETIC`.
