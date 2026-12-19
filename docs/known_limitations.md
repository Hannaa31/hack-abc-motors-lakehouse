# Known limitations and assumptions

## Data
1. **No quality-inspection (JSON) source and no defect master were supplied.** The code supports both (ingestion, validation, aggregation, `dim_defect` enrichment) and is tested with clearly-labelled synthetic *test fixtures*, but the sample run has none. Consequence: the 15 orders never touched by Day 2/3 CDC (PO00001-PO00018 except PO00006/PO00012) have NULL quality measures and `defect_key = -1`; KPIs 3-5 are computed on the 4 inspected orders only (coverage is reported by `quality_inspection_coverage`).
2. **Defect attributes are not invented.** Only the codes `NONE` and `PAINT` exist in the data. `PAINT` is loaded with category `UNCLASSIFIED`, severity `UNKNOWN`. `NONE` is the required "No Defect" member (key 0). Supplying a `defect_master*.csv` batch later updates them in place.
3. **Day-3 README discrepancy.** It states Gold has 14 sales rows after Day 3; the supplied transactions give 13 + 2 - 1 (Day 2) + 2 - 1 (Day 3) = **15**. We follow the data. All other README counts (production 18 -> 20 -> 19; Day-2/3 insert/update/delete counts) match exactly.
4. `production_orders_cdc.csv` (Day 1) contains no operation or change timestamp, so it is treated as a snapshot; Day-1 sales (`dealer_sales.csv`) likewise.
5. Day 2/3 production CDC is at fact grain (completion date, hours, quality measures) and has no `status`; every INSERT/UPDATE row is treated as a completed production record (as the README states "newly completed").
6. Batch ids for Day 1/2/3 are `batch_20261215_001`, `_20261216_001`, `_20261217_001`. Day 2 (2026-12-16) and Day 3 (2026-12-17) come from the READMEs; Day 1 has no stated processing date, so 2026-12-15 is an **assumption** (the day before Day 2).
7. All supplied data is labelled synthetic by the provider; we tag it `SUPPLIED`. `SYNTHETIC` is reserved for data the team generates.

## Design choices that could be questioned
1. Gold deletes are **physical** (README expectation). History lives in the Silver tombstone + event log + audit counts; if soft-delete is preferred, add `is_deleted` to the two facts (needs agreement - the fact column list is frozen).
2. A snapshot row can never override a later CDC change (no change timestamp = oldest version). A full re-load snapshot after CDC would need an explicit version.
3. Dimension attributes are Type 1 (overwrite). No SCD2 history.
4. Reference-data re-delivery is last-writer-wins by batch order; it is not version-checked.
5. Orphan references are kept, not quarantined (late-arriving reference rule) - they are reported in the audit and as WARN checks.
6. Currency: only INR (reporting currency) is accepted; other currencies are quarantined because no FX rates were supplied.
7. KPI 3 divides by inspected completed *orders* (one per VIN in the sample); a VIN with several production orders would count several times.
8. Optional `change_sequence` exists but no supplied file has one; same-timestamp / different-content events are quarantined as CONFLICT.
9. VIN validation checks length 17 and `[A-Z0-9]`, not the I/O/Q exclusion or check digit.
10. Production-to-sale lead time uses the production *completion date*; Day-2/3 CDC provides dates only, so lead time is in whole days.

## Verification status
| Item | Status |
|---|---|
| Bronze / Silver / Gold logic, reconciliation, KPIs | **Locally tested** (see `docs/testing_report.md`) |
| Parquet table store (local mode) | Locally tested |
| Iceberg `MERGE INTO` SQL generation | Unit-tested (string shape only) |
| Iceberg tables, Glue Catalog, Glue 5.0 jobs, workflow, Athena, CloudWatch | **Not yet verified** - needs Member C (`docs/deployment_runbook.md`) |
| Windows laptop run | Not verified (built and tested on Linux, Python 3.11, PySpark 3.5.4, Java 21) |
| Scale | Tested with 20-row datasets. The logic is set-based Spark, but the local Parquet store rewrites the whole table per upsert - fine locally, replaced by Iceberg MERGE on AWS |

## Final hardening (third review) - remaining limits
* **AWS is not verified.** Nothing in `deployment/` has been run against AWS; S3 behaviour (`exists`, pagination, versioned Bronze publish, `delete_prefix`) is covered by mocked-client and local-disk tests only. Member C must run the deployment and smoke test and record the evidence.
* **Iceberg is not locally verifiable** (no Iceberg jars could be downloaded). `merge_sql` is covered by SQL-shape tests; `IcebergStore.overwrite` (used by Gold full refresh) is unexecuted.
* **Scale.** `_row_number` and key allocation no longer use a global window, but local runs were only exercised on sample-size data. Dimension key allocation uses a Python RDD `zipWithIndex` over the NEW members only - fine for dimensions, not meant for millions of new keys per batch.
* **Athena Bronze tables read every file under `bronze/<source>/`** (they cannot follow the commit index). A crash between writing a Bronze version and cleaning it up can leave an uncommitted `pub=<id>` folder that Athena would count; the pipeline itself never reads it. Remove stray `pub=` folders that have no index entry before querying Bronze through Athena.
* **JSON numbers.** Spark's reader normalises float tokens (`1.50` -> `1.5`, very large floats -> scientific notation). Integers and strings are exact. No such floats exist in the supplied data.
* **`_row_number` is an ingestion ordinal**, not a guaranteed physical CSV line (quoted fields containing line breaks make them differ). The CSV reader is single-line (`multiLine=false`); a field with an embedded line break is flagged malformed rather than silently merged.
* **Obsolete dimension members are retained** by policy (see `final_hardening_review.md`).
* **Open evaluator questions** (Day-3 sales 14 vs 15, quality/defect source, KPI 10 rule, KPI 3 grain, supplier/inventory scope) are listed verbatim in `final_hardening_review.md`. The pipeline follows the supplied data until they are answered.
