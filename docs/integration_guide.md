# Integration guide - three members, one repository

## Ownership
| Member | Owns | Main files | Run command |
|---|---|---|---|
| A (no AWS) | Bronze | `src/abc_motors/bronze/`, `tests/test_bronze.py` | `--stages bronze` |
| B (no AWS) | Silver | `src/abc_motors/silver/`, `tests/test_silver.py` | `--stages silver` |
| C (AWS) | Gold + cloud | `src/abc_motors/gold/`, `reconcile.py`, `glue_jobs/`, `deployment/`, `sql/` | `--stages gold reconcile`, `deployment/deploy.sh` |

Shared and **frozen** (change only after all three agree, then run `python scripts/export_contracts.py` and commit `contracts/`): `src/abc_motors/contracts.py`, `config.py`, `table_store.py`, the Gold model. `tests/test_integration.py::test_contract_files_match_code_and_merge_sql_shape` fails if code and `contracts/` drift.

## The interfaces between layers
* **Bronze -> Silver**: Parquet at `bronze/<source>/ingest_batch_id=<id>/...`, all columns string + metadata columns (`docs/data_dictionary.md`). Silver only calls `read_bronze(spark, cfg, source, batch_id)`.
* **Silver -> Gold**: the Silver tables `vehicle, model_catalog, plant_master, dealer_master, calendar, defect_master, production_order, sales_invoice_line, quality_by_order`. Gold only calls `store.read("silver", name)`. Rows touched by a batch carry `_batch_id = <batch>`; that is how Gold finds its incremental candidates.
* **Any layer -> audit**: `AuditRecord` + `write_audit` (`src/abc_motors/audit.py`).

## Git workflow (suggested)
1. `main` is always runnable. Each member works on `feature/<layer>-<topic>`.
2. Before opening a pull request: `python -m pytest -m "not slow"` (about 3-4 minutes). Before merging to `main`: full `python -m pytest`.
3. Never commit anything under `bronze/ silver/ gold/ quarantine/ audit/` except the `.gitkeep` files and `audit/data_profile.json` (see `.gitignore`).
4. Never commit bucket names, account ids, role ARNs or keys. They are passed as environment variables / Glue job parameters.

## Adding a new source or column
1. Add the source to `SOURCES` in `contracts.py` (file pattern, keys, raw->canonical mapping).
2. Add its typed spec to `silver/standardize.py::SPECS` and its rules to `silver/validate.py`.
3. Add a test with a dirty fixture, run `scripts/export_contracts.py` and `scripts/generate_athena_ddl.py`.

## Windows notes
* Spark on Windows needs Hadoop's `winutils.exe`. Easiest options: (a) use WSL2 Ubuntu and follow the Linux commands, or (b) download `winutils.exe` + `hadoop.dll` for Hadoop 3.3.x, put them in `C:\hadoop\bin`, and set `HADOOP_HOME=C:\hadoop`.
* If `python` is not found use `py -3.11`.
* Paths in config are URIs/absolute paths; nothing in the code assumes a user name or drive.

## Demo checklist (final presentation)
1. `python scripts/profile_datasets.py` -> show `docs/data_profiling_report.md`.
2. Run the pipeline for batch 1, show `reconciliation.md`; run batch 2 and 3, show the insert/update/delete counts match the READMEs.
3. Show a quarantine file (run the dirty-data test or `pytest -k dirty -s`).
4. Re-run a batch -> 0 changes.
5. On AWS (Member C): start the workflow for each batch, show Athena KPI queries from `sql/kpi/`.
