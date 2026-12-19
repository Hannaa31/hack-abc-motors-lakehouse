# ABC Motors Cloud Data Lakehouse (`hack-abc-motors-lakehouse`)

Automobile manufacturing data lakehouse on AWS: **Bronze -> Silver -> Gold** (Medallion), incremental CDC processing with idempotent upserts, data-quality quarantine, source-to-target reconciliation and ten manufacturing/quality/sales KPIs. The same PySpark code runs on a laptop (Parquet) and in AWS Glue 5.0 (Iceberg).

## Business objective
Give ABC Motors one trusted warehouse to analyse vehicle production, defects, plant performance and dealer sales: exactly **5 dimensions** (`dim_date, dim_vehicle, dim_plant, dim_dealer, dim_defect`) and **2 facts** (`fact_production, fact_sales`), loaded incrementally from batch files and CDC extracts.

## Architecture
```mermaid
flowchart LR
  L[landing/batch_id] --> B[Bronze raw + manifest] --> S[Silver typed, validated, deduplicated] --> G[Gold 5 dims + 2 facts] --> K[KPI SQL / Athena]
  B -.-> Q[Quarantine]
  S -.-> Q
  G --> R{Reconciliation gate} --> A[(Audit)]
```
Details: [`docs/architecture.md`](docs/architecture.md).

## Technology stack
Python 3.11, PySpark 3.5.4, AWS Glue 5.0 (Spark 3.5.4), Apache Iceberg 1.7.1, Parquet, S3, Glue Data Catalog, Athena engine 3, Glue Workflows, CloudWatch, pytest. No Kafka/Redshift/Airflow/Kubernetes - not needed.

## Repository structure
```
artifacts/glue/     build output for Glue (abc_motors.zip + job scripts)       [existing folder]
audit/              pipeline audit JSON, reconciliation reports, KPI results  [existing folder]
bronze/ silver/ gold/ quarantine/   local data layers (generated, git-ignored) [existing folders]
src/abc_motors/     the Python package (bronze/, silver/, gold/, reconcile, pipeline, glue_entry ...)
glue_jobs/          3 tiny Glue job scripts that call the package
sql/kpi/            manufacturing, quality and sales KPI SQL (Athena dialect)
sql/athena/         DDL for bronze/quarantine/audit tables + smoke-test queries
config/             local.json and aws.template.json (no secrets)
contracts/          frozen shared contracts exported from code (source mapping, silver types, gold model)
deployment/         deploy.sh, build_package.sh, smoke_test.sh, IAM policy template (for Member C)
scripts/            run_pipeline, run_kpis, profile_datasets, export_contracts, generate_athena_ddl
tests/              pytest suite (bronze, silver, gold/KPI, integration)
docs/               data profiling, architecture, rules, dictionary, runbooks, testing report, limitations
sample_data/        copies of the supplied files grouped into batches (originals untouched) + expected counts
```
Why the extra folders: `src/` and `tests/` = code; `config/` and `contracts/` = shared interfaces so three people can work in parallel; `deployment/`, `glue_jobs/` and `sql/` = what Member C needs to run on AWS; `docs/` = required documentation; `sample_data/` = so every member can run the pipeline without the original folder.

## Local setup and execution
```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt                         # needs Java 17/21
python scripts/run_pipeline.py --all-sample             # 3 batches: bronze -> silver -> gold -> reconciliation
python scripts/run_kpis.py                              # all 10 KPIs
python -m pytest                                        # all tests (~10 min on 2 cores) ; add -m "not slow" for the quick ones
```
Full guide: [`docs/pipeline_execution.md`](docs/pipeline_execution.md). Team workflow: [`docs/integration_guide.md`](docs/integration_guide.md).

## What the sample run produces
| After batch | fact_production | fact_sales | Gold change counts (production / sales) |
|---|---:|---:|---|
| 1 (Day 1 snapshot) | 18 | 13 | +18 / +13 |
| 2 (Day 2 CDC) | 20 | 14 | ins 2, upd 1, del 0 / ins 2, upd 1, del 1 |
| 3 (Day 3 CDC) | 19 | 15 | ins 0, upd 2, del 1 / ins 2, upd 1, del 1 |

(The Day-3 README says 14 sales rows; the transactions arithmetically give 15 - see `docs/known_limitations.md`.)

## KPI queries
`sql/kpi/manufacturing_kpis.sql` (KPI 1-2), `quality_kpis.sql` (KPI 3-5), `sales_kpis.sql` (KPI 6-10). Every query states grain, filter and denominator and uses `NULLIF` for safe division. Quality KPIs use inspected orders only because missing inspection data is never treated as zero.

## AWS deployment
Prepared but **not yet executed on AWS** - Member C follows [`docs/deployment_runbook.md`](docs/deployment_runbook.md) (`deployment/deploy.sh`). Everything uses the `hack` prefix: Glue DBs `hack_abc_motors_{bronze,silver,gold}`, jobs `hack-abc-motors-*`, workflow `hack-abc-motors-workflow`, Athena workgroup `hack-abc-motors-workgroup`, S3 root `hack/automotive/`. No bucket name, account id, role ARN or credential is stored in the repo.

## Testing
`docs/testing_report.md` lists exactly which tests ran, their results and what is *not* verified.

## Team responsibilities
| Member | Role |
|---|---|
| A | Bronze review/ownership, runs `--stages bronze` |
| B | Silver review/ownership, runs `--stages silver` |
| C | Gold, AWS deployment and cloud verification |

## Implementation status
| Item | Status |
|---|---|
| Bronze, Silver, Gold, reconciliation, 10 KPIs, idempotent reruns | Implemented and locally tested |
| Glue scripts, deploy scripts, IAM template, Athena DDL | Implemented, **not cloud tested** |
| Iceberg MERGE execution, Glue workflow, Athena, CloudWatch | **Not yet verified** (needs Member C) |

## Final hardening (read before submitting)
See `docs/final_hardening_review.md` for what was fixed and verified, `docs/testing_report.md` for the exact test results, and
`docs/known_limitations.md` for what is NOT verified (AWS, real Iceberg). Key behaviours: whole-batch completeness is enforced before
Silver (`--no-strict-batch` to skip); Bronze publishes versioned folders and readers follow a commit index; `--full-refresh` truly
replaces Gold facts; Day-3 sales is 15 from the data (README says 14 - evaluator question prepared).
