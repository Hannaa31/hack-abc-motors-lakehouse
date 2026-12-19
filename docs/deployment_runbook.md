# AWS deployment runbook (for Member C)

> **Status: prepared, NOT yet executed on AWS.** Nothing below has been verified in a real account. Paste any error/log back to the team and we will diagnose it.
> Local Iceberg `MERGE` could not be executed in the build sandbox (the Iceberg jar could not be downloaded), so the Iceberg code path is verified only up to the generated SQL (`tests/test_integration.py::test_contract_files_match_code_and_merge_sql_shape`). The first Glue run is therefore the real Iceberg test.

## 0. Confirm these BEFORE running anything (do not guess)
| # | Question | Where to find it | Needed for |
|---|---|---|---|
| 1 | Existing, authorised **S3 bucket** name (we do not create buckets) | S3 console / team lead | `BUCKET` |
| 2 | **Region** of that bucket and your Glue/Athena resources | S3 console | `REGION` |
| 3 | Existing **Glue execution role ARN** (trusts `glue.amazonaws.com`) | IAM > Roles | `GLUE_ROLE_ARN` |
| 4 | Role has the permissions in `deployment/iam_policy_template.json` (ask the account admin to compare; do **not** create users/keys) | IAM | all jobs |
| 5 | Your own identity may create Glue DBs/jobs/workflows/triggers, an Athena workgroup, a log group and `iam:PassRole` for the role, **all with the `hack` prefix** | account admin | deploy |
| 6 | Allowed naming patterns exactly: `hack_...` (Glue databases/tables), `hack-...` (jobs, workflow, triggers, workgroup, log group), S3 keys under `hack/automotive/` | account admin | all |
| 7 | Glue 5.0 + `--datalake-formats iceberg` are available in the region (Glue 5.0 bundles Iceberg 1.7.1) | Glue console, create-job | jobs |
| 8 | Athena engine version 3 workgroups are allowed | Athena console | workgroup |

If any name in this repo (e.g. `hack-abc-motors-glue-logs`) is rejected by IAM, tell us the allowed pattern and we change it in one place (`deployment/deploy.sh`, `docs`).

## 1. Prepare your shell
```bash
export BUCKET=<confirmed bucket>
export REGION=<confirmed region>
export GLUE_ROLE_ARN=<confirmed role arn>
./deployment/deploy.sh check          # prints identity, bucket access, role
```
Expected: JSON with your account/ARN, a (possibly empty) listing of `s3://$BUCKET/hack/automotive/`, and the role ARN.

## 2. Task list
| Task | AWS resource | Name | IAM needed | Command | Expected output | Validate | If it fails |
|---|---|---|---|---|---|---|---|
| 1 Build + upload code | S3 objects | `s3://$BUCKET/hack/automotive/artifacts/glue/` (`abc_motors.zip`, 3 job scripts) | `s3:PutObject` on `hack/automotive/*` | `./deployment/deploy.sh upload` | `Built:` listing then `upload:` lines | `aws s3 ls s3://$BUCKET/hack/automotive/artifacts/glue/` shows 5 files | `AccessDenied` -> bucket policy/prefix; `NoSuchBucket` -> wrong `BUCKET` |
| 2 Catalog | Glue databases | `hack_abc_motors_bronze`, `_silver`, `_gold` | `glue:CreateDatabase`, `glue:GetDatabase` | `./deployment/deploy.sh catalog` | no error (AlreadyExists is ignored) | `aws glue get-databases --query "DatabaseList[?starts_with(Name,'hack_abc')].Name"` -> 3 names | `AccessDeniedException` -> name pattern/permission |
| 3 Logging | CloudWatch log group | `hack-abc-motors-glue-logs` (30 day retention) | `logs:CreateLogGroup`, `logs:PutRetentionPolicy` | (part of `catalog`) | - | `aws logs describe-log-groups --log-group-name-prefix hack-abc` | Denied -> remove the `--continuous-log-*` args in `deploy.sh` and use the default `/aws-glue/jobs/*` groups |
| 4 Glue jobs | Glue jobs | `hack-abc-motors-landing-to-bronze`, `-bronze-to-silver`, `-silver-to-gold` | `glue:CreateJob/UpdateJob`, `iam:PassRole` | `./deployment/deploy.sh jobs` | `job ...: create-job done` x3 | `aws glue get-jobs --query "Jobs[].Name"`; each shows `GlueVersion 5.0`, `--datalake-formats iceberg` | `PassRole` denied -> admin must allow passing the role; `InvalidInputException` on glue-version -> region lacks Glue 5.0 |
| 5 Workflow | Glue workflow + 3 triggers | `hack-abc-motors-workflow`, `hack-abc-motors-trigger-start/-silver/-gold` | `glue:CreateWorkflow`, `glue:CreateTrigger` | `./deployment/deploy.sh workflow` | no error | Glue console > Workflows shows the 3-step graph | - |
| 6 Athena | Workgroup | `hack-abc-motors-workgroup` (results in `s3://$BUCKET/hack/automotive/athena-results/`) | `athena:CreateWorkGroup` | `./deployment/deploy.sh athena` | no error | `aws athena get-work-group --work-group hack-abc-motors-workgroup` | engine-version error -> create it in the console choosing "Athena engine version 3" |
| 7 First batch | Workflow run | - | `glue:StartWorkflowRun`, `s3:PutObject` | `./deployment/deploy.sh run batch_20261215_001` | JSON `{"RunId": "wr_..."}` | Console > Workflow > run history -> 3 jobs SUCCEEDED; `s3://.../audit/reconciliation/batch_id=batch_20261215_001/reconciliation.md` says **PASS** | see Troubleshooting |
| 8 Batches 2 and 3 | same | - | same | `./deployment/deploy.sh run batch_20261216_001` then `...217_001` (wait for each to finish first) | PASS each time | Athena counts (task 9) | - |
| 9 Query | Athena | `hack_abc_motors_gold` | `athena:StartQueryExecution`, `glue:GetTable` | run `sql/athena/02_smoke_test_queries.sql`, then each KPI file in `sql/kpi/` | counts: dim_date 76, dim_vehicle 21, dim_plant 3, dim_dealer 4, dim_defect 3, fact_production **19**, fact_sales **15** | compare with `audit/kpi_results` from a local run | - |
| 10 Rerun proof | workflow | - | - | start batch 3 again | all Gold `records_inserted/updated/deleted` = 0, still PASS | audit JSON `gold__fact_sales.json` | - |
| 11 (optional) | Bronze/audit tables | - | `athena:*`, `glue:CreateTable` | run `sql/athena/01_bronze_quarantine_audit_tables.sql` (replace `<BUCKET>`) | - | `SELECT * FROM hack_abc_motors_bronze.quarantine_sales_snapshot` | - |

One-shot alternative once the checklist is confirmed: `./deployment/deploy.sh all`, then `./deployment/smoke_test.sh`.

## 3. Where Iceberg tables live
Created automatically by the first job run (`CREATE TABLE ... USING iceberg LOCATION s3://$BUCKET/hack/automotive/<layer>/<table>`), registered in the Glue Data Catalog as `hack_abc_motors_silver.*` and `hack_abc_motors_gold.*`. **Do not pre-create tables.** Gold must end with exactly 7 tables (`aws glue get-tables --database-name hack_abc_motors_gold --query "TableList[].Name"`).

## 4. Troubleshooting guide
| Symptom (CloudWatch log group `hack-abc-motors-glue-logs`, stream prefix = job name) | Likely cause | Fix |
|---|---|---|
| `ModuleNotFoundError: abc_motors` | zip not attached | check job arg `--extra-py-files` points to the uploaded zip; rerun `deploy.sh upload` then `jobs` |
| `ModuleNotFoundError: awsglue` when running locally | scripts in `glue_jobs/` only run inside Glue | use `scripts/run_pipeline.py` locally |
| `ClassNotFoundException ...IcebergSparkSessionExtensions` | `--datalake-formats iceberg` missing | re-run `deploy.sh jobs` |
| `AccessDenied` on S3 / `glue:GetTable` | role missing permissions or wrong prefix | compare role with `iam_policy_template.json`; keep everything under `hack/automotive/` |
| `ValueError: S3 root must live under the 'hack/automotive' prefix` | wrong `--root_uri` | must be `s3://<bucket>/hack/automotive` |
| `no files found in .../landing/<batch>` | batch not uploaded | `deploy.sh run <batch>` uploads the sample batch; for your own data copy the files to `landing/<batch_id>/` first |
| `batch_id missing` | job started outside the workflow without `--batch_id` | pass `--batch_id` or start via `start-workflow-run --run-properties batch_id=...` |
| Job fails `FAILED_RECONCILIATION` | real data mismatch | open `audit/reconciliation/batch_id=<id>/reconciliation.md`, send us the FAIL rows |
| `MERGE INTO ... only supported with v2 tables` / merge errors | table created without Iceberg v2 | tables are created with `format-version 2`; send us the stack trace |
| Athena `HIVE_BAD_DATA` on bronze tables | run `01_...sql` against the right bucket/prefix | check `LOCATION` |

## 5. What to send back to us after the first run
1. Workflow run status screenshot / `aws glue get-workflow-run` output.
2. The CloudWatch log lines around any error (job name + time).
3. `reconciliation.md` of each batch and the Athena smoke-test output.

## 6. Cost/safety notes
2 x G.1X workers, 60-minute timeout, no retries (a failed reconciliation should not auto-retry). Nothing here creates IAM entities, buckets, VPC resources or anything without the `hack` prefix.

## Final hardening notes for Member C
* `deploy.sh` now fails (non-zero exit) on anything except a known "already exists"; read its stderr. It passes `--expected_path s3://$BUCKET/hack/automotive/artifacts/glue/expected_reconciliation.json` to the Glue jobs, so `upload` must run before the first workflow run. An unreadable expected file fails the job.
* `deploy.sh run <batch>` prints only the JSON from `start-workflow-run` on stdout; `smoke_test.sh` parses the run id from it and polls Athena to SUCCEEDED/FAILED/CANCELLED with a timeout (`TIMEOUT_SECONDS`, `POLL_SECONDS`).
* `build_package.sh` verifies that the zip holds only `abc_motors/**/*.py`, byte-identical to `src/`.
* After running the Athena DDL, remember `quarantine_*` tables now include `corrupt_record` and a `bigint` `row_number`; drop and re-create any quarantine table created from an older DDL.
* Partial loads: pass `--no_strict_batch true` to a Glue job only for deliberate partial batches; the default enforces the batch completeness contract.
* Items still to verify on AWS (none of these were verifiable locally): `BUCKET`/`REGION`/`GLUE_ROLE_ARN` values; role permissions on `hack/automotive/*`; Glue 5.0 + Iceberg 1.7.1 `MERGE` and `overwrite` behaviour; Bronze versioned publish and `delete_prefix` on S3; Athena workgroup creation and the DDL; the three-batch smoke test results (expected fact_production 19, fact_sales 15, dim_vehicle 21).
