#!/usr/bin/env bash
# =============================================================================
# ABC Motors lakehouse - AWS deployment (run by MEMBER C only, with AWS CLI v2 already authenticated).
# Nothing here creates IAM users/keys/roles.  It only uses resources whose names start with "hack".
#
#   export BUCKET=<confirmed existing bucket>        # e.g. the team bucket - DO NOT guess
#   export REGION=<confirmed region>                 # e.g. ap-south-1
#   export GLUE_ROLE_ARN=<confirmed existing Glue execution role ARN>
#   ./deployment/deploy.sh <step>      steps: check | package | upload | catalog | jobs | workflow | athena | all | run <batch_id>
# =============================================================================
set -euo pipefail
: "${BUCKET:?set BUCKET}"; : "${REGION:?set REGION}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PREFIX="hack/automotive"
S3ROOT="s3://${BUCKET}/${PREFIX}"
ART="${S3ROOT}/artifacts/glue"
AWS="aws --region ${REGION}"
EXISTS_RE='AlreadyExistsException|ResourceAlreadyExistsException|WorkGroup is already created'   # the ONLY benign errors
HARD_RE='AccessDenied|UnauthorizedOperation|InvalidInput|InvalidParameter|ValidationException|EntityNotFound|NoSuchEntity|Could not connect|Invalid endpoint|credentials'
JOBS=(landing-to-bronze bronze-to-silver silver-to-gold)
LOG_GROUP="hack-abc-motors-glue-logs"

# idempotent_create <what> <aws command...>
#   success                          -> ok
#   a KNOWN "already exists" error   -> reported and treated as ok
#   anything else (AccessDenied, InvalidInput, bad role/region, ...) -> printed to stderr, non-zero exit
idempotent_create() {
  local what="$1" out rc=0; shift
  out="$("$@" 2>&1)" || rc=$?
  if [ "$rc" -eq 0 ]; then echo "created: ${what}" >&2; return 0; fi
  if grep -Eq "$EXISTS_RE" <<<"$out" && ! grep -Eq "$HARD_RE" <<<"$out"; then echo "exists:  ${what} (left as is)" >&2; return 0; fi
  echo "FAILED:  ${what}" >&2; echo "$out" >&2; return "$rc"
}
step_check() {
  echo ">> identity";            $AWS sts get-caller-identity
  echo ">> bucket reachable"
  local out rc=0; out="$($AWS s3 ls "s3://${BUCKET}/${PREFIX}/" 2>&1)" || rc=$?
  if [ "$rc" -ne 0 ] && [ -n "$out" ]; then echo "$out" >&2; return "$rc"; fi     # AccessDenied / NoSuchBucket / bad region
  [ -z "$out" ] && echo "(prefix empty - fine, it is created on first upload)"
  echo ">> role exists";         $AWS iam get-role --role-name "${GLUE_ROLE_ARN##*/}" --query 'Role.Arn' --output text
}
step_package() { "$ROOT/deployment/build_package.sh"; }
step_upload() {
  step_package
  $AWS s3 cp "$ROOT/artifacts/glue/" "${ART}/" --recursive --exclude ".gitkeep"
  $AWS s3 cp "$ROOT/sql/kpi/" "${S3ROOT}/artifacts/sql/kpi/" --recursive
  $AWS s3 cp "$ROOT/sql/athena/" "${S3ROOT}/artifacts/sql/athena/" --recursive
}
step_catalog() {
  for layer in bronze silver gold; do
    idempotent_create "glue database hack_abc_motors_${layer}" $AWS glue create-database \
      --database-input "{\"Name\":\"hack_abc_motors_${layer}\",\"Description\":\"ABC Motors ${layer}\",\"LocationUri\":\"${S3ROOT}/${layer}/\"}"
  done
  idempotent_create "log group ${LOG_GROUP}" $AWS logs create-log-group --log-group-name "${LOG_GROUP}"
  $AWS logs put-retention-policy --log-group-name "${LOG_GROUP}" --retention-in-days 30
}
job_args() {  # $1 = job short name
  cat <<JSON
{"--datalake-formats":"iceberg","--extra-py-files":"${ART}/abc_motors.zip","--root_uri":"${S3ROOT}",
 "--expected_path":"${ART}/expected_reconciliation.json",
 "--enable-continuous-cloudwatch-log":"true","--continuous-log-logGroup":"${LOG_GROUP}","--continuous-log-logStreamPrefix":"$1",
 "--enable-metrics":"true","--enable-job-insights":"true","--job-language":"python","--TempDir":"${S3ROOT}/artifacts/tmp/"}
JSON
}
step_jobs() {
  for j in "${JOBS[@]}"; do
    name="hack-abc-motors-${j}"; script="${j//-/_}.py"
    cmd='create-job'; $AWS glue get-job --job-name "$name" >/dev/null 2>&1 && cmd='update-job'
    if [ "$cmd" = create-job ]; then
      $AWS glue create-job --name "$name" --role "${GLUE_ROLE_ARN}" --glue-version 5.0 --worker-type G.1X --number-of-workers 2 --timeout 60 --max-retries 0 \
        --command "Name=glueetl,ScriptLocation=${ART}/${script},PythonVersion=3" --default-arguments "$(job_args "$j" | tr -d '\n')"
    else
      $AWS glue update-job --job-name "$name" --job-update "{\"Role\":\"${GLUE_ROLE_ARN}\",\"GlueVersion\":\"5.0\",\"WorkerType\":\"G.1X\",\"NumberOfWorkers\":2,\"Timeout\":60,\"MaxRetries\":0,\"Command\":{\"Name\":\"glueetl\",\"ScriptLocation\":\"${ART}/${script}\",\"PythonVersion\":\"3\"},\"DefaultArguments\":$(job_args "$j" | tr -d '\n')}"
    fi
    echo "job ${name}: ${cmd} done"
  done
}
step_workflow() {
  W=hack-abc-motors-workflow
  idempotent_create "workflow $W" $AWS glue create-workflow --name "$W" --description "ABC Motors landing->bronze->silver->gold"
  idempotent_create "trigger start" $AWS glue create-trigger --workflow-name "$W" --name hack-abc-motors-trigger-start --type ON_DEMAND \
      --actions JobName=hack-abc-motors-landing-to-bronze
  idempotent_create "trigger silver" $AWS glue create-trigger --workflow-name "$W" --name hack-abc-motors-trigger-silver --type CONDITIONAL --start-on-creation \
      --predicate '{"Logical":"AND","Conditions":[{"LogicalOperator":"EQUALS","JobName":"hack-abc-motors-landing-to-bronze","State":"SUCCEEDED"}]}' \
      --actions JobName=hack-abc-motors-bronze-to-silver
  idempotent_create "trigger gold" $AWS glue create-trigger --workflow-name "$W" --name hack-abc-motors-trigger-gold --type CONDITIONAL --start-on-creation \
      --predicate '{"Logical":"AND","Conditions":[{"LogicalOperator":"EQUALS","JobName":"hack-abc-motors-bronze-to-silver","State":"SUCCEEDED"}]}' \
      --actions JobName=hack-abc-motors-silver-to-gold
}
step_athena() {
  idempotent_create "athena workgroup hack-abc-motors-workgroup" $AWS athena create-work-group --name hack-abc-motors-workgroup \
    --configuration "ResultConfiguration={OutputLocation=${S3ROOT}/athena-results/},EnforceWorkGroupConfiguration=true,PublishCloudWatchMetricsEnabled=true,EngineVersion={SelectedEngineVersion='Athena engine version 3'}"
}
step_run() {  # $1 = batch id: upload batch folder first, then start workflow
  b="$1"
  # stdout carries ONLY the final JSON ({"RunId": ...}); every diagnostic goes to stderr so callers can parse it safely
  if [ -d "$ROOT/sample_data/batches/$b" ]; then
    $AWS s3 cp "$ROOT/sample_data/batches/$b/" "${S3ROOT}/landing/$b/" --recursive --only-show-errors >&2
    echo "uploaded landing files for $b" >&2
  fi
  $AWS glue start-workflow-run --name hack-abc-motors-workflow --run-properties "batch_id=$b" --output json
}
case "${1:-}" in
  check) step_check;; package) step_package;; upload) step_upload;; catalog) step_catalog;; jobs) step_jobs;; workflow) step_workflow;; athena) step_athena;;
  all) step_check; step_upload; step_catalog; step_jobs; step_workflow; step_athena;;
  run) step_run "${2:?batch id}";;
  *) sed -n '2,12p' "$0"; exit 1;;
esac
