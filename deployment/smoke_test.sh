#!/usr/bin/env bash
# Post-deployment smoke test (MEMBER C).  Runs the 3 sample batches through the Glue workflow, waits, then queries Athena.
#   export BUCKET=... REGION=...   ./deployment/smoke_test.sh
# Test hooks: AWS_BIN (default "aws"), DEPLOY_SH, POLL_SECONDS, TIMEOUT_SECONDS, SMOKE_BATCHES (space separated).
set -euo pipefail
: "${BUCKET:?}"; : "${REGION:?}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
AWS="${AWS_BIN:-aws} --region ${REGION}"
DEPLOY="${DEPLOY_SH:-$ROOT/deployment/deploy.sh}"
POLL="${POLL_SECONDS:-30}"; TIMEOUT="${TIMEOUT_SECONDS:-1800}"
BATCHES="${SMOKE_BATCHES:-batch_20261215_001 batch_20261216_001 batch_20261217_001}"

parse_run_id() {   # reads the final JSON object from stdin (diagnostics are on stderr, but stay robust: take the last {...} block)
  python3 -c '
import sys, json
text = sys.stdin.read()
dec = json.JSONDecoder()
for i in range(len(text) - 1, -1, -1):          # last parseable JSON object that carries a RunId
    if text[i] == "{":
        try:
            obj, _ = dec.raw_decode(text[i:])
        except ValueError:
            continue
        if isinstance(obj, dict) and "RunId" in obj:
            print(obj["RunId"]); sys.exit(0)
sys.exit("no JSON object with RunId found in deploy.sh output")'
}

wait_for_query() {  # $1 query id -> returns 0 only on SUCCEEDED
  local qid="$1" waited=0 st reason
  while true; do
    st=$($AWS athena get-query-execution --query-execution-id "$qid" --query 'QueryExecution.Status.State' --output text)
    case "$st" in
      SUCCEEDED) return 0;;
      FAILED|CANCELLED)
        reason=$($AWS athena get-query-execution --query-execution-id "$qid" --query 'QueryExecution.Status.StateChangeReason' --output text || true)
        echo "ATHENA QUERY ${st}: ${reason}" >&2; return 1;;
    esac
    if [ "$waited" -ge "$TIMEOUT" ]; then echo "ATHENA QUERY TIMEOUT after ${TIMEOUT}s (last state ${st})" >&2; return 1; fi
    sleep "$POLL"; waited=$((waited + POLL))
  done
}

for b in $BATCHES; do
  echo ">> workflow run for $b"
  RUN_ID=$("$DEPLOY" run "$b" | parse_run_id)
  waited=0
  while true; do
    ST=$($AWS glue get-workflow-run --name hack-abc-motors-workflow --run-id "$RUN_ID" --query 'Run.Status' --output text)
    echo "   status: $ST"; [ "$ST" = "COMPLETED" ] && break
    if [ "$ST" = "STOPPED" ] || [ "$ST" = "ERROR" ]; then echo "WORKFLOW FAILED - see CloudWatch log group hack-abc-motors-glue-logs" >&2; exit 1; fi
    if [ "$waited" -ge "$TIMEOUT" ]; then echo "WORKFLOW TIMEOUT after ${TIMEOUT}s" >&2; exit 1; fi
    sleep "$POLL"; waited=$((waited + POLL))
  done
done
echo ">> Athena row counts"
Q=$($AWS athena start-query-execution --work-group hack-abc-motors-workgroup --query-execution-context Database=hack_abc_motors_gold \
  --query-string "SELECT 'fact_production' t, COUNT(*) c FROM fact_production UNION ALL SELECT 'fact_sales', COUNT(*) FROM fact_sales UNION ALL SELECT 'dim_vehicle', COUNT(*) FROM dim_vehicle" --query QueryExecutionId --output text)
wait_for_query "$Q"
$AWS athena get-query-results --query-execution-id "$Q" --query 'ResultSet.Rows[].Data[].VarCharValue' --output text
echo "Expected: fact_production 19, fact_sales 15, dim_vehicle 21"
