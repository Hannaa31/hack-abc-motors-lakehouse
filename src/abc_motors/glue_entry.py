"""AWS Glue 5.0 entry point shared by the three Glue job scripts.

Glue job parameters (all optional ones have defaults):
  --root_uri       s3://<bucket>/hack/automotive         (required)
  --batch_id       batch_YYYYMMDD_NNN                    (or workflow run property 'batch_id')
  --landing_uri    where batch folders are dropped       (default <root_uri>/landing)
  --force          true/false  re-ingest identical files
  --full_refresh   true/false  gold rebuilds from all of silver
  --expected_path  s3 URI of expected_reconciliation.json (unreadable file = job error)
  --no_strict_batch  true = skip the batch completeness contract (partial loads only)
  --batch_profile  baseline|incremental (default: inferred)
Job parameter `--datalake-formats iceberg` must be set on the job (Glue 5.0 = Iceberg 1.7.1).
"""
from __future__ import annotations

import json
import sys

from .config import load_config
from .logging_utils import get_logger
from .pipeline import run_batch
from .spark_session import iceberg_conf

log = get_logger()
STAGES = {"landing_to_bronze": ("bronze",), "bronze_to_silver": ("silver",), "silver_to_gold": ("gold", "reconcile")}
OPTIONAL = ["batch_id", "landing_uri", "force", "full_refresh", "expected_path", "no_strict_batch", "batch_profile", "WORKFLOW_NAME", "WORKFLOW_RUN_ID"]


def load_expected_counts(path: str | None) -> dict | None:
    """Expected reconciliation counts from ``--expected_path``.  No path -> None (reconciliation then reports
    NOT_APPLICABLE for the count checks); a path that cannot be read or parsed is an ERROR, never silently ignored."""
    if not path:
        return None
    from .storage import Storage
    try:
        return json.loads(Storage().read_text(path))
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(f"cannot load expected reconciliation counts from {path}: {type(exc).__name__}: {exc}") from exc


def _resolve_args(required: list[str]) -> dict:
    from awsglue.utils import getResolvedOptions  # only exists inside Glue
    present = [o for o in OPTIONAL if f"--{o}" in sys.argv]
    return getResolvedOptions(sys.argv, required + present)


def _batch_from_workflow(args: dict) -> str | None:
    if "WORKFLOW_NAME" in args and "WORKFLOW_RUN_ID" in args:
        import boto3
        props = boto3.client("glue").get_workflow_run_properties(Name=args["WORKFLOW_NAME"], RunId=args["WORKFLOW_RUN_ID"])["RunProperties"]
        return props.get("batch_id")
    return None


def run_glue_job(job_key: str) -> None:
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from pyspark import SparkConf, SparkContext

    args = _resolve_args(["JOB_NAME", "root_uri"])
    batch_id = args.get("batch_id") or _batch_from_workflow(args)
    if not batch_id:
        raise ValueError("batch_id missing: pass --batch_id or set workflow run property 'batch_id'")
    cfg = load_config(mode="aws", root_uri=args["root_uri"], table_format="iceberg",
                      landing_uri=args.get("landing_uri") or args["root_uri"].rstrip("/") + "/landing")
    conf = SparkConf()
    for k, v in iceberg_conf(cfg.catalog_name, cfg.root_uri).items():
        conf.set(k, v)
    sc = SparkContext.getOrCreate(conf)
    glue = GlueContext(sc)
    spark = glue.spark_session
    job = Job(glue)
    job.init(args["JOB_NAME"], args)
    expected = load_expected_counts(args.get("expected_path"))
    flag = lambda k: str(args.get(k, "false")).lower() == "true"  # noqa: E731
    log.info("job=%s batch=%s root=%s", job_key, batch_id, cfg.root_uri)
    result = run_batch(spark, cfg, batch_id, STAGES[job_key], force=flag("force"), full_refresh=flag("full_refresh"),
                       expected_counts=expected, strict_batch=not flag("no_strict_batch"), batch_profile=args.get("batch_profile"))
    log.info("RESULT %s", json.dumps(result, default=str)[:4000])
    job.commit()
