"""End-to-end batch pipeline: Bronze -> Silver -> Gold -> Reconciliation."""
from __future__ import annotations

import json

from pyspark.sql import SparkSession

from .audit import AuditRecord, write_audit
from .bronze.completeness import check_batch_completeness
from .bronze.ingest import ingest_batch
from .config import Config
from .errors import BatchIncompleteError, OperationalError
from .gold.build import silver_to_gold
from .logging_utils import get_logger
from .reconcile import ReconciliationError, reconcile_batch
from .silver.transform import bronze_to_silver
from .storage import Storage
from .table_store import make_store

log = get_logger()


def run_batch(spark: SparkSession, cfg: Config, batch_id: str, stages: tuple[str, ...] = ("bronze", "silver", "gold", "reconcile"),
              force: bool = False, full_refresh: bool = False, expected_counts: dict | None = None,
              strict_batch: bool = True, batch_profile: str | None = None) -> dict:
    """``strict_batch`` enforces the batch-source contract (``contracts.BATCH_CONTRACT``) before Silver may run;
    pass False only for deliberate partial loads (focused tests)."""
    store = make_store(spark, cfg)
    result: dict = {"batch_id": batch_id, "stages": {}}
    run = AuditRecord(batch_id, "pipeline", "run")
    try:
        if "bronze" in stages:
            entries = ingest_batch(spark, cfg, batch_id, force=force)
            result["stages"]["bronze"] = [{"file": e.source_file, "status": e.status, "rows": e.rows_read} for e in entries]
        if strict_batch and ("bronze" in stages or "silver" in stages):
            result["stages"]["batch_completeness"] = check_batch_completeness(cfg, batch_id, batch_profile)   # raises -> Silver never runs
        if "silver" in stages:
            result["stages"]["silver"] = bronze_to_silver(spark, cfg, store, batch_id)
        if "gold" in stages:
            result["stages"]["gold"] = silver_to_gold(spark, cfg, store, batch_id, full_refresh)
        if "reconcile" in stages:
            rep = reconcile_batch(spark, cfg, store, batch_id, expected_counts)
            result["stages"]["reconcile"] = {k: rep[k] for k in ("overall_status", "checks_total", "checks_failed", "checks_warn")}
            if rep["overall_status"] != "PASS":
                failed = [c["id"] for c in rep["checks"] if c["status"] == "FAIL"]
                run.finish("FAILED_RECONCILIATION", f"failed checks: {failed}")
                write_audit(cfg, Storage(), run)
                raise ReconciliationError(f"batch {batch_id} failed reconciliation: {failed}")
        run.finish("SUCCESS")
    except ReconciliationError:
        raise
    except Exception as exc:  # noqa: BLE001
        run.extra["error_class"] = ("INFRASTRUCTURE" if isinstance(exc, OperationalError) else
                                    "INCOMPLETE_BATCH" if isinstance(exc, BatchIncompleteError) else "UNCLASSIFIED")
        run.finish("FAILED", f"{type(exc).__name__}: {str(exc)[:500]}")
        write_audit(cfg, Storage(), run)
        raise
    write_audit(cfg, Storage(), run)
    log.info("batch %s finished: %s", batch_id, json.dumps(result["stages"].get("reconcile", {})))
    return result
