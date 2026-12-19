"""Bronze -> Silver orchestration for one batch."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, functions as F

from ..audit import AuditRecord, iso, utcnow, write_audit
from ..bronze.ingest import read_bronze
from ..config import Config
from ..contracts import SOURCES, SOURCE_ORDER
from ..logging_utils import get_logger
from ..storage import Storage
from ..table_store import TableStore
from . import cdc
from .dedup import dedup
from .quality import aggregate_inspections
from .quarantine import REJECT_CONFLICT, REJECT_DUPLICATE, REJECT_INVALID, build_quarantine, write_quarantine
from .referential import referential_report
from .standardize import SPECS, standardize_source
from .validate import split_valid, validate_production, validate_quality, validate_reference, validate_sales

log = get_logger()
REF_TABLES = {"vehicle_master": "vehicle", "model_catalog": "model_catalog", "plant_master": "plant_master",
              "dealer_master": "dealer_master", "calendar": "calendar", "defect_master": "defect_master"}
STATE_META = ["_batch_id", "_source_file", "_record_origin", "_ingested_at_utc"]


def _split_and_quarantine(cfg: Config, source: str, batch_id: str, validated: DataFrame, version_col: str | None):
    """validated -> (kept, counts); writes quarantine for invalid/duplicate/conflict rows."""
    ok, bad = split_valid(validated)
    kept, dups, conflicts = dedup(ok, SOURCES[source]["keys"], version_col)
    q = (build_quarantine(bad, source, REJECT_INVALID)
         .unionByName(build_quarantine(dups, source, REJECT_DUPLICATE, "EXACT_DUPLICATE_IN_BATCH"))
         .unionByName(build_quarantine(conflicts, source, REJECT_CONFLICT, "CONFLICTING_DUPLICATE_SAME_VERSION_NO_ORDERING")))
    kept = kept.cache()
    counts = {"invalid": bad.count(), "duplicates": dups.count(), "conflicts": conflicts.count(), "valid": kept.count()}
    write_quarantine(cfg, source, batch_id, q)
    return kept, counts


def _audit(cfg, st, batch_id, source, read, counts, res=None, started=None, extra=None, stale=0, deleted=None) -> AuditRecord:
    a = AuditRecord(batch_id, "silver", source, started_at_utc=iso(started or utcnow()))
    a.records_read, a.records_valid = read, counts["valid"]
    a.records_rejected = counts["invalid"] + counts["conflicts"]
    a.records_duplicated = counts["duplicates"]
    if res is not None:
        deleted = res.deleted if deleted is None else deleted
        a.records_inserted, a.records_unchanged, a.records_stale, a.records_deleted = res.inserted, res.unchanged, stale, deleted
        a.records_updated = max(res.updated - deleted, 0)
    a.extra = extra or {}
    a.finish("SUCCESS")
    write_audit(cfg, st, a)
    return a


def _state_cols(df: DataFrame, spec_cols: list[str]) -> DataFrame:
    return df.select(*spec_cols, *STATE_META)


def run_reference(spark, cfg, store, st, batch_id, source, raw) -> AuditRecord:
    started = utcnow()
    validated = validate_reference(standardize_source(raw, source), source)
    kept, counts = _split_and_quarantine(cfg, source, batch_id, validated, None)
    cols = list(SPECS[source])
    res = store.upsert("silver", REF_TABLES[source], _state_cols(kept, cols), SOURCES[source]["keys"])
    return _audit(cfg, st, batch_id, source, raw.count(), counts, res, started)


def run_quality(spark, cfg, store, st, batch_id, source, raw) -> AuditRecord:
    started = utcnow()
    validated = validate_quality(standardize_source(raw, source))
    kept, counts = _split_and_quarantine(cfg, source, batch_id, validated, None)
    cols = list(SPECS[source])
    res = store.upsert("silver", "quality_inspection", _state_cols(kept, cols), ["inspection_id"])
    allq = store.read("silver", "quality_inspection")
    touched = kept.select("production_order_id", "vin").distinct()
    agg = aggregate_inspections(allq.join(touched, ["production_order_id", "vin"], "left_semi")).cache()
    ares = store.upsert("silver", "quality_by_order", agg, ["production_order_id", "vin"])
    # detail audit (source = quality_inspection) carries the inspection upsert result AND the aggregate result;
    # the aggregate also gets its own audit record (derived table: not a Bronze source, see reconcile)
    n_agg = agg.count()
    detail = _audit(cfg, st, batch_id, source, raw.count(), counts, res, started,
                    extra={"quality_by_order": ares.as_dict(), "quality_inspection": res.as_dict()})
    _audit(cfg, st, batch_id, "quality_by_order", touched.count(),
           {"valid": n_agg, "invalid": 0, "duplicates": 0, "conflicts": 0}, ares, started,
           extra={"derived_from": "quality_inspection", "grain": "production_order_id+vin", "upsert": ares.as_dict()})
    return detail


def run_event_source(spark, cfg, store, st, batch_id, source, raw) -> AuditRecord:
    started = utcnow()
    kind = SOURCES[source]["kind"]
    keys = SOURCES[source]["keys"]
    cols, overlay = (cdc.PROD_COLS, cdc.PROD_OVERLAY) if kind == "production" else (cdc.SALES_COLS, cdc.SALES_OVERLAY)
    std = standardize_source(raw, source)
    ev = cdc.to_events(std, source, keys, cols)
    validated = validate_production(ev) if kind == "production" else validate_sales(ev, cfg.reporting_currency)
    kept, counts = _split_and_quarantine(cfg, source, batch_id, validated, "change_timestamp")
    kept = kept.cache()
    tbl, log_tbl = ("production_order", "production_event_log") if kind == "production" else ("sales_invoice_line", "sales_event_log")
    # 1) immutable event history (every legitimate version is kept)
    store.upsert("silver", log_tbl, cdc.event_log_df(kept, keys, cols), [*keys, "_version", "operation"])
    # 2) current state
    current = store.read("silver", tbl)
    if current is not None:
        current = current.join(kept.select(*keys).distinct(), keys, "left_semi")
    new, stats = cdc.apply_events(kept, current, keys, cols, overlay)
    res = store.upsert("silver", tbl, new, keys)
    return _audit(cfg, st, batch_id, source, raw.count(), counts, res, started, stale=stats["stale"],
                  deleted=stats["newly_deleted"], extra={"cdc": stats})


def bronze_to_silver(spark: SparkSession, cfg: Config, store: TableStore, batch_id: str) -> dict:
    st = Storage()
    summary: dict = {"batch_id": batch_id, "sources": {}}
    for source in SOURCE_ORDER:
        raw = read_bronze(spark, cfg, source, batch_id)
        if raw is None:
            continue
        raw = raw.cache()
        log.info("silver: processing %s", source)
        kind = SOURCES[source]["kind"]
        fn = run_reference if kind == "reference" else run_quality if kind == "quality" else run_event_source
        a = fn(spark, cfg, store, st, batch_id, source, raw)
        raw.unpersist()
        spark.catalog.clearCache()   # release per-source caches (keeps driver memory flat)
        summary["sources"][source] = {k: getattr(a, k) for k in (
            "records_read", "records_valid", "records_rejected", "records_inserted", "records_updated",
            "records_deleted", "records_duplicated", "records_unchanged", "records_stale")}
    summary["referential_integrity"] = referential_report(store)
    ri = AuditRecord(batch_id, "silver", "referential_integrity", processing_status="SUCCESS", extra=summary["referential_integrity"])
    write_audit(cfg, st, ri.finish("SUCCESS"))
    return summary
