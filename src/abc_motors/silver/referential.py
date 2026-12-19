"""Silver referential-integrity report.

Orphans are NOT quarantined: valid transactions whose reference member has not
arrived yet are kept (late-arriving reference data).  Gold maps them to the
UNKNOWN dimension member and back-fills the key when the reference arrives.
"""
from __future__ import annotations

from pyspark.sql import functions as F

from ..table_store import TableStore


def _orphans(store: TableStore, fact: str, fact_key: str, ref: str, ref_key: str, fact_filter=None) -> int | None:
    f, r = store.read("silver", fact), store.read("silver", ref)
    if f is None:
        return None
    f = f.filter(~F.col("is_deleted")) if "is_deleted" in f.columns else f
    if fact_filter is not None:
        f = f.filter(fact_filter)
    if r is None:
        return f.select(fact_key).distinct().count()
    return f.select(fact_key).distinct().join(r.select(F.col(ref_key).alias(fact_key)), fact_key, "left_anti").count()


def _orphan_pairs(store: TableStore, fact: str, ref: str, keys: list[str]) -> int | None:
    """Distinct composite keys in ``fact`` with no (non-deleted) member in ``ref``.  None = fact dataset not available;
    0 for an empty dataset.  Nothing is removed: a late production record simply makes the next report 0."""
    f, r = store.read("silver", fact), store.read("silver", ref)
    if f is None:
        return None
    f = f.select(*keys).distinct()
    if r is None:
        return f.count()
    if "is_deleted" in r.columns:
        r = r.filter(~F.col("is_deleted"))
    return f.join(r.select(*keys).distinct(), keys, "left_anti").count()


def referential_report(store: TableStore) -> dict:
    return {
        "production_vin_not_in_vehicle": _orphans(store, "production_order", "vin", "vehicle", "vin"),
        "production_plant_not_in_plant_master": _orphans(store, "production_order", "plant_code", "plant_master", "plant_code"),
        "sales_vin_not_in_vehicle": _orphans(store, "sales_invoice_line", "vin", "vehicle", "vin"),
        "sales_dealer_not_in_dealer_master": _orphans(store, "sales_invoice_line", "dealer_code", "dealer_master", "dealer_code"),
        "vehicle_model_not_in_catalog": _orphans(store, "vehicle", "model_code", "model_catalog", "model_code"),
        "quality_inspection_order_vin_not_in_production_order": _orphan_pairs(store, "quality_inspection", "production_order", ["production_order_id", "vin"]),
    }
