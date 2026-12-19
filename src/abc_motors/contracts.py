"""Shared data contracts: source registry, source->canonical mappings, keys.

This is the single source of truth.  ``scripts/export_contracts.py`` freezes it
into ``contracts/*.json`` and a test fails if the two drift apart.
Canonical column names are lowercase_snake_case.
"""
from __future__ import annotations

import re

RECORD_ORIGIN_SUPPLIED = "SUPPLIED"    # files delivered with the case study
RECORD_ORIGIN_SYNTHETIC = "SYNTHETIC"  # data WE generated (never mixed silently)

# canonical column -> list of accepted raw column names (first match wins)
SOURCES: dict[str, dict] = {
    "vehicle_master": {
        "pattern": r"^vehicle_master.*\.csv$", "format": "csv", "kind": "reference",
        "keys": ["vin"],
        "mapping": {c: [c] for c in ["vin", "model_code", "variant", "engine_type", "fuel_type", "model_year"]},
    },
    "model_catalog": {
        "pattern": r"^model_catalog.*\.csv$", "format": "csv", "kind": "reference", "keys": ["model_code"],
        "mapping": {c: [c] for c in ["model_code", "model_name", "body_type", "engine_type", "fuel_type"]},
    },
    "plant_master": {
        "pattern": r"^plant_master.*\.csv$", "format": "csv", "kind": "reference", "keys": ["plant_code"],
        "mapping": {"plant_code": ["plant_code"], "plant_name": ["plant_name"], "city": ["city"], "state": ["state"],
                    "country": ["country"], "capacity": ["daily_capacity_units", "capacity"]},
    },
    "dealer_master": {
        "pattern": r"^dealer_master.*\.csv$", "format": "csv", "kind": "reference", "keys": ["dealer_code"],
        "mapping": {c: [c] for c in ["dealer_code", "dealer_name", "region", "city", "state"]},
    },
    "calendar": {
        "pattern": r"^calendar.*\.csv$", "format": "csv", "kind": "reference", "keys": ["date_key"],
        "mapping": {c: [c] for c in ["date_key", "full_date", "day", "month", "quarter", "year", "week", "day_name"]},
    },
    "defect_master": {  # optional: not supplied with the case study
        "pattern": r"^defect_master.*\.csv$", "format": "csv", "kind": "reference", "keys": ["defect_code"],
        "mapping": {c: [c] for c in ["defect_code", "defect_category", "severity", "defect_description"]},
    },
    # Day-1 production snapshot.  NOTE: file name says "cdc" but it has no
    # operation / change timestamp -> treated as a snapshot.
    "production_snapshot": {
        "pattern": r"^production_orders.*\.csv$", "format": "csv", "kind": "production", "keys": ["production_order_id", "vin"],
        "mapping": {c: [c] for c in ["production_order_id", "vin", "plant_code", "planned_start", "planned_completion",
                                     "actual_start", "actual_completion", "status", "units_produced",
                                     "standard_hours", "actual_hours"]},
    },
    "production_cdc": {
        "pattern": r"^fact_production.*\.csv$", "format": "csv", "kind": "production", "keys": ["production_order_id", "vin"],
        "mapping": {**{c: [c] for c in ["change_timestamp", "operation", "production_order_id", "vin", "plant_code",
                                        "completion_date", "units_produced", "actual_hours", "rework_hours",
                                        "defect_count", "primary_defect_code", "first_pass_flag"]},
                    "source_batch_label": ["batch_id"],
                    # OPTIONAL ordering metadata: absent in the supplied files; used only when a source provides it
                    "change_sequence": ["change_sequence", "source_sequence", "sequence_number"]},
    },
    "sales_snapshot": {
        "pattern": r"^dealer_sales.*\.csv$", "format": "csv", "kind": "sales", "keys": ["invoice_id", "line_no"],
        "mapping": {"invoice_id": ["invoice_id"], "line_no": ["invoice_line_no", "line_no"], "vin": ["vin"],
                    "dealer_code": ["dealer_code"], "invoice_date": ["invoice_date"],
                    "units_sold": ["quantity", "units_sold"], "gross_amount": ["gross_sales_amount", "gross_amount"],
                    "discount_amount": ["discount_amount"], "net_sales_amount": ["net_sales_amount"], "currency": ["currency"]},
    },
    "sales_cdc": {
        "pattern": r"^fact_sales.*\.csv$", "format": "csv", "kind": "sales", "keys": ["invoice_id", "line_no"],
        "mapping": {"change_timestamp": ["change_timestamp"], "operation": ["operation"], "invoice_id": ["invoice_id"],
                    "line_no": ["invoice_line_no", "line_no"], "vin": ["vin"], "dealer_code": ["dealer_code"],
                    "invoice_date": ["invoice_date"], "units_sold": ["units_sold", "quantity"],
                    "gross_amount": ["gross_amount", "gross_sales_amount"], "discount_amount": ["discount_amount"],
                    "net_sales_amount": ["net_sales_amount"], "currency": ["currency"], "source_batch_label": ["batch_id"],
                    "change_sequence": ["change_sequence", "source_sequence", "sequence_number"]},
    },
    "quality_inspection": {  # JSON in the case study; not supplied in the sample files
        "pattern": r"^quality_inspection.*\.json$", "format": "json", "kind": "quality", "keys": ["inspection_id"],
        "mapping": {c: [c] for c in ["inspection_id", "vin", "production_order_id", "defect_count", "inspection_outcome",
                                     "rework_hours", "inspection_ts", "defect_code"]},
    },
}

# processing order inside a batch: references first
SOURCE_ORDER = ["vehicle_master", "model_catalog", "plant_master", "dealer_master", "calendar", "defect_master",
                "quality_inspection", "production_snapshot", "production_cdc", "sales_snapshot", "sales_cdc"]

# ---- batch completeness contract (configurable: cfg.extra["batch_contract"] / ["batch_profile(s)"])
# baseline    = Day-1 style full delivery (reference data + production and sales snapshots)
# incremental = Day-2/3 style CDC delivery
# optional sources were NOT supplied with the case study and are never required (nothing is fabricated).
BATCH_CONTRACT = {
    "profiles": {
        "baseline": {"required": ["vehicle_master", "model_catalog", "plant_master", "dealer_master", "calendar",
                                  "production_snapshot", "sales_snapshot"]},
        "incremental": {"required": ["production_cdc", "sales_cdc"]},
    },
    "optional": ["quality_inspection", "defect_master"],
    # profile used when none is configured: baseline if a snapshot source is present, otherwise incremental
    "infer_baseline_if_any": ["production_snapshot", "sales_snapshot"],
}

# Silver quarantine table layout (kept in step with silver/quarantine.build_quarantine; a test compares them, and the
# Athena DDL is generated from this list).  row_number is a 64-bit ingestion ordinal.
QUARANTINE_COLS = [("batch_id", "string"), ("source_name", "string"), ("source_file", "string"), ("row_number", "bigint"),
                   ("record_origin", "string"), ("reject_type", "string"), ("reject_reasons", "string"), ("natural_key", "string"),
                   ("raw_record", "string"), ("corrupt_record", "string"), ("quarantined_at_utc", "string")]

META_COLS = ["_batch_id", "_source_name", "_source_file", "_source_file_sha256", "_row_number",
             "_ingested_at_utc", "_record_origin", "_corrupt_record"]

GOLD_TABLES = ["dim_date", "dim_vehicle", "dim_plant", "dim_dealer", "dim_defect", "fact_production", "fact_sales"]
GOLD_KEYS = {
    "dim_date": ["date_key"], "dim_vehicle": ["vin"], "dim_plant": ["plant_code"], "dim_dealer": ["dealer_code"],
    "dim_defect": ["defect_code"], "fact_production": ["production_order_id", "vin"],
    "fact_sales": ["invoice_id", "line_no"],
}
UNKNOWN_KEY = -1
NO_DEFECT_KEY = 0
NO_DEFECT_CODE = "NONE"


def classify_file(filename: str) -> str | None:
    """Map a file name to a registered source name (None = unmapped)."""
    for name, spec in SOURCES.items():
        if re.match(spec["pattern"], filename, flags=re.IGNORECASE):
            return name
    return None
