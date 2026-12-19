"""Freeze the shared data contracts from code into contracts/*.json (run after any contract change)."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from abc_motors import contracts as c  # noqa: E402
from abc_motors.silver import cdc  # noqa: E402
from abc_motors.silver.standardize import SPECS  # noqa: E402

out = ROOT / "contracts"
out.mkdir(exist_ok=True)
(out / "source_registry.json").write_text(json.dumps(c.SOURCES, indent=2))
(out / "silver_types.json").write_text(json.dumps({"source_column_types": SPECS, "production_state_columns": cdc.PROD_COLS,
                                                    "production_overlay": cdc.PROD_OVERLAY, "sales_state_columns": cdc.SALES_COLS}, indent=2))
(out / "gold_model.json").write_text(json.dumps({
    "tables": c.GOLD_TABLES, "business_keys": c.GOLD_KEYS, "unknown_key": c.UNKNOWN_KEY, "no_defect_key": c.NO_DEFECT_KEY,
    "columns": {
        "dim_date": ["date_key", "full_date", "day", "month", "quarter", "year", "week", "day_name"],
        "dim_vehicle": ["vehicle_key", "vin", "model_code", "model_name", "variant", "engine_type", "fuel_type", "model_year"],
        "dim_plant": ["plant_key", "plant_code", "plant_name", "city", "state", "country", "capacity"],
        "dim_dealer": ["dealer_key", "dealer_code", "dealer_name", "region", "city", "state"],
        "dim_defect": ["defect_key", "defect_code", "defect_category", "severity", "defect_description"],
        "fact_production": ["date_key", "vehicle_key", "plant_key", "defect_key", "production_order_id", "vin", "units_produced", "actual_hours",
                            "rework_hours", "defect_count", "first_pass_flag"],
        "fact_sales": ["date_key", "vehicle_key", "dealer_key", "invoice_id", "line_no", "vin", "units_sold", "gross_amount", "discount_amount",
                       "net_sales_amount", "currency"]},
    "audit_columns": ["etl_batch_id", "etl_loaded_at_utc", "record_origin", "_row_hash"]}, indent=2))
(out / "batch_contract.json").write_text(json.dumps(c.BATCH_CONTRACT, indent=2))
(out / "quarantine_schema.json").write_text(json.dumps(c.QUARANTINE_COLS, indent=2))
print("contracts written to", out)
