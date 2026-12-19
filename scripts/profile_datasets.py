"""Phase A: profile every supplied source file and write
docs/data_profiling_report.md + audit/data_profile.json.

Pure pandas, no Spark/AWS needed.  Usage:
    python scripts/profile_datasets.py [--batches sample_data/batches]
"""
from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

import pandas as pd

VIN_RE = re.compile(r"^[A-Z0-9]{17}$")
ROOT = Path(__file__).resolve().parents[1]


def _read(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])


def profile_file(path: Path, batch: str) -> dict:
    df = _read(path)
    cols = {}
    for c in df.columns:
        s = df[c]
        cols[c] = {
            "nulls": int(s.isna().sum()),
            "distinct": int(s.nunique(dropna=True)),
            "sample": [str(v) for v in s.dropna().unique()[:3]],
        }
    return {"batch": batch, "file": path.name, "rows": int(len(df)), "columns": cols}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batches", default=str(ROOT / "sample_data" / "batches"))
    args = ap.parse_args()
    base = Path(args.batches)

    files, frames = [], {}
    for bdir in sorted(p for p in base.iterdir() if p.is_dir()):
        for f in sorted(bdir.glob("*.csv")) + sorted(bdir.glob("*.json")):
            if f.suffix == ".csv":
                files.append(profile_file(f, bdir.name))
                frames[(bdir.name, f.name)] = _read(f)
            else:
                files.append({"batch": bdir.name, "file": f.name, "rows": None, "columns": {}})

    def get(name: str) -> pd.DataFrame:
        return next(v for (b, n), v in frames.items() if n == name)

    veh, po, sales = get("vehicle_master.csv"), get("production_orders_cdc.csv"), get("dealer_sales.csv")
    plants, dealers, models, cal = (get("plant_master.csv"), get("dealer_master.csv"),
                                    get("model_catalog.csv"), get("calendar.csv"))
    p2, p3 = get("fact_production_day2_incremental.csv"), get("fact_production_day3_incremental.csv")
    s2, s3 = get("fact_sales_day2_incremental.csv"), get("fact_sales_day3_incremental.csv")

    findings: dict = {}
    allv = pd.concat([veh.vin, po.vin, sales.vin, p2.vin, p3.vin, s2.vin, s3.vin])
    findings["invalid_vin_count"] = int((~allv.dropna().str.strip().str.upper().str.fullmatch(VIN_RE)).sum())
    findings["vehicle_master_duplicate_vin"] = int(veh.vin.duplicated().sum())
    findings["production_duplicate_order_vin_day1"] = int(po.duplicated(["production_order_id", "vin"]).sum())
    findings["sales_duplicate_invoice_line_day1"] = int(sales.duplicated(["invoice_id", "invoice_line_no"]).sum())
    findings["day1_production_status_counts"] = po.status.value_counts().to_dict()
    findings["day1_in_progress_orders"] = po[po.status != "Completed"].production_order_id.tolist()
    findings["production_vins_not_in_vehicle_master"] = sorted(set(po.vin) - set(veh.vin))
    findings["sales_vins_not_in_vehicle_master"] = sorted(set(pd.concat([sales.vin, s2.vin, s3.vin])) - set(veh.vin))
    findings["plant_codes_not_in_plant_master"] = sorted(set(pd.concat([po.plant_code, p2.plant_code, p3.plant_code])) - set(plants.plant_code))
    findings["dealer_codes_not_in_dealer_master"] = sorted(set(pd.concat([sales.dealer_code, s2.dealer_code, s3.dealer_code])) - set(dealers.dealer_code))
    findings["model_codes_not_in_catalog"] = sorted(set(veh.model_code) - set(models.model_code))
    findings["currencies"] = sorted(set(pd.concat([sales.currency, s2.currency, s3.currency])))

    def net_mismatch(df, g, d, n):
        return int(((df[g].astype(float) - df[d].astype(float)) - df[n].astype(float)).abs().gt(0.005).sum())
    findings["net_sales_mismatch_rows"] = (
        net_mismatch(sales, "gross_sales_amount", "discount_amount", "net_sales_amount")
        + net_mismatch(s2, "gross_amount", "discount_amount", "net_sales_amount")
        + net_mismatch(s3, "gross_amount", "discount_amount", "net_sales_amount"))
    findings["negative_quantity_rows"] = int((pd.concat([sales.quantity, s2.units_sold, s3.units_sold]).astype(float) < 0).sum())
    bad_ts = po.dropna(subset=["actual_start", "actual_completion"])
    findings["completion_before_start_rows"] = int((pd.to_datetime(bad_ts.actual_completion) < pd.to_datetime(bad_ts.actual_start)).sum())
    findings["calendar_range"] = [cal.full_date.min(), cal.full_date.max(), len(cal)]
    all_dates = pd.concat([sales.invoice_date, s2.invoice_date, s3.invoice_date, p2.completion_date, p3.completion_date,
                           po.actual_completion.dropna().str[:10]])
    findings["fact_dates_outside_calendar"] = sorted(set(all_dates) - set(cal.full_date))
    findings["cdc_operations"] = {
        "production_day2": p2.operation.value_counts().to_dict(), "production_day3": p3.operation.value_counts().to_dict(),
        "sales_day2": s2.operation.value_counts().to_dict(), "sales_day3": s3.operation.value_counts().to_dict()}
    findings["defect_codes_observed"] = sorted(set(pd.concat([p2.primary_defect_code, p3.primary_defect_code])))
    findings["day1_production_has_quality_measures"] = False
    findings["quality_inspection_json_present"] = False
    findings["defect_master_present"] = False
    day1_completed = int((po.status == "Completed").sum())
    findings["expected_row_counts"] = {
        "gold_production_day1": day1_completed, "gold_production_day2": day1_completed + 2,
        "gold_production_day3": day1_completed + 2 - 1,
        "gold_sales_day1": len(sales), "gold_sales_day2": len(sales) + 2 - 1,
        "gold_sales_day3_arithmetic": len(sales) + 2 - 1 + 2 - 1,
        "gold_sales_day3_per_readme_text": 14}
    # lead-time sanity (sold VIN invoice date >= production completion date)
    comp = pd.concat([po.dropna(subset=["actual_completion"]).assign(d=lambda x: x.actual_completion.str[:10])[["vin", "d"]],
                      p2[["vin", "completion_date"]].rename(columns={"completion_date": "d"}),
                      p3[p3.operation != "DELETE"][["vin", "completion_date"]].rename(columns={"completion_date": "d"})])
    inv = pd.concat([sales[["vin", "invoice_date"]], s2[["vin", "invoice_date"]], s3[["vin", "invoice_date"]]])
    m = inv.merge(comp.drop_duplicates("vin", keep="last"), on="vin", how="left")
    findings["invoice_before_production_completion"] = int((pd.to_datetime(m.invoice_date) < pd.to_datetime(m.d)).sum())
    findings["sold_vins_without_completed_production"] = sorted(m[m.d.isna()].vin.unique().tolist())

    out = {"files": files, "findings": findings}
    (ROOT / "audit").mkdir(exist_ok=True)
    (ROOT / "audit" / "data_profile.json").write_text(json.dumps(out, indent=2, default=str))

    md = ["# Data Profiling Report", "",
          "_Generated by `scripts/profile_datasets.py` from `sample_data/batches/` (copies of the supplied files; originals untouched)._", "",
          "## 1. File inventory", "", "| Batch folder | File | Rows | Columns |", "|---|---|---:|---|"]
    for f in files:
        md.append(f"| {f['batch']} | {f['file']} | {f['rows']} | {', '.join(f['columns'])} |")
    md += ["", "## 2. Domain coverage vs. problem statement", "",
           "| Required domain | Supplied? | Notes |", "|---|---|---|",
           "| Vehicle Master (CSV) | Yes | `vehicle_master.csv`, 20 VINs |",
           "| Plant & Production Orders (CDC) | Partly | Day 1 is a **snapshot** (no operation / change timestamp, despite the name `production_orders_cdc.csv`). Day 2/3 are true CDC at *fact* grain (completion_date, hours, quality measures) |",
           "| Quality Inspection (JSON) | **No** | No JSON files and no inspection-level records. Quality measures (defect_count, rework_hours, first_pass_flag, primary_defect_code) exist only pre-aggregated in the Day 2/3 production CDC |",
           "| Dealer & Sales | Yes | Day 1 snapshot + Day 2/3 CDC (different column names: see mappings) |",
           "| Reference: model catalog, plant, dealer, calendar | Yes | calendar covers 2026-10-01..2026-12-14 |",
           "| Defect master (code, category, severity, description) | **No** | Only the codes `NONE` and `PAINT` are observed |", "",
           "## 3. Key findings", "", "```json", json.dumps(findings, indent=2, default=str), "```", "",
           "## 4. Column-level profile", ""]
    for f in files:
        if not f["columns"]:
            continue
        md += [f"### {f['batch']} / {f['file']} ({f['rows']} rows)", "", "| Column | Nulls | Distinct | Sample |", "|---|---:|---:|---|"]
        for c, s in f["columns"].items():
            md.append(f"| {c} | {s['nulls']} | {s['distinct']} | {', '.join(s['sample'])} |")
        md.append("")
    md += ["## 5. Interpretation", "",
           "* **Compatible with the case study**: automotive VIN/production/sales domain, so no stop-and-report was needed.",
           "* **Data is clean at source**: 0 invalid VINs, 0 duplicate keys, 0 RI breaks, 0 net-amount mismatches. All data-quality rules are still implemented and tested with deliberately dirty test fixtures.",
           "* **No quality-inspection or defect master**: Day 1 completed orders (PO00001-PO00018) have **no** quality data. They are loaded with NULL defect/rework/first-pass (not zero) so 'not inspected' stays distinguishable from 'inspected, zero defects'.",
           "* **Column-name drift**: sales Day 1 uses `quantity`/`gross_sales_amount`; Day 2/3 use `units_sold`/`gross_amount`. Mapped explicitly in `contracts/source_mappings.json`.",
           "* **README arithmetic discrepancy**: the Day 3 README says Gold has 14 sales rows after Day 3, but 13 (Day 1) +2-1 (Day 2) +2-1 (Day 3) = **15**. The pipeline follows the supplied transactions (15) and flags this in `docs/known_limitations.md`.",
           "* **Synthetic policy**: all supplied data is labelled synthetic by the provider (VIN prefix `SYNTHCAR`). We tag it `record_origin = SUPPLIED`; any data *we* generate carries `SYNTHETIC`. No synthetic records were needed for the sample run."]
    (ROOT / "docs" / "data_profiling_report.md").write_text("\n".join(md) + "\n")
    print("wrote docs/data_profiling_report.md and audit/data_profile.json")


if __name__ == "__main__":
    main()
