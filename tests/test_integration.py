"""Integration: rerun idempotency, late-arriving references, reconciliation gate, contracts."""
import json

import pytest
from pyspark.sql import functions as F

from abc_motors.contracts import SOURCES
from abc_motors.pipeline import run_batch
from abc_motors.reconcile import ReconciliationError, reconcile_batch
from abc_motors.table_store import merge_sql
from conftest import BATCHES, REPO

CAL = "date_key,full_date,day,month,quarter,year,week,day_name\n20261009,2026-10-09,9,10,4,2026,41,Friday\n20261103,2026-11-03,3,11,4,2026,45,Tuesday\n"
SALES = ("invoice_id,invoice_line_no,vin,dealer_code,invoice_date,quantity,gross_sales_amount,discount_amount,net_sales_amount,currency\n"
         "INV1,1,SYNTHCAR000000001,DL01,2026-11-03,1,1000,100,900,INR\n")
PROD = ("production_order_id,vin,plant_code,planned_start,planned_completion,actual_start,actual_completion,status,units_produced,standard_hours,actual_hours\n"
        "PO1,SYNTHCAR000000001,PL01,2026-10-01T08:00:00,2026-10-03T17:00:00,2026-10-01T09:00:00,2026-10-09T16:00:00,Completed,1,16,15\n")
REFS = {"vehicle_master.csv": "vin,model_code,variant,engine_type,fuel_type,model_year\nSYNTHCAR000000001,SED01,Plus,1.5L I4,Petrol,2026\n",
        "model_catalog.csv": "model_code,model_name,body_type,engine_type,fuel_type\nSED01,Aster,Sedan,1.5L I4,Petrol\n",
        "plant_master.csv": "plant_code,plant_name,city,state,country,daily_capacity_units\nPL01,Chennai Assembly,Chennai,TN,India,250\n",
        "dealer_master.csv": "dealer_code,dealer_name,region,city,state\nDL01,Metro Auto,South,Chennai,TN\n"}
LB1, LB2 = "batch_20261220_001", "batch_20261221_001"


def test_late_arriving_references_use_unknown_member_then_backfill(env, spark):
    cfg, store = env({LB1: {"calendar.csv": CAL, "dealer_sales.csv": SALES, "production_orders_cdc.csv": PROD}, LB2: REFS})
    r1 = run_batch(spark, cfg, LB1, strict_batch=False)
    assert r1["stages"]["reconcile"]["overall_status"] == "PASS"               # orphans are warnings, not failures
    fs, fp = store.read("gold", "fact_sales").first(), store.read("gold", "fact_production").first()
    assert (fs["vehicle_key"], fs["dealer_key"]) == (-1, -1) and fs["date_key"] == 20261103
    assert (fp["vehicle_key"], fp["plant_key"]) == (-1, -1)                      # valid record preserved, not dropped
    rep = json.loads(open(cfg.layer_uri("audit", "reconciliation", f"batch_id={LB1}", "reconciliation.json")).read())
    assert any(c["status"] == "WARN" and "UNKNOWN" in c["id"] for c in rep["checks"])
    run_batch(spark, cfg, LB2, strict_batch=False)                                                   # references arrive -> controlled back-fill
    fs, fp = store.read("gold", "fact_sales").first(), store.read("gold", "fact_production").first()
    assert fs["vehicle_key"] > 0 and fs["dealer_key"] > 0 and fp["vehicle_key"] > 0 and fp["plant_key"] > 0
    assert store.read("gold", "fact_sales").count() == 1                         # updated in place, not duplicated
    a = [json.loads(open(f"{cfg.layer_uri('audit', 'pipeline_audit', f'batch_id={LB2}')}/gold__fact_sales.json").read())][0]
    assert a["records_updated"] == 1 and a["records_inserted"] == 0
    # production uses the date of completion (2026-10-09) which exists; lead time = 25 days
    from abc_motors import kpi
    assert kpi.run_all(spark, cfg)["kpi10_production_to_sale_lead_time_avg"][0]["avg_lead_time_days"] == 25.0


def test_failed_reconciliation_blocks_batch_success(env, spark):
    cfg, store = env({LB1: {**REFS, "calendar.csv": CAL, "dealer_sales.csv": SALES, "production_orders_cdc.csv": PROD}})
    run_batch(spark, cfg, LB1, strict_batch=False)
    store.delete_keys("gold", "fact_sales", spark.createDataFrame([("INV1", 1)], "invoice_id string, line_no long"), ["invoice_id", "line_no"])   # sabotage Gold
    assert reconcile_batch(spark, cfg, store, LB1)["overall_status"] == "FAIL"
    with pytest.raises(ReconciliationError):
        run_batch(spark, cfg, LB1, stages=("reconcile",))
    run_audit = json.loads(open(cfg.layer_uri("audit", "pipeline_audit", f"batch_id={LB1}", "pipeline__run.json")).read())
    assert run_audit["processing_status"] == "FAILED_RECONCILIATION"


@pytest.mark.slow
def test_rerun_of_any_batch_is_idempotent(pipeline_run, spark):
    cfg, store = pipeline_run["cfg"], pipeline_run["store"]
    snap = lambda: {(l, t): sorted(r[0] for r in store.read(l, t).select("_row_hash").collect())  # noqa: E731
                    for l, t in [("gold", x) for x in ("dim_date", "dim_vehicle", "dim_plant", "dim_dealer", "dim_defect", "fact_production", "fact_sales")]
                    + [("silver", "production_order"), ("silver", "sales_invoice_line"), ("silver", "vehicle")]}
    before = snap()
    for b in (BATCHES[2], BATCHES[1]):                                          # latest batch AND an older one
        r = run_batch(spark, cfg, b)
        assert r["stages"]["reconcile"]["overall_status"] == "PASS"
        assert all(x["status"] == "SKIPPED_DUPLICATE" for x in r["stages"]["bronze"])            # file-level duplicate protection
        for t in ("fact_production", "fact_sales", "dim_vehicle"):
            g = r["stages"]["gold"]["tables"][t]
            assert g["records_inserted"] == g["records_updated"] == g["records_deleted"] == 0
    assert snap() == before                                                      # no duplicates, nothing changed
    r = run_batch(spark, cfg, BATCHES[2], stages=("bronze", "silver", "gold", "reconcile"), force=True)   # forced re-ingest of the same batch
    assert snap() == before and store.read("gold", "fact_production").count() == 19 and store.read("gold", "fact_sales").count() == 15
    assert r["stages"]["silver"]["sources"]["sales_cdc"]["records_inserted"] == 0


@pytest.mark.slow
def test_reconciliation_reports_and_audit_records_exist(pipeline_run):
    cfg = pipeline_run["cfg"]
    import os
    for b in BATCHES:
        base = cfg.layer_uri("audit", "reconciliation", f"batch_id={b}")
        rep = json.load(open(f"{base}/reconciliation.json"))
        assert rep["overall_status"] == "PASS" and open(f"{base}/reconciliation.md").read().startswith("# Reconciliation")
        ids = {c["id"] for c in rep["checks"]}
        assert {"PROD_SILVER_VS_GOLD", "SALES_SILVER_VS_GOLD_COUNT", "SALES_SILVER_VS_GOLD_BY_DATE_CCY", "NO_DEFECT_MEMBER"} <= ids
        files = os.listdir(cfg.layer_uri("audit", "pipeline_audit", f"batch_id={b}"))
        assert "gold__fact_sales.json" in files and "pipeline__run.json" in files
    a = json.load(open(cfg.layer_uri("audit", "pipeline_audit", f"batch_id={BATCHES[2]}", "silver__production_cdc.json")))
    for f in ("batch_id", "source_name", "records_read", "records_valid", "records_rejected", "records_inserted", "records_updated",
              "records_duplicated", "processing_status", "started_at_utc", "completed_at_utc"):
        assert f in a
    assert a["started_at_utc"].endswith("Z") and a["completed_at_utc"].endswith("Z")           # UTC


def test_contract_files_match_code_and_merge_sql_shape():
    for name, spec in SOURCES.items():
        frozen = json.loads((REPO / "contracts" / "source_registry.json").read_text())[name]
        assert frozen["keys"] == spec["keys"] and frozen["mapping"] == spec["mapping"], name
    sql = merge_sql("glue_catalog.hack_abc_motors_gold.fact_sales", "_src_fact_sales", ["invoice_id", "line_no"])
    assert "MERGE INTO glue_catalog.hack_abc_motors_gold.fact_sales" in sql and "t.`invoice_id` <=> s.`invoice_id` AND t.`line_no` <=> s.`line_no`" in sql
    assert "WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET *" in sql and sql.endswith("INSERT *")
    assert "THEN DELETE" in merge_sql("t", "s", ["k"], with_delete=True)


def test_no_hardcoded_credentials_or_personal_paths_in_source():
    import re
    bad = re.compile(r"(AKIA[0-9A-Z]{16}|aws_secret_access_key\s*=|C:\\\\Users|/Users/|/home/[a-z]+/)", re.I)
    for f in list((REPO / "src").rglob("*.py")) + list((REPO / "glue_jobs").rglob("*.py")) + list((REPO / "deployment").rglob("*")):
        if f.is_file() and f.suffix in (".py", ".json", ".sh", ".yaml", ".yml", ".sql", ".md"):
            assert not bad.search(f.read_text()), f
