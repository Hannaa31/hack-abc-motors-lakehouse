from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from abc_motors.bronze.ingest import ingest_batch
from abc_motors.silver import cdc
from abc_motors.silver.dedup import dedup
from abc_motors.silver.quality import aggregate_inspections
from abc_motors.silver.referential import referential_report
from abc_motors.silver.standardize import standardize_source
from abc_motors.silver.transform import bronze_to_silver
from abc_motors.silver.validate import split_valid, validate_production, validate_quality, validate_sales, validate_reference

B1, B2 = "batch_20261220_001", "batch_20261221_001"
META = {"_batch_id": B1, "_source_file": "f.csv", "_record_origin": "SUPPLIED", "_row_number": 1, "_ingested_at_utc": "x",
        "_source_file_sha256": "h", "_corrupt_record": None}


def bronze_df(spark, source, rows: list[dict], cols: list[str]):
    data = []
    for i, r in enumerate(rows, 1):
        m = {**META, "_row_number": i, "_source_name": source, **{c: r.get(c) for c in cols}}
        data.append(m)
    from pyspark.sql.types import StructType, StructField, StringType, LongType
    schema = StructType([StructField(c, LongType() if c == "_row_number" else StringType(), True) for c in data[0].keys()])
    return spark.createDataFrame([tuple(d.values()) for d in data], schema)


def reasons(df):
    return {r["vin"] if "vin" in r else r[0]: set(r["_reasons"]) for r in df.collect()}


PROD_COLS = ["production_order_id", "vin", "plant_code", "planned_start", "planned_completion", "actual_start", "actual_completion",
             "status", "units_produced", "standard_hours", "actual_hours"]
GOOD_PROD = dict(production_order_id="PO1", vin="SYNTHCAR000000001", plant_code="PL01", planned_start="2026-10-01T08:00:00",
                 planned_completion="2026-10-03T17:00:00", actual_start="2026-10-01T09:00:00", actual_completion="2026-10-03T16:00:00",
                 status="Completed", units_produced="1", standard_hours="16", actual_hours="15.3")


def prod_reasons(spark, **over):
    row = {**GOOD_PROD, **over}
    ev = cdc.to_events(standardize_source(bronze_df(spark, "production_snapshot", [row], PROD_COLS), "production_snapshot"),
                       "production_snapshot", cdc.PROD_KEYS, cdc.PROD_COLS)
    return set(validate_production(ev).collect()[0]["_reasons"])


def test_vin_is_normalised_then_validated(spark):
    assert prod_reasons(spark, vin="  synthcar 000000001 ") == set()        # case + inner/outer whitespace fixed
    assert "INVALID_VIN_FORMAT" in prod_reasons(spark, vin="SYNTHCAR00000001")   # 16 chars
    assert "INVALID_VIN_FORMAT" in prod_reasons(spark, vin="SYNTHCAR0000000012")  # 18 chars
    assert "INVALID_VIN_FORMAT" in prod_reasons(spark, vin="SYNTHCAR0000000-1")   # bad character
    assert "MISSING_VIN" in prod_reasons(spark, vin=None) and "MISSING_VIN" in prod_reasons(spark, vin="   ")


def test_production_mandatory_timestamp_numeric_and_business_rules(spark):
    assert "MISSING_PRODUCTION_ORDER_ID" in prod_reasons(spark, production_order_id=None)
    assert "MISSING_PLANT_CODE" in prod_reasons(spark, plant_code="")
    assert "INVALID_ACTUAL_START" in prod_reasons(spark, actual_start="not-a-date")
    assert "INVALID_ACTUAL_HOURS" in prod_reasons(spark, actual_hours="abc")
    assert "COMPLETION_BEFORE_START" in prod_reasons(spark, actual_completion="2026-09-30T10:00:00")
    assert "NEGATIVE_ACTUAL_HOURS" in prod_reasons(spark, actual_hours="-1")
    assert "COMPLETED_UNITS_NOT_POSITIVE" in prod_reasons(spark, units_produced="0")
    assert "COMPLETED_WITHOUT_ACTUAL_HOURS" in prod_reasons(spark, actual_hours=None)
    assert "COMPLETED_WITHOUT_COMPLETION_DATE" in prod_reasons(spark, actual_completion=None)
    assert "INVALID_STATUS" in prod_reasons(spark, status="Shipped")
    # a legitimately in-progress order is valid: no hours / completion required, 0 units
    assert prod_reasons(spark, status="in progress", actual_completion=None, actual_hours=None, units_produced="0") == set()
    # missing is never silently turned into zero
    r = cdc.to_events(standardize_source(bronze_df(spark, "production_snapshot", [{**GOOD_PROD, "actual_hours": None}], PROD_COLS), "production_snapshot"),
                      "production_snapshot", cdc.PROD_KEYS, cdc.PROD_COLS).collect()[0]
    assert r["actual_hours"] is None


CDC_COLS = ["change_timestamp", "operation", "production_order_id", "vin", "plant_code", "completion_date", "units_produced", "actual_hours",
            "rework_hours", "defect_count", "primary_defect_code", "first_pass_flag"]
GOOD_CDC = dict(change_timestamp="2026-12-16T09:00:00", operation="UPDATE", production_order_id="PO1", vin="SYNTHCAR000000001", plant_code="PL01",
                completion_date="2026-10-09", units_produced="1", actual_hours="19.4", rework_hours="1.5", defect_count="1",
                primary_defect_code="PAINT", first_pass_flag="0")


def cdc_reasons(spark, **over):
    row = {**GOOD_CDC, **over}
    ev = cdc.to_events(standardize_source(bronze_df(spark, "production_cdc", [row], CDC_COLS), "production_cdc"), "production_cdc", cdc.PROD_KEYS, cdc.PROD_COLS)
    return set(validate_production(ev).collect()[0]["_reasons"])


def test_quality_rules_on_production_cdc(spark):
    assert cdc_reasons(spark) == set()
    assert "NEGATIVE_DEFECT_COUNT" in cdc_reasons(spark, defect_count="-1", primary_defect_code="PAINT")
    assert "NEGATIVE_REWORK_HOURS" in cdc_reasons(spark, rework_hours="-0.5")
    assert "INVALID_FIRST_PASS_FLAG" in cdc_reasons(spark, first_pass_flag="2")
    assert "FIRST_PASS_WITH_REWORK" in cdc_reasons(spark, first_pass_flag="1")          # rework 1.5 but flagged first-pass
    assert "DEFECT_CODE_INCONSISTENT" in cdc_reasons(spark, primary_defect_code="NONE")  # 1 defect but NONE
    assert "DEFECT_CODE_INCONSISTENT" in cdc_reasons(spark, defect_count="0", rework_hours="0", first_pass_flag="1")  # 0 defects but PAINT
    assert cdc_reasons(spark, defect_count="0", rework_hours="0", first_pass_flag="1", primary_defect_code="NONE") == set()  # genuine zero-defect inspection
    assert "INCOMPLETE_QUALITY_MEASURES" in cdc_reasons(spark, rework_hours=None)
    assert "MISSING_CHANGE_TIMESTAMP" in cdc_reasons(spark, change_timestamp=None)
    assert "INVALID_OPERATION" in cdc_reasons(spark, operation="UPSERT")
    # DELETE rows are audit images: only identity + version are mandatory
    assert cdc_reasons(spark, operation="DELETE", rework_hours=None, defect_count=None, primary_defect_code=None, first_pass_flag=None) == set()


SALES_COLS = ["invoice_id", "invoice_line_no", "vin", "dealer_code", "invoice_date", "quantity", "gross_sales_amount", "discount_amount", "net_sales_amount", "currency"]
GOOD_SALE = dict(invoice_id="INV1", invoice_line_no="1", vin="SYNTHCAR000000001", dealer_code="DL01", invoice_date="2026-10-09", quantity="1",
                 gross_sales_amount="1350000", discount_amount="40500.0", net_sales_amount="1309500.0", currency="INR")


def sale_reasons(spark, **over):
    row = {**GOOD_SALE, **over}
    ev = cdc.to_events(standardize_source(bronze_df(spark, "sales_snapshot", [row], SALES_COLS), "sales_snapshot"), "sales_snapshot", cdc.SALES_KEYS, cdc.SALES_COLS)
    return set(validate_sales(ev, "INR").collect()[0]["_reasons"])


def test_sales_rules_net_amount_currency_returns(spark):
    assert sale_reasons(spark) == set()
    assert "NET_AMOUNT_MISMATCH" in sale_reasons(spark, net_sales_amount="1300000")
    assert "INVALID_GROSS_AMOUNT" in sale_reasons(spark, gross_sales_amount="1,350,000")
    assert "MISSING_DISCOUNT_AMOUNT" in sale_reasons(spark, discount_amount=None)       # never defaulted to 0
    assert "UNSUPPORTED_CURRENCY_NO_FX_RATE" in sale_reasons(spark, currency="USD")
    assert "ZERO_UNITS_SOLD" in sale_reasons(spark, quantity="0")
    assert "INVALID_INVOICE_DATE" in sale_reasons(spark, invoice_date="09/10/2026")
    # a return (negative quantity, negative amounts) is valid and preserved
    assert sale_reasons(spark, quantity="-1", gross_sales_amount="-1350000", discount_amount="-40500", net_sales_amount="-1309500") == set()
    assert "NEGATIVE_GROSS_ON_SALE" in sale_reasons(spark, gross_sales_amount="-1350000", net_sales_amount="-1390500")


def test_money_is_decimal_and_vehicle_reference_rules(spark):
    ev = standardize_source(bronze_df(spark, "sales_snapshot", [GOOD_SALE], SALES_COLS), "sales_snapshot")
    assert dict(ev.dtypes)["net_sales_amount"] == "decimal(18,2)"
    veh = bronze_df(spark, "vehicle_master", [dict(vin="SHORT", model_code="SED01", variant="x", engine_type="e", fuel_type="petrol", model_year="1850")],
                    ["vin", "model_code", "variant", "engine_type", "fuel_type", "model_year"])
    got = set(validate_reference(standardize_source(veh, "vehicle_master"), "vehicle_master").collect()[0]["_reasons"])
    assert got == {"INVALID_VIN_FORMAT", "MODEL_YEAR_OUT_OF_RANGE"}


def test_dedup_exact_conflicting_and_legitimate_updates(spark):
    rows = [
        dict(production_order_id="PO1", vin="V", defect_count=1, ts="2026-12-16 09:00:00", n=1),   # exact dup pair
        dict(production_order_id="PO1", vin="V", defect_count=1, ts="2026-12-16 09:00:00", n=2),
        dict(production_order_id="PO1", vin="V", defect_count=2, ts="2026-12-17 09:00:00", n=3),   # later legitimate update -> kept
        dict(production_order_id="PO2", vin="V", defect_count=1, ts="2026-12-16 09:00:00", n=4),   # same version, different content
        dict(production_order_id="PO2", vin="V", defect_count=9, ts="2026-12-16 09:00:00", n=5),   # -> conflict (no ordering)
        dict(production_order_id="PO3", vin="V", defect_count=5, ts=None, n=6),                    # no version info, single row
    ]
    df = spark.createDataFrame([(r["production_order_id"], r["vin"], r["defect_count"], r["ts"], r["n"]) for r in rows],
                               "production_order_id string, vin string, defect_count int, ts string, _row_number int") \
        .withColumn("change_timestamp", F.col("ts").cast("timestamp")).drop("ts")
    kept, dups, conf = dedup(df, ["production_order_id", "vin"], "change_timestamp")
    assert sorted((r["production_order_id"], r["defect_count"]) for r in kept.collect()) == [("PO1", 1), ("PO1", 2), ("PO3", 5)]
    assert [r["_row_number"] for r in dups.collect()] == [2]
    assert sorted(r["_row_number"] for r in conf.collect()) == [4, 5]


def test_quality_inspection_aggregation_is_one_row_per_order_and_transparent(spark):
    cols = "inspection_id string, vin string, production_order_id string, defect_count long, inspection_outcome string, rework_hours decimal(18,2), inspection_ts string, defect_code string, _batch_id string, _record_origin string"
    rows = [
        ("I1", "V1", "PO1", 2, "FAIL", Decimal("1.5"), "2026-10-01 10:00:00", "PAINT", "b", "SYNTHETIC"),
        ("I2", "V1", "PO1", 1, "FAIL", Decimal("0.5"), "2026-10-01 12:00:00", "WELD", "b", "SYNTHETIC"),
        ("I3", "V1", "PO1", 0, "PASS", Decimal("0"), "2026-10-02 09:00:00", None, "b", "SYNTHETIC"),
        ("I4", "V2", "PO2", 0, "PASS", Decimal("0"), "2026-10-01 10:00:00", None, "b", "SYNTHETIC"),       # genuine zero-defect inspection
        ("I5", "V3", "PO3", 1, "FAIL", Decimal("1"), None, None, "b", "SYNTHETIC"),                         # defect but no code
        ("I6", "V3", "PO3", 0, "PASS", Decimal("0"), None, None, "b", "SYNTHETIC"),                         # >1 inspection, no timestamps
    ]
    df = spark.createDataFrame(rows, cols).withColumn("inspection_ts", F.col("inspection_ts").cast("timestamp"))
    out = {r["production_order_id"]: r for r in aggregate_inspections(df).collect()}
    assert len(out) == 3 and aggregate_inspections(df).count() == 3                       # no row multiplication
    assert out["PO1"]["defect_count"] == 3 and out["PO1"]["rework_hours"] == Decimal("2.00")
    assert out["PO1"]["first_pass_flag"] == 0 and out["PO1"]["primary_defect_code"] == "PAINT"   # highest defect_count wins
    assert out["PO2"]["defect_count"] == 0 and out["PO2"]["first_pass_flag"] == 1 and out["PO2"]["primary_defect_code"] == "NONE"
    assert out["PO3"]["first_pass_flag"] is None and out["PO3"]["primary_defect_code"] is None  # not guessed


def test_quality_inspection_validation(spark):
    cols = ["inspection_id", "vin", "production_order_id", "defect_count", "inspection_outcome", "rework_hours", "inspection_ts", "defect_code"]
    good = dict(inspection_id="I1", vin="SYNTHCAR000000001", production_order_id="PO1", defect_count="0", inspection_outcome="pass", rework_hours="0")
    def r(**o): return set(validate_quality(standardize_source(bronze_df(spark, "quality_inspection", [{**good, **o}], cols), "quality_inspection")).collect()[0]["_reasons"])
    assert r() == set()
    assert "NEGATIVE_DEFECT_COUNT" in r(defect_count="-2") and "NEGATIVE_REWORK_HOURS" in r(rework_hours="-1")
    assert "INVALID_INSPECTION_OUTCOME" in r(inspection_outcome="MAYBE") and "MISSING_DEFECT_COUNT" in r(defect_count=None)


# ---------- integration through bronze_to_silver with a deliberately dirty batch
DIRTY = {
    "vehicle_master.csv": "vin,model_code,variant,engine_type,fuel_type,model_year\n"
                          "SYNTHCAR000000001,SED01,Plus,1.5L I4,Petrol,2026\n"
                          "BADVIN,SED01,Plus,1.5L I4,Petrol,2026\n"
                          "SYNTHCAR000000003,,Base,1.5L I4,Petrol,2026\n"
                          "SYNTHCAR000000001,SED01,Plus,1.5L I4,Petrol,2026\n",          # exact duplicate of row 1
    "dealer_master.csv": "dealer_code,dealer_name,region,city,state\nDL01,Metro,South,Chennai,TN\n",
    "dealer_sales.csv": "invoice_id,invoice_line_no,vin,dealer_code,invoice_date,quantity,gross_sales_amount,discount_amount,net_sales_amount,currency\n"
                        "INV1,1,SYNTHCAR000000001,DL01,2026-10-09,1,1000,100,900,INR\n"
                        "INV2,1,SYNTHCAR000000001,DL01,2026-10-09,1,1000,100,950,INR\n"       # net mismatch
                        "INV3,1,SYNTHCAR000000099,DL09,2026-10-09,1,1000,100,900,INR\n",       # unknown vin/dealer = late reference, still valid
    "production_orders_cdc.csv": "production_order_id,vin,plant_code,planned_start,planned_completion,actual_start,actual_completion,status,units_produced,standard_hours,actual_hours\n"
                                 "PO1,SYNTHCAR000000001,PL01,2026-10-01T08:00:00,2026-10-03T17:00:00,2026-10-05T09:00:00,2026-10-03T16:00:00,Completed,1,16,15\n",
}


def test_dirty_batch_quarantine_reasons_traceability_and_late_arriving_references(env, spark):
    cfg, store = env({B1: DIRTY})
    ingest_batch(spark, cfg, B1)
    s = bronze_to_silver(spark, cfg, store, B1)
    q = lambda src: spark.read.parquet(cfg.layer_uri("quarantine", src, f"batch_id={B1}"))  # noqa: E731
    v = {r["row_number"]: r for r in q("vehicle_master").collect()}
    assert "INVALID_VIN_FORMAT" in v[2]["reject_reasons"] and "MISSING_MODEL_CODE" in v[3]["reject_reasons"]
    assert v[4]["reject_type"] == "DUPLICATE" and v[2]["reject_type"] == "INVALID"
    assert all(r["batch_id"] == B1 and r["source_file"] == "vehicle_master.csv" and r["raw_record"].startswith("{") for r in v.values())
    assert [r["reject_reasons"] for r in q("sales_snapshot").collect()] == ["NET_AMOUNT_MISMATCH"]
    assert "COMPLETION_BEFORE_START" in q("production_snapshot").collect()[0]["reject_reasons"]
    assert store.read("silver", "vehicle").count() == 1                       # only the clean, de-duplicated vehicle
    assert store.read("silver", "production_order").count() == 0              # invalid order never reaches silver
    sv = s["sources"]["vehicle_master"]
    assert (sv["records_read"], sv["records_valid"], sv["records_rejected"], sv["records_duplicated"]) == (4, 1, 2, 1)
    # INV3 references an unknown VIN and dealer: valid transaction kept, reported as orphan (late-arriving reference)
    assert store.read("silver", "sales_invoice_line").count() == 2
    ri = referential_report(store)
    assert ri["sales_vin_not_in_vehicle"] == 1 and ri["sales_dealer_not_in_dealer_master"] == 1


def test_cdc_stale_events_are_ignored_and_deletes_are_not_resurrected(env, spark):
    cfg, store = env()
    ev_cols = "production_order_id string, vin string, plant_code string, completion_date date, status string, units_produced long, actual_hours decimal(18,2), rework_hours decimal(18,2), defect_count long, primary_defect_code string, first_pass_flag long, change_timestamp timestamp, operation string, _batch_id string, _source_name string, _source_file string, _record_origin string, _ingested_at_utc string, _row_number long"
    def events(rows):
        df = spark.createDataFrame(rows, ev_cols)
        for c, k in cdc.PROD_COLS.items():
            if c not in df.columns:
                df = df.withColumn(c, F.lit(None).cast(cdc.T[k]))
        df = df.withColumn("change_timestamp", F.col("change_timestamp").cast("timestamp"))
        return cdc.to_events(df, "production_cdc", cdc.PROD_KEYS, cdc.PROD_COLS)
    import datetime as dt
    d, t = dt.date(2026, 10, 9), dt.datetime
    def row(op, ts, hrs, batch, n=1): return ("PO1", "V", "PL01", d, "Completed", 1, Decimal(hrs), Decimal("0"), 0, "NONE", 1, ts, op, batch, "production_cdc", "f", "SUPPLIED", "x", n)
    new, _ = cdc.apply_events(events([row("UPDATE", t(2026, 12, 17, 9), "20", "b2")]), None, cdc.PROD_KEYS, cdc.PROD_COLS, cdc.PROD_OVERLAY)
    store.upsert("silver", "production_order", new, cdc.PROD_KEYS)
    stale = events([row("UPDATE", t(2026, 12, 16, 9), "99", "b3")])          # older change arriving later
    new2, st = cdc.apply_events(stale, store.read("silver", "production_order"), cdc.PROD_KEYS, cdc.PROD_COLS, cdc.PROD_OVERLAY)
    assert st["stale"] == 1 and new2.collect()[0]["actual_hours"] == Decimal("20.00")
    dele = events([row("DELETE", t(2026, 12, 18, 9), "20", "b4")])
    new3, st3 = cdc.apply_events(dele, store.read("silver", "production_order"), cdc.PROD_KEYS, cdc.PROD_COLS, cdc.PROD_OVERLAY)
    assert st3["newly_deleted"] == 1 and new3.collect()[0]["is_deleted"] is True
    store.upsert("silver", "production_order", new3, cdc.PROD_KEYS)
    older_insert = events([row("INSERT", t(2026, 12, 17, 12), "50", "b5")])   # older than the delete -> must not resurrect
    new4, st4 = cdc.apply_events(older_insert, store.read("silver", "production_order"), cdc.PROD_KEYS, cdc.PROD_COLS, cdc.PROD_OVERLAY)
    assert st4["stale"] == 1 and new4.collect()[0]["is_deleted"] is True
