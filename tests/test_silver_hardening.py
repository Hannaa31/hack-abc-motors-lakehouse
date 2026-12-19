"""Regression tests for the Silver hardening review (issues 1-7 + decimal precision)."""
import datetime as dt
import json
from decimal import Decimal

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from abc_motors.audit import read_audit
from abc_motors.bronze.ingest import ingest_batch
from abc_motors.silver import cdc
from abc_motors.silver.dedup import dedup
from abc_motors.silver.quality import aggregate_inspections
from abc_motors.silver.referential import referential_report
from abc_motors.silver.standardize import standardize_source
from abc_motors.silver.transform import bronze_to_silver
from abc_motors.silver.validate import validate_production, validate_quality, validate_sales
from abc_motors.storage import Storage

B1, B2 = "batch_20261220_001", "batch_20261221_001"
META = {"_batch_id": B1, "_source_file": "f.csv", "_record_origin": "SUPPLIED", "_row_number": 1, "_ingested_at_utc": "x",
        "_source_file_sha256": "h", "_corrupt_record": None}


def bronze_df(spark, source, rows, cols, **meta):
    data = []
    for i, r in enumerate(rows, 1):
        data.append({**META, **meta, "_row_number": i, "_source_name": source, **{c: r.get(c) for c in cols}})
    schema = StructType([StructField(c, LongType() if c == "_row_number" else StringType(), True) for c in data[0]])
    return spark.createDataFrame([tuple(d.values()) for d in data], schema)


# ------------------------------------------------------------------ helpers
PCOLS = ["change_timestamp", "operation", "production_order_id", "vin", "plant_code", "completion_date", "units_produced",
         "actual_hours", "rework_hours", "defect_count", "primary_defect_code", "first_pass_flag", "change_sequence"]
GOOD_P = dict(change_timestamp="2026-12-17 09:00:00", operation="UPDATE", production_order_id="PO1", vin="SYNTHCAR000000001",
              plant_code="PL01", completion_date="2026-12-16", units_produced="1", actual_hours="15.5", rework_hours="0",
              defect_count="0", primary_defect_code="NONE", first_pass_flag="1")
SCOLS = ["change_timestamp", "operation", "invoice_id", "invoice_line_no", "vin", "dealer_code", "invoice_date", "units_sold",
         "gross_amount", "discount_amount", "net_sales_amount", "currency"]
GOOD_S = dict(change_timestamp="2026-12-17 09:00:00", operation="UPDATE", invoice_id="INV1", invoice_line_no="1", vin="SYNTHCAR000000001",
              dealer_code="DL01", invoice_date="2026-10-09", units_sold="1", gross_amount="1000", discount_amount="100",
              net_sales_amount="900", currency="INR")


def prod_events(spark, rows):
    std = standardize_source(bronze_df(spark, "production_cdc", [{**GOOD_P, **r} for r in rows], PCOLS), "production_cdc")
    return cdc.to_events(std, "production_cdc", cdc.PROD_KEYS, cdc.PROD_COLS)


def prod_r(spark, **o):
    return set(validate_production(prod_events(spark, [o])).collect()[0]["_reasons"])


def sales_r(spark, **o):
    std = standardize_source(bronze_df(spark, "sales_cdc", [{**GOOD_S, **o}], SCOLS), "sales_cdc")
    ev = cdc.to_events(std, "sales_cdc", cdc.SALES_KEYS, cdc.SALES_COLS)
    return set(validate_sales(ev, "INR").collect()[0]["_reasons"])


# ================================================================== ISSUE 1: rework hours / first pass
QCOLS = "inspection_id string, vin string, production_order_id string, defect_count long, inspection_outcome string, rework_hours decimal(18,2), inspection_ts string, defect_code string, _batch_id string, _record_origin string"


def agg(spark, rows):
    df = spark.createDataFrame(rows, QCOLS).withColumn("inspection_ts", F.col("inspection_ts").cast("timestamp"))
    return {r["production_order_id"]: r for r in aggregate_inspections(df).collect()}


def test_rework_zero_positive_and_null_are_three_different_states(spark):
    o = agg(spark, [
        ("I1", "V1", "PO_ZERO", 0, "PASS", Decimal("0"), "2026-10-01 10:00:00", None, "b", "SUPPLIED"),
        ("I2", "V2", "PO_POS", 0, "PASS", Decimal("1.50"), "2026-10-01 10:00:00", None, "b", "SUPPLIED"),
        ("I3", "V3", "PO_NULL", 0, "PASS", None, "2026-10-01 10:00:00", None, "b", "SUPPLIED"),
    ])
    assert o["PO_ZERO"]["rework_hours"] == Decimal("0.00") and o["PO_ZERO"]["first_pass_flag"] == 1      # confirmed zero
    assert o["PO_POS"]["rework_hours"] == Decimal("1.50") and o["PO_POS"]["first_pass_flag"] == 0         # confirmed rework
    assert o["PO_NULL"]["rework_hours"] is None                                                           # unknown stays unknown
    assert o["PO_NULL"]["first_pass_flag"] is None                                                         # ... so first pass is unknown, not 1


def test_unknown_rework_in_one_of_several_inspections_and_first_pass_edge_cases(spark):
    o = agg(spark, [
        ("A1", "V1", "PO_A", 0, "PASS", Decimal("0"), "2026-10-01 10:00:00", None, "b", "SUPPLIED"),
        ("A2", "V1", "PO_A", 0, "PASS", None, "2026-10-02 10:00:00", None, "b", "SUPPLIED"),       # total unknown (not 0)
        ("B1", "V2", "PO_B", 1, "FAIL", None, "2026-10-01 10:00:00", "PAINT", "b", "SUPPLIED"),    # initial FAIL -> certain 0
        ("C1", "V3", "PO_C", 0, "PASS", Decimal("2"), "2026-10-01 10:00:00", None, "b", "SUPPLIED"),
        ("C2", "V3", "PO_C", 0, "PASS", None, "2026-10-02 10:00:00", None, "b", "SUPPLIED"),       # confirmed rework already > 0 -> certain 0
    ])
    assert o["PO_A"]["rework_hours"] is None and o["PO_A"]["first_pass_flag"] is None
    assert o["PO_B"]["rework_hours"] is None and o["PO_B"]["first_pass_flag"] == 0
    assert o["PO_C"]["rework_hours"] is None and o["PO_C"]["first_pass_flag"] == 0


def test_rework_hours_is_optional_in_inspection_contract_but_negative_is_rejected(spark):
    cols = ["inspection_id", "vin", "production_order_id", "defect_count", "inspection_outcome", "rework_hours"]
    good = dict(inspection_id="I1", vin="SYNTHCAR000000001", production_order_id="PO1", defect_count="0", inspection_outcome="PASS")
    r = lambda **o: set(validate_quality(standardize_source(bronze_df(spark, "quality_inspection", [{**good, **o}], cols), "quality_inspection")).collect()[0]["_reasons"])  # noqa: E731
    assert r(rework_hours=None) == set() and r(rework_hours="0") == set() and r(rework_hours="2.5") == set()
    assert "NEGATIVE_REWORK_HOURS" in r(rework_hours="-1")


def test_production_cdc_quality_fields_stay_mandatory_for_insert_update(spark):
    assert prod_r(spark) == set()                                                              # Day 2/3 style row is valid
    assert "INCOMPLETE_QUALITY_MEASURES" in prod_r(spark, rework_hours=None)                   # NULL rework never reaches Silver as 0
    assert "INCOMPLETE_QUALITY_MEASURES" in prod_r(spark, first_pass_flag=None)
    assert "FIRST_PASS_WITH_REWORK" in prod_r(spark, first_pass_flag="1", rework_hours="2")


# ================================================================== ISSUE 2: operation-aware DELETE validation
def test_production_delete_valid_key_only_and_full_image(spark):
    key_only = dict(operation="DELETE", plant_code=None, completion_date=None, units_produced=None, actual_hours=None, rework_hours=None,
                    defect_count=None, primary_defect_code=None, first_pass_flag=None)
    assert prod_r(spark, **key_only) == set()
    assert prod_r(spark, operation="DELETE") == set()                                         # full prior-value image (Day 2/3 style)
    assert prod_r(spark, operation="DELETE", units_produced="garbage") == set()               # unparseable NON-key image value does not block it
    assert "MISSING_PLANT_CODE" in prod_r(spark, operation="UPDATE", plant_code=None)         # ... normal rows are NOT weakened
    assert "INCOMPLETE_QUALITY_MEASURES" in prod_r(spark, operation="INSERT", defect_count=None)
    assert "INVALID_UNITS_PRODUCED" in prod_r(spark, operation="UPDATE", units_produced="garbage")


def test_production_delete_missing_key_version_or_bad_operation(spark):
    assert "MISSING_PRODUCTION_ORDER_ID" in prod_r(spark, operation="DELETE", production_order_id=None)
    assert "MISSING_VIN" in prod_r(spark, operation="DELETE", vin=None)                        # vin is part of the production key
    assert "INVALID_VIN_FORMAT" in prod_r(spark, operation="DELETE", vin="SHORT")
    assert "MISSING_CHANGE_TIMESTAMP" in prod_r(spark, operation="DELETE", change_timestamp=None)
    assert "INVALID_CHANGE_TIMESTAMP" in prod_r(spark, operation="DELETE", change_timestamp="yesterday")
    assert "INVALID_OPERATION" in prod_r(spark, operation="REMOVE")


def test_sales_delete_valid_key_only_and_full_image(spark):
    key_only = dict(operation="DELETE", vin=None, dealer_code=None, invoice_date=None, units_sold=None, gross_amount=None,
                    discount_amount=None, net_sales_amount=None, currency=None)
    assert sales_r(spark, **key_only) == set()                                                # key = invoice_id + line_no only
    assert sales_r(spark, operation="DELETE") == set()                                        # full image
    assert sales_r(spark, operation="DELETE", net_sales_amount="1") == set()                  # inconsistent prior amounts do not matter
    assert "MISSING_DEALER_CODE" in sales_r(spark, operation="UPDATE", dealer_code=None)      # normal rows are NOT weakened
    assert "MISSING_VIN" in sales_r(spark, operation="INSERT", vin=None)
    assert "NET_AMOUNT_MISMATCH" in sales_r(spark, operation="UPDATE", net_sales_amount="1")
    assert "INVALID_VIN_FORMAT" in sales_r(spark, operation="DELETE", vin="BAD")              # a supplied VIN must still be well-formed


def test_sales_delete_missing_key_version_or_bad_operation(spark):
    assert "MISSING_INVOICE_ID" in sales_r(spark, operation="DELETE", invoice_id=None)
    assert "MISSING_LINE_NO" in sales_r(spark, operation="DELETE", invoice_line_no=None)
    assert "INVALID_LINE_NO" in sales_r(spark, operation="DELETE", invoice_line_no="0")
    assert "MISSING_CHANGE_TIMESTAMP" in sales_r(spark, operation="DELETE", change_timestamp=None)
    assert "INVALID_OPERATION" in sales_r(spark, operation="PURGE")


def test_key_only_delete_tombstones_the_row_and_a_stale_delete_is_ignored(env, spark):
    cfg, store = env()
    apply = lambda ev: cdc.apply_events(ev, store.read("silver", "production_order"), cdc.PROD_KEYS, cdc.PROD_COLS, cdc.PROD_OVERLAY)  # noqa: E731
    ins = prod_events(spark, [dict(operation="INSERT", change_timestamp="2026-12-16 09:00:00", actual_hours="10")])
    new, _ = apply(ins)
    store.upsert("silver", "production_order", new, cdc.PROD_KEYS)
    stale_del = prod_events(spark, [dict(operation="DELETE", change_timestamp="2026-12-15 09:00:00", plant_code=None, actual_hours=None,
                                         rework_hours=None, defect_count=None, primary_defect_code=None, first_pass_flag=None,
                                         units_produced=None, completion_date=None)], )
    new2, st2 = apply(stale_del)
    assert st2["stale"] == 1 and new2.collect()[0]["is_deleted"] is False                      # older DELETE must not remove newer data
    key_del = prod_events(spark, [dict(operation="DELETE", change_timestamp="2026-12-17 09:00:00", plant_code=None, actual_hours=None,
                                       rework_hours=None, defect_count=None, primary_defect_code=None, first_pass_flag=None,
                                       units_produced=None, completion_date=None)])
    new3, st3 = apply(key_del)
    row = new3.collect()[0]
    assert st3["newly_deleted"] == 1 and row["is_deleted"] is True
    assert row["actual_hours"] == Decimal("10.00") and row["plant_code"] == "PL01"             # prior state retained in the tombstone


# ================================================================== ISSUE 3: timestamp precision / ordering
def test_fractional_seconds_are_accepted_and_preserved(spark):
    ev = prod_events(spark, [dict(change_timestamp="2026-12-17 09:00:00.100"), dict(change_timestamp="2026-12-17T09:00:00.800123")])
    rows = {r["_row_number"]: r for r in validate_production(ev).collect()}
    assert all(not r["_reasons"] for r in rows.values())
    assert rows[1]["_version"].startswith("2026-12-17 09:00:00.100000|") and rows[2]["_version"].startswith("2026-12-17 09:00:00.800123|")
    assert rows[1]["_version"] < rows[2]["_version"]                                           # lossless, sortable
    assert "INVALID_CHANGE_TIMESTAMP" in prod_r(spark, change_timestamp="2026-12-17 09:00:00.1234567")   # > microseconds: never silently truncated


def test_two_updates_within_the_same_second_are_ordered_not_conflicting(env, spark):
    ev = prod_events(spark, [dict(change_timestamp="2026-12-17 09:00:00.100", actual_hours="11"),
                             dict(change_timestamp="2026-12-17 09:00:00.800", actual_hours="12")])
    kept, dups, conflicts = dedup(validate_production(ev), cdc.PROD_KEYS, "change_timestamp")
    assert kept.count() == 2 and dups.count() == 0 and conflicts.count() == 0
    cfg, store = env()
    new, _ = cdc.apply_events(kept, None, cdc.PROD_KEYS, cdc.PROD_COLS, cdc.PROD_OVERLAY)
    assert new.collect()[0]["actual_hours"] == Decimal("12.00")                                # the later millisecond wins, regardless of file order
    new_r, _ = cdc.apply_events(prod_events(spark, [dict(change_timestamp="2026-12-17 09:00:00.800", actual_hours="12"),
                                                    dict(change_timestamp="2026-12-17 09:00:00.100", actual_hours="11")]),
                                None, cdc.PROD_KEYS, cdc.PROD_COLS, cdc.PROD_OVERLAY)
    assert new_r.collect()[0]["actual_hours"] == Decimal("12.00")


def test_identical_timestamps_with_different_content_are_a_conflict_but_exact_copies_are_duplicates(spark):
    same = prod_events(spark, [dict(actual_hours="11"), dict(actual_hours="12")])
    kept, dups, conflicts = dedup(validate_production(same), cdc.PROD_KEYS, "change_timestamp")
    assert kept.count() == 0 and conflicts.count() == 2                                        # no reliable order -> never guess a winner
    copy = prod_events(spark, [dict(actual_hours="11"), dict(actual_hours="11")])
    kept, dups, conflicts = dedup(validate_production(copy), cdc.PROD_KEYS, "change_timestamp")
    assert kept.count() == 1 and dups.count() == 1 and conflicts.count() == 0


def test_source_sequence_orders_events_with_identical_timestamps(spark):
    ev = prod_events(spark, [dict(actual_hours="11", change_sequence="7"), dict(actual_hours="12", change_sequence="9")])
    kept, dups, conflicts = dedup(validate_production(ev), cdc.PROD_KEYS, "change_timestamp")
    assert conflicts.count() == 0 and kept.count() == 2                                        # the sequence makes the order deterministic
    new, _ = cdc.apply_events(kept, None, cdc.PROD_KEYS, cdc.PROD_COLS, cdc.PROD_OVERLAY)
    assert new.collect()[0]["actual_hours"] == Decimal("12.00")
    assert "NEGATIVE_CHANGE_SEQUENCE" in prod_r(spark, change_sequence="-1")
    nos = prod_events(spark, [dict()]).collect()[0]
    assert nos["change_sequence"] is None and "|" + "0" * 20 + "|" in nos["_version"]            # absent sequence is NOT invented


def test_stale_events_cannot_overwrite_newer_state_even_within_a_second(env, spark):
    cfg, store = env()
    new, _ = cdc.apply_events(prod_events(spark, [dict(change_timestamp="2026-12-17 09:00:00.800", actual_hours="12")]), None,
                              cdc.PROD_KEYS, cdc.PROD_COLS, cdc.PROD_OVERLAY)
    store.upsert("silver", "production_order", new, cdc.PROD_KEYS)
    older = prod_events(spark, [dict(change_timestamp="2026-12-17 09:00:00.100", actual_hours="99", _batch_id=None)])
    out, st = cdc.apply_events(older, store.read("silver", "production_order"), cdc.PROD_KEYS, cdc.PROD_COLS, cdc.PROD_OVERLAY)
    assert st["stale"] == 1 and out.collect()[0]["actual_hours"] == Decimal("12.00")
    snap = cdc.to_events(standardize_source(bronze_df(spark, "production_snapshot", [dict(production_order_id="PO1", vin="SYNTHCAR000000001",
                         plant_code="PL09", status="Completed", units_produced="1", actual_hours="1", actual_completion="2026-10-03T16:00:00")],
                         ["production_order_id", "vin", "plant_code", "status", "units_produced", "actual_hours", "actual_completion"]),
                         "production_snapshot"), "production_snapshot", cdc.PROD_KEYS, cdc.PROD_COLS)
    out2, st2 = cdc.apply_events(snap, store.read("silver", "production_order"), cdc.PROD_KEYS, cdc.PROD_COLS, cdc.PROD_OVERLAY)
    assert st2["stale"] == 1 and out2.collect()[0]["plant_code"] == "PL01"                      # a snapshot is the oldest possible version


@pytest.mark.slow
def test_day1_snapshot_then_day2_day3_changes_respect_version_order(pipeline_run):
    store = pipeline_run["store"]
    po = {r["production_order_id"]: r for r in store.read("silver", "production_order").collect()}
    snap_versions = [r["_version"] for r in po.values() if r["_source_name"] == "production_snapshot"]
    cdc_versions = [r["_version"] for r in po.values() if r["_source_name"] == "production_cdc"]
    assert snap_versions and cdc_versions
    assert all(v.startswith("0000-00-00 00:00:00.000000|") for v in snap_versions)             # untouched snapshot rows = oldest
    assert all(not v.startswith("0000") and len(v.split("|")) == 3 for v in cdc_versions)
    assert sum(1 for r in po.values() if r["is_deleted"]) == 1                                  # Day 3 delete
    log = store.read("silver", "production_event_log")
    assert log.filter(F.col("_version").startswith("0000-00-00")).count() == 20                  # all 20 Day-1 snapshot events retained (18 completed + 2 in progress)


# ================================================================== ISSUE 4: malformed CSV traceability
MALFORMED = {
    "vehicle_master.csv": "vin,model_code,variant,engine_type,fuel_type,model_year\n"
                          "SYNTHCAR000000001,SED01,Plus,1.5L I4,Petrol,2026\n"                 # 2 valid
                          "SYNTHCAR000000002,SED01,Plus,1.5L I4,Petrol,2026,EXTRA,FIELDS\n"    # 3 malformed: too many fields
                          "SYNTHCAR000000003,SED01,Plus\n"                                      # 4 missing fields
                          "SYNTHCAR000000004;SED01;Plus;1.5L I4;Petrol;2026\n"                  # 5 wrong delimiter
                          "SYNTHCAR000000005,SED01,Plus,1.5L I4,Petrol,not_a_year\n",           # 6 invalid numeric content
}


def test_malformed_csv_rows_remain_traceable_and_valid_rows_continue(env, spark):
    cfg, store = env({B1: MALFORMED})
    ingest_batch(spark, cfg, B1)
    s = bronze_to_silver(spark, cfg, store, B1)
    assert [r["vin"] for r in store.read("silver", "vehicle").collect()] == ["SYNTHCAR000000001"]       # valid row flows through
    q = {r["row_number"]: r for r in spark.read.parquet(cfg.layer_uri("quarantine", "vehicle_master", f"batch_id={B1}")).collect()}
    assert sorted(q) == [2, 3, 4, 5]                                                                     # nothing silently dropped
    for n in (2, 3, 4):
        assert "MALFORMED_ROW" in q[n]["reject_reasons"]
        assert q[n]["corrupt_record"] and q[n]["corrupt_record"].startswith("SYNTHCAR00000000" + str(n))     # original line preserved
    assert "SED01,Plus,1.5L I4,Petrol,2026,EXTRA,FIELDS" in q[2]["corrupt_record"]
    assert ";" in q[4]["corrupt_record"]
    assert "INVALID_MODEL_YEAR" in q[5]["reject_reasons"] and q[5]["corrupt_record"] is None             # parsed fine, just bad content
    assert all(r["batch_id"] == B1 and r["source_file"] == "vehicle_master.csv" and r["raw_record"] for r in q.values())   # raw_record kept
    sv = s["sources"]["vehicle_master"]
    assert (sv["records_read"], sv["records_valid"], sv["records_rejected"]) == (5, 1, 4)


def test_valid_rows_have_no_corrupt_record(env, spark):
    cfg, store = env({B1: {"vehicle_master.csv": MALFORMED["vehicle_master.csv"].split("\n")[0] + "\n" + MALFORMED["vehicle_master.csv"].split("\n")[1] + "\n"}})
    ingest_batch(spark, cfg, B1)
    bronze_to_silver(spark, cfg, store, B1)
    q = spark.read.parquet(cfg.layer_uri("quarantine", "vehicle_master", f"batch_id={B1}"))
    assert q.count() == 0 and "corrupt_record" in q.columns and store.read("silver", "vehicle").count() == 1


# ================================================================== ISSUE 5: provenance
def origins(spark, *vals):
    rows = [(f"I{i}", "V1", "PO1", 0, "PASS", Decimal("0"), "2026-10-01 10:00:00", None, "b", v) for i, v in enumerate(vals)]
    return agg(spark, rows)["PO1"]["_record_origin"]


def test_quality_provenance_supplied_synthetic_mixed_and_unknown(spark):
    assert origins(spark, "SUPPLIED", "SUPPLIED") == "SUPPLIED"
    assert origins(spark, "SYNTHETIC", "SYNTHETIC") == "SYNTHETIC"
    assert origins(spark, "SUPPLIED", "SYNTHETIC") == "MIXED"
    assert origins(spark, "SYNTHETIC", "SUPPLIED", "SYNTHETIC") == "MIXED"          # not lexicographic max
    assert origins(spark, None, None) == "UNKNOWN"                                     # missing metadata: documented default, not fabricated
    assert origins(spark, "SUPPLIED", None) == "MIXED"
    assert origins(spark, "SUPPLIED") == "SUPPLIED"


# ================================================================== ISSUE 6: quality -> production referential integrity
def _production(spark, store, *keys, deleted=False):
    df = spark.createDataFrame([(o, v, "PL01", deleted) for o, v in keys], "production_order_id string, vin string, plant_code string, is_deleted boolean")
    store.upsert("silver", "production_order", df, ["production_order_id", "vin"])


def _inspections(spark, store, *rows):
    df = spark.createDataFrame(rows, "inspection_id string, production_order_id string, vin string")
    store.upsert("silver", "quality_inspection", df, ["inspection_id"])


def test_quality_referential_matching_unmatched_late_arriving_empty_and_multiple(env, spark):
    cfg, store = env()
    assert referential_report(store)["quality_inspection_order_vin_not_in_production_order"] is None     # no quality dataset: safe
    _inspections(spark, store, ("I1", "PO1", "V1"), ("I2", "PO1", "V1"), ("I3", "PO2", "V2"))            # multiple inspections for PO1
    assert referential_report(store)["quality_inspection_order_vin_not_in_production_order"] == 2         # no production table at all
    _production(spark, store, ("PO1", "V1"))
    assert referential_report(store)["quality_inspection_order_vin_not_in_production_order"] == 1         # PO1/V1 matched (counted once), PO2/V2 not
    _production(spark, store, ("PO2", "VX"))                                                              # same order, different VIN = no match
    assert referential_report(store)["quality_inspection_order_vin_not_in_production_order"] == 1
    _production(spark, store, ("PO2", "V2"))                                                              # production record arrives late
    assert referential_report(store)["quality_inspection_order_vin_not_in_production_order"] == 0
    assert store.read("silver", "quality_inspection").count() == 3                                       # nothing was discarded meanwhile
    _production(spark, store, ("PO2", "V2"), deleted=True)                                               # tombstoned order no longer counts as present
    assert referential_report(store)["quality_inspection_order_vin_not_in_production_order"] == 1


def test_quality_referential_empty_inspection_dataset_is_zero(env, spark):
    cfg, store = env()
    _production(spark, store, ("PO1", "V1"))
    store.upsert("silver", "quality_inspection", spark.createDataFrame([], "inspection_id string, production_order_id string, vin string"), ["inspection_id"])
    assert referential_report(store)["quality_inspection_order_vin_not_in_production_order"] == 0


# ================================================================== ISSUE 7: quality audit statistics
QJSON = "\n".join(json.dumps(r) for r in [
    {"inspection_id": "Q1", "vin": "SYNTHCAR000000001", "production_order_id": "PO1", "defect_count": 0, "inspection_outcome": "PASS", "rework_hours": 0, "inspection_ts": "2026-10-03 10:00:00"},
    {"inspection_id": "Q2", "vin": "SYNTHCAR000000001", "production_order_id": "PO1", "defect_count": 1, "inspection_outcome": "FAIL", "rework_hours": 2.5, "inspection_ts": "2026-10-03 11:00:00", "defect_code": "PAINT"},
    {"inspection_id": "Q3", "vin": "SYNTHCAR000000002", "production_order_id": "PO2", "defect_count": 0, "inspection_outcome": "PASS", "inspection_ts": "2026-10-03 10:00:00"},
    {"inspection_id": "Q4", "vin": "SYNTHCAR000000003", "production_order_id": "PO3", "defect_count": -1, "inspection_outcome": "PASS"},    # invalid
]) + "\n"


def test_quality_audit_records_detail_and_aggregate_counts_and_rerun_is_stable(env, spark):
    cfg, store = env({B1: {"quality_inspection_1.json": QJSON}})
    ingest_batch(spark, cfg, B1)
    s = bronze_to_silver(spark, cfg, store, B1)
    st = Storage()
    by = {a["source_name"]: a for a in read_audit(cfg, st, B1) if a["layer"] == "silver"}
    d, a = by["quality_inspection"], by["quality_by_order"]
    assert (d["records_read"], d["records_valid"], d["records_rejected"], d["records_inserted"], d["records_updated"], d["records_unchanged"]) == (4, 3, 1, 3, 0, 0)
    assert a["records_inserted"] == 2 and a["records_updated"] == 0 and a["records_unchanged"] == 0 and a["records_deleted"] == 0   # 2 orders: PO1, PO2
    assert d["extra"]["quality_by_order"]["inserted"] == 2 and d["extra"]["quality_inspection"]["inserted"] == 3
    agg_rows = {r["production_order_id"]: r for r in store.read("silver", "quality_by_order").collect()}
    assert agg_rows["PO1"]["rework_hours"] == Decimal("2.50") and agg_rows["PO2"]["rework_hours"] is None and agg_rows["PO2"]["first_pass_flag"] is None
    assert s["sources"]["quality_inspection"]["records_inserted"] == 3
    s2 = bronze_to_silver(spark, cfg, store, B1)                                         # rerun the identical batch
    by2 = {x["source_name"]: x for x in read_audit(cfg, st, B1) if x["layer"] == "silver"}
    d2, a2 = by2["quality_inspection"], by2["quality_by_order"]
    assert (d2["records_inserted"], d2["records_updated"], d2["records_unchanged"]) == (0, 0, 3)
    assert (a2["records_inserted"], a2["records_updated"], a2["records_unchanged"]) == (0, 0, 2)
    assert store.read("silver", "quality_inspection").count() == 3 and store.read("silver", "quality_by_order").count() == 2
    assert s2["sources"]["quality_inspection"]["records_inserted"] == 0


# ================================================================== extra: decimal precision (never silently rounded)
def test_decimal_values_beyond_two_places_are_rejected_not_rounded(spark):
    assert prod_r(spark, actual_hours="15.30") == set() and prod_r(spark, actual_hours="15.300") == set() and prod_r(spark, actual_hours="15") == set()
    assert "INVALID_ACTUAL_HOURS" in prod_r(spark, actual_hours="15.345")
    assert "INVALID_ACTUAL_HOURS" in prod_r(spark, actual_hours="1e3")
    assert "INVALID_GROSS_AMOUNT" in sales_r(spark, gross_amount="1000.005")
