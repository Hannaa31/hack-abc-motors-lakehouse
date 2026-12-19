"""Final production-hardening regression tests (config, storage, bronze, table store, gold, AWS scripts)."""
import json
import os
import stat
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from abc_motors import glue_entry
from abc_motors.bronze import ingest as bi
from abc_motors.bronze.completeness import check_batch_completeness
from abc_motors.bronze.ingest import ingest_batch, read_bronze, validate_csv_header
from abc_motors.config import Config, load_config, normalize_s3_uri, parse_s3_uri
from abc_motors.contracts import QUARANTINE_COLS
from abc_motors.errors import BatchIncompleteError, BronzeOperationalError, SourceDataError
from abc_motors.pipeline import run_batch
from abc_motors.storage import Storage
from abc_motors.table_store import KeyIntegrityError, assert_unique_keys, prepare_incoming, row_hash

REPO = Path(__file__).resolve().parents[1]
B1, B2 = "batch_20261220_001", "batch_20261221_001"
VEH = "vin,model_code,variant,engine_type,fuel_type,model_year\nSYNTHCAR000000001,SED01,Plus,1.5L I4,Petrol,2026\nSYNTHCAR000000002,SED01,Base,1.5L I4,Petrol,2026\n"


# ------------------------------------------------------------------ 2.1 config prefix boundary
@pytest.mark.parametrize("uri", ["s3://bkt/hack/automotive", "s3://bkt/hack/automotive/", "s3://bkt/hack/automotive/child", "s3://bkt/hack/automotive/a/b"])
def test_root_uri_accepts_exact_prefix_and_children(uri):
    cfg = Config(mode="aws", table_format="iceberg", root_uri=uri)
    cfg.validate()
    assert cfg.root_uri == normalize_s3_uri(uri) and not cfg.root_uri.endswith("/")


@pytest.mark.parametrize("uri", ["s3://bkt/hack/automotiveevil", "s3://bkt/hack/automotive-other", "s3://bkt/other/hack/automotive",
                                 "s3://bkt/hack/automotive/../x", "s3://bkt/hack/automotive//x", "s3:///hack/automotive", "s3://Bad_Bucket/hack/automotive",
                                 "s3://bkt/hack/automotive/x?y=1", "s3://bkt/hack\\automotive", "http://bkt/hack/automotive", "", "s3://bkt"])
def test_root_uri_rejects_boundary_and_malformed(uri):
    with pytest.raises(ValueError):
        Config(mode="aws", table_format="iceberg", root_uri=uri).validate()


def test_landing_uri_must_share_bucket_and_prefix():
    ok = Config(mode="aws", table_format="iceberg", root_uri="s3://bkt/hack/automotive", landing_uri="s3://bkt/hack/automotive/landing/")
    ok.validate()
    assert ok.landing_uri == "s3://bkt/hack/automotive/landing"
    for bad in ["s3://other/hack/automotive/landing", "s3://bkt/hack/automotiveevil/landing", "s3://bkt/landing", "s3://bkt/hack/automotive/../landing"]:
        with pytest.raises(ValueError):
            Config(mode="aws", table_format="iceberg", root_uri="s3://bkt/hack/automotive", landing_uri=bad).validate()


def test_parse_s3_uri():
    assert parse_s3_uri("s3://bkt/a/b") == ("bkt", "a/b")


# ------------------------------------------------------------------ 2.2 storage (mocked S3)
class _ClientError(Exception):
    def __init__(self, code, status):
        self.response = {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}


class _FakeS3:
    def __init__(self, head=None, pages=None):
        self.head, self.pages, self.calls = head, pages or [], 0

    def head_object(self, Bucket, Key):
        if isinstance(self.head, Exception):
            raise self.head
        return {}

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        outer = self

        class P:
            def paginate(self, **kw):
                assert kw["Delimiter"] == "/"
                outer.calls += 1
                return iter(outer.pages)
        return P()


def _st(fake):
    st = Storage()
    st._s3 = fake
    return st


@pytest.mark.parametrize("code,status", [("404", 404), ("NoSuchKey", 404), ("NotFound", 404)])
def test_exists_false_only_for_missing(code, status):
    assert _st(_FakeS3(head=_ClientError(code, status))).exists("s3://b/k") is False


@pytest.mark.parametrize("err", [_ClientError("AccessDenied", 403), _ClientError("SlowDown", 503), ConnectionError("net down")])
def test_exists_propagates_other_errors(err):
    with pytest.raises(type(err)):
        _st(_FakeS3(head=err)).exists("s3://b/k")


def test_exists_true_and_paginated_list_dirs():
    assert _st(_FakeS3(head=None)).exists("s3://b/k") is True
    pages = [{"CommonPrefixes": [{"Prefix": "p/batch_1/"}]}, {"CommonPrefixes": [{"Prefix": "p/batch_2/"}]}, {}]
    fake = _FakeS3(pages=pages)
    assert _st(fake).list_dirs("s3://b/p") == ["s3://b/p/batch_1", "s3://b/p/batch_2"] and fake.calls == 1


def test_local_storage_behaviour_preserved(tmp_path):
    (tmp_path / "d1").mkdir()
    (tmp_path / "f.txt").write_text("x")
    st = Storage()
    assert st.exists(str(tmp_path / "f.txt")) and not st.exists(str(tmp_path / "nope")) and st.list_dirs(str(tmp_path)) == [str(tmp_path / "d1")]


# ------------------------------------------------------------------ 2.3 / 2.5 / 2.6 bronze classification, duplicates, metrics
def _audit(cfg, batch, name):
    return json.loads(Path(cfg.layer_uri("audit", "pipeline_audit", f"batch_id={batch}", f"bronze__{name}.json")).read_text())


def test_invalid_json_is_data_error_corrupt_not_failure(env, spark):
    cfg, _ = env({B1: {"quality_inspection_1.json": '{"a": 1, "b": '}})
    e = ingest_batch(spark, cfg, B1)
    assert e[0].status == "CORRUPT" and e[0].error_class == "DATA_QUALITY"
    assert _audit(cfg, B1, "quality_inspection")["extra"]["error_class"] == "DATA_QUALITY"


def test_operational_failure_fails_stage_and_blocks_silver(env, spark, monkeypatch):
    cfg, store = env({B1: {"vehicle_master.csv": VEH}})
    monkeypatch.setattr(bi, "_write_version", lambda df, target: (_ for _ in ()).throw(PermissionError("AccessDenied writing parquet")))
    with pytest.raises(BronzeOperationalError):
        ingest_batch(spark, cfg, B1)
    man = bi.manifest_entries(cfg, B1)[0]
    assert man["status"] == "FAILED" and man["error_class"] == "INFRASTRUCTURE"
    a = _audit(cfg, B1, "vehicle_master")
    assert a["processing_status"] == "FAILED" and a["extra"]["error_class"] == "INFRASTRUCTURE"
    with pytest.raises(BronzeOperationalError):                       # pipeline stops before Silver
        run_batch(spark, cfg, B1, stages=("bronze", "silver"), strict_batch=False)
    assert not store.exists("silver", "vehicle")
    assert read_bronze(spark, cfg, "vehicle_master", B1) is None      # nothing half-written is visible


def test_s3_style_read_failure_is_operational(env, spark, monkeypatch):
    cfg, _ = env({B1: {"vehicle_master.csv": VEH}})
    monkeypatch.setattr(Storage, "sha256", lambda self, uri: (_ for _ in ()).throw(PermissionError("AccessDenied")))
    with pytest.raises(BronzeOperationalError):
        ingest_batch(spark, cfg, B1)


def test_malformed_csv_rows_preserved_without_failing_file(env, spark):
    cfg, _ = env({B1: {"vehicle_master.csv": VEH + "BAD,ROW\n"}})
    assert ingest_batch(spark, cfg, B1)[0].status == "SUCCESS"
    df = read_bronze(spark, cfg, "vehicle_master", B1)
    assert df.count() == 3 and df.filter("_corrupt_record is not null").count() == 1


def test_failed_forced_reingest_keeps_previous_valid_bronze(env, spark, monkeypatch):
    cfg, _ = env({B1: {"vehicle_master.csv": VEH}})
    ingest_batch(spark, cfg, B1)
    monkeypatch.setattr(bi, "_write_version", lambda df, target: (_ for _ in ()).throw(OSError("disk full")))
    with pytest.raises(BronzeOperationalError):
        ingest_batch(spark, cfg, B1, force=True)
    assert read_bronze(spark, cfg, "vehicle_master", B1).count() == 2          # old committed data intact and readable
    monkeypatch.undo()
    assert ingest_batch(spark, cfg, B1, force=True)[0].status == "SUCCESS"
    assert read_bronze(spark, cfg, "vehicle_master", B1).count() == 2


def test_incomplete_staging_files_are_never_read(env, spark):
    cfg, _ = env({B1: {"vehicle_master.csv": VEH}})
    ingest_batch(spark, cfg, B1)
    junk = Path(bi.bronze_path(cfg, "vehicle_master", B1)) / "file_sha=deadbeef0000" / "pub=crashed"
    junk.mkdir(parents=True)
    (junk / "part-0.parquet").write_bytes(b"not a parquet file")               # an uncommitted / crashed version
    assert read_bronze(spark, cfg, "vehicle_master", B1).count() == 2


def test_same_bytes_with_other_origin_is_flagged_not_relabelled(env, spark):
    cfg, _ = env({B1: {"vehicle_master.csv": VEH}})
    cfg.include_synthetic = True
    ingest_batch(spark, cfg, B1, origin="SUPPLIED")
    e = ingest_batch(spark, cfg, B1, origin="SYNTHETIC")
    assert e[0].status == "CORRUPT" and "record_origin" in e[0].message


def test_duplicate_audit_metrics_are_consistent(env, spark):
    cfg, _ = env({B1: {"vehicle_master.csv": VEH + "BAD,ROW\n"}})
    ingest_batch(spark, cfg, B1)
    a = _audit(cfg, B1, "vehicle_master")
    assert (a["records_read"], a["records_inserted"], a["records_rejected"], a["records_valid"], a["records_duplicated"]) == (3, 3, 1, 2, 0)
    ingest_batch(spark, cfg, B1)                                              # identical rerun: file skipped, rows known from the index
    a = _audit(cfg, B1, "vehicle_master")
    assert (a["records_read"], a["records_inserted"], a["records_duplicated"]) == (3, 0, 3) and a["extra"]["files_skipped_duplicate"] == 1
    assert a["records_valid"] + a["records_rejected"] <= a["records_read"]


# ------------------------------------------------------------------ 2.4 batch completeness
BASELINE_FILES = {"vehicle_master.csv": VEH, "model_catalog.csv": "model_code,model_name\nSED01,Sedan\n",
                  "plant_master.csv": "plant_code,plant_name,city,state,country,daily_capacity_units\nPL01,P,C,S,IN,1\n",
                  "dealer_master.csv": "dealer_code,dealer_name,region,city,state\nDL01,D,S,C,T\n",
                  "calendar.csv": "date_key,full_date,day,month,quarter,year,week,day_name\n20261101,2026-11-01,1,11,4,2026,44,Sun\n",
                  "production_orders_cdc.csv": "production_order_id,vin\nP1,SYNTHCAR000000001\n", "dealer_sales.csv": "invoice_id,line_no,vin\nI1,1,SYNTHCAR000000001\n"}


def test_batch_contract_missing_required_source_stops_before_silver(env, spark):
    files = {k: v for k, v in BASELINE_FILES.items() if k != "calendar.csv"}
    cfg, store = env({B1: files})
    ingest_batch(spark, cfg, B1)
    with pytest.raises(BatchIncompleteError, match="calendar"):
        check_batch_completeness(cfg, B1, "baseline")
    with pytest.raises(BatchIncompleteError):
        run_batch(spark, cfg, B1, stages=("bronze", "silver"))
    assert not store.exists("silver", "vehicle")                              # Silver never ran
    assert _audit_status(cfg, B1) == "FAILED_INCOMPLETE_BATCH"


def _audit_status(cfg, b):
    return json.loads(Path(cfg.layer_uri("audit", "pipeline_audit", f"batch_id={b}", "bronze__batch_completeness.json")).read_text())["processing_status"]


def test_batch_contract_empty_or_corrupt_required_file_fails_but_optional_absent_is_fine(env, spark):
    files = dict(BASELINE_FILES, **{"dealer_sales.csv": "invoice_id,line_no,vin\n"})      # header only = EMPTY
    cfg, _ = env({B1: files, B2: BASELINE_FILES})
    ingest_batch(spark, cfg, B1)
    with pytest.raises(BatchIncompleteError, match="sales_snapshot"):
        check_batch_completeness(cfg, B1)
    cfg2 = cfg
    ingest_batch(spark, cfg2, B2)
    rep = check_batch_completeness(cfg2, B2)
    assert rep["complete"] and rep["profile"] == "baseline" and set(rep["optional_absent"]) == {"quality_inspection", "defect_master"}


def test_incremental_profile_requires_cdc_pair(env, spark):
    cfg, _ = env({B1: {"production_orders_cdc.csv": "production_order_id,vin\nP1,V1\n"}})
    ingest_batch(spark, cfg, B1)
    with pytest.raises(BatchIncompleteError, match="sales_cdc"):
        check_batch_completeness(cfg, B1, "incremental")


def test_single_file_ingestion_stays_separable(env, spark):
    cfg, _ = env({B1: {"vehicle_master.csv": VEH}})
    assert ingest_batch(spark, cfg, B1)[0].status == "SUCCESS"                # no whole-batch validation inside ingest_batch


# ------------------------------------------------------------------ 2.7 JSON layouts
@pytest.mark.parametrize("name,payload", [
    ("array", '[{"id":"I1","n":1.5,"nest":{"a":1}},{"id":"I2","n":2}]'),
    ("jsonl", '{"id":"I1","n":1.5,"nest":{"a":1}}\n{"id":"I2","n":2}\n'),
    ("pretty", '{\n  "id": "I1",\n  "n": 1.5,\n  "nest": {"a": 1}\n}\n'),
])
def test_json_layouts_nested_and_raw_values_as_strings(env, spark, name, payload):
    cfg, _ = env({B1: {"quality_inspection_1.json": payload}})
    assert ingest_batch(spark, cfg, B1)[0].status == "SUCCESS"
    df = read_bronze(spark, cfg, "quality_inspection", B1)
    rows = {r["id"]: r for r in df.collect()}
    assert rows["I1"]["n"] == "1.5" and (name == "pretty" or rows["I2"]["n"] == "2") and json.loads(rows["I1"]["nest"]) == {"a": "1"}      # raw text preserved, nested kept as JSON
    assert dict(df.dtypes)["n"] == "string"


def test_json_float_tokens_are_numerically_preserved_not_textually(env, spark):
    """Documented limit: Spark's JSON reader normalises float tokens (1.50 -> 1.5); integers and text stay exact."""
    cfg, _ = env({B1: {"quality_inspection_1.json": '{"id":"007","n":1.50,"i":12345678901234567}'}})
    ingest_batch(spark, cfg, B1)
    r = read_bronze(spark, cfg, "quality_inspection", B1).first()
    assert r["id"] == "007" and r["i"] == "12345678901234567" and float(r["n"]) == 1.5


def test_json_layout_detection_and_override():
    assert bi.detect_json_layout(b'  [ {"a":1} ]') == "array"
    assert bi.detect_json_layout(b'{"a":1}\n{"a":2}\n') == "jsonl"
    assert bi.detect_json_layout(b'{\n "a": 1\n}') == "object"
    assert bi.detect_json_layout(b'{"a":1}', "object") == "object"


# ------------------------------------------------------------------ 2.8 CSV header validation
@pytest.mark.parametrize("hdr", [["vin", "", "x"], ["vin", " ", "x"], ["vin", "x", "x"], ["vin", "VIN", "x"], ["vin", " vin", "x"],
                                 ["vin", "_corrupt_record"], ["vin", "_batch_id"], ["vin", "_Row_Number"], ["vin", "_record_origin"], ["vin", "_source_file_sha256"]])
def test_bad_csv_headers_rejected(hdr):
    with pytest.raises(SourceDataError):
        validate_csv_header(hdr)


def test_good_header_unchanged():
    assert validate_csv_header(["vin", "model_code"]) == ["vin", "model_code"]


def test_bad_header_file_is_corrupt_data_error(env, spark):
    cfg, _ = env({B1: {"vehicle_master.csv": "vin,VIN,model_code\nA,B,C\n"}})
    e = ingest_batch(spark, cfg, B1)[0]
    assert e.status == "CORRUPT" and e.error_class == "DATA_QUALITY"


# ------------------------------------------------------------------ 2.9 row identity
def test_row_numbers_unique_ordered_ingestion_ordinal(env, spark):
    body = "".join(f"SYNTHCAR{i:09d},SED01,Plus,1.5L I4,Petrol,2026\n" for i in range(1, 501))
    cfg, _ = env({B1: {"vehicle_master.csv": "vin,model_code,variant,engine_type,fuel_type,model_year\n" + body}})
    ingest_batch(spark, cfg, B1)
    rows = read_bronze(spark, cfg, "vehicle_master", B1).orderBy("_row_number").collect()
    assert [r["_row_number"] for r in rows] == list(range(1, 501)) and rows[0]["vin"] == "SYNTHCAR000000001" and rows[-1]["vin"] == "SYNTHCAR000000500"
    assert "Window.orderBy(F.monotonically_increasing_id())" not in Path(bi.__file__).read_text().replace("\n", "")


# ------------------------------------------------------------------ 3 table store
def _kv(spark, rows):
    return spark.createDataFrame(rows, "k string, v string")


def test_prepare_incoming_collapses_exact_duplicates_and_is_deterministic(spark):
    out = prepare_incoming(_kv(spark, [("a", "1"), ("a", "1"), ("b", "2")]), ["k"], "t")
    assert sorted((r["k"], r["v"]) for r in out.collect()) == [("a", "1"), ("b", "2")]


def test_prepare_incoming_rejects_conflicts_and_null_keys_and_missing_cols(spark):
    with pytest.raises(KeyIntegrityError, match="conflicting"):
        prepare_incoming(_kv(spark, [("a", "1"), ("a", "2")]), ["k"], "t")
    with pytest.raises(KeyIntegrityError, match="NULL"):
        prepare_incoming(_kv(spark, [(None, "1")]), ["k"], "t")
    with pytest.raises(KeyIntegrityError, match="not in"):
        prepare_incoming(_kv(spark, [("a", "1")]), ["nope"], "t")


def test_authoritative_version_rule_resolves_conflict(spark):
    df = spark.createDataFrame([("a", "old", 1), ("a", "new", 2)], "k string, v string, ver int")
    assert prepare_incoming(df, ["k"], "t", version_cols=["ver"]).collect()[0]["v"] == "new"


def test_upsert_rejects_duplicate_keys_in_existing_target_and_is_idempotent(env, spark):
    _, store = env()
    store.overwrite("silver", "t", _kv(spark, [("a", "1"), ("a", "2")]))                  # corrupted target (no key check)
    with pytest.raises(KeyIntegrityError, match="existing"):
        store.upsert("silver", "t", _kv(spark, [("a", "1")]), ["k"])
    store.overwrite("silver", "t2", _kv(spark, [("a", "1")]), ["k"])
    r1 = store.upsert("silver", "t2", _kv(spark, [("a", "1"), ("b", "2"), ("b", "2")]), ["k"])
    r2 = store.upsert("silver", "t2", _kv(spark, [("a", "1"), ("b", "2")]), ["k"])
    assert (r1.inserted, r1.updated) == (1, 0) and (r2.inserted, r2.updated, r2.unchanged) == (0, 0, 2)
    assert store.read("silver", "t2").count() == 2


def test_parquet_swap_recovers_interrupted_replacement(env, spark):
    cfg, store = env()
    store.overwrite("silver", "t", _kv(spark, [("a", "1")]))
    path = store._path("silver", "t")
    os.rename(path, path + ".__old")                                                    # crash between the two renames, new copy incomplete
    os.makedirs(path + ".__new")
    assert store.exists("silver", "t") and store.read("silver", "t").count() == 1


# ------------------------------------------------------------------ 4 gold
from abc_motors.gold.build import silver_to_gold  # noqa: E402
from abc_motors.gold.dimensions import build_dim_defect, build_dim_vehicle, load_dimension  # noqa: E402
from abc_motors.gold.facts import load_fact_production  # noqa: E402
from abc_motors.gold.provenance import combine_origins, aggregate_origin  # noqa: E402

PO_SCHEMA = ("production_order_id string, vin string, plant_code string, status string, completion_date date, units_produced int, actual_hours decimal(10,2), "
             "rework_hours decimal(10,2), defect_count int, first_pass_flag int, primary_defect_code string, is_deleted boolean, _batch_id string, _record_origin string")


def _po(spark, rows):
    import datetime as d
    from decimal import Decimal
    full = [(a, b, c, e, d.date(2026, 11, 1) if e == "Completed" else None, 1, Decimal("1.00"), None, dc, None, code, deleted, B1, org) for a, b, c, e, dc, code, deleted, org in rows]
    return spark.createDataFrame([tuple(r) for r in full], PO_SCHEMA)


def test_provenance_four_outcomes(spark):
    df = spark.createDataFrame([("SUPPLIED", "SUPPLIED"), ("SYNTHETIC", "SYNTHETIC"), ("SUPPLIED", "SYNTHETIC"), ("SYNTHETIC", "SUPPLIED"),
                                (None, None), ("MIXED", "SUPPLIED"), ("SUPPLIED", None), ("SYNTHETIC", None)], "a string, b string")
    got = [r[0] for r in df.select(combine_origins("a", "b")).collect()]
    assert got == ["SUPPLIED", "SYNTHETIC", "MIXED", "MIXED", "UNKNOWN", "MIXED", "SUPPLIED", "SYNTHETIC"]
    g = spark.createDataFrame([("x", "SUPPLIED"), ("x", "SYNTHETIC"), ("y", "SYNTHETIC"), ("y", "SYNTHETIC")], "g string, o string").groupBy("g").agg(aggregate_origin("o").alias("o"))
    assert {r["g"]: r["o"] for r in g.collect()} == {"x": "MIXED", "y": "SYNTHETIC"}      # lexicographic MAX would say SYNTHETIC for x


def test_dim_defect_provenance_is_not_lexicographic_max(env, spark):
    _, store = env()
    store.overwrite("silver", "production_order", _po(spark, [("P1", "V1", "PL", "Completed", 1, "D1", False, "SUPPLIED"), ("P2", "V2", "PL", "Completed", 1, "D1", False, "SYNTHETIC"),
                                                             ("P3", "V3", "PL", "Completed", 1, "D2", False, "SYNTHETIC")]))
    r = {x["defect_code"]: x["_record_origin"] for x in build_dim_defect(store, B1, True).collect()}
    assert r == {"D1": "MIXED", "D2": "SYNTHETIC"}


def test_dim_vehicle_provenance_combines_master_and_catalog(env, spark):
    _, store = env()
    mk = lambda rows: spark.createDataFrame(rows, "vin string, model_code string, variant string, engine_type string, fuel_type string, model_year string, _batch_id string, _record_origin string")  # noqa: E731
    store.overwrite("silver", "vehicle", mk([("V1", "M1", "a", "b", "c", "2026", B1, "SUPPLIED"), ("V2", "M2", "a", "b", "c", "2026", B1, "SUPPLIED"),
                                             ("V3", "M3", "a", "b", "c", "2026", B1, "SYNTHETIC"), ("V4", "M9", "a", "b", "c", "2026", B1, "SYNTHETIC")]))
    store.overwrite("silver", "model_catalog", spark.createDataFrame([("M1", "n1", B1, "SUPPLIED"), ("M2", "n2", B1, "SYNTHETIC"), ("M3", "n3", B1, "SUPPLIED")],
                                                                     "model_code string, model_name string, _batch_id string, _record_origin string"))
    r = {x["vin"]: x["_record_origin"] for x in build_dim_vehicle(store, B1, True).collect()}
    assert r == {"V1": "SUPPLIED", "V2": "MIXED", "V3": "MIXED", "V4": "SYNTHETIC"}      # V4: no catalog row -> only the vehicle contributes


def _gold(env, spark):
    cfg, store = env()
    return cfg, store


def test_fact_production_provenance_and_per_fk_unknown_counts(env, spark):
    cfg, store = env()
    store.overwrite("silver", "production_order", _po(spark, [
        ("P1", "V1", "PL", "Completed", None, None, False, "SUPPLIED"),          # uninspected -> -1 defect key is EXPECTED
        ("P2", "V2", "PL", "Completed", 1, "DX", False, "SUPPLIED"),             # observed code with no dim member -> unresolved
        ("P3", "V3", "PL", "Completed", 0, "NONE", False, "SYNTHETIC")]))
    store.overwrite("silver", "quality_by_order", spark.createDataFrame(
        [("P3", "V3", 0, None, 1, "NONE", B1, "SUPPLIED")], "production_order_id string, vin string, defect_count int, rework_hours decimal(10,2), first_pass_flag int, primary_defect_code string, _batch_id string, _record_origin string"))
    for d in ("dim_vehicle", "dim_plant", "dim_defect", "dim_date"):
        load_dimension(spark, cfg, store, Storage(), d, B1, True)
    store.delete_keys("gold", "dim_defect", spark.createDataFrame([("DX",)], "defect_code string"), ["defect_code"])      # code observed but member missing
    a = load_fact_production(cfg, store, Storage(), B1, True)
    ex = a.extra
    assert ex["uninspected_defect_key_rows_expected"] == 1 and ex["unresolved_observed_defect_code_rows"] == 1
    assert ex["unknown_vehicle_key_rows"] == 3 and ex["unknown_plant_key_rows"] == 3 and ex["unknown_date_key_rows"] == 3
    assert "unknown_key_rows_in_batch" not in ex
    origins = {r["production_order_id"]: r["record_origin"] for r in store.read("gold", "fact_production").collect()}
    assert origins == {"P1": "SUPPLIED", "P2": "SUPPLIED", "P3": "MIXED"}


@pytest.mark.parametrize("dim,key,reserved", [("dim_date", "date_key", [-1]), ("dim_vehicle", "vehicle_key", [-1]), ("dim_plant", "plant_key", [-1]),
                                              ("dim_dealer", "dealer_key", [-1]), ("dim_defect", "defect_key", [-1, 0])])
def test_special_members_self_repair_without_changing_other_keys(env, spark, dim, key, reserved):
    cfg, store = env()
    st = Storage()
    load_dimension(spark, cfg, store, st, dim, B1, True)
    for r in reserved:
        before = store.read("gold", dim)
        store.delete_keys("gold", dim, before.filter(f"{key} = {r}").select(*[c for c in __import__("abc_motors.contracts", fromlist=["x"]).GOLD_KEYS[dim]]), __import__("abc_motors.contracts", fromlist=["x"]).GOLD_KEYS[dim])
        assert store.read("gold", dim).filter(f"{key} = {r}").count() == 0
    load_dimension(spark, cfg, store, st, dim, "batch_20261221_001", False)
    load_dimension(spark, cfg, store, st, dim, "batch_20261221_001", False)               # repeat: no duplicates
    after = store.read("gold", dim)
    for r in reserved:
        assert after.filter(f"{key} = {r}").count() == 1
    assert after.count() == len(reserved)


def test_dim_defect_no_defect_member_restored_with_key_zero_and_code_none(env, spark):
    cfg, store = env()
    load_dimension(spark, cfg, store, Storage(), "dim_defect", B1, True)
    rows = {r["defect_key"]: r["defect_code"] for r in store.read("gold", "dim_defect").collect()}
    assert rows == {-1: "UNKNOWN", 0: "NONE"}


def test_duplicate_dimension_business_key_fails_before_fact_fanout(env, spark):
    cfg, store = env()
    store.overwrite("silver", "production_order", _po(spark, [("P1", "V1", "PL", "Completed", 0, "NONE", False, "SUPPLIED")]))
    store.overwrite("gold", "dim_plant", spark.createDataFrame([(1, "PL"), (2, "PL")], "plant_key long, plant_code string"))
    with pytest.raises(KeyIntegrityError, match="plant_code"):
        load_fact_production(cfg, store, Storage(), B1, True)


def test_dimension_duplicate_reserved_key_is_a_loud_failure(env, spark):
    cfg, store = env()
    load_dimension(spark, cfg, store, Storage(), "dim_plant", B1, True)
    extra = spark.createDataFrame([(-1, "OTHER", "x", None, None, None, None, "b", "t", "SYNTHETIC")],
                                  "plant_key long, plant_code string, plant_name string, city string, state string, country string, capacity int, etl_batch_id string, etl_loaded_at_utc string, record_origin string")
    store.upsert("gold", "dim_plant", extra, ["plant_code"])
    with pytest.raises(KeyIntegrityError, match="reserved"):
        load_dimension(spark, cfg, store, Storage(), "dim_plant", B1, False)


def test_surrogate_keys_stay_stable_and_new_members_are_deterministic(env, spark):
    cfg, store = env()
    mk = lambda codes: spark.createDataFrame([(c, "n", "c", "s", "IN", 1, B1, "SUPPLIED") for c in codes], "plant_code string, plant_name string, city string, state string, country string, capacity string, _batch_id string, _record_origin string")  # noqa: E731
    store.overwrite("silver", "plant_master", mk(["PB", "PA"]))
    load_dimension(spark, cfg, store, Storage(), "dim_plant", B1, True)
    k1 = {r["plant_code"]: r["plant_key"] for r in store.read("gold", "dim_plant").collect()}
    assert (k1["PA"], k1["PB"], k1["UNKNOWN"]) == (1, 2, -1)
    store.overwrite("silver", "plant_master", mk(["PB", "PA", "PD", "PC"]))
    load_dimension(spark, cfg, store, Storage(), "dim_plant", B2, True)                  # full refresh keeps old keys
    k2 = {r["plant_code"]: r["plant_key"] for r in store.read("gold", "dim_plant").collect()}
    assert k2 == {**k1, "PC": 3, "PD": 4}
    store.overwrite("silver", "plant_master", mk(["PA"]))                                  # obsolete members are retained (policy)
    a = load_dimension(spark, cfg, store, Storage(), "dim_plant", "batch_20261222_001", True)
    assert {r["plant_code"] for r in store.read("gold", "dim_plant").collect()} == set(k2) and a.extra["obsolete_members_retained"] == 3


def test_full_refresh_removes_stale_fact_and_counts_from_old_vs_new(env, spark):
    cfg, store = env()
    st = Storage()
    store.overwrite("silver", "production_order", _po(spark, [("P1", "V1", "PL", "Completed", 0, "NONE", False, "SUPPLIED"),
                                                             ("P2", "V2", "PL", "Completed", 0, "NONE", False, "SUPPLIED")]))
    silver_to_gold(spark, cfg, store, B1)
    assert store.read("gold", "fact_production").count() == 2
    stale = store.read("gold", "fact_production").filter("production_order_id = 'P2'").withColumn("production_order_id", __import__("pyspark.sql.functions", fromlist=["x"]).lit("STALE"))
    store.upsert("gold", "fact_production", stale.drop("_row_hash"), ["production_order_id", "vin"])
    assert store.read("gold", "fact_production").count() == 3
    r = silver_to_gold(spark, cfg, store, B2, full_refresh=True)["tables"]["fact_production"]
    ids = {x["production_order_id"] for x in store.read("gold", "fact_production").collect()}
    assert ids == {"P1", "P2"} and (r["records_inserted"], r["records_updated"], r["records_deleted"], r["records_unchanged"]) == (0, 0, 1, 2)
    again = silver_to_gold(spark, cfg, store, B2, full_refresh=True)["tables"]["fact_production"]
    assert (again["records_inserted"], again["records_updated"], again["records_deleted"]) == (0, 0, 0)       # idempotent
    kept = {x["production_order_id"]: x["etl_batch_id"] for x in store.read("gold", "fact_production").collect()}
    assert kept == {"P1": B1, "P2": B1}                                                                        # unchanged rows keep load stamps


def test_full_refresh_excludes_tombstones_and_noncompleted(env, spark):
    cfg, store = env()
    store.overwrite("silver", "production_order", _po(spark, [("P1", "V1", "PL", "Completed", 0, "NONE", False, "SUPPLIED")]))
    silver_to_gold(spark, cfg, store, B1)
    store.overwrite("silver", "production_order", _po(spark, [("P1", "V1", "PL", "Completed", 0, "NONE", True, "SUPPLIED")]))     # now tombstoned
    r = silver_to_gold(spark, cfg, store, B2, full_refresh=True)["tables"]["fact_production"]
    assert store.read("gold", "fact_production").count() == 0 and r["records_deleted"] == 1


# ------------------------------------------------------------------ 5 AWS / deployment
def _fake_aws(tmp_path, body):
    d = tmp_path / "bin"
    d.mkdir(exist_ok=True)
    f = d / "aws"
    f.write_text("#!/usr/bin/env python3\n" + body)
    f.chmod(f.stat().st_mode | stat.S_IEXEC)
    return d


def _sh(cmd, env_extra, cwd=REPO):
    return subprocess.run(["bash"] + cmd, cwd=cwd, capture_output=True, text=True, env={**os.environ, **env_extra})


def test_shell_scripts_syntax():
    for s in ("deploy.sh", "build_package.sh", "smoke_test.sh"):
        r = subprocess.run(["bash", "-n", f"deployment/{s}"], cwd=REPO, capture_output=True, text=True)
        assert r.returncode == 0, r.stderr


def test_glue_job_scripts_compile():
    import py_compile
    for f in (REPO / "glue_jobs").glob("*.py"):
        py_compile.compile(str(f), doraise=True)


def test_deploy_job_args_are_valid_json_with_expected_path(tmp_path):
    log = tmp_path / "calls.json"
    bindir = _fake_aws(tmp_path, f'''import sys, json
a = sys.argv[1:]
open({str(log)!r}, "a").write(json.dumps(a) + "\\n")
if "get-job" in a: sys.exit(254)
''')
    r = _sh(["deployment/deploy.sh", "jobs"], {"PATH": f"{bindir}:{os.environ['PATH']}", "BUCKET": "my-bkt", "REGION": "xx-region-1", "GLUE_ROLE_ARN": "arn:aws:iam::0:role/r"})
    assert r.returncode == 0, r.stderr
    calls = [json.loads(x) for x in log.read_text().splitlines()]
    creates = [c for c in calls if "create-job" in c]
    assert len(creates) == 3
    args = json.loads(creates[0][creates[0].index("--default-arguments") + 1])
    assert args["--expected_path"] == "s3://my-bkt/hack/automotive/artifacts/glue/expected_reconciliation.json"
    assert args["--root_uri"] == "s3://my-bkt/hack/automotive" and args["--datalake-formats"] == "iceberg"


@pytest.mark.parametrize("stderr,rc,ok", [("An error occurred (AlreadyExistsException) when calling the CreateDatabase operation", 254, True),
                                          ("An error occurred (AccessDeniedException) when calling the CreateDatabase operation", 254, False),
                                          ("An error occurred (InvalidInputException): bad role", 254, False),
                                          ("Could not connect to the endpoint URL: bad region", 255, False)])
def test_deploy_only_known_already_exists_is_benign(tmp_path, stderr, rc, ok):
    bindir = _fake_aws(tmp_path, f"import sys\nsys.stderr.write({stderr!r})\nsys.exit({rc})\n")
    r = _sh(["deployment/deploy.sh", "workflow"], {"PATH": f"{bindir}:{os.environ['PATH']}", "BUCKET": "b", "REGION": "xx-region-1", "GLUE_ROLE_ARN": "arn:x/r"})
    assert (r.returncode == 0) is ok, r.stderr


def _smoke_env(tmp_path, athena_states, aws_extra=""):
    state = tmp_path / "state"
    state.write_text("0")
    bindir = _fake_aws(tmp_path, f'''import sys
a = sys.argv[1:]
st = {str(state)!r}
n = int(open(st).read())
if "get-workflow-run" in a: print("COMPLETED")
elif "start-query-execution" in a: print("q-1")
elif "get-query-execution" in a:
    states = {athena_states!r}
    if "StateChangeReason" in " ".join(a): print("boom: syntax error")
    else:
        print(states[min(n, len(states) - 1)]); open(st, "w").write(str(n + 1))
elif "get-query-results" in a: print("fact_production\\t19")
''')
    deploy = tmp_path / "deploy.sh"
    deploy.write_text('#!/usr/bin/env bash\necho "upload: x to s3://b/landing/x" \necho "{ not json }"\necho \'{"RunId": "wr_123"}\'\n')
    deploy.chmod(0o755)
    return {"PATH": f"{bindir}:{os.environ['PATH']}", "BUCKET": "b", "REGION": "xx-region-1", "AWS_BIN": str(bindir / "aws"), "DEPLOY_SH": str(deploy),
            "POLL_SECONDS": "0", "TIMEOUT_SECONDS": "5", "SMOKE_BATCHES": "batch_20261215_001"}


def test_smoke_test_parses_run_id_and_polls_athena_until_succeeded(tmp_path):
    r = _sh(["deployment/smoke_test.sh"], _smoke_env(tmp_path, ["QUEUED", "RUNNING", "SUCCEEDED"]))
    assert r.returncode == 0, r.stderr + r.stdout
    assert "fact_production" in r.stdout and "status: COMPLETED" in r.stdout


@pytest.mark.parametrize("final", ["FAILED", "CANCELLED"])
def test_smoke_test_fails_clearly_on_athena_failure(tmp_path, final):
    r = _sh(["deployment/smoke_test.sh"], _smoke_env(tmp_path, ["RUNNING", final]))
    assert r.returncode != 0 and f"ATHENA QUERY {final}" in r.stderr and "fact_production\t19" not in r.stdout     # no results fetched


def test_smoke_test_athena_timeout(tmp_path):
    env = _smoke_env(tmp_path, ["RUNNING"])
    env["TIMEOUT_SECONDS"] = "0"
    r = _sh(["deployment/smoke_test.sh"], env)
    assert r.returncode != 0 and "TIMEOUT" in r.stderr


def test_glue_package_is_clean_and_byte_identical(tmp_path):
    r = subprocess.run(["bash", "deployment/build_package.sh"], cwd=REPO, capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    z = zipfile.ZipFile(REPO / "artifacts" / "glue" / "abc_motors.zip")
    names = z.namelist()
    assert names and all(n.startswith("abc_motors/") and n.endswith(".py") for n in names)
    assert not [n for n in names if "__pycache__" in n or n.endswith((".pyc", ".pyo"))]
    for n in names:
        assert z.read(n) == (REPO / "src" / n).read_bytes()
    assert {p.relative_to(REPO / "src").as_posix() for p in (REPO / "src" / "abc_motors").rglob("*.py")} == set(names)


def test_expected_counts_loading(tmp_path):
    f = tmp_path / "e.json"
    f.write_text('{"batch_x": {"a": 1}}')
    assert glue_entry.load_expected_counts(str(f)) == {"batch_x": {"a": 1}}
    assert glue_entry.load_expected_counts(None) is None
    with pytest.raises(RuntimeError, match="cannot load expected"):
        glue_entry.load_expected_counts(str(tmp_path / "missing.json"))
    f.write_text("{not json")
    with pytest.raises(RuntimeError):
        glue_entry.load_expected_counts(str(f))


def test_athena_quarantine_ddl_matches_runtime_schema(spark):
    from abc_motors.silver.quarantine import build_quarantine
    df = spark.createDataFrame([("b", "vehicle_master", "f.csv", 1, "SUPPLIED", "{}", "raw,line", "SYNTHCAR000000001")],
                               "_batch_id string, _source_name string, _source_file string, _row_number long, _record_origin string, raw_record string, _corrupt_record string, vin string")
    q = build_quarantine(df, "vehicle_master", "INVALID", "x")
    runtime = [(f.name, f.dataType.simpleString()) for f in q.schema.fields]
    assert runtime == [(c, "bigint" if t == "bigint" else t) for c, t in QUARANTINE_COLS]
    sql = (REPO / "sql" / "athena" / "01_bronze_quarantine_audit_tables.sql").read_text()
    assert sql.count("`corrupt_record` string") == 11 and "`row_number` bigint" in sql
    gen = subprocess.run([sys.executable, "scripts/generate_athena_ddl.py"], cwd=REPO, capture_output=True, text=True)
    assert gen.returncode == 0 and (REPO / "sql" / "athena" / "01_bronze_quarantine_audit_tables.sql").read_text() == sql      # file is current


def test_keys_module_has_no_global_window():
    src = (REPO / "src" / "abc_motors" / "gold" / "keys.py").read_text()
    assert "Window" not in src and "zipWithIndex" in src
