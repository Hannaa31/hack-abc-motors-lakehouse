import json
from pathlib import Path

from abc_motors.bronze.ingest import ingest_batch, read_bronze
from abc_motors.config import load_config
import pytest

B1 = "batch_20261220_001"
VEH = "vin,model_code,variant,engine_type,fuel_type,model_year\nSYNTHCAR000000001,SED01,Plus,1.5L I4,Petrol,2026\n synthcar000000002 ,SED01,Base,1.5L I4,Petrol,2026\n"


def _status(entries):
    return {e.source_file: e.status for e in entries}


def test_csv_ingestion_preserves_raw_values_and_metadata(env, spark):
    cfg, _ = env({B1: {"vehicle_master.csv": VEH}})
    entries = ingest_batch(spark, cfg, B1)
    assert _status(entries) == {"vehicle_master.csv": "SUCCESS"}
    df = read_bronze(spark, cfg, "vehicle_master", B1)
    rows = {r["vin"]: r for r in df.collect()}
    assert " synthcar000000002 " in rows          # NOT cleaned in bronze
    r = rows["SYNTHCAR000000001"]
    assert r["_batch_id"] == B1 and r["_source_file"] == "vehicle_master.csv" and r["_record_origin"] == "SUPPLIED"
    assert len(r["_source_file_sha256"]) == 64 and r["_ingested_at_utc"].endswith("Z")
    assert sorted(x["_row_number"] for x in rows.values()) == [1, 2]
    assert all(isinstance(v, str) or v is None for k, v in r.asDict().items() if k != "_row_number")   # raw = all strings


@pytest.mark.parametrize("payload", ['[{"inspection_id":"I1","vin":"SYNTHCAR000000001","defect_count":2,"nested":{"a":1}},{"inspection_id":"I2","vin":"SYNTHCAR000000002","defect_count":0}]',
                                     '{"inspection_id":"I1","vin":"SYNTHCAR000000001","defect_count":2}\n{"inspection_id":"I2","vin":"SYNTHCAR000000002","defect_count":0}\n'])
def test_json_ingestion_array_and_json_lines(env, spark, payload):
    cfg, _ = env({B1: {"quality_inspection_1.json": payload}})
    assert _status(ingest_batch(spark, cfg, B1)) == {"quality_inspection_1.json": "SUCCESS"}
    df = read_bronze(spark, cfg, "quality_inspection", B1)
    assert df.count() == 2 and dict(df.dtypes)["defect_count"] == "string"


def test_empty_and_header_only_files_are_recorded_not_ingested(env, spark):
    cfg, _ = env({B1: {"vehicle_master.csv": "", "dealer_master.csv": "dealer_code,dealer_name,region,city,state\n"}})
    st = _status(ingest_batch(spark, cfg, B1))
    assert st == {"vehicle_master.csv": "EMPTY", "dealer_master.csv": "EMPTY"}
    assert read_bronze(spark, cfg, "vehicle_master", B1) is None
    mf = Path(cfg.layer_uri("bronze", "_manifest", f"batch_id={B1}", "vehicle_master.csv.json"))
    assert json.loads(mf.read_text())["status"] == "EMPTY"


def test_corrupted_json_is_flagged_and_does_not_stop_the_batch(env, spark):
    cfg, _ = env({B1: {"quality_inspection_bad.json": "{not json at all", "vehicle_master.csv": VEH}})
    st = _status(ingest_batch(spark, cfg, B1))
    assert st["quality_inspection_bad.json"] == "CORRUPT" and st["vehicle_master.csv"] == "SUCCESS"


def test_malformed_csv_row_is_kept_and_flagged(env, spark):
    bad = VEH + "SYNTHCAR000000003,SED01,Plus\n"
    cfg, _ = env({B1: {"vehicle_master.csv": bad}})
    e = ingest_batch(spark, cfg, B1)[0]
    assert e.rows_read == 3 and e.rows_malformed == 1
    df = read_bronze(spark, cfg, "vehicle_master", B1)
    assert df.filter("_corrupt_record is not null").count() == 1


def test_duplicate_file_is_detected_across_batches_and_on_rerun(env, spark):
    """Same batch re-run -> skipped (idempotent).  Same bytes in a NEW batch -> that batch gets its own readable Bronze
    data, so Silver never depends on another batch's partition."""
    b2 = "batch_20261221_001"
    cfg, _ = env({B1: {"vehicle_master.csv": VEH}, b2: {"vehicle_master.csv": VEH}})
    assert _status(ingest_batch(spark, cfg, B1))["vehicle_master.csv"] == "SUCCESS"
    rerun = ingest_batch(spark, cfg, B1)
    assert _status(rerun)["vehicle_master.csv"] == "SKIPPED_DUPLICATE" and rerun[0].rows_skipped_duplicate == 2
    assert _status(ingest_batch(spark, cfg, b2))["vehicle_master.csv"] == "SUCCESS"               # own copy in its own batch
    assert read_bronze(spark, cfg, "vehicle_master", B1).count() == 2                            # no double load
    b2df = read_bronze(spark, cfg, "vehicle_master", b2)
    assert b2df.count() == 2 and {r["_batch_id"] for r in b2df.collect()} == {b2}
    assert len({r["_source_file_sha256"] for r in b2df.collect()}) == 1                          # hash lineage preserved
    forced = ingest_batch(spark, cfg, B1, force=True)
    assert forced[0].status == "SUCCESS" and read_bronze(spark, cfg, "vehicle_master", B1).count() == 2  # force replaces, no dupes


def test_unmapped_file_and_bad_batch_id(env, spark):
    cfg, _ = env({B1: {"mystery.csv": "a,b\n1,2\n"}})
    assert _status(ingest_batch(spark, cfg, B1)) == {"mystery.csv": "UNMAPPED"}
    with pytest.raises(ValueError):
        ingest_batch(spark, cfg, "2026-12-20")


def test_aws_config_enforces_hack_prefix():
    with pytest.raises(ValueError):
        load_config(mode="aws", root_uri="s3://bucket/other/prefix", table_format="iceberg")
    ok = load_config(mode="aws", root_uri="s3://bucket/hack/automotive", table_format="iceberg")
    assert ok.table_ident("gold", "dim_date") == "glue_catalog.hack_abc_motors_gold.dim_date"
    assert ok.layer_uri("silver", "vehicle") == "s3://bucket/hack/automotive/silver/vehicle"
