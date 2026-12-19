"""Gold dimensions (5): dim_date, dim_vehicle, dim_plant, dim_dealer, dim_defect."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, functions as F

from ..audit import AuditRecord, iso, utcnow, write_audit
from ..config import Config
from ..contracts import GOLD_KEYS, NO_DEFECT_CODE, NO_DEFECT_KEY, UNKNOWN_KEY
from ..storage import Storage
from ..table_store import KeyIntegrityError, TableStore, assert_unique_keys, prepare_incoming
from .keys import assign_surrogate_keys
from .provenance import aggregate_origin, combine_origins

UNCLASSIFIED = "UNCLASSIFIED"


def _etl(df: DataFrame, batch_id: str, origin_col: str | None = "_record_origin") -> DataFrame:
    origin = F.col(origin_col) if origin_col else F.lit("SYSTEM")
    return (df.withColumn("etl_batch_id", F.lit(batch_id)).withColumn("etl_loaded_at_utc", F.lit(iso(utcnow())))
            .withColumn("record_origin", origin))


def _touched(df: DataFrame | None, batch_id: str, full: bool) -> DataFrame | None:
    if df is None or full:
        return df
    return df.filter(F.col("_batch_id") == batch_id)


def _seed(spark: SparkSession, rows: list[tuple], schema: str) -> DataFrame:
    return spark.createDataFrame(rows, schema)


def build_dim_date(store: TableStore, batch_id: str, full: bool) -> DataFrame | None:
    cal = _touched(store.read("silver", "calendar"), batch_id, full)
    if cal is None:
        return None
    return _etl(cal.select(F.col("date_key").cast("long").alias("date_key"), "full_date", F.col("day").cast("int").alias("day"),
                           F.col("month").cast("int").alias("month"), F.col("quarter").cast("int").alias("quarter"),
                           F.col("year").cast("int").alias("year"), F.col("week").cast("int").alias("week"), "day_name", "_record_origin"), batch_id)


def build_dim_vehicle(store: TableStore, batch_id: str, full: bool) -> DataFrame | None:
    v, cat = store.read("silver", "vehicle"), store.read("silver", "model_catalog")
    if v is None:
        return None
    if cat is None:
        j = (v.withColumn("model_name", F.lit(None).cast("string")).withColumn("_cat_batch", F.lit(None).cast("string"))
             .withColumn("_cat_origin", F.lit(None).cast("string")))
    else:
        j = v.join(cat.select("model_code", "model_name", F.col("_batch_id").alias("_cat_batch"),
                              F.col("_record_origin").alias("_cat_origin")), "model_code", "left")
    if not full:
        j = j.filter((F.col("_batch_id") == batch_id) | (F.col("_cat_batch") == batch_id))
    return _etl(j.select("vin", "model_code", "model_name", "variant", "engine_type", "fuel_type",
                         F.col("model_year").cast("int").alias("model_year"),
                         combine_origins("_record_origin", "_cat_origin").alias("_record_origin")), batch_id)


def build_dim_plant(store: TableStore, batch_id: str, full: bool) -> DataFrame | None:
    p = _touched(store.read("silver", "plant_master"), batch_id, full)
    if p is None:
        return None
    return _etl(p.select("plant_code", "plant_name", "city", "state", "country", F.col("capacity").cast("int").alias("capacity"), "_record_origin"), batch_id)


def build_dim_dealer(store: TableStore, batch_id: str, full: bool) -> DataFrame | None:
    d = _touched(store.read("silver", "dealer_master"), batch_id, full)
    if d is None:
        return None
    return _etl(d.select("dealer_code", "dealer_name", "region", "city", "state", "_record_origin"), batch_id)


def build_dim_defect(store: TableStore, batch_id: str, full: bool) -> DataFrame | None:
    """Members are the defect codes actually observed + defect_master attributes when supplied.

    No category/severity is invented: without a defect master they are
    UNCLASSIFIED / UNKNOWN.
    """
    codes = []
    po = _touched(store.read("silver", "production_order"), batch_id, full)
    if po is not None:
        codes.append(po.filter(~F.col("is_deleted") & F.col("primary_defect_code").isNotNull())
                     .select(F.col("primary_defect_code").alias("defect_code"), "_record_origin"))
    qa = _touched(store.read("silver", "quality_by_order"), batch_id, full)
    if qa is not None:
        codes.append(qa.filter(F.col("primary_defect_code").isNotNull()).select(F.col("primary_defect_code").alias("defect_code"), "_record_origin"))
    dm = store.read("silver", "defect_master")
    dm_t = _touched(dm, batch_id, full)
    if dm_t is not None:
        codes.append(dm_t.select("defect_code", "_record_origin"))
    if not codes:
        return None
    cand = codes[0]
    for c in codes[1:]:
        cand = cand.unionByName(c)
    cand = cand.filter(F.col("defect_code") != NO_DEFECT_CODE).groupBy("defect_code").agg(aggregate_origin("_record_origin").alias("_record_origin"))
    if dm is not None:
        cand = cand.join(dm.select("defect_code", "defect_category", "severity", "defect_description"), "defect_code", "left")
    else:
        cand = (cand.withColumn("defect_category", F.lit(None).cast("string")).withColumn("severity", F.lit(None).cast("string"))
                .withColumn("defect_description", F.lit(None).cast("string")))
    cand = (cand.withColumn("defect_category", F.coalesce("defect_category", F.lit(UNCLASSIFIED)))
            .withColumn("severity", F.coalesce("severity", F.lit("UNKNOWN")))
            .withColumn("defect_description", F.coalesce("defect_description", F.lit("Code observed in source; no defect master supplied"))))
    return _etl(cand, batch_id)


SPECIAL_MEMBERS = {
    "dim_date": ([(UNKNOWN_KEY, None, None, None, None, None, None, "UNKNOWN")],
                 "date_key long, full_date date, day int, month int, quarter int, year int, week int, day_name string"),
    "dim_vehicle": ([(UNKNOWN_KEY, "UNKNOWN", "UNKNOWN", "Unknown", "Unknown", "Unknown", "Unknown", None)],
                    "vehicle_key long, vin string, model_code string, model_name string, variant string, engine_type string, fuel_type string, model_year int"),
    "dim_plant": ([(UNKNOWN_KEY, "UNKNOWN", "Unknown", None, None, None, None)],
                  "plant_key long, plant_code string, plant_name string, city string, state string, country string, capacity int"),
    "dim_dealer": ([(UNKNOWN_KEY, "UNKNOWN", "Unknown", "Unknown", None, None)],
                   "dealer_key long, dealer_code string, dealer_name string, region string, city string, state string"),
    "dim_defect": ([(UNKNOWN_KEY, "UNKNOWN", "UNKNOWN", "UNKNOWN", "Unknown or not inspected"),
                    (NO_DEFECT_KEY, NO_DEFECT_CODE, "No Defect", "None", "No defect found at inspection")],
                   "defect_key long, defect_code string, defect_category string, severity string, defect_description string"),
}
KEY_COL = {"dim_date": "date_key", "dim_vehicle": "vehicle_key", "dim_plant": "plant_key", "dim_dealer": "dealer_key", "dim_defect": "defect_key"}
BUILDERS = {"dim_date": build_dim_date, "dim_vehicle": build_dim_vehicle, "dim_plant": build_dim_plant,
            "dim_dealer": build_dim_dealer, "dim_defect": build_dim_defect}


def _repair_special_members(spark: SparkSession, store: TableStore, name: str, batch_id: str, key_col: str, keys: list[str]) -> int:
    """Self-healing: every run guarantees EXACTLY ONE member per reserved key (-1 UNKNOWN everywhere,
    0 NO_DEFECT in dim_defect).  Missing members are restored with their reserved key; other keys are untouched.
    A duplicated reserved key is a corrupted dimension and fails loudly."""
    rows, schema = SPECIAL_MEMBERS[name]
    existing = store.read("gold", name)
    seed = _etl(_seed(spark, rows, schema), batch_id, None)
    reserved = [r[0] for r in rows]
    if existing is None:
        store.upsert("gold", name, seed, keys)
        return len(reserved)
    cnt = {r[key_col]: r["n"] for r in existing.filter(F.col(key_col).isin(reserved)).groupBy(key_col).agg(F.count("*").alias("n")).collect()}
    dup = [k for k, n in cnt.items() if n > 1]
    if dup:
        raise KeyIntegrityError(f"{name}: reserved surrogate key(s) {dup} occur more than once - dimension is corrupted")
    missing = [k for k in reserved if k not in cnt]
    if missing:
        store.upsert("gold", name, seed.filter(F.col(key_col).isin(missing)), keys)
    return len(missing)


def load_dimension(spark: SparkSession, cfg: Config, store: TableStore, st: Storage, name: str, batch_id: str, full: bool) -> AuditRecord:
    started = utcnow()
    a = AuditRecord(batch_id, "gold", name, started_at_utc=iso(started))
    keys, key_col = GOLD_KEYS[name], KEY_COL[name]
    a.extra["special_members_restored"] = _repair_special_members(spark, store, name, batch_id, key_col, keys)
    existing = store.read("gold", name)
    cand = BUILDERS[name](store, batch_id, full)
    if cand is not None:
        cand = prepare_incoming(cand, keys, f"candidate {name}").drop("_row_hash")    # one row per business key, conflicts fail
        a.records_read = a.records_valid = cand.count()
        keyed = cand if name == "dim_date" else assign_surrogate_keys(cand, existing, keys, key_col)
        if full and existing is not None:
            # obsolete-member policy: members are NEVER removed (facts may still reference them, keys never churn)
            a.extra["obsolete_members_retained"] = existing.filter(F.col(key_col) > 0).join(cand.select(*keys), keys, "left_anti").count()
        res = store.upsert("gold", name, keyed, keys)          # (counted BEFORE the table files are swapped)
        a.records_inserted, a.records_updated, a.records_unchanged = res.inserted, res.updated, res.unchanged
    after = store.read("gold", name)
    assert_unique_keys(after, [key_col], f"{name} surrogate key")
    write_audit(cfg, st, a.finish("SUCCESS"))
    return a
