"""Gold facts (2): fact_production and fact_sales - incremental upsert/delete."""
from __future__ import annotations

from pyspark.sql import DataFrame, functions as F

from ..audit import AuditRecord, iso, utcnow, write_audit
from ..config import Config
from ..contracts import GOLD_KEYS, UNKNOWN_KEY
from ..storage import Storage
from ..table_store import HASH_COL, TableStore, assert_unique_keys, row_hash
from .dimensions import _etl
from .provenance import combine_origins


def _date_key(col: str, dim_date: DataFrame | None, out: str = "date_key") -> tuple[DataFrame | None, F.Column]:
    nat = F.date_format(F.col(col), "yyyyMMdd").cast("long")
    return dim_date, nat


def _resolve(df: DataFrame, dim: DataFrame | None, nat_col: str, dim_bk: str, dim_key: str, out_key: str) -> DataFrame:
    """Left-join a dimension; missing member -> UNKNOWN key (-1) (late-arriving reference).
    The dimension business key must be unique, otherwise the join would multiply fact rows."""
    if dim is None:
        return df.withColumn(out_key, F.lit(UNKNOWN_KEY).cast("long"))
    assert_unique_keys(dim, [dim_bk], f"dimension for {out_key} (business key {dim_bk})")
    m = dim.select(F.col(dim_bk).alias(nat_col), F.col(dim_key).alias(out_key))
    return df.join(F.broadcast(m), nat_col, "left").withColumn(out_key, F.coalesce(F.col(out_key), F.lit(UNKNOWN_KEY)).cast("long"))


def _resolve_date(df: DataFrame, dim_date: DataFrame | None, date_col: str) -> DataFrame:
    df = df.withColumn("_dk_nat", F.date_format(F.col(date_col), "yyyyMMdd").cast("long"))
    if dim_date is None:
        return df.withColumn("date_key", F.lit(UNKNOWN_KEY).cast("long")).drop("_dk_nat")
    assert_unique_keys(dim_date, ["date_key"], "dim_date (business key date_key)")
    m = dim_date.select(F.col("date_key").alias("_dk_nat"), F.col("date_key").alias("_dk_found"))
    return (df.join(F.broadcast(m), "_dk_nat", "left")
            .withColumn("date_key", F.coalesce(F.col("_dk_found"), F.lit(UNKNOWN_KEY)).cast("long")).drop("_dk_nat", "_dk_found"))


def _publish(store: TableStore, name: str, fact: DataFrame, removable: DataFrame, keys: list[str], full: bool, a: AuditRecord) -> None:
    """Incremental: upsert + delete tombstoned keys.  Full refresh: REPLACE the whole fact with the freshly built
    content (stale rows disappear); audit counts come from comparing the old and the new state."""
    if not full:
        res = store.upsert("gold", name, fact, keys)
        a.records_deleted = store.delete_keys("gold", name, removable.select(*keys), keys)
        a.records_inserted, a.records_updated, a.records_unchanged = res.inserted, res.updated, res.unchanged
        return
    new = row_hash(fact).cache()
    old = store.read("gold", name)
    if old is not None:
        old = old.cache()
        ins, upd, same = store.classify(old, new, keys)
        a.records_inserted, a.records_updated, a.records_unchanged = ins.count(), upd.count(), same.count()
        a.records_deleted = old.join(new.select(*keys), keys, "left_anti").count()
        prev = old.select(*keys, F.col(HASH_COL).alias("_o_hash"), F.col("etl_batch_id").alias("_o_b"), F.col("etl_loaded_at_utc").alias("_o_t"))
        same_row = F.col("_o_hash") == F.col(HASH_COL)
        new = (new.join(prev, keys, "left")                                   # unchanged rows keep their original load stamps
               .withColumn("etl_batch_id", F.when(same_row, F.col("_o_b")).otherwise(F.col("etl_batch_id")))
               .withColumn("etl_loaded_at_utc", F.when(same_row, F.col("_o_t")).otherwise(F.col("etl_loaded_at_utc")))
               .drop("_o_hash", "_o_b", "_o_t"))
    else:
        a.records_inserted = new.count()
    store.overwrite("gold", name, new, keys)                                  # failure-safe replace (see TableStore)
    a.extra["full_refresh"] = True


def _fk_metrics(fact: DataFrame, cols: dict[str, str]) -> dict:
    """Per-foreign-key UNKNOWN counts (one pass)."""
    aggs = [F.sum(F.when(F.col(c) == UNKNOWN_KEY, 1).otherwise(0)).alias(f"unknown_{n}_key_rows") for n, c in cols.items()]
    r = fact.agg(*aggs).first()
    return {k: int(r[k] or 0) for k in r.asDict()}


def load_fact_production(cfg: Config, store: TableStore, st: Storage, batch_id: str, full: bool) -> AuditRecord:
    started = utcnow()
    a = AuditRecord(batch_id, "gold", "fact_production", started_at_utc=iso(started))
    keys = GOLD_KEYS["fact_production"]
    po = store.read("silver", "production_order")
    if po is None:
        write_audit(cfg, st, a.finish("SUCCESS", "no silver production data"))
        return a
    gold = store.read("gold", "fact_production")
    qa = store.read("silver", "quality_by_order")
    cand = po if full else po.filter(F.col("_batch_id") == batch_id)
    if not full:
        if qa is not None:  # inspections arrived/changed -> re-derive their orders
            cand = cand.unionByName(po.join(qa.filter(F.col("_batch_id") == batch_id).select(*keys), keys, "left_semi"))
        if gold is not None:  # controlled back-fill of UNKNOWN keys
            unk = gold.filter((F.col("vehicle_key") == UNKNOWN_KEY) | (F.col("plant_key") == UNKNOWN_KEY)
                              | (F.col("date_key") == UNKNOWN_KEY) | ((F.col("defect_key") == UNKNOWN_KEY) & F.col("defect_count").isNotNull()))
            cand = cand.unionByName(po.join(unk.select(*keys), keys, "left_semi"))
        cand = cand.dropDuplicates(keys)
    cand = cand.cache()
    a.records_read = cand.count()
    removable = cand.filter(F.col("is_deleted") | (F.col("status") != "Completed") | F.col("completion_date").isNull())
    live = cand.filter(~F.col("is_deleted") & (F.col("status") == "Completed") & F.col("completion_date").isNotNull())
    a.records_valid = live.count()
    if qa is not None:
        q = qa.select(*keys, F.col("defect_count").alias("_q_dc"), F.col("rework_hours").alias("_q_rw"),
                      F.col("first_pass_flag").alias("_q_fp"), F.col("primary_defect_code").alias("_q_code"),
                      F.col("_record_origin").alias("_q_origin"))
        live = (live.join(q, keys, "left")
                .withColumn("defect_count", F.coalesce("defect_count", "_q_dc")).withColumn("rework_hours", F.coalesce("rework_hours", "_q_rw"))
                .withColumn("first_pass_flag", F.coalesce("first_pass_flag", "_q_fp"))
                .withColumn("primary_defect_code", F.coalesce("primary_defect_code", "_q_code"))
                .withColumn("_record_origin", combine_origins("_record_origin", "_q_origin"))     # SUPPLIED/SYNTHETIC/MIXED, never MAX()
                .drop("_q_dc", "_q_rw", "_q_fp", "_q_code", "_q_origin"))
    live = _resolve_date(live, store.read("gold", "dim_date"), "completion_date")
    live = _resolve(live, store.read("gold", "dim_vehicle"), "vin", "vin", "vehicle_key", "vehicle_key")
    live = _resolve(live, store.read("gold", "dim_plant"), "plant_code", "plant_code", "plant_key", "plant_key")
    live = _resolve(live, store.read("gold", "dim_defect"), "primary_defect_code", "defect_code", "defect_key", "defect_key")
    live = live.cache()
    # 4.4: an uninspected order (defect_count NULL) legitimately has defect_key -1; an OBSERVED code that did not
    # resolve to a dim_defect member is a real integrity problem and is reported separately.
    unk_def = F.col("defect_key") == UNKNOWN_KEY
    dm = live.agg(F.sum(F.when(unk_def & F.col("defect_count").isNull(), 1).otherwise(0)).alias("a"),
                  F.sum(F.when(unk_def & F.col("primary_defect_code").isNotNull(), 1).otherwise(0)).alias("b"),
                  F.sum(F.when(unk_def & F.col("defect_count").isNotNull() & F.col("primary_defect_code").isNull(), 1).otherwise(0)).alias("c")).first()
    fact = _etl(live.select(
        "date_key", "vehicle_key", "plant_key", "defect_key", "production_order_id", "vin",
        F.col("units_produced").cast("int").alias("units_produced"), F.col("actual_hours").cast("decimal(10,2)").alias("actual_hours"),
        F.col("rework_hours").cast("decimal(10,2)").alias("rework_hours"), F.col("defect_count").cast("int").alias("defect_count"),
        F.col("first_pass_flag").cast("int").alias("first_pass_flag"), "_record_origin"), batch_id)
    _publish(store, "fact_production", fact, removable, keys, full, a)
    a.extra.update(_fk_metrics(fact, {"vehicle": "vehicle_key", "plant": "plant_key", "date": "date_key"}))
    a.extra.update({"uninspected_defect_key_rows_expected": int(dm["a"] or 0),
                    "unresolved_observed_defect_code_rows": int(dm["b"] or 0),
                    "inspected_without_defect_code_rows": int(dm["c"] or 0)})
    live.unpersist()
    cand.unpersist()
    write_audit(cfg, st, a.finish("SUCCESS"))
    return a


def load_fact_sales(cfg: Config, store: TableStore, st: Storage, batch_id: str, full: bool) -> AuditRecord:
    started = utcnow()
    a = AuditRecord(batch_id, "gold", "fact_sales", started_at_utc=iso(started))
    keys = GOLD_KEYS["fact_sales"]
    s = store.read("silver", "sales_invoice_line")
    if s is None:
        write_audit(cfg, st, a.finish("SUCCESS", "no silver sales data"))
        return a
    gold = store.read("gold", "fact_sales")
    cand = s if full else s.filter(F.col("_batch_id") == batch_id)
    if not full and gold is not None:
        unk = gold.filter((F.col("vehicle_key") == UNKNOWN_KEY) | (F.col("dealer_key") == UNKNOWN_KEY) | (F.col("date_key") == UNKNOWN_KEY))
        cand = cand.unionByName(s.join(unk.select(*keys), keys, "left_semi")).dropDuplicates(keys)
    cand = cand.cache()
    a.records_read = cand.count()
    removable = cand.filter(F.col("is_deleted"))   # cancelled invoices are never posted sales
    live = cand.filter(~F.col("is_deleted"))
    a.records_valid = live.count()
    live = _resolve_date(live, store.read("gold", "dim_date"), "invoice_date")
    live = _resolve(live, store.read("gold", "dim_vehicle"), "vin", "vin", "vehicle_key", "vehicle_key")
    live = _resolve(live, store.read("gold", "dim_dealer"), "dealer_code", "dealer_code", "dealer_key", "dealer_key")
    fact = _etl(live.select("date_key", "vehicle_key", "dealer_key", "invoice_id", "line_no", "vin",
                            F.col("units_sold").cast("int").alias("units_sold"), F.col("gross_amount").alias("gross_amount"),
                            F.col("discount_amount").alias("discount_amount"), F.col("net_sales_amount").alias("net_sales_amount"),
                            "currency", "_record_origin"), batch_id)
    _publish(store, "fact_sales", fact, removable, keys, full, a)
    a.extra.update(_fk_metrics(fact, {"vehicle": "vehicle_key", "dealer": "dealer_key", "date": "date_key"}))
    cand.unpersist()
    write_audit(cfg, st, a.finish("SUCCESS"))
    return a
