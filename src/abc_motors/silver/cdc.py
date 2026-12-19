"""Silver step 5 - apply change events to current-state tables.

Event ordering (``_version``) = change_timestamp (microsecond precision), then the
optional source ``change_sequence`` (when the source provides one), then batch id.
``_version`` is a FIXED-WIDTH encoding of that typed tuple, so string order equals
typed order (no precision is lost; no sequence is ever invented - NULL sorts as 0).  A snapshot
row has no change timestamp, so it is the oldest possible version: a re-delivered
snapshot can never override a later CDC change (we do not invent an ordering).

Per key the newest event wins; stale events (older than what is stored) are
ignored (counted); DELETE keeps the row as a tombstone (``is_deleted``) so late
older events cannot resurrect it and the history stays auditable.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import DecimalType, IntegerType, LongType, StringType, TimestampType, DateType, BooleanType

T = {"str": StringType(), "int": LongType(), "ts": TimestampType(), "date": DateType(), "dec": DecimalType(18, 2), "bool": BooleanType()}

PROD_COLS = {
    "plant_code": "str", "planned_start": "ts", "planned_completion": "ts", "actual_start": "ts", "actual_completion": "ts",
    "completion_date": "date", "status": "str", "units_produced": "int", "standard_hours": "dec", "actual_hours": "dec",
    "rework_hours": "dec", "defect_count": "int", "primary_defect_code": "str", "first_pass_flag": "int"}
PROD_KEYS = ["production_order_id", "vin"]
PROD_OVERLAY = {  # which source overwrites which columns (others are kept)
    "production_snapshot": ["plant_code", "planned_start", "planned_completion", "actual_start", "actual_completion",
                            "completion_date", "status", "units_produced", "standard_hours", "actual_hours"],
    "production_cdc": ["plant_code", "completion_date", "status", "units_produced", "actual_hours", "rework_hours",
                       "defect_count", "primary_defect_code", "first_pass_flag"],
}
SALES_COLS = {"vin": "str", "dealer_code": "str", "invoice_date": "date", "units_sold": "int", "gross_amount": "dec",
              "discount_amount": "dec", "net_sales_amount": "dec", "currency": "str"}
SALES_KEYS = ["invoice_id", "line_no"]
SALES_OVERLAY = {s: list(SALES_COLS) for s in ("sales_snapshot", "sales_cdc")}


def _ensure(df: DataFrame, cols: dict[str, str]) -> DataFrame:
    for c, k in cols.items():
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast(T[k]))
    return df


TS_FMT = "yyyy-MM-dd HH:mm:ss.SSSSSS"
NO_TS = "0000-00-00 00:00:00.000000"      # snapshot rows: oldest possible version


def version_expr(ts_col: str, seq_col: str | None, batch_col: str | None):
    """Fixed-width, lossless sortable version: <ts micro>|<seq 20 digits>|<batch>."""
    ts = F.coalesce(F.date_format(F.col(ts_col), TS_FMT), F.lit(NO_TS))
    seq = F.lpad(F.coalesce(F.col(seq_col).cast("string"), F.lit("0")), 20, "0") if seq_col else F.lit("0" * 20)
    parts = [ts, F.lit("|"), seq]
    if batch_col:
        parts += [F.lit("|"), F.col(batch_col)]
    return F.concat(*parts)


def to_events(df: DataFrame, source: str, keys: list[str], cols: dict[str, str]) -> DataFrame:
    """Unify snapshot/CDC rows into one event schema with ``_version``."""
    df = _ensure(df, {**cols, "change_timestamp": "ts", "operation": "str", "change_sequence": "int"})
    if source == "production_snapshot":
        df = df.withColumn("completion_date", F.to_date("actual_completion"))
    if source == "production_cdc":
        df = df.withColumn("status", F.when(F.col("operation") == "DELETE", F.col("status")).otherwise(F.lit("Completed")))
    df = df.withColumn("operation", F.coalesce(F.col("operation"), F.lit("SNAPSHOT")))
    return df.withColumn("_version", version_expr("change_timestamp", "change_sequence", "_batch_id"))


EVENT_META = ["_version", "_batch_id", "_source_name", "_source_file", "_record_origin", "_ingested_at_utc", "change_timestamp", "change_sequence", "operation"]


def event_log_df(events: DataFrame, keys: list[str], cols: dict[str, str]) -> DataFrame:
    return events.select(*keys, *cols.keys(), *EVENT_META, "_row_number")


def apply_events(events: DataFrame, current: DataFrame | None, keys: list[str], cols: dict[str, str],
                 overlay: dict[str, list[str]]) -> tuple[DataFrame, dict]:
    """Return (new_state_rows_for_touched_keys, stats). Caller upserts them."""
    w = Window.partitionBy(*keys).orderBy(F.col("_version").desc(), F.col("_row_number").desc())
    latest = events.withColumn("_rk", F.row_number().over(w)).filter("_rk = 1").drop("_rk").alias("e")

    state_cols = list(cols)
    if current is None:
        current = events.select(*keys, *state_cols).limit(0) \
            .withColumn("is_deleted", F.lit(False)).withColumn("_version", F.lit(None).cast("string")) \
            .withColumn("_batch_id", F.lit(None).cast("string")).withColumn("_source_name", F.lit(None).cast("string")) \
            .withColumn("_source_file", F.lit(None).cast("string")).withColumn("_record_origin", F.lit(None).cast("string")) \
            .withColumn("_ingested_at_utc", F.lit(None).cast("string")).withColumn("_operation", F.lit(None).cast("string")) \
            .withColumn("_change_timestamp", F.lit(None).cast("timestamp"))
    cur = current.select(*keys, *[F.col(c).alias(f"c_{c}") for c in state_cols],
                         F.col("is_deleted").alias("c_is_deleted"), F.col("_version").alias("c__version"),
                         F.col("_batch_id").alias("c__batch_id"), F.col("_source_name").alias("c__source_name"),
                         F.col("_source_file").alias("c__source_file"), F.col("_record_origin").alias("c__record_origin"),
                         F.col("_ingested_at_utc").alias("c__ingested_at_utc"), F.col("_operation").alias("c__operation"),
                         F.col("_change_timestamp").alias("c__change_timestamp"), F.lit(True).alias("_cur_exists")).alias("c")
    j = latest.join(cur, keys, "left")
    exists = F.coalesce(F.col("_cur_exists"), F.lit(False))
    apply_ = ~exists | (F.col("_version") >= F.col("c__version"))
    is_del = F.col("operation") == "DELETE"

    out_cols = []
    for c in state_cols:
        src_overlays = [s for s, cs in overlay.items() if c in cs]
        take_event = F.col("_source_name").isin(*src_overlays) if src_overlays else F.lit(False)
        out_cols.append(F.when(apply_ & ~is_del & take_event, F.col(f"e.{c}")).otherwise(F.col(f"c_{c}")).alias(c))
    new = j.select(
        *keys, *out_cols,
        F.when(apply_, is_del).otherwise(F.coalesce(F.col("c_is_deleted"), F.lit(False))).alias("is_deleted"),
        F.when(apply_, F.col("_version")).otherwise(F.col("c__version")).alias("_version"),
        F.when(apply_, F.col("_batch_id")).otherwise(F.col("c__batch_id")).alias("_batch_id"),
        F.when(apply_, F.col("_source_name")).otherwise(F.col("c__source_name")).alias("_source_name"),
        F.when(apply_, F.col("_source_file")).otherwise(F.col("c__source_file")).alias("_source_file"),
        F.when(apply_, F.col("_record_origin")).otherwise(F.col("c__record_origin")).alias("_record_origin"),
        F.when(apply_, F.col("_ingested_at_utc")).otherwise(F.col("c__ingested_at_utc")).alias("_ingested_at_utc"),
        F.when(apply_, F.col("operation")).otherwise(F.col("c__operation")).alias("_operation"),
        F.when(apply_, F.col("change_timestamp")).otherwise(F.col("c__change_timestamp")).alias("_change_timestamp"),
        apply_.alias("_applied"), (apply_ & is_del & exists & ~F.coalesce(F.col("c_is_deleted"), F.lit(False))).alias("_newly_deleted"),
        (apply_ & is_del & ~exists).alias("_unmatched_delete"),
    ).cache()
    stats = {
        "stale": new.filter(~F.col("_applied")).count(),
        "newly_deleted": new.filter("_newly_deleted").count(),
        "unmatched_delete": new.filter("_unmatched_delete").count(),
    }
    return new.drop("_applied", "_newly_deleted", "_unmatched_delete"), stats
