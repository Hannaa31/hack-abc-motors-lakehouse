"""Silver step 4 - quarantine output (traceable to file, row and batch)."""
from __future__ import annotations

from pyspark.sql import DataFrame, functions as F

from ..audit import iso, utcnow
from ..config import Config
from ..contracts import SOURCES

REJECT_INVALID, REJECT_DUPLICATE, REJECT_CONFLICT = "INVALID", "DUPLICATE", "CONFLICT"


def build_quarantine(df: DataFrame, source: str, reject_type: str, reasons_override: str | None = None) -> DataFrame:
    keys = SOURCES[source]["keys"]
    nk = F.concat_ws("|", *[F.coalesce(F.col(k).cast("string"), F.lit("")) for k in keys])
    reasons = F.lit(reasons_override) if reasons_override else F.concat_ws(";", F.col("_reasons"))
    return df.select(
        F.col("_batch_id").alias("batch_id"), F.col("_source_name").alias("source_name"), F.col("_source_file").alias("source_file"),
        F.col("_row_number").alias("row_number"), F.col("_record_origin").alias("record_origin"),
        F.lit(reject_type).alias("reject_type"), reasons.alias("reject_reasons"), nk.alias("natural_key"),
        F.col("raw_record"),
        # original malformed CSV line exactly as read (NULL for well-formed rows); raw_record stays as the parsed-field JSON
        (F.col("_corrupt_record") if "_corrupt_record" in df.columns else F.lit(None).cast("string")).alias("corrupt_record"),
        F.lit(iso(utcnow())).alias("quarantined_at_utc"))


def write_quarantine(cfg: Config, source: str, batch_id: str, df: DataFrame) -> int:
    """Idempotent: the batch partition is overwritten on re-run."""
    n = df.count()
    path = cfg.layer_uri("quarantine", source, f"batch_id={batch_id}")
    df.coalesce(1).write.mode("overwrite").parquet(path)
    return n
