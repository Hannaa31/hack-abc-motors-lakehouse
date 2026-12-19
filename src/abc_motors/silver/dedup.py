"""Silver step 3 - version-aware duplicate resolution (within one batch).

Rules
* Same key + same version + same content  -> exact duplicate: keep one, log the rest.
* Same key + same version + DIFFERENT content -> conflict: no reliable ordering
  exists, so *all* tied rows are quarantined (we never guess a winner).
* Same key + different versions -> legitimate updates: all kept (the CDC step
  later applies them in version order and the event log retains every one).
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window, functions as F

from ..contracts import META_COLS

NON_CONTENT = set(META_COLS) | {"raw_record", "_reasons", "_row_number"}


def dedup(df: DataFrame, keys: list[str], version_col: str | None = None) -> tuple[DataFrame, DataFrame, DataFrame]:
    content = [c for c in df.columns if c not in NON_CONTENT and not c.startswith("_")]
    h = F.sha2(F.concat_ws("\u241f", *[F.coalesce(F.col(f"`{c}`").cast("string"), F.lit("\u2400")) for c in content]), 256)
    if version_col:      # microsecond timestamp (+ optional source sequence): same ordering as the CDC step
        from .cdc import version_expr
        ver = version_expr(version_col, "change_sequence" if "change_sequence" in df.columns else None, None)
    else:
        ver = F.lit("")
    d = df.withColumn("_content_hash", h).withColumn("_ver", ver)
    w = Window.partitionBy(*keys, "_ver")
    d = (d.withColumn("_n_hash", F.size(F.collect_set("_content_hash").over(w)))
          .withColumn("_rn", F.row_number().over(w.orderBy("_row_number"))))
    conflicts = d.filter(F.col("_n_hash") > 1)
    kept = d.filter((F.col("_n_hash") == 1) & (F.col("_rn") == 1))
    dups = d.filter((F.col("_n_hash") == 1) & (F.col("_rn") > 1))
    drop = ["_n_hash", "_rn"]
    return kept.drop(*drop), dups.drop(*drop), conflicts.drop(*drop)
