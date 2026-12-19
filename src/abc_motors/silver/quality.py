"""Silver quality aggregation: inspection detail -> production-order/VIN grain.

Detailed inspections stay in ``silver.quality_inspection``.  The aggregate has
exactly ONE row per (production_order_id, vin), so joining it to production can
never multiply production measures.

Rules (transparent, only applied when the data supports them):
* defect_count = SUM over the order's inspections (mandatory in the inspection contract).
* rework_hours = SUM over the inspections, but NULL (= unknown) when ANY inspection did not
  report rework_hours.  Unknown is never converted into a confirmed 0 (rework_hours is OPTIONAL
  in the inspection contract, so a missing value is kept, not quarantined).
* first_pass_flag: 1 if the *initial* (earliest) inspection outcome is PASS and total rework is
  confirmed 0; 0 if the initial outcome is not PASS or confirmed rework is > 0; NULL when the
  initial inspection cannot be identified (several inspections without timestamps) or when
  rework is unknown and nothing else decides the outcome.
* _record_origin: SUPPLIED / SYNTHETIC when every inspection has that origin, MIXED when they
  differ, UNKNOWN when no origin metadata exists (never fabricated).
* primary_defect_code = defect_code with the highest summed defect_count
  (ties -> alphabetically first).  'NONE' when total defects = 0.  NULL when
  defects exist but no defect_code was supplied (no invented classification).
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window, functions as F

KEYS = ["production_order_id", "vin"]
MIXED_ORIGIN, UNKNOWN_ORIGIN = "MIXED", "UNKNOWN"


def aggregate_inspections(insp: DataFrame) -> DataFrame:
    base = insp.groupBy(*KEYS).agg(
        F.sum("defect_count").cast("long").alias("defect_count"),
        F.sum("rework_hours").cast("decimal(18,2)").alias("_rework_known"),
        F.sum(F.when(F.col("rework_hours").isNull(), 1).otherwise(0)).alias("_rework_unknown_n"),
        F.count("*").alias("inspection_count"),
        F.sum(F.when(F.col("inspection_ts").isNull(), 1).otherwise(0)).alias("_null_ts"),
        F.max("_batch_id").alias("_batch_id"),
        F.array_sort(F.collect_set(F.coalesce(F.col("_record_origin"), F.lit(UNKNOWN_ORIGIN)))).alias("_origins"),
    )
    w = Window.partitionBy(*KEYS).orderBy(F.col("inspection_ts").asc_nulls_last(), F.col("inspection_id"))
    first = (insp.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
             .select(*KEYS, F.col("inspection_outcome").alias("_first_outcome")))
    codes = (insp.filter(F.col("defect_code").isNotNull() & (F.col("defect_count") > 0))
             .groupBy(*KEYS, "defect_code").agg(F.sum("defect_count").alias("_dc")))
    wc = Window.partitionBy(*KEYS).orderBy(F.col("_dc").desc(), F.col("defect_code").asc())
    top = codes.withColumn("_r", F.row_number().over(wc)).filter("_r = 1").select(*KEYS, F.col("defect_code").alias("_top_code"))
    out = base.join(first, KEYS, "left").join(top, KEYS, "left")
    determinable = (F.col("inspection_count") == 1) | (F.col("_null_ts") == 0)
    rework_unknown = F.col("_rework_unknown_n") > 0
    rework = F.when(rework_unknown, F.lit(None).cast("decimal(18,2)")).otherwise(F.coalesce(F.col("_rework_known"), F.lit(0).cast("decimal(18,2)")))
    fp = (F.when(~determinable, F.lit(None).cast("int"))
          .when(F.col("_first_outcome") != "PASS", 0)                 # initial inspection did not pass: certain
          .when(F.coalesce(F.col("_rework_known"), F.lit(0)) > 0, 0)  # confirmed rework already > 0: certain
          .when(rework_unknown, F.lit(None).cast("int"))              # PASS but rework unknown: cannot say 1
          .otherwise(1))
    pdc = F.when(F.col("defect_count") == 0, F.lit("NONE")).otherwise(F.col("_top_code"))
    origin = F.when(F.size("_origins") == 1, F.col("_origins")[0]).otherwise(F.lit(MIXED_ORIGIN))
    return out.select(*KEYS, "defect_count", rework.alias("rework_hours"), "inspection_count",
                      fp.cast("int").alias("first_pass_flag"), pdc.alias("primary_defect_code"), "_batch_id", origin.alias("_record_origin"))
