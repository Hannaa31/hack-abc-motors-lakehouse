"""Stable surrogate keys.

Existing dimension members keep their key forever (the dimension table itself
is the persisted business-key -> surrogate-key map).  New members get
``max(existing positive key) + row_number()`` ordered by the business key, so a
re-run of the same batch allocates nothing new and the allocation is
deterministic.  Reserved keys: -1 = UNKNOWN member, 0 = No Defect (dim_defect).
"""
from __future__ import annotations

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import LongType


def assign_surrogate_keys(candidates: DataFrame, existing: DataFrame | None, bk: list[str], key_col: str) -> DataFrame:
    """Return ``candidates`` with ``key_col`` filled (existing key reused, new key allocated)."""
    if existing is None:
        known = candidates.withColumn(key_col, F.lit(None).cast("long")).limit(0)
        fresh, max_key = candidates, 0
    else:
        mapping = existing.select(*bk, F.col(key_col).alias("_k"))
        j = candidates.join(mapping, bk, "left")
        known = j.filter(F.col("_k").isNotNull()).withColumn(key_col, F.col("_k")).drop("_k")
        fresh = j.filter(F.col("_k").isNull()).drop("_k")
        row = existing.filter(F.col(key_col) > 0).agg(F.max(key_col).alias("m")).first()
        max_key = int(row["m"]) if row and row["m"] is not None else 0
    fresh = _allocate(fresh, bk, key_col, max_key)
    return known.unionByName(fresh) if existing is not None else fresh


def _allocate(fresh: DataFrame, bk: list[str], key_col: str, max_key: int) -> DataFrame:
    """max_key + 1.. in business-key order WITHOUT a single-partition window.

    A distributed range sort followed by ``zipWithIndex`` gives the same deterministic numbering as
    ``row_number() OVER (ORDER BY bk)`` but only the NEW members (a handful per batch) are numbered and no
    global window is needed.  Business keys are unique here, so the order is total.
    """
    schema = fresh.schema.add(key_col, LongType(), True)
    rdd = fresh.orderBy(*[F.col(c) for c in bk]).rdd.zipWithIndex().map(lambda ri: tuple(ri[0]) + (ri[1] + 1 + max_key,))
    return fresh.sparkSession.createDataFrame(rdd, schema)
