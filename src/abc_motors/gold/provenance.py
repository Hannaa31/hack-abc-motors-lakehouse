"""Provenance (record_origin) combination - never a lexicographic MAX().

Outcomes:  SUPPLIED  - every contributing source row was supplied
           SYNTHETIC - every contributing source row is synthetic test data
           MIXED     - supplied and synthetic (or an already MIXED) contribution
           UNKNOWN   - nothing contributed / only UNKNOWN markers
"""
from __future__ import annotations

from pyspark.sql import Column, functions as F

SUPPLIED, SYNTHETIC, MIXED, UNKNOWN = "SUPPLIED", "SYNTHETIC", "MIXED", "UNKNOWN"


def _decide(distinct: Column) -> Column:
    """``distinct`` = array of distinct non-null origin labels."""
    known = F.array_remove(distinct, UNKNOWN)
    has_unknown = F.size(known) < F.size(distinct)
    return (F.when(F.size(known) == 0, F.lit(UNKNOWN))
            .when((F.size(known) == 1) & (known[0] == SUPPLIED) & ~has_unknown, F.lit(SUPPLIED))
            .when((F.size(known) == 1) & (known[0] == SYNTHETIC) & ~has_unknown, F.lit(SYNTHETIC))
            .otherwise(F.lit(MIXED)))


def combine_origins(*cols: Column | str) -> Column:
    """Row-level: combine the origin of the source rows joined into one Gold row (NULL = that source is absent)."""
    cs = [F.col(c) if isinstance(c, str) else c for c in cols]
    return _decide(F.array_distinct(F.filter(F.array(*cs), lambda x: x.isNotNull())))


def aggregate_origin(col: Column | str) -> Column:
    """Group-level (use inside ``agg``): combine origins of all grouped rows."""
    c = F.col(col) if isinstance(col, str) else col
    return _decide(F.array_distinct(F.collect_set(c)))
