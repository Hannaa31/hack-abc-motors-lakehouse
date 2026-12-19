"""Silver -> Gold orchestration for one batch (dimensions first, then facts)."""
from __future__ import annotations

from pyspark.sql import SparkSession

from ..config import Config
from ..contracts import GOLD_TABLES
from ..logging_utils import get_logger
from ..storage import Storage
from ..table_store import TableStore
from .dimensions import BUILDERS, load_dimension
from .facts import load_fact_production, load_fact_sales

log = get_logger()
CHANGE_FIELDS = ("records_read", "records_valid", "records_inserted", "records_updated", "records_deleted", "records_unchanged")


def silver_to_gold(spark: SparkSession, cfg: Config, store: TableStore, batch_id: str, full_refresh: bool = False) -> dict:
    st = Storage()
    out: dict = {"batch_id": batch_id, "tables": {}}
    for dim in BUILDERS:  # dimensions before facts so keys exist
        log.info("gold: loading %s", dim)
        a = load_dimension(spark, cfg, store, st, dim, batch_id, full_refresh)
        out["tables"][dim] = {k: getattr(a, k) for k in CHANGE_FIELDS}
        spark.catalog.clearCache()
    for name, fn in (("fact_production", load_fact_production), ("fact_sales", load_fact_sales)):
        log.info("gold: loading %s", name)
        a = fn(cfg, store, st, batch_id, full_refresh)
        out["tables"][name] = {k: getattr(a, k) for k in CHANGE_FIELDS}
        out["tables"][name].update(a.extra)
        spark.catalog.clearCache()
    assert set(out["tables"]) == set(GOLD_TABLES), "Gold must contain exactly 5 dimensions + 2 facts"
    return out
