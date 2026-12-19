"""Table storage with idempotent upsert / delete.

* ``ParquetStore``  - local mode.  Plain Parquet folders, upsert implemented
  with Spark joins (rewrite-and-swap).
* ``IcebergStore``  - AWS mode.  Iceberg tables in the Glue Catalog, upsert
  implemented with ``MERGE INTO``.

Both share the same change classification (insert / update / unchanged) based
on a deterministic ``_row_hash`` so a re-run of the same data changes nothing.
"""
from __future__ import annotations

import os
import shutil
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from .config import Config
from .logging_utils import get_logger

log = get_logger()
HASH_COL = "_row_hash"


@dataclass
class UpsertResult:
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    deleted: int = 0

    def as_dict(self) -> dict:
        return self.__dict__.copy()


def row_hash(df: DataFrame, exclude_prefixes: tuple[str, ...] = ("_", "etl_")) -> DataFrame:
    """Add ``_row_hash`` over the business columns (audit/meta columns excluded)."""
    cols = [c for c in df.columns if not c.startswith(exclude_prefixes) and c != HASH_COL]
    parts = [F.coalesce(F.col(f"`{c}`").cast("string"), F.lit("\u2400")) for c in cols]
    return df.withColumn(HASH_COL, F.sha2(F.concat_ws("\u241f", *parts), 256))


class KeyIntegrityError(ValueError):
    """Null business keys, conflicting rows for one key, or duplicate keys in an existing table."""


def _key_sample(df: DataFrame, keys: list[str], n: int = 5) -> list[dict]:
    return [r.asDict() for r in df.select(*keys).limit(n).collect()]


def assert_unique_keys(df: DataFrame, keys: list[str], what: str) -> None:
    """Fail clearly when ``df`` holds more than one row per business key (e.g. an existing target table)."""
    dup = df.groupBy(*keys).count().filter("count > 1")
    if dup.limit(1).count():
        raise KeyIntegrityError(f"{what}: duplicate business keys {keys} - e.g. {_key_sample(dup, keys)}")


def prepare_incoming(df: DataFrame, keys: list[str], what: str, version_cols: list[str] | None = None) -> DataFrame:
    """Make ``df`` safe for a merge: exactly one row per business key, never an arbitrary choice.

    1. key columns exist and are non-null
    2. optional authoritative version rule (``version_cols``, higher wins) narrows each key to its newest rows
    3. rows that are identical in every business column collapse deterministically
    4. rows sharing a key but DIFFERING in content raise ``KeyIntegrityError``
    """
    missing = [k for k in keys if k not in df.columns]
    if missing:
        raise KeyIntegrityError(f"{what}: business key column(s) {missing} not in the incoming data")
    bad = df.filter(F.expr(" OR ".join(f"`{k}` IS NULL" for k in keys)))
    if bad.limit(1).count():
        raise KeyIntegrityError(f"{what}: {bad.count()} incoming row(s) with a NULL business key {keys}")
    if HASH_COL not in df.columns:
        df = row_hash(df)
    if version_cols:
        w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in version_cols])
        df = df.withColumn("_vrank", F.dense_rank().over(w)).filter("_vrank = 1").drop("_vrank")
    conflicts = (df.groupBy(*keys).agg(F.countDistinct(HASH_COL).alias("_n")).filter("_n > 1"))
    if conflicts.limit(1).count():
        raise KeyIntegrityError(f"{what}: conflicting rows share business key {keys} - e.g. {_key_sample(conflicts, keys)}; "
                                f"no authoritative version rule resolves them")
    order = [F.col(f"`{c}`").asc_nulls_last() for c in sorted(df.columns)]          # deterministic pick among exact duplicates
    w2 = Window.partitionBy(*keys).orderBy(*order)
    return df.withColumn("_dup_rn", F.row_number().over(w2)).filter("_dup_rn = 1").drop("_dup_rn")


def merge_sql(target: str, source_view: str, keys: list[str], with_delete: bool = False) -> str:
    """Build the Iceberg MERGE statement (pure function -> unit-testable)."""
    on = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)
    if with_delete:
        return f"MERGE INTO {target} t USING {source_view} s ON {on} WHEN MATCHED THEN DELETE"
    return (f"MERGE INTO {target} t USING {source_view} s ON {on} "
            f"WHEN MATCHED AND t.{HASH_COL} <> s.{HASH_COL} THEN UPDATE SET * "
            f"WHEN NOT MATCHED THEN INSERT *")


class TableStore:
    def __init__(self, spark: SparkSession, cfg: Config) -> None:
        self.spark, self.cfg = spark, cfg

    # --- to be provided by subclasses
    def exists(self, layer: str, table: str) -> bool: raise NotImplementedError
    def _read(self, layer: str, table: str) -> DataFrame: raise NotImplementedError
    def _write_all(self, layer: str, table: str, df: DataFrame) -> None: raise NotImplementedError
    def _apply_upsert(self, layer: str, table: str, changes: DataFrame, keys: list[str]) -> None: raise NotImplementedError
    def _apply_delete(self, layer: str, table: str, keys_df: DataFrame, keys: list[str]) -> None: raise NotImplementedError

    # --- public API
    def read(self, layer: str, table: str) -> DataFrame | None:
        return self._read(layer, table) if self.exists(layer, table) else None

    def overwrite(self, layer: str, table: str, df: DataFrame, keys: list[str] | None = None) -> None:
        """Replace the WHOLE table content.  With ``keys`` the new content is first checked for key integrity."""
        df = row_hash(df) if HASH_COL not in df.columns else df
        if keys:
            df = prepare_incoming(df, keys, f"overwrite {layer}.{table}")
        self._write_all(layer, table, df)

    def classify(self, existing: DataFrame | None, incoming: DataFrame, keys: list[str]):
        """Split incoming into (inserts, updates, unchanged) vs existing."""
        if existing is None:
            return incoming, incoming.limit(0), incoming.limit(0)
        ex = existing.select(*keys, F.col(HASH_COL).alias("_ex_hash"))
        j = incoming.join(ex, keys, "left")
        ins = j.filter(F.col("_ex_hash").isNull()).drop("_ex_hash")
        upd = j.filter(F.col("_ex_hash").isNotNull() & (F.col("_ex_hash") != F.col(HASH_COL))).drop("_ex_hash")
        same = j.filter(F.col("_ex_hash") == F.col(HASH_COL)).drop("_ex_hash")
        return ins, upd, same

    def upsert(self, layer: str, table: str, df: DataFrame, keys: list[str],
               version_cols: list[str] | None = None) -> UpsertResult:
        what = f"upsert {layer}.{table}"
        incoming = prepare_incoming(df, keys, what, version_cols).cache()
        existing = self.read(layer, table)
        if existing is not None:
            existing = existing.cache()
            assert_unique_keys(existing, keys, f"existing {layer}.{table}")      # a many-to-many merge/join is never allowed
        ins, upd, same = self.classify(existing, incoming, keys)
        res = UpsertResult(inserted=ins.count(), updated=upd.count(), unchanged=same.count())
        if res.inserted or res.updated or existing is None:
            self._apply_upsert(layer, table, incoming, keys)
        log.info("upsert %s.%s -> %s", layer, table, res.as_dict())
        incoming.unpersist()
        if existing is not None:
            existing.unpersist()
        return res

    def delete_keys(self, layer: str, table: str, keys_df: DataFrame, keys: list[str]) -> int:
        """Delete rows whose key is in ``keys_df``; returns rows actually deleted."""
        existing = self.read(layer, table)
        if existing is None:
            return 0
        kd = keys_df.select(*keys).dropDuplicates()
        n = existing.join(kd, keys, "left_semi").count()
        if n:
            self._apply_delete(layer, table, kd, keys)
        log.info("delete %s.%s -> %d rows", layer, table, n)
        return n


class ParquetStore(TableStore):
    def _path(self, layer: str, table: str) -> str:
        return self.cfg.table_uri(layer, table)

    def exists(self, layer: str, table: str) -> bool:
        p = self._path(layer, table)
        self._recover(p)
        return os.path.isdir(p) and any(f.endswith(".parquet") for f in os.listdir(p))

    @staticmethod
    def _recover(path: str) -> None:
        """Finish or roll back a swap that was interrupted between its two renames."""
        tmp, old = path + ".__new", path + ".__old"
        if os.path.isdir(path) or not os.path.isdir(old):
            return
        if os.path.isfile(os.path.join(tmp, "_SUCCESS")):
            os.rename(tmp, path)                  # new copy was fully written: complete the swap
        else:
            os.rename(old, path)                  # new copy incomplete: restore the previous table
        shutil.rmtree(old, ignore_errors=True)
        shutil.rmtree(tmp, ignore_errors=True)

    def _read(self, layer: str, table: str) -> DataFrame:
        return self.spark.read.parquet(self._path(layer, table))

    def _swap(self, layer: str, table: str, df: DataFrame) -> None:
        """Write df to a sibling folder, then replace the table folder."""
        path = self._path(layer, table)
        self._recover(path)
        tmp, old = path + ".__new", path + ".__old"
        shutil.rmtree(tmp, ignore_errors=True)
        df.coalesce(1).write.mode("overwrite").parquet(tmp)  # materialise before touching the source
        if not os.path.isfile(os.path.join(tmp, "_SUCCESS")):
            shutil.rmtree(tmp, ignore_errors=True)
            raise OSError(f"incomplete write of {tmp}; table {layer}.{table} left unchanged")
        if os.path.isdir(path):
            shutil.rmtree(old, ignore_errors=True)
            os.rename(path, old)
        try:
            os.rename(tmp, path)
        except OSError:
            if os.path.isdir(old) and not os.path.isdir(path):
                os.rename(old, path)              # roll back: the previous table stays valid
            raise
        shutil.rmtree(old, ignore_errors=True)

    def _write_all(self, layer: str, table: str, df: DataFrame) -> None:
        self._swap(layer, table, df)

    def _apply_upsert(self, layer: str, table: str, incoming: DataFrame, keys: list[str]) -> None:
        existing = self.read(layer, table)
        if existing is None:
            self._swap(layer, table, incoming)
            return
        ins, upd, _ = self.classify(existing, incoming, keys)
        changed = ins.unionByName(upd)
        keep = existing.join(changed.select(*keys), keys, "left_anti")  # untouched + unchanged rows keep old audit cols
        merged = keep.unionByName(changed, allowMissingColumns=True)
        self._swap(layer, table, merged)

    def _apply_delete(self, layer: str, table: str, keys_df: DataFrame, keys: list[str]) -> None:
        self._swap(layer, table, self.read(layer, table).join(keys_df, keys, "left_anti"))


class IcebergStore(TableStore):
    def _ident(self, layer: str, table: str) -> str:
        return self.cfg.table_ident(layer, table)

    def exists(self, layer: str, table: str) -> bool:
        return self.spark.catalog.tableExists(self._ident(layer, table))

    def _read(self, layer: str, table: str) -> DataFrame:
        return self.spark.table(self._ident(layer, table))

    def _create(self, layer: str, table: str, df: DataFrame) -> None:
        self.spark.sql(f"CREATE DATABASE IF NOT EXISTS {self.cfg.catalog_name}.{self.cfg.database(layer)}")
        (df.limit(0).writeTo(self._ident(layer, table)).using("iceberg")
         .tableProperty("location", self.cfg.table_uri(layer, table))
         .tableProperty("format-version", "2").create())

    def _write_all(self, layer: str, table: str, df: DataFrame) -> None:
        if not self.exists(layer, table):
            self._create(layer, table, df)
        df.writeTo(self._ident(layer, table)).overwrite(F.lit(True))

    def _apply_upsert(self, layer: str, table: str, incoming: DataFrame, keys: list[str]) -> None:
        if not self.exists(layer, table):
            self._create(layer, table, incoming)
        view = f"_src_{table}"
        incoming.createOrReplaceTempView(view)
        self.spark.sql(merge_sql(self._ident(layer, table), view, keys))

    def _apply_delete(self, layer: str, table: str, keys_df: DataFrame, keys: list[str]) -> None:
        view = f"_del_{table}"
        keys_df.createOrReplaceTempView(view)
        self.spark.sql(merge_sql(self._ident(layer, table), view, keys, with_delete=True))


def make_store(spark: SparkSession, cfg: Config) -> TableStore:
    return IcebergStore(spark, cfg) if cfg.table_format == "iceberg" else ParquetStore(spark, cfg)
