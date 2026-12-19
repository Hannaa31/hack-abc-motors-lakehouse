"""Spark session factory: local (plain Spark) or Glue (existing session)."""
from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

from .config import Config


def get_spark(cfg: Config, app_name: str = "abc-motors", existing: SparkSession | None = None) -> SparkSession:
    if existing is not None:
        existing.conf.set("spark.sql.ansi.enabled", "false")
        return existing
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    b = (SparkSession.builder.appName(app_name)
         .master("local[2]")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", str(cfg.spark_shuffle_partitions))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.ansi.enabled", "false")
         .config("spark.driver.memory", os.environ.get("ABC_SPARK_DRIVER_MEMORY", "3g"))
         .config("spark.sql.adaptive.enabled", "false")      # tiny local data: AQE only adds planning cost
         .config("spark.sql.debug.maxToStringFields", "200")
         .config("spark.sql.autoBroadcastJoinThreshold", "52428800")
         .config("spark.sql.parquet.compression.codec", "snappy")
         .config("spark.driver.bindAddress", "127.0.0.1"))
    return b.getOrCreate()


def iceberg_conf(catalog: str, warehouse_uri: str) -> dict[str, str]:
    """Spark confs for Iceberg + Glue Catalog (used by Glue job parameters)."""
    p = f"spark.sql.catalog.{catalog}"
    return {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        p: "org.apache.iceberg.spark.SparkCatalog",
        f"{p}.catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog",
        f"{p}.warehouse": warehouse_uri,
        f"{p}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    }
