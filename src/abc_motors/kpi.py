"""Run the KPI SQL files (Athena dialect) against local Gold tables via Spark."""
from __future__ import annotations

import re
from pathlib import Path

from pyspark.sql import SparkSession

from .config import Config
from .contracts import GOLD_TABLES
from .table_store import make_store

KPI_DIR = Path(__file__).resolve().parents[2] / "sql" / "kpi"


def parse_blocks(sql_text: str) -> dict[str, str]:
    """Split a KPI file into {name: statement} using ``-- name:`` markers."""
    blocks: dict[str, str] = {}
    for m in re.finditer(r"--\s*name:\s*(\w+)\s*\n(.*?)(?=\n--\s*name:|\Z)", sql_text, flags=re.S):
        body = "\n".join(l for l in m.group(2).splitlines() if not l.strip().startswith("--")).strip().rstrip(";")
        blocks[m.group(1)] = body
    return blocks


def athena_to_spark(sql: str) -> str:
    """Translate the only Athena-specific construct we use (date_diff)."""
    return re.sub(r"date_diff\('day',\s*([\w.]+),\s*([\w.]+)\)", r"datediff(\2, \1)", sql)


def run_all(spark: SparkSession, cfg: Config, files: list[Path] | None = None) -> dict[str, list[dict]]:
    store = make_store(spark, cfg)
    for t in GOLD_TABLES:
        df = store.read("gold", t)
        if df is not None:
            df.createOrReplaceTempView(t)
    out: dict[str, list[dict]] = {}
    for f in files or sorted(KPI_DIR.glob("*.sql")):
        for name, stmt in parse_blocks(f.read_text()).items():
            out[name] = [r.asDict() for r in spark.sql(athena_to_spark(stmt)).collect()]
    return out
