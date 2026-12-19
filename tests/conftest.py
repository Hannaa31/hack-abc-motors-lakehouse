"""Shared fixtures.  No AWS credentials or network needed."""
import json
import shutil
from pathlib import Path

import pytest

from abc_motors.config import load_config
from abc_motors.pipeline import run_batch
from abc_motors.spark_session import get_spark
from abc_motors.table_store import make_store

REPO = Path(__file__).resolve().parents[1]
SAMPLE = REPO / "sample_data" / "batches"
BATCHES = ["batch_20261215_001", "batch_20261216_001", "batch_20261217_001"]


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    cfg = load_config(root_uri=str(tmp_path_factory.mktemp("spark_boot")))
    s = get_spark(cfg, "abc-tests")
    s.sparkContext.setLogLevel("ERROR")
    yield s


def make_env(tmp_path: Path, spark, batches: dict[str, dict[str, str]] | None = None):
    """Fresh data root + landing folder; ``batches`` = {batch_id: {file_name: text}}."""
    root, landing = tmp_path / "root", tmp_path / "landing"
    landing.mkdir(parents=True)
    for bid, files in (batches or {}).items():
        (landing / bid).mkdir()
        for name, text in files.items():
            (landing / bid / name).write_text(text, encoding="utf-8")
    cfg = load_config(root_uri=str(root), landing_uri=str(landing))
    return cfg, make_store(spark, cfg)


@pytest.fixture()
def env(tmp_path, spark):
    return lambda batches=None: make_env(tmp_path, spark, batches)


@pytest.fixture(scope="session")
def pipeline_run(spark, tmp_path_factory):
    """Run the 3 supplied batches once (slow); keep dim keys seen after batch 1."""
    root = tmp_path_factory.mktemp("full_run")
    cfg = load_config(root_uri=str(root / "root"), landing_uri=str(SAMPLE))
    store = make_store(spark, cfg)
    expected = json.loads((REPO / "sample_data" / "expected_reconciliation.json").read_text())
    results, keys_after_b1 = {}, None
    for b in BATCHES:
        results[b] = run_batch(spark, cfg, b, expected_counts=expected)
        if keys_after_b1 is None:
            keys_after_b1 = {r["vin"]: r["vehicle_key"] for r in store.read("gold", "dim_vehicle").collect()}
    return {"cfg": cfg, "store": store, "results": results, "vehicle_keys_b1": keys_after_b1, "expected": expected}
