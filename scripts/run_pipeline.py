"""Run the pipeline locally.

    python scripts/run_pipeline.py --root /tmp/abc_run --all-sample
    python scripts/run_pipeline.py --batch batch_20261216_001 --stages bronze silver
"""
import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from abc_motors.config import load_config  # noqa: E402
from abc_motors.pipeline import run_batch  # noqa: E402
from abc_motors.spark_session import get_spark  # noqa: E402
from abc_motors.storage import Storage  # noqa: E402

SAMPLE_BATCHES = ["batch_20261215_001", "batch_20261216_001", "batch_20261217_001"]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=None)
    ap.add_argument("--root", default=None, help="data root (default: repo root = existing bronze/silver/gold folders)")
    ap.add_argument("--landing", default=None, help="folder that contains batch_* sub folders")
    ap.add_argument("--batch", action="append", help="batch id (repeatable)")
    ap.add_argument("--all-sample", action="store_true", help="run the 3 supplied sample batches in order")
    ap.add_argument("--stages", nargs="+", default=["bronze", "silver", "gold", "reconcile"])
    ap.add_argument("--force", action="store_true", help="re-ingest files even if already ingested")
    ap.add_argument("--full-refresh", action="store_true", help="gold: rebuild from all of silver")
    ap.add_argument("--no-strict-batch", action="store_true", help="skip the batch-source completeness contract (partial loads only)")
    ap.add_argument("--batch-profile", default=None, help="baseline | incremental (default: inferred from the files present)")
    ap.add_argument("--expected", default=str(ROOT / "sample_data" / "expected_reconciliation.json"))
    a = ap.parse_args()
    cfg = load_config(a.config, root_uri=a.root, landing_uri=a.landing)
    spark = get_spark(cfg)
    spark.sparkContext.setLogLevel("ERROR")
    batches = SAMPLE_BATCHES if a.all_sample else (a.batch or [])
    if not batches:
        ap.error("give --batch or --all-sample")
    exp = json.loads(Path(a.expected).read_text()) if a.expected and Path(a.expected).exists() else None
    for b in batches:
        r = run_batch(spark, cfg, b, tuple(a.stages), a.force, a.full_refresh, exp,
                      strict_batch=not a.no_strict_batch, batch_profile=a.batch_profile)
        print(json.dumps(r["stages"].get("reconcile", {}), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
