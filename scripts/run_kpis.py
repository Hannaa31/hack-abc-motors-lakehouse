"""Run the KPI SQL files against the local Gold tables and save results to audit/kpi_results/."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from abc_motors import kpi  # noqa: E402
from abc_motors.config import load_config  # noqa: E402
from abc_motors.spark_session import get_spark  # noqa: E402

root = sys.argv[1] if len(sys.argv) > 1 else None
cfg = load_config(root_uri=root)
spark = get_spark(cfg)
spark.sparkContext.setLogLevel("ERROR")
res = kpi.run_all(spark, cfg)
out = Path(cfg.layer_uri("audit", "kpi_results"))
out.mkdir(parents=True, exist_ok=True)
for name, rows in res.items():
    (out / f"{name}.json").write_text(json.dumps(rows, indent=2, default=str))
    print(f"{name}: {json.dumps(rows[:3], default=str)}")
