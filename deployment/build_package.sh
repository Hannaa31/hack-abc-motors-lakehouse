#!/usr/bin/env bash
# Build artifacts/glue/abc_motors.zip (the Python package) and copy the 3 Glue job scripts next to it.
# Only *.py source files of src/abc_motors go in: no __pycache__, .pyc/.pyo, data, credentials, venvs or dev artefacts.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="$ROOT/artifacts/glue"
mkdir -p "$OUT"
rm -f "$OUT/abc_motors.zip"
python3 - "$ROOT/src" "$OUT/abc_motors.zip" <<'PY'
import sys, zipfile, hashlib
from pathlib import Path
src, out = Path(sys.argv[1]), Path(sys.argv[2])
files = sorted(p for p in (src / "abc_motors").rglob("*.py") if "__pycache__" not in p.parts)
with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
    for p in files:
        z.write(p, p.relative_to(src).as_posix())           # root entry stays abc_motors/...
# verify: every source .py is byte-identical inside the zip and nothing else is packed
with zipfile.ZipFile(out) as z:
    names = set(z.namelist())
    expected = {p.relative_to(src).as_posix() for p in files}
    bad = [n for n in names if n.endswith((".pyc", ".pyo")) or "__pycache__" in n]
    if bad or names != expected:
        sys.exit(f"package contents wrong: unexpected={sorted(names - expected)} missing={sorted(expected - names)} bad={bad}")
    for p in files:
        if z.read(p.relative_to(src).as_posix()) != p.read_bytes():
            sys.exit(f"package differs from source: {p}")
print(f"package verified: {len(files)} .py files, byte-identical to src/abc_motors")
PY
cp "$ROOT"/glue_jobs/*.py "$OUT/"
cp "$ROOT/sample_data/expected_reconciliation.json" "$OUT/expected_reconciliation.json"
echo "Built:"; ls -l "$OUT"
