#!/usr/bin/env bash
set -euo pipefail

ROOT="${RISK_PLATFORM_ROOT:-/opt/risk-platform}"
cd "${ROOT}"
mkdir -p "${ROOT}/.pip_deps"
if command -v python3 >/dev/null 2>&1; then
  PY=python3
else
  PY=python
fi
"${PY}" -m pip install --no-cache-dir -t "${ROOT}/.pip_deps" "pyyaml>=6.0"
export PYTHONPATH="${ROOT}/.pip_deps:${ROOT}"

SPARK_PKGS=$("${PY}" -c 'import yaml; from pathlib import Path; p=Path("configs/platform.yaml"); d=yaml.safe_load(p.read_text(encoding="utf-8")); pk=d["spark"]["packages"]; print(pk["kafka"]+","+pk["cassandra"])')

exec "${SPARK_HOME:-/opt/spark}/bin/spark-submit" \
  --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
  --deploy-mode client \
  --packages "${SPARK_PKGS}" \
  "${ROOT}/streaming/risk_pipeline.py"
