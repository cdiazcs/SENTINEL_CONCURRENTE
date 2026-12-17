#!/usr/bin/env bash
# Verificación de la Fase IX-A (dashboard) en Ubuntu. Uso: bash scripts/verify-dashboard.sh
# Los casos "skipped" (sin navegador o sin Java) son PENDING, no PASS.
set -uo pipefail
cd "$(dirname "$0")/.."
PY=python3; [ -x .venv/bin/python ] && PY=.venv/bin/python
status=0
bash nodes/java/build.sh --test fase9a || status=1
"$PY" -m unittest tests.python.test_dashboard -v || status=1
"$PY" -m unittest tests.integration.test_dashboard_raft -v || status=1
echo "Fase IX-A: $([ $status -eq 0 ] && echo PASS || echo FAIL)"
exit $status
