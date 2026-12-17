#!/usr/bin/env bash
# Verificación reproducible de la Fase III (Raft) en Ubuntu.
# Uso: bash scripts/verify-raft.sh [--bench]
# Ejecuta las suites fase3 (persistencia, unidad, JVM y procesos reales); con --bench, la carga de 1000 eventos.
set -uo pipefail
cd "$(dirname "$0")/.."
status=0
bash nodes/java/build.sh --test fase3 || status=1
echo "java: suites fase3 -> $([ $status -eq 0 ] && echo PASS || echo FAIL)"
if [ "${1:-}" = "--bench" ]; then
  java -cp "build/java:build/java-test" sentinel.consensus.raft.RaftLoadBench 1000x1 || status=1
fi
exit $status
