#!/usr/bin/env bash
# Verificación reproducible de la Fase IV (Multi-Paxos) en Ubuntu.
# Uso: bash scripts/verify-multipaxos.sh [--bench]
# Ejecuta las suites fase4 (unidad, JVM y procesos reales); con --bench, la carga de 1000 y 10000 eventos.
set -uo pipefail
cd "$(dirname "$0")/.."
status=0
bash nodes/java/build.sh --test fase4 || status=1
echo "java: suites fase4 -> $([ $status -eq 0 ] && echo PASS || echo FAIL)"
if [ "${1:-}" = "--bench" ]; then
  java -cp "build/java:build/java-test" sentinel.consensus.multipaxos.MultiPaxosLoadBench 1000x1 10000x1 || status=1
fi
exit $status
