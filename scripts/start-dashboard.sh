#!/usr/bin/env bash
# Dashboard de SENTINEL-D en Ubuntu (equivalente a start-dashboard.ps1).
#   bash scripts/start-dashboard.sh [--config data/raft-local/cluster.conf] [--host 127.0.0.1] [--port 8080] [--demo]
#   bash scripts/start-dashboard.sh --background --demo     # PID en data/dashboard/pid.txt
#   bash scripts/start-dashboard.sh --stop                  # detiene solo ese proceso
# Acceso desde la LAN: --host <IP privada de esta laptop>. El firewall no se toca.
set -euo pipefail
cd "$(dirname "$0")/.."
CONFIG=data/raft-local/cluster.conf; HOST=127.0.0.1; PORT=8080; REFRESH=1500; CONNECT=1000; READ=2500
DEMO=""; BG=0; STOP=0
PY=${SENTINEL_PYTHON:-python3}; EXTRA=()
if [ -z "${SENTINEL_PYTHON:-}" ] && [ -x .venv/bin/python ]; then PY=.venv/bin/python; fi
while [ $# -gt 0 ]; do
  case "$1" in
    --config) CONFIG="$2"; shift 2 ;;
    --host) HOST="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    --refresh-ms) REFRESH="$2"; shift 2 ;;
    --connect-timeout-ms) CONNECT="$2"; shift 2 ;;
    --read-timeout-ms) READ="$2"; shift 2 ;;
    --vision|--vision-token|--training|--training-token|--access-token-file|--lab-data|--pbft-binary|--pbft-keys|--benchmark|--tls-cert|--tls-key) EXTRA+=("$1" "$2"); shift 2 ;;
    --demo) DEMO="--demo"; shift ;;
    --background) BG=1; shift ;;
    --stop) STOP=1; shift ;;
    *) echo "opción desconocida: $1" >&2; exit 2 ;;
  esac
done
PIDFILE=data/dashboard/pid.txt
# Un PID es nuestro si sigue vivo y su línea de comandos es client/server.py.
own() { [ -f "$PIDFILE" ] && ps -p "$(cat "$PIDFILE")" -o args= 2>/dev/null | grep -q "client/server.py"; }
if [ "$STOP" = 1 ]; then
  if own; then echo "Deteniendo el dashboard (PID $(cat "$PIDFILE"))"; kill "$(cat "$PIDFILE")"; else echo "No hay un dashboard iniciado por este script."; fi
  rm -f "$PIDFILE"; exit 0
fi
# Varios clústeres autorizados separados por comas (Raft, Multi-Paxos y PBFT).
CFG_ARGS=()
IFS=',' read -r -a CFGS <<< "$CONFIG"
for c in "${CFGS[@]}"; do
  [ -f "$c" ] || { echo "no existe $c (para un clúster local: bash scripts/start-raft.sh local)" >&2; exit 2; }
  CFG_ARGS+=(--config "$c")
done
ARGS=(client/server.py "${CFG_ARGS[@]}" --host "$HOST" --port "$PORT" --refresh-ms "$REFRESH"
      --connect-timeout-ms "$CONNECT" --read-timeout-ms "$READ")
[ -n "$DEMO" ] && ARGS+=("$DEMO")
ARGS+=("${EXTRA[@]}")
if [ "$BG" = 1 ]; then
  own && { echo "ya hay un dashboard iniciado por este script; use --stop" >&2; exit 1; }
  mkdir -p data/dashboard
  nohup "$PY" "${ARGS[@]}" > data/dashboard/out.log 2> data/dashboard/err.log &
  echo $! > "$PIDFILE"
  echo "Dashboard iniciado (PID $!): http://$HOST:$PORT  registro en data/dashboard"
  exit 0
fi
exec "$PY" "${ARGS[@]}"
