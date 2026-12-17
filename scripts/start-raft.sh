#!/usr/bin/env bash
# Arranque de nodos Raft de SENTINEL-D en Ubuntu (equivalente a start-raft.ps1).
#
# Un nodo por laptop (primer plano; los datos se conservan):
#   bash scripts/start-raft.sh node --config config/cluster-raft3.conf --id r1 [--bind 0.0.0.0] [--data data/raft/r1]
# Clúster local de 3 procesos en 127.0.0.1 (PID en data/raft-local/pids.txt):
#   bash scripts/start-raft.sh local                 # reinicio normal: reutiliza los datos
#   bash scripts/start-raft.sh local --new-cluster   # clúster de pruebas NUEVO: borra solo data/raft-local/r1..r3
#   bash scripts/start-raft.sh stop                  # detiene solo los PID registrados por este script
# Consultas:
#   bash scripts/start-raft.sh cli status | cli submit --count 5 | cli events --node r2
#   CONFIG=config/cluster-raft3.conf bash scripts/start-raft.sh cli load --events 1000 --clients 8
set -euo pipefail
cd "$(dirname "$0")/.."
DIR="${DIR:-data/raft-local}"
BASE_PORT="${BASE_PORT:-9201}"
PIDS="$DIR/pids.txt"
CONF="$DIR/cluster.conf"

# Compilamos si falta el build.
[ -f build/java/sentinel/consensus/raft/RaftMain.class ] || bash nodes/java/build.sh

# Un PID es nuestro si sigue vivo y su línea de comandos es RaftMain con nuestra configuración.
own() { ps -p "$1" -o args= 2>/dev/null | grep -q "sentinel.consensus.raft.RaftMain --config $CONF"; }

cmd="${1:-}"; shift || true
case "$cmd" in
  stop)
    n=0
    if [ -f "$PIDS" ]; then
      while read -r id pid; do
        if own "$pid"; then echo "Deteniendo $id (PID $pid)"; kill "$pid"; n=$((n+1)); fi
      done < "$PIDS"
      rm -f "$PIDS"
    fi
    echo "Detenidos: $n. Los datos en $DIR se conservan."
    ;;
  cli)
    exec java -cp build/java sentinel.consensus.raft.RaftCli --config "${CONFIG:-$CONF}" "$@"
    ;;
  local)
    if [ -f "$PIDS" ]; then
      while read -r id pid; do own "$pid" && { echo "ya hay nodos locales; use stop" >&2; exit 1; }; done < "$PIDS"
    fi
    if [ "${1:-}" = "--new-cluster" ] && [ -d "$DIR" ]; then
      # Borramos solo un directorio creado por este script.
      [ -f "$DIR/.sentinel-raft-local" ] || { echo "$DIR no fue creado por start-raft; no se borra" >&2; exit 1; }
      rm -rf "$DIR/r1" "$DIR/r2" "$DIR/r3"
      echo "Clúster de pruebas nuevo: datos anteriores eliminados."
    fi
    mkdir -p "$DIR"
    echo "creado por scripts/start-raft" > "$DIR/.sentinel-raft-local"
    if [ ! -f "$CONF" ]; then
      {
        printf '%s\n' "cluster.name = raft-local" "cluster.algo = raft" "cluster.members = r1, r2, r3" \
          "timeout.connect_ms = 2000" "timeout.read_ms = 5000" "timeout.request_ms = 5000" \
          "timeout.heartbeat_ms = 150" "timeout.election_min_ms = 600" "timeout.election_max_ms = 1200"
        for i in 1 2 3; do
          printf '%s\n' "node.r$i.host = 127.0.0.1" "node.r$i.port = $((BASE_PORT + i - 1))" "node.r$i.lang = java" "node.r$i.data_dir = $DIR/r$i"
        done
      } > "$CONF"
    fi
    : > "$PIDS"
    for id in r1 r2 r3; do
      nohup java -cp build/java sentinel.consensus.raft.RaftMain --config "$CONF" --id "$id" > "$DIR/$id.out.log" 2> "$DIR/$id.err.log" &
      echo "$id $!" >> "$PIDS"
      echo "Iniciado $id (PID $!), registro en $DIR/$id.err.log"
    done
    echo "Configuración: $CONF. Consulte con: bash scripts/start-raft.sh cli status"
    ;;
  node)
    args=()
    while [ $# -gt 0 ]; do
      case "$1" in
        --config|--id|--bind|--data) args+=("$1" "$2"); shift 2 ;;
        *) echo "opción desconocida: $1" >&2; exit 2 ;;
      esac
    done
    # Nodo en primer plano; los datos nunca se borran aquí.
    exec java -cp build/java sentinel.consensus.raft.RaftMain "${args[@]}"
    ;;
  *)
    sed -n 2,12p "$0"; exit 2 ;;
esac
