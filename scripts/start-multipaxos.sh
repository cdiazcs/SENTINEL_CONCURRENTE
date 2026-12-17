#!/usr/bin/env bash
# Arranque de nodos Multi-Paxos de SENTINEL-D en Ubuntu (equivalente a start-multipaxos.ps1).
#
# Un nodo por laptop (primer plano; los datos se conservan):
#   bash scripts/start-multipaxos.sh node --config config/cluster-multipaxos3.conf --id p1 [--bind 0.0.0.0] [--data data/multipaxos/p1]
# Clúster local de 3 procesos en 127.0.0.1 (PID en data/multipaxos-local/pids.txt):
#   bash scripts/start-multipaxos.sh local                 # reinicio normal: reutiliza los datos
#   bash scripts/start-multipaxos.sh local --new-cluster   # clúster de pruebas NUEVO: borra solo data/multipaxos-local/p1..p3
#   bash scripts/start-multipaxos.sh stop                  # detiene solo los PID registrados por este script
# Consultas:
#   bash scripts/start-multipaxos.sh cli status | cli submit --count 5 | cli events --node p2
#   CONFIG=config/cluster-multipaxos3.conf bash scripts/start-multipaxos.sh cli load --events 1000 --clients 8
set -euo pipefail
cd "$(dirname "$0")/.."
DIR="${DIR:-data/multipaxos-local}"
BASE_PORT="${BASE_PORT:-9301}"
PIDS="$DIR/pids.txt"
CONF="$DIR/cluster.conf"

# Compilamos si falta el build.
[ -f build/java/sentinel/consensus/multipaxos/MultiPaxosMain.class ] || bash nodes/java/build.sh

# Un PID es nuestro si sigue vivo y su línea de comandos es MultiPaxosMain con nuestra configuración.
own() { ps -p "$1" -o args= 2>/dev/null | grep -q "sentinel.consensus.multipaxos.MultiPaxosMain --config $CONF"; }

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
    exec java -cp build/java sentinel.consensus.multipaxos.MultiPaxosCli --config "${CONFIG:-$CONF}" "$@"
    ;;
  local)
    if [ -f "$PIDS" ]; then
      while read -r id pid; do own "$pid" && { echo "ya hay nodos locales; use stop" >&2; exit 1; }; done < "$PIDS"
    fi
    if [ "${1:-}" = "--new-cluster" ] && [ -d "$DIR" ]; then
      # Borramos solo un directorio creado por este script.
      [ -f "$DIR/.sentinel-multipaxos-local" ] || { echo "$DIR no fue creado por start-multipaxos; no se borra" >&2; exit 1; }
      rm -rf "$DIR/p1" "$DIR/p2" "$DIR/p3"
      echo "Clúster de pruebas nuevo: datos anteriores eliminados."
    fi
    mkdir -p "$DIR"
    echo "creado por scripts/start-multipaxos" > "$DIR/.sentinel-multipaxos-local"
    if [ ! -f "$CONF" ]; then
      {
        printf '%s\n' "cluster.name = multipaxos-local" "cluster.algo = multipaxos" "cluster.members = p1, p2, p3" \
          "timeout.connect_ms = 2000" "timeout.read_ms = 5000" "timeout.request_ms = 5000" \
          "timeout.heartbeat_ms = 150" "timeout.election_min_ms = 600" "timeout.election_max_ms = 1200"
        for i in 1 2 3; do
          printf '%s\n' "node.p$i.host = 127.0.0.1" "node.p$i.port = $((BASE_PORT + i - 1))" "node.p$i.lang = java" "node.p$i.data_dir = $DIR/p$i"
        done
      } > "$CONF"
    fi
    : > "$PIDS"
    for id in p1 p2 p3; do
      nohup java -cp build/java sentinel.consensus.multipaxos.MultiPaxosMain --config "$CONF" --id "$id" > "$DIR/$id.out.log" 2> "$DIR/$id.err.log" &
      echo "$id $!" >> "$PIDS"
      echo "Iniciado $id (PID $!), registro en $DIR/$id.err.log"
    done
    echo "Configuración: $CONF. Consulte con: bash scripts/start-multipaxos.sh cli status"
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
    exec java -cp build/java sentinel.consensus.multipaxos.MultiPaxosMain "${args[@]}"
    ;;
  *)
    sed -n 2,12p "$0"; exit 2 ;;
esac
