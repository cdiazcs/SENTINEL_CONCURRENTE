#!/usr/bin/env bash
# Arranque de réplicas PBFT (Go) de SENTINEL-D en Ubuntu (equivalente a start-pbft.ps1).
#
# Claves (una privada por réplica, en un directorio ignorado por Git):
#   bash scripts/start-pbft.sh keygen --config config/cluster-pbft4.conf [--keys data/pbft-keys]
# Una réplica por laptop (primer plano; los datos se conservan):
#   bash scripts/start-pbft.sh node --config config/cluster-pbft4.conf --id p1 [--keys data/pbft-keys] [--bind 0.0.0.0]
# Clúster local de 4 procesos en 127.0.0.1 (PID en data/pbft-local/pids.txt):
#   bash scripts/start-pbft.sh local [--new-cluster]
#   bash scripts/start-pbft.sh stop
# Consultas: bash scripts/start-pbft.sh cli status | cli submit -count 3 | cli events -node p2 | cli load -events 1000 -clients 8
set -euo pipefail
cd "$(dirname "$0")/.."
DIR="${DIR:-data/pbft-local}"
BASE_PORT="${BASE_PORT:-9401}"
PIDS="$DIR/pids.txt"
CONF="$DIR/cluster.conf"
KEYS="$DIR/keys"
BIN=build/go/pbft

# Buscamos Go; no se instala nada automáticamente.
GO="$(command -v go || true)"
[ -z "$GO" ] && [ -x /usr/local/go/bin/go ] && GO=/usr/local/go/bin/go
if [ ! -x "$BIN" ]; then
  [ -n "$GO" ] || { echo "Go no está instalado: PBFT no se puede compilar (PENDING)" >&2; exit 4; }
  mkdir -p build/go && "$GO" build -trimpath -o "$BIN" ./nodes/go/cmd/pbft
fi

own() { ps -p "$1" -o args= 2>/dev/null | grep -q "pbft node -config $CONF"; }

cmd="${1:-}"; shift || true
case "$cmd" in
  keygen)
    exec "$BIN" keygen "$@" ;;
  stop)
    n=0
    if [ -f "$PIDS" ]; then
      while read -r id pid; do
        if own "$pid"; then echo "Deteniendo $id (PID $pid)"; kill "$pid"; n=$((n+1)); fi
      done < "$PIDS"
      rm -f "$PIDS"
    fi
    echo "Detenidos: $n. Los datos en $DIR se conservan." ;;
  cli)
    sub="${1:-status}"; shift || true
    case "$sub" in
      status|events) exec "$BIN" "$sub" -config "${CONFIG:-$CONF}" "$@" ;;
      *) exec "$BIN" "$sub" -config "${CONFIG:-$CONF}" -keys "${KEYS_DIR:-$KEYS}" "$@" ;;
    esac ;;
  local)
    if [ -f "$PIDS" ]; then
      while read -r id pid; do own "$pid" && { echo "ya hay réplicas locales; use stop" >&2; exit 1; }; done < "$PIDS"
    fi
    if [ "${1:-}" = "--new-cluster" ] && [ -d "$DIR" ]; then
      [ -f "$DIR/.sentinel-pbft-local" ] || { echo "$DIR no fue creado por start-pbft; no se borra" >&2; exit 1; }
      rm -rf "$DIR/p1" "$DIR/p2" "$DIR/p3" "$DIR/p4"
      echo "Clúster de pruebas nuevo: datos anteriores eliminados (las claves se conservan)."
    fi
    mkdir -p "$DIR"
    echo "creado por scripts/start-pbft" > "$DIR/.sentinel-pbft-local"
    if [ ! -f "$CONF" ]; then
      {
        printf '%s\n' "cluster.name = pbft-local" "cluster.algo = pbft" "cluster.members = p1, p2, p3, p4" \
          "timeout.connect_ms = 2000" "timeout.read_ms = 5000" "timeout.request_ms = 5000" \
          "timeout.election_min_ms = 1000" "timeout.election_max_ms = 2000"
        for i in 1 2 3 4; do
          printf '%s\n' "node.p$i.host = 127.0.0.1" "node.p$i.port = $((BASE_PORT + i - 1))" "node.p$i.lang = go" "node.p$i.data_dir = $DIR/p$i"
        done
      } > "$CONF"
    fi
    [ -f "$KEYS/p1.key" ] || "$BIN" keygen -config "$CONF" -keys "$KEYS"
    : > "$PIDS"
    for id in p1 p2 p3 p4; do
      nohup "$BIN" node -config "$CONF" -id "$id" -keys "$KEYS" > "$DIR/$id.log" 2>&1 &
      echo "$id $!" >> "$PIDS"
      echo "Iniciada $id (PID $!), registro en $DIR/$id.log"
    done
    echo "Configuración: $CONF. Consulte con: bash scripts/start-pbft.sh cli status" ;;
  node)
    exec "$BIN" node "$@" ;;
  *)
    echo "uso: start-pbft.sh keygen|node|local|stop|cli ..." >&2; exit 2 ;;
esac
