import argparse, json, time, threading
from .node import HashgraphNode

def _parse_peers(s: str):
    peers = []
    if not s:
        return peers
    for part in s.split(","):
        part = part.strip()
        if not part:
            continue
        host, port = part.rsplit(":", 1)
        peers.append((host, int(port)))
    return peers

def main():
    p = argparse.ArgumentParser(description="SENTINEL-D Hashgraph node (I1)")
    sub = p.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="Ejecutar nodo Hashgraph")
    run.add_argument("--id", required=True)
    run.add_argument("--host", default="127.0.0.1")
    run.add_argument("--port", type=int, required=True)
    run.add_argument("--peers", default="", help="host:port,host:port")
    run.add_argument("--gossip-interval", type=float, default=2.0)
    run.add_argument("--demo-events", type=int, default=0, help="Crear N eventos de prueba al iniciar")
    run.add_argument("--duration", type=float, default=0.0, help="Detener tras N segundos (0 = infinito)")

    args = p.parse_args()
    if args.cmd == "run":
        peers = _parse_peers(args.peers)
        node = HashgraphNode(args.id, args.host, args.port, peers)
        node.start()
        print(json.dumps({"node": args.id, "listening": f"{args.host}:{args.port}", "peers": peers}), flush=True)

        stop = threading.Event()
        if args.duration > 0:
            threading.Timer(args.duration, stop.set).start()

        try:
            for i in range(args.demo_events):
                ev = node.create_event({"demo": True, "seq": i, "from": args.id})
                print(json.dumps({"created": ev["id"], "round": ev["round"]}), flush=True)
                time.sleep(0.05)

            while not stop.is_set():
                rep = node.gossip_once()
                print(json.dumps({"gossip": rep, "events": len(node.dag.events)}), flush=True)
                time.sleep(args.gossip_interval)
        except KeyboardInterrupt:
            pass
        finally:
            print(json.dumps(node.order(), indent=2), flush=True)
            node.stop()

if __name__ == "__main__":
    main()