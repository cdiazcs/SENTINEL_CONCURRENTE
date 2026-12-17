import argparse
import json
import signal
import threading

from nodes.python.config import load_cluster
from nodes.python.node import NodeServer
from consensus.hashgraph.identity import initialize_keys
from consensus.hashgraph.node import HashgraphNode
from consensus.hashgraph.service import HashgraphService


def main():
    parser = argparse.ArgumentParser(description='Hashgraph SENTINEL-D')
    parser.add_argument('--config', default='config/cluster-hashgraph4.example.conf')
    parser.add_argument('--keys', default='data/hashgraph-keys')
    parser.add_argument('--id')
    parser.add_argument('--init-keys', action='store_true')
    args = parser.parse_args()
    cluster = load_cluster(args.config)
    if cluster.algo != 'hashgraph' or len(cluster.members) != 4:
        parser.error('se requieren cuatro réplicas Hashgraph')
    if args.init_keys:
        initialize_keys(args.keys, [m.id for m in cluster.members])
        return
    if not args.id:
        parser.error('--id obligatorio')
    me = cluster.member(args.id)
    node = HashgraphNode(cluster, args.id, args.keys)
    server = NodeServer(me.host, me.port, me.id)
    server.handler = HashgraphService(node, server.counters)
    stop = threading.Event()
    def close(signum, frame):
        stop.set()
    signal.signal(signal.SIGINT, close)
    signal.signal(signal.SIGTERM, close)
    try:
        server.start()
        node.start()
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        print(json.dumps({'node': me.id, 'app': me.port, 'gossip': me.port + 1000}), flush=True)
        stop.wait()
    finally:
        if server._listener is not None:
            server.close()
        node.stop()


if __name__ == '__main__':
    main()
