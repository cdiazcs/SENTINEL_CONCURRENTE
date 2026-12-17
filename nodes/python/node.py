"""Nodo Python de SENTINEL-D: v0.1 (PING/ECHO) y v0.2 (borrador) en el mismo puerto.

Uso (desde la raíz del repositorio):
    python nodes/python/node.py --host 127.0.0.1 --port 9101 [--id py-9101] [--v1-only]
    python nodes/python/node.py --config config/local.example.conf

Concurrencia: un hilo aceptador y un ThreadPoolExecutor acotado; el límite de conexiones y la cola
se controlan con contadores protegidos por lock. Ctrl+C (y SIGTERM en Linux) cierran de forma ordenada.
"""
import argparse
import os
import signal
import socket
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

if __package__ in (None, ""):
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    from nodes.python import app, config, transport
else:
    from . import app, config, transport


class NodeServer:
    def __init__(self, host, port, node_id, workers=32, queue_capacity=64, max_connections=128,
                 read_timeout=10.0, v1_only=False):
        self.host = host
        self.port = port
        self.read_timeout = read_timeout
        self.workers = workers
        self.queue_capacity = queue_capacity
        self.max_connections = max_connections
        self.counters = app.Counters()
        self.handler = app.ApplicationHandler(node_id, self.counters, v1_only=v1_only)
        self._lock = threading.Lock()
        self._conns = {}
        self._next = 0
        self._stop = threading.Event()
        self._close_lock = threading.Lock()
        self._closed = False
        self._listener = None
        self._pool = None

    def start(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if os.name != "nt":
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((self.host, self.port))
        s.listen(64)
        s.settimeout(0.5)
        self._listener = s
        self.port = s.getsockname()[1]
        self._pool = ThreadPoolExecutor(max_workers=self.workers, thread_name_prefix="py-node")

    def serve_forever(self):
        while not self._stop.is_set():
            try:
                conn, _ = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                if self._stop.is_set():
                    break
                continue
            self._dispatch(conn)

    def _dispatch(self, conn):
        self.counters.add("accepted")
        with self._lock:
            snap = self.counters.snapshot()
            if snap["open"] >= self.max_connections:
                reject = "rejected_limit"
            elif snap["queued"] >= self.queue_capacity:
                reject = "rejected_queue"
            else:
                reject = None
                cid = self._next
                self._next += 1
                self._conns[cid] = conn
                self.counters.add("open")
                self.counters.add("queued")
        if reject:
            self.counters.add(reject)
            conn.close()
            return
        try:
            self._pool.submit(self._run, cid, conn)
        except RuntimeError:
            self._finish(cid, conn, "discarded", queued=True)

    def _finish(self, cid, conn, counter, queued=False):
        with self._lock:
            if self._conns.pop(cid, None) is None:
                return
            self.counters.add("open", -1)
            if queued:
                self.counters.add("queued", -1)
            self.counters.add(counter)
        try:
            conn.close()
        except OSError:
            pass

    def _run(self, cid, conn):
        with self._lock:
            if cid not in self._conns:
                return
            self.counters.add("queued", -1)
            self.counters.add("busy")
        if self._stop.is_set():
            self.counters.add("busy", -1)
            self._finish(cid, conn, "discarded")
            return
        try:
            conn.settimeout(self.read_timeout)
            while not self._stop.is_set():
                try:
                    body = transport.read_frame(conn)
                except (EOFError, transport.FrameError, OSError):
                    return
                transport.write_frame(conn, self.handler.handle(body))
        except (OSError, transport.FrameError):
            return
        finally:
            self.counters.add("busy", -1)
            self._finish(cid, conn, "completed")

    def close(self):
        with self._close_lock:
            if self._closed:
                return
            self._close_locked()
            self._closed = True

    def _close_locked(self):
        self._stop.set()
        try:
            self._listener.close()
        except OSError:
            pass
        with self._lock:
            conns = list(self._conns.values())
        for c in conns:
            try:
                c.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        if self._pool is not None:
            self._pool.shutdown(wait=True, cancel_futures=True)
        with self._lock:
            leftover = list(self._conns.items())
        for cid, c in leftover:
            self._finish(cid, c, "discarded", queued=True)


def main(argv=None):
    ap = argparse.ArgumentParser(description="Nodo Python SENTINEL-D (v0.1 + v0.2)")
    ap.add_argument("--host", default=None)
    ap.add_argument("--port", type=int, default=None)
    ap.add_argument("--id", default=None, help="sid v0.2 de este nodo (por defecto py-<puerto>)")
    ap.add_argument("--config", default=None, help="archivo local (config/local.example.conf)")
    ap.add_argument("--v1-only", action="store_true", help="atender solo v0.1 (para probar clientes ante pares antiguos)")
    ap.add_argument("--workers", type=int, default=32)
    ap.add_argument("--read-timeout-ms", type=int, default=10000)
    args = ap.parse_args(argv)

    host, port, node_id, read_timeout = "127.0.0.1", 9101, None, args.read_timeout_ms / 1000.0
    if args.config:
        local = config.load_local(args.config)
        me = local.node()
        host, port, node_id = local.bind_host or me.host, me.port, me.id
        read_timeout = local.cluster.timeout_ms("read") / 1000.0
    if args.host is not None:
        host = args.host
    if args.port is not None:
        port = args.port
    node_id = args.id or node_id or "py-%d" % port

    server = NodeServer(host, port, node_id, workers=args.workers, read_timeout=read_timeout, v1_only=args.v1_only)
    try:
        server.start()
    except OSError as e:
        print("Error: no se pudo escuchar en %s:%d -> %s" % (host, port, e), file=sys.stderr)
        return 1
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.close, daemon=True).start())
    print("Python TCP %s:%d" % (host, server.port), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.close()
        print("Python node %s: servidor detenido %s" % (node_id, server.counters.snapshot()), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
