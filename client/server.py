# Dashboard de SENTINEL-D: adaptador HTTP para el navegador (solo biblioteca estándar).
# El navegador habla HTTP/JSON con este proceso; este proceso habla SENTINEL/0.2 por TCP con los nodos.
#   python client/server.py --config data/raft-local/cluster.conf [--host 127.0.0.1] [--port 8080] [--demo]
#   Varios algoritmos: repetir --config (raft, multipaxos y pbft); el navegador elige solo entre esos clústeres.
import argparse
import hmac
import ipaddress
import json
import os
import re
import sys
import threading
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from client.cluster_client import ClusterClient, new_run_id, synthetic_event  # noqa: E402
from nodes.python import protocol_v02 as p  # noqa: E402
from nodes.python import transport as t  # noqa: E402

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
# Solo estos archivos se sirven: nunca se arma una ruta con lo que manda el navegador.
STATIC_FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/static/styles.css": ("styles.css", "text/css; charset=utf-8"),
    "/static/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/manifest.webmanifest": ("manifest.webmanifest", "application/manifest+json; charset=utf-8"),
    "/service-worker.js": ("service-worker.js", "text/javascript; charset=utf-8"),
}
MAX_BODY = 1024
MAX_PARALLEL_REQUESTS = 32
DEMO_COUNTS = (1, 10, 100)
SHA_RE = re.compile(r"^[0-9a-f]{64}$")
FRAME_OPTIONS = "DENY"
CSP = "default-src 'self'; img-src 'self' data: blob:; style-src 'self'; script-src 'self'; connect-src 'self'; frame-ancestors 'none'"


def participant_names():
    # Nombres del registro local: no viajan por el consenso; si falta el registro se ve solo el id.
    try:
        from ai.training.participants import list_participants
        return {pid: str(info.get("name") or "") for pid, info in list_participants().items()}
    except Exception:
        return {}


def private_or_loopback(host):
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return False
    if ip.is_unspecified:
        return False
    return ip.is_loopback or ip.is_private or ip.is_link_local


class Dashboard:
    # Estado compartido del servidor: cliente del clúster y opciones.
    def __init__(self, cluster, demo=False, refresh_ms=1500, evidence_dir=None):
        # Uno o varios clústeres autorizados al arrancar; el navegador solo elige entre ellos por nombre.
        clusters = cluster if isinstance(cluster, list) else [cluster]
        self.clusters = {}
        for c in clusters:
            if c.cluster.name in self.clusters:
                raise ValueError("nombre de clúster repetido: " + c.cluster.name)
            self.clusters[c.cluster.name] = c
        self.cluster = clusters[0]
        self.demo = demo
        self.refresh_ms = refresh_ms
        self.evidence_dir = evidence_dir
        self.slots = threading.BoundedSemaphore(MAX_PARALLEL_REQUESTS)
        # Una sola generación de demo a la vez.
        self.demo_lock = threading.Lock()
        self.training_address = None
        self.training_token = None
        from client.extensions import Features
        self.features = Features(self)
        self.icon = Path(STATIC_DIR, "icon.svg").read_bytes()
        self.static = {}
        for route, (name, ctype) in STATIC_FILES.items():
            with open(os.path.join(STATIC_DIR, name), "rb") as f:
                self.static[route] = (f.read(), ctype)

    def evidence_available(self, sha):
        # Solo se comprueba un archivo con nombre SHA-256 dentro del directorio configurado.
        if not self.evidence_dir or not sha or not SHA_RE.match(sha):
            return None
        if not os.path.isdir(self.evidence_dir):
            return False
        from ai.vision.evidence import EvidenceStore
        try:
            EvidenceStore(self.evidence_dir).get(sha)
            return True
        except (OSError, ValueError):
            return False

    def pick(self, name):
        # None o vacío usa el primero; un nombre desconocido nunca abre conexiones nuevas.
        if not name:
            return self.cluster
        return self.clusters.get(name)

    def run_demo(self, count, cluster=None):
        cluster = cluster or self.cluster
        run = new_run_id()
        counts = {"sent": 0, "committed": 0, "pending": 0, "rejected": 0, "errors": 0}
        items = []
        lock = threading.Lock()

        def one(i):
            ev = synthetic_event(run, i)
            r = self.features.verified_submit(cluster,ev,p.new_request_id()) if cluster.algo=='pbft' else cluster.submit(ev, max_attempts=4)
            with lock:
                counts["sent"] += 1
                key = {"committed": "committed", "pending": "pending", "rejected": "rejected"}.get(r["outcome"], "errors")
                counts[key] += 1
                items.append({"eid": r["eid"], "rid": r["rid"], "outcome": r["outcome"], "index": r["index"],
                              "attempts": r["attempts"], "detail": r["detail"]})

        # Pocos envíos en paralelo para no saturar el clúster desde el dashboard.
        with ThreadPoolExecutor(max_workers=4, thread_name_prefix="demo") as pool:
            list(pool.map(one, range(count)))
        items.sort(key=lambda x: int(x["eid"].rsplit("-", 1)[1]))
        return {"run": run, "requested": count, "counts": counts, "items": items}


class Handler(BaseHTTPRequestHandler):
    server_version = "SentinelDashboard/1.0"
    protocol_version = "HTTP/1.1"
    # Tiempo máximo esperando datos del navegador en un socket.
    timeout = 10

    @property
    def app(self):
        return self.server.app

    def log_message(self, fmt, *args):
        if os.environ.get("SENTINEL_DASHBOARD_LOG"):
            sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    def _headers(self, status, ctype, length):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(length))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Frame-Options", FRAME_OPTIONS)
        self.send_header("Content-Security-Policy", CSP)
        self.end_headers()

    def send_json(self, status, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self._headers(status, "application/json; charset=utf-8", len(body))
        self.wfile.write(body)

    def error(self, status, msg):
        self.send_json(status, {"error": msg})

    def _guard(self, handler):
        # Solo clientes de la red privada o local, y un número acotado de peticiones a la vez.
        if not private_or_loopback(self.client_address[0]):
            self.close_connection = True
            return self.error(403, "solo se aceptan clientes de la red local")
        if not ipaddress.ip_address(self.client_address[0]).is_loopback and self.app.features.access_token is None:
            self.close_connection = True
            return self.error(403, "el acceso LAN requiere autorización del laboratorio")
        if not self.app.slots.acquire(timeout=1.0):
            self.close_connection = True
            return self.error(503, "servidor ocupado")
        if self.path.startswith('/api/') and urlsplit(self.path).path!='/api/health' and not self.app.features.authorized(self):
            self.app.slots.release()
            self.error(401,'se requiere el token del laboratorio')
            return
        try:
            handler()
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        except Exception as e:  # cualquier fallo inesperado se informa como 500 sin detalles internos
            sys.stderr.write("error del dashboard: %r\n" % (e,))
            try:
                self.error(500, "error interno del dashboard")
            except OSError:
                self.close_connection = True
        finally:
            self.app.slots.release()

    def do_GET(self):
        self._guard(self._get)

    def do_POST(self):
        self._guard(self._post)

    def _not_allowed(self):
        self.close_connection = True
        self.error(405, "método no permitido")

    do_PUT = do_DELETE = do_PATCH = do_OPTIONS = _not_allowed

    def _get(self):
        url = urlsplit(self.path)
        path = url.path
        if path == "/static/icon.svg":
            self._headers(200,"image/svg+xml",len(self.app.icon))
            self.wfile.write(self.app.icon)
            return
        if path in self.app.static:
            body, ctype = self.app.static[path]
            self._headers(200, ctype, len(body))
            self.wfile.write(body)
            return
        if path == "/api/health":
            return self.send_json(200, {"ok": True, "cluster": self.app.cluster.cluster.name, "algo": self.app.cluster.algo,
                                        "demo": self.app.demo, "refresh_ms": self.app.refresh_ms,
                                        "nodes": [mid for mid, _ in self.app.cluster.members],
                                        "auth_required": self.app.features.access_token is not None,
                                        "clusters": [{"name": n, "algo": c.algo, "nodes": [mid for mid, _ in c.members]}
                                                     for n, c in self.app.clusters.items()]})
        if self.app.features.get(self,path,url.query):
            return
        if path in ("/api/cluster", "/api/metrics"):
            cl = self._cluster_param(url.query)
            if cl is None:
                return
            return self.send_json(200, cl.snapshot() if path == "/api/cluster" else cl.metrics())
        if path == "/api/training":
            if url.query:
                return self.error(400, "esta consulta no admite parametros")
            if not self.app.training_address:
                return self.send_json(200, {"configured": False})
            from ai.training.protocol import call, request
            try:
                result = call(self.app.training_address, request("JOB_STATUS"), self.app.training_token, timeout=2)
                return self.send_json(200, {"configured": True, **result["status"]})
            except (ValueError, KeyError, OSError, t.TransportError) as error:
                return self.send_json(502, {"configured": True, "error": str(error)[:200]})
        if path == "/api/events":
            return self._events(url.query)
        if path.startswith("/api/evidence/"):
            sha = path[len("/api/evidence/"):]
            if not SHA_RE.match(sha):
                return self.error(400, "sha256 inválido")
            return self.send_json(200, {"sha256": sha, "available": self.app.evidence_available(sha),
                                        "replicated": False})
        self.error(404, "ruta no encontrada")

    def _cluster_param(self, query):
        try:
            q = parse_qs(query, keep_blank_values=True, strict_parsing=bool(query), max_num_fields=2)
        except ValueError:
            self.error(400, "parámetros inválidos")
            return None
        if not set(q) <= {"cluster"} or any(len(v) != 1 for v in q.values()):
            self.error(400, "parámetros inválidos")
            return None
        cl = self.app.pick(q.get("cluster", [None])[0])
        if cl is None:
            self.error(400, "clúster no autorizado")
        return cl

    def _events(self, query):
        try:
            q = parse_qs(query, keep_blank_values=True, strict_parsing=bool(query), max_num_fields=8)
        except ValueError:
            return self.error(400, "parámetros inválidos")
        if any(len(v) != 1 for v in q.values()) or not set(q) <= {"from", "limit", "node", "cluster"}:
            return self.error(400, "parámetros inválidos")
        cl = self.app.pick(q.get("cluster", [None])[0])
        if cl is None:
            return self.error(400, "clúster no autorizado")
        raw_from = q.get("from", ["0"])[0]
        raw_limit = q.get("limit", ["50"])[0]
        if not raw_from.isdigit() or len(raw_from) > 12 or not raw_limit.isdigit() or len(raw_limit) > 3:
            return self.error(400, "from y limit deben ser enteros")
        start, limit = int(raw_from), int(raw_limit)
        if not 1 <= limit <= p.MAX_LIST_EVENTS:
            return self.error(400, "limit fuera de 1..%d" % p.MAX_LIST_EVENTS)
        ids = [mid for mid, _ in cl.members]
        node = q.get("node", [None])[0]
        if node is None:
            node = self._default_source(cl)
        if node not in ids:
            return self.error(400, "nodo desconocido")
        try:
            page = cl.events(node, start, limit)
        except (t.TransportError, p.ProtocolError, OSError) as e:
            return self.send_json(502, {"error": "el nodo %s no respondió: %s" % (node, e), "source": node})
        names = participant_names()
        for ev in page["events"]:
            ev["person_name"] = names.get(ev.get("person")) or None
            ev["evidence_available"] = self.app.evidence_available(ev["evidence"])
            if ev["evidence"]:
                self.app.features.evidence_refs.add((cl.cluster.name,ev["evidence"]))
        self.send_json(200, page)

    def _default_source(self, cl):
        snap = cl.snapshot()
        lead = snap["summary"]["leader"]
        if lead:
            return lead["id"]
        for n in snap["nodes"]:
            if n["reachable"]:
                return n["id"]
        return snap["nodes"][0]["id"]

    def _post(self):
        route = urlsplit(self.path).path
        if route not in ("/api/demo/events", "/api/lab/event", "/api/vision/camera"):
            return self.error(404, "ruta no encontrada")
        origin = self.headers.get("Origin")
        if self.headers.get("Sec-Fetch-Site") == "cross-site" or (origin and urlsplit(origin).netloc != self.headers.get("Host")):
            return self.error(403, "origen de escritura no autorizado")
        length = self.headers.get("Content-Length")
        if length is None or not length.isdigit():
            self.close_connection = True
            return self.error(411, "falta Content-Length")
        if int(length) > MAX_BODY:
            self.close_connection = True
            return self.error(413, "solicitud demasiado grande")
        raw = self.rfile.read(int(length))
        if route != "/api/vision/camera" and not self.app.demo:
            return self.error(403, "el modo demo está deshabilitado (inicie el servidor con --demo)")
        if not (self.headers.get("Content-Type") or "").startswith("application/json"):
            return self.error(415, "se espera application/json")
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return self.error(400, "JSON inválido")
        if route != "/api/demo/events":
            try:
                action = self.app.features.post_event if route == "/api/lab/event" else self.app.features.set_camera
                return action(self, data)
            except (ValueError, KeyError, p.ProtocolError) as error:
                return self.error(400,str(error)[:200])
        count = data.get("count") if isinstance(data, dict) else None
        if not isinstance(count, int) or isinstance(count, bool) or count not in DEMO_COUNTS:
            return self.error(400, "count debe ser 1, 10 o 100")
        name = data.get("cluster")
        if name is not None and not isinstance(name, str):
            return self.error(400, "cluster inválido")
        cl = self.app.pick(name)
        if cl is None:
            return self.error(400, "clúster no autorizado")
        if not self.app.demo_lock.acquire(blocking=False):
            return self.error(409, "ya hay una generación de demo en curso")
        try:
            result = self.app.run_demo(count, cl)
        finally:
            self.app.demo_lock.release()
        self.send_json(200, result)


class DashboardServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 32

    def __init__(self, addr, app):
        super().__init__(addr, Handler)
        self.app = app
        self.connections = threading.BoundedSemaphore(64)

    def process_request(self, request, client_address):
        if not self.connections.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except Exception:
            self.connections.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.connections.release()

    def server_close(self):
        super().server_close()
        self.app.features.close()


def build(config, host="127.0.0.1", port=8080, demo=False, refresh_ms=1500, connect_ms=1000, read_ms=2500,
          evidence_dir=None):
    if not private_or_loopback(host):
        raise ValueError("la dirección de escucha debe ser local o de una red privada (no 0.0.0.0 ni pública): " + host)
    configs = config if isinstance(config, (list, tuple)) else [config]
    clusters = [ClusterClient.from_file(c, connect_timeout=connect_ms / 1000.0, read_timeout=read_ms / 1000.0) for c in configs]
    app = Dashboard(clusters, demo=demo, refresh_ms=refresh_ms, evidence_dir=evidence_dir)
    app.features.config_paths = {cluster.cluster.name:str(path) for cluster,path in zip(clusters,configs)}
    return DashboardServer((host, port), app)


def main(argv=None):
    ap = argparse.ArgumentParser(description="Dashboard SENTINEL-D (HTTP para el navegador, SENTINEL/0.2 hacia los nodos)")
    ap.add_argument("--config", required=True, action="append",
                    help="archivo del clúster; repetir para varios algoritmos (el primero es el inicial)")
    ap.add_argument("--host", default="127.0.0.1", help="IP de escucha; por defecto solo esta laptop")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--demo", action="store_true", help="habilita el generador de eventos sintéticos")
    ap.add_argument("--refresh-ms", type=int, default=1500)
    ap.add_argument("--connect-timeout-ms", type=int, default=1000)
    ap.add_argument("--read-timeout-ms", type=int, default=2500)
    ap.add_argument("--evidence-dir", help="directorio objects/ de un EvidenceStore local (solo lectura de existencia)")
    ap.add_argument("--training", help="coordinador TCP autorizado, host:puerto")
    ap.add_argument("--training-token", default="data/training.token")
    ap.add_argument("--vision", help="servidor de visión TCP autorizado")
    ap.add_argument("--vision-token", default="data/vision.token")
    ap.add_argument("--access-token-file")
    ap.add_argument("--lab-data", default="data/dashboard-lab")
    ap.add_argument("--pbft-binary")
    ap.add_argument("--pbft-keys")
    ap.add_argument("--blob-config")
    ap.add_argument("--benchmark", action="append", default=[])
    ap.add_argument("--tls-cert")
    ap.add_argument("--tls-key")
    args = ap.parse_args(argv)
    if not 500 <= args.refresh_ms <= 10000:
        ap.error("--refresh-ms fuera de 500..10000")
    if not 100 <= args.connect_timeout_ms <= 10000 or not 100 <= args.read_timeout_ms <= 30000:
        ap.error("timeouts fuera de rango")
    try:
        srv = build(args.config, args.host, args.port, args.demo, args.refresh_ms, args.connect_timeout_ms,
                    args.read_timeout_ms, args.evidence_dir)
    except (ValueError, OSError) as e:
        print("Error:", e, file=sys.stderr)
        return 2
    if args.training:
        from ai.training.protocol import load_token
        t.parse_target(args.training)
        srv.app.training_address = args.training
        srv.app.training_token = load_token(args.training_token)
    from ai.training.protocol import load_token
    if args.access_token_file:
        srv.app.features.access_token = load_token(args.access_token_file)
    if not ipaddress.ip_address(args.host).is_loopback and not srv.app.features.access_token:
        srv.server_close()
        ap.error("el acceso LAN requiere --access-token-file")
    if args.vision:
        t.parse_target(args.vision)
        srv.app.features.vision_address = args.vision
        srv.app.features.vision_token = load_token(args.vision_token)
    srv.app.features.lab_root = args.lab_data
    srv.app.features.pbft_binary, srv.app.features.pbft_keys = args.pbft_binary, args.pbft_keys
    srv.app.features.load_benchmarks(args.benchmark)
    if args.blob_config:
        from storage.blobs import load_config
        srv.app.features.blob_config = load_config(args.blob_config)
    if bool(args.tls_cert) != bool(args.tls_key):
        ap.error("TLS requiere certificado y clave")
    if args.tls_cert:
        import ssl
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(args.tls_cert,args.tls_key)
        srv.socket = context.wrap_socket(srv.socket,server_side=True)
    host, port = srv.server_address[:2]
    print("DASHBOARD listo http://%s:%d cluster=%s algo=%s demo=%s clusters=%s" % (
        host, port, srv.app.cluster.cluster.name, srv.app.cluster.algo, "on" if args.demo else "off",
        ",".join("%s:%s" % (n, c.algo) for n, c in srv.app.clusters.items())), flush=True)
    if not ipaddress.ip_address(host).is_loopback:
        print("Aviso: accesible desde la red local en http://%s:%d (el firewall no se modifica)" % (host, port), flush=True)
    try:
        srv.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
        for c in srv.app.clusters.values():
            c.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
