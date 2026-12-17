# Fase IX-A: cliente de clúster y servidor HTTP del dashboard (UI-01..UI-20).
# Nodos falsos que hablan SENTINEL/0.2 por TCP real; sirven para controlar fallos. La integración con
# procesos Raft reales está en tests/integration/test_dashboard_raft.py (UI-21..UI-40).
#   python -m unittest tests.python.test_dashboard -v
import http.client
import json
import os
import socket
import tempfile
import threading
import time
import unittest

from client import server as dash
from client.cluster_client import ClusterClient
from nodes.python import config as cfgmod
from nodes.python import protocol_v02 as p
from nodes.python import transport as t
from nodes.python.client import RedirectRefused, V2Client


class FakeNode:
    """Nodo v0.2 controlable: responde según su estado y registra las peticiones recibidas."""

    def __init__(self, node_id, role="follower", leader=None, term=1):
        self.id = node_id
        self.role = role
        self.leader = leader
        self.term = term
        self.events = []
        self.requests = []
        self.delay = 0.0
        self.submit = None  # función(req) -> Envelope; por defecto ACK_COMMITTED
        self.drop_writes = False
        self.lock = threading.Lock()
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.port = self.sock.getsockname()[1]
        self.addr = "127.0.0.1:%d" % self.port
        self.closed = False
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while not self.closed:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn):
        with conn:
            while True:
                try:
                    body = t.read_frame(conn)
                except (EOFError, t.FrameError, OSError):
                    return
                req = p.decode(body)
                with self.lock:
                    self.requests.append(req)
                if self.delay:
                    time.sleep(self.delay)
                if req.type == "SUBMIT_EVENT" and self.drop_writes:
                    return  # cierra sin responder: resultado desconocido para el cliente
                try:
                    t.write_frame(conn, p.encode(self.reply(req)))
                except OSError:
                    return

    def reply(self, req):
        if req.type == "GET_STATUS":
            f = {"algo": "raft", "proto": "0.2", "role": self.role, "uptime_ms": "1", "term": str(self.term),
                 "x_commit": str(len(self.events) + 1), "x_applied": str(len(self.events) + 1),
                 "x_last": str(len(self.events) + 1), "x_events": str(len(self.events)), "x_hash": "ab" * 32,
                 "x_health": "ok"}
            if self.leader:
                f["leader"] = self.leader
            return req.reply("STATUS", self.id, f)
        if req.type == "GET_METRICS":
            keys = ("accepted", "busy", "completed", "discarded", "open", "queued", "rejected_limit",
                    "rejected_queue", "v1_requests", "v2_errors", "v2_requests")
            f = {k: "0" for k in keys}
            f["x_elections"] = "2"
            return req.reply("METRICS", self.id, f)
        if req.type == "GET_EVENTS":
            start, limit = int(req.get("from")), int(req.get("limit"))
            page = self.events[start:start + limit]
            f = {"count": str(len(page)), "next": str(start + len(page)), "x_scope": "local-committed"}
            if page:
                f["events"] = p.join_event_list(page)
            return req.reply("EVENTS", self.id, f)
        if req.type == "SUBMIT_EVENT":
            if self.submit:
                return self.submit(req)
            ev = p.decode_event(req.get("event"))
            return req.reply("ACK_COMMITTED", self.id, {"eid": ev.eid, "hash": ev.sha256(), "index": "7"})
        return req.reply("PONG", self.id)

    def seen(self, mtype):
        with self.lock:
            return [r for r in self.requests if r.type == mtype]

    def close(self):
        self.closed = True
        self.sock.close()


def write_conf(dirpath, addrs, name="ui-test", algo="raft"):
    lines = ["cluster.name = " + name, "cluster.algo = " + algo,
             "cluster.members = " + ", ".join("r%d" % (i + 1) for i in range(len(addrs)))]
    for i, a in enumerate(addrs):
        host, port = a.rsplit(":", 1)
        lines += ["node.r%d.host = %s" % (i + 1, host), "node.r%d.port = %s" % (i + 1, port),
                  "node.r%d.lang = java" % (i + 1), "node.r%d.data_dir = data/ui/r%d" % (i + 1, i + 1)]
    path = os.path.join(dirpath, "cluster.conf")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    return path


def closed_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def synthetic(eid="ui-ev-1"):
    return p.Event(eid, "sim-ui", 1_700_000_000_000, "synthetic.demo", {"zone": "lab-1"})


class ClusterFixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.nodes = []
        self.clients = []

    def tearDown(self):
        for c in self.clients:
            c.close()
        for n in self.nodes:
            n.close()
        self.tmp.cleanup()

    def make(self, *specs, extra_addrs=(), read_timeout=1.0):
        for nid, role, leader in specs:
            self.nodes.append(FakeNode(nid, role, leader))
        addrs = [n.addr for n in self.nodes] + list(extra_addrs)
        conf = write_conf(self.tmp.name, addrs)
        cc = ClusterClient.from_file(conf, connect_timeout=0.5, read_timeout=read_timeout)
        self.clients.append(cc)
        return cc, conf


class ClusterClientTest(ClusterFixture):
    def test_ui01_reads_configuration(self):
        """UI-01: lectura de la configuración común (ids, direcciones, algoritmo)."""
        cc, conf = self.make(("r1", "leader", "r1"), ("r2", "follower", "r1"), ("r3", "follower", "r1"))
        cluster = cfgmod.load_cluster(conf)
        self.assertEqual(["r1", "r2", "r3"], [m for m, _ in cc.members])
        self.assertEqual([m.addr() for m in cluster.members], cc.allowed)
        self.assertEqual("raft", cc.algo)

    def test_ui02_concurrent_status(self):
        """UI-02: los tres nodos se consultan a la vez (cada uno tarda 0,4 s; el total no es la suma)."""
        cc, _ = self.make(("r1", "leader", "r1"), ("r2", "follower", "r1"), ("r3", "follower", "r1"))
        for n in self.nodes:
            n.delay = 0.4
        t0 = time.monotonic()
        snap = cc.snapshot()
        elapsed = time.monotonic() - t0
        self.assertEqual(3, snap["summary"]["reachable"])
        self.assertLess(elapsed, 1.0, "consulta secuencial: %.2f s" % elapsed)

    def test_ui03_leader_detection(self):
        """UI-03: el líder se reconoce solo si una mayoría informa el mismo líder y término y él dice ser líder."""
        cc, _ = self.make(("r1", "follower", "r2"), ("r2", "leader", "r2"), ("r3", "follower", "r2"))
        snap = cc.snapshot()
        self.assertEqual("r2", snap["summary"]["leader"]["id"])
        self.assertEqual("leader-acknowledged-by-majority", snap["summary"]["quorum_evidence"])
        # El supuesto líder dice ser seguidor: no hay líder reconocido.
        self.nodes[1].role = "follower"
        snap = cc.snapshot()
        self.assertIsNone(snap["summary"]["leader"])
        self.assertIn("no_leader", [w["code"] for w in snap["summary"]["warnings"]])
        # Solo uno lo reconoce en ese término.
        self.nodes[1].role = "leader"
        self.nodes[0].leader = None
        self.nodes[2].term = 9
        snap = cc.snapshot()
        self.assertIsNone(snap["summary"]["leader"])
        self.assertIn("terms_differ", [w["code"] for w in snap["summary"]["warnings"]])

    def test_ui04_disconnected_node(self):
        """UI-04: un nodo sin proceso aparece desconectado sin valores inventados."""
        cc, _ = self.make(("r1", "leader", "r1"), ("r2", "follower", "r1"),
                          extra_addrs=["127.0.0.1:%d" % closed_port()])
        snap = cc.snapshot()
        down = snap["nodes"][2]
        self.assertFalse(down["reachable"])
        for k in ("role", "term", "commit", "applied", "last", "events", "hash", "health", "latency_ms"):
            self.assertIsNone(down[k], k)
        self.assertTrue(down["error"])
        self.assertEqual("r1", snap["summary"]["leader"]["id"])
        self.assertIn("node_down", [w["code"] for w in snap["summary"]["warnings"]])

    def test_ui05_controlled_timeout(self):
        """UI-05: un nodo que no responde no bloquea al resto más allá del timeout."""
        cc, _ = self.make(("r1", "leader", "r1"), ("r2", "follower", "r1"), ("r3", "follower", "r1"),
                          read_timeout=0.4)
        self.nodes[2].delay = 5
        t0 = time.monotonic()
        snap = cc.snapshot()
        self.assertLess(time.monotonic() - t0, 2.5)
        self.assertFalse(snap["nodes"][2]["reachable"])
        self.assertTrue(snap["nodes"][0]["reachable"] and snap["nodes"][1]["reachable"])

    def test_ui06_authorized_redirect(self):
        """UI-06: NOT_LEADER hacia un nodo de la configuración se sigue con el mismo eid y rid."""
        cc, _ = self.make(("r1", "follower", "r2"), ("r2", "leader", "r2"))
        follower, leader = self.nodes
        follower.submit = lambda req: req.reply("NOT_LEADER", "r1", {"leader": "r2", "leader_addr": leader.addr})
        cc._last_leader = "r1"  # empieza por el seguidor
        r = cc.submit(synthetic(), rid="rid-ui06")
        self.assertEqual("committed", r["outcome"])
        a, b = follower.seen("SUBMIT_EVENT")[0], leader.seen("SUBMIT_EVENT")[0]
        self.assertEqual(("rid-ui06", "rid-ui06"), (a.rid, b.rid))
        self.assertEqual(a.get("event"), b.get("event"))

    def test_ui07_unknown_redirect_rejected(self):
        """UI-07: se rechazan redirecciones a direcciones fuera de la configuración y los ciclos."""
        cc, _ = self.make(("r1", "follower", "r2"), ("r2", "follower", "r1"))
        r1, r2 = self.nodes
        stranger = FakeNode("x9", "leader", "x9")
        self.nodes.append(stranger)
        r1.submit = lambda req: req.reply("NOT_LEADER", "r1", {"leader": "x9", "leader_addr": stranger.addr})
        cc._last_leader = "r1"
        r = cc.submit(synthetic(), max_attempts=3)
        self.assertEqual("error", r["outcome"])
        self.assertIn("redirección rechazada", r["detail"])
        self.assertEqual([], stranger.seen("SUBMIT_EVENT"), "no se contactó al nodo desconocido")
        # Ciclo r1 -> r2 -> r1.
        r1.submit = lambda req: req.reply("NOT_LEADER", "r1", {"leader": "r2", "leader_addr": r2.addr})
        r2.submit = lambda req: req.reply("NOT_LEADER", "r2", {"leader": "r1", "leader_addr": r1.addr})
        with V2Client.connect(r1.addr, "ui") as c:
            with self.assertRaises(RedirectRefused):
                c.submit_event(synthetic("ui-ev-2"), max_redirects=5, allowed=[r1.addr, r2.addr])
            # Sin lista autorizada no se sigue ninguna redirección.
            self.assertEqual("NOT_LEADER", c.submit_event(synthetic("ui-ev-3")).type)

    def test_ui08_bounded_retries(self):
        """UI-08: sin líder o con resultado desconocido, los intentos están acotados."""
        cc, _ = self.make(("r1", "follower", None), ("r2", "follower", None))
        for n in self.nodes:
            n.submit = lambda req, n=n: req.reply("NOT_LEADER", n.id)
        r = cc.submit(synthetic(), max_attempts=4, backoff=0.01)
        self.assertEqual("not_leader", r["outcome"])
        self.assertEqual(4, r["attempts"])
        self.assertEqual(4, sum(len(n.seen("SUBMIT_EVENT")) for n in self.nodes))
        for n in self.nodes:
            n.submit = None
            n.drop_writes = True
        r = cc.submit(synthetic("ui-ev-4"), max_attempts=3, backoff=0.01)
        self.assertEqual("unknown", r["outcome"])
        self.assertEqual(3 + 4, sum(len(n.seen("SUBMIT_EVENT")) for n in self.nodes))

    def test_ui09_same_eid_and_rid_across_retries(self):
        """UI-09: todos los intentos de una operación lógica llevan el mismo eid y rid."""
        cc, _ = self.make(("r1", "leader", "r1"), ("r2", "follower", "r1"))
        calls = {"n": 0}

        def flaky(req):
            calls["n"] += 1
            if calls["n"] < 3:
                return req.reply("ERROR_BUSY", "r1", {"retry_after_ms": "10"})
            ev = p.decode_event(req.get("event"))
            return req.reply("ACK_COMMITTED", "r1", {"eid": ev.eid, "hash": ev.sha256(), "index": "3"})
        self.nodes[0].submit = flaky
        cc._last_leader = "r1"
        r = cc.submit(synthetic("ui-ev-9"), max_attempts=5)
        self.assertEqual("committed", r["outcome"])
        seen = self.nodes[0].seen("SUBMIT_EVENT") + self.nodes[1].seen("SUBMIT_EVENT")
        self.assertEqual({r["rid"]}, {x.rid for x in seen})
        self.assertEqual({"ui-ev-9"}, {p.decode_event(x.get("event")).eid for x in seen})

    def test_ui10_event_pagination(self):
        """UI-10: 250 eventos en páginas de 100: sin huecos ni duplicados y con seq correlativo."""
        cc, _ = self.make(("r1", "leader", "r1"))
        self.nodes[0].events = [synthetic("ui-pg-%d" % i) for i in range(250)]
        got, cursor = [], 0
        while True:
            page = cc.events("r1", cursor, 100)
            got += page["events"]
            if page["count"] == 0:
                break
            cursor = page["next"]
        self.assertEqual(250, len(got))
        self.assertEqual(list(range(1, 251)), [e["seq"] for e in got])
        self.assertEqual(250, len({e["eid"] for e in got}))
        self.assertTrue(all(e["synthetic"] for e in got))


class HttpFixture(ClusterFixture):
    demo = False

    def setUp(self):
        super().setUp()
        cc, self.conf = self.make(("r1", "leader", "r1"), ("r2", "follower", "r1"), ("r3", "follower", "r1"))
        self.nodes[0].events = [synthetic("ui-http-%d" % i) for i in range(3)]
        self.srv = dash.build(self.conf, port=0, demo=self.demo)
        threading.Thread(target=self.srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True).start()
        self.port = self.srv.server_address[1]

    def tearDown(self):
        self.srv.shutdown()
        self.srv.server_close()
        self.srv.app.cluster.close()
        super().tearDown()

    def request(self, method, path, body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            r = conn.getresponse()
            return r.status, dict(r.getheaders()), r.read()
        finally:
            conn.close()

    def get_json(self, path):
        status, headers, body = self.request("GET", path)
        return status, json.loads(body.decode("utf-8"))


class HttpServerTest(HttpFixture):
    def test_ui11_index(self):
        """UI-11: GET / devuelve la página con cabeceras de seguridad."""
        status, h, body = self.request("GET", "/")
        self.assertEqual(200, status)
        self.assertTrue(h["Content-Type"].startswith("text/html"))
        self.assertIn("SENTINEL-D", body.decode("utf-8"))
        self.assertEqual("nosniff", h["X-Content-Type-Options"])
        self.assertIn("frame-ancestors 'none'", h["Content-Security-Policy"])
        self.assertNotIn("Access-Control-Allow-Origin", h)

    def test_ui12_static_assets(self):
        """UI-12: CSS y JavaScript con su tipo; sin recursos externos."""
        for path, ctype in (("/static/styles.css", "text/css"), ("/static/app.js", "text/javascript")):
            status, h, body = self.request("GET", path)
            self.assertEqual(200, status, path)
            self.assertTrue(h["Content-Type"].startswith(ctype))
            text = body.decode("utf-8")
            self.assertNotRegex(text, r"https?://", "sin URLs externas en " + path)
        js = self.request("GET", "/static/app.js")[2].decode("utf-8")
        self.assertNotRegex(js, r"\.innerHTML|\.outerHTML|insertAdjacentHTML|document\.write")
        self.assertNotIn("WebSocket", js)

    def test_ui13_cluster(self):
        """UI-13: /api/cluster con los datos reales que informan los nodos."""
        status, data = self.get_json("/api/cluster")
        self.assertEqual(200, status)
        self.assertEqual(["r1", "r2", "r3"], [n["id"] for n in data["nodes"]])
        n = data["nodes"][0]
        for k in ("addr", "reachable", "role", "leader", "term", "commit", "applied", "last", "events", "hash",
                  "health", "latency_ms"):
            self.assertIn(k, n)
        self.assertEqual("r1", data["summary"]["leader"]["id"])
        self.assertTrue(data["implemented"])

    def test_ui14_events(self):
        """UI-14: /api/events pagina, indica el nodo fuente y el alcance de la lectura."""
        status, data = self.get_json("/api/events?node=r1&from=0&limit=2")
        self.assertEqual(200, status)
        self.assertEqual(["ui-http-0", "ui-http-1"], [e["eid"] for e in data["events"]])
        self.assertEqual(("r1", 2, "local-committed"), (data["source"], data["next"], data["scope"]))
        status, data = self.get_json("/api/events?node=r1&from=2&limit=50")
        self.assertEqual(["ui-http-2"], [e["eid"] for e in data["events"]])
        self.assertEqual(3, data["events"][0]["seq"])
        # Nodo con menos eventos que los ya mostrados: atrasado.
        status, data = self.get_json("/api/events?node=r2&from=3&limit=50")
        self.assertTrue(data["behind"])

    def test_ui15_metrics(self):
        """UI-15: /api/metrics con los contadores de cada nodo (incluidas extensiones x_)."""
        status, data = self.get_json("/api/metrics")
        self.assertEqual(200, status)
        self.assertEqual(2, data["nodes"][0]["metrics"]["x_elections"])

    def test_ui16_invalid_parameters(self):
        """UI-16: parámetros inválidos responden 400 sin consultar con valores arbitrarios."""
        for q in ("limit=0", "limit=101", "from=-1", "from=abc", "node=zz", "node=r1&node=r2", "x=1",
                  "from=1e3", "limit=", "from=99999999999999"):
            status, _, _ = self.request("GET", "/api/events?" + q)
            self.assertEqual(400, status, q)

    def test_ui17_demo_disabled_by_default(self):
        """UI-17: sin --demo, POST /api/demo/events se rechaza y no se envía nada a los nodos."""
        status, _, _ = self.request("POST", "/api/demo/events", json.dumps({"count": 1}),
                                    {"Content-Type": "application/json"})
        self.assertEqual(403, status)
        self.assertEqual([], [r for n in self.nodes for r in n.seen("SUBMIT_EVENT")])
        self.assertFalse(self.get_json("/api/health")[1]["demo"])

    def test_ui19_body_limits(self):
        """UI-19: cuerpos demasiado grandes (413) o sin longitud (411)."""
        status, _, _ = self.request("POST", "/api/demo/events", "x" * 5000, {"Content-Type": "application/json"})
        self.assertEqual(413, status)
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            conn.putrequest("POST", "/api/demo/events")
            conn.putheader("Content-Type", "application/json")
            conn.endheaders()
            self.assertEqual(411, conn.getresponse().status)
        finally:
            conn.close()

    def test_ui20_unauthorized_paths(self):
        """UI-20: solo se sirven los archivos de la lista; rutas con .. o métodos no previstos se rechazan."""
        for path in ("/static/../server.py", "/../../etc/passwd", "/static/app.js.bak", "/client/server.py",
                     "/static/%2e%2e/server.py", "/static/", "/api/evidence/../../x", "/api/evidence/abc"):
            status, _, body = self.request("GET", path)
            self.assertIn(status, (400, 404), path)
            self.assertNotIn(b"import", body)
        for method in ("PUT", "DELETE", "OPTIONS"):
            self.assertEqual(405, self.request(method, "/api/cluster")[0], method)
        status, data = self.get_json("/api/evidence/" + "a" * 64)
        self.assertEqual((200, None, False), (status, data["available"], data["replicated"]))
        # Solo direcciones de escucha locales o privadas.
        with self.assertRaises(ValueError):
            dash.build(self.conf, host="0.0.0.0", port=0)
        with self.assertRaises(ValueError):
            dash.build(self.conf, host="8.8.8.8", port=0)


class HttpDemoTest(HttpFixture):
    demo = True

    def test_ui18_demo_enabled(self):
        """UI-18: con --demo se envían eventos sintéticos por SUBMIT_EVENT y se cuentan por resultado."""
        status, _, body = self.request("POST", "/api/demo/events", json.dumps({"count": 10}),
                                       {"Content-Type": "application/json"})
        self.assertEqual(200, status)
        r = json.loads(body)
        self.assertEqual({"sent": 10, "committed": 10, "pending": 0, "rejected": 0, "errors": 0}, r["counts"])
        sent = [p.decode_event(x.get("event")) for x in self.nodes[0].seen("SUBMIT_EVENT")]
        self.assertEqual(10, len({e.eid for e in sent}))
        self.assertTrue(all(e.etype == "synthetic.demo" and e.src == "sim-dashboard" for e in sent))
        for bad in ({"count": 5}, {"count": True}, {"count": "10"}, [], {"x": 1}):
            st, _, _ = self.request("POST", "/api/demo/events", json.dumps(bad), {"Content-Type": "application/json"})
            self.assertEqual(400, st, bad)
        st, _, _ = self.request("POST", "/api/demo/events", "{}", {"Content-Type": "text/plain"})
        self.assertEqual(415, st)


if __name__ == "__main__":
    unittest.main()
