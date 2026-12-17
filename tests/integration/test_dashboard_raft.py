# Fase IX-A: dashboard contra 3 procesos Raft reales (UI-21..UI-40), siguiendo la demostración integrada.
# Cada nodo es un proceso Java (RaftMain) con su puerto, su directorio de datos y TCP real.
# Los casos van en orden (comparten el clúster); si falta Java o build/java se informan como skip (PENDING).
#   python -m unittest tests.integration.test_dashboard_raft -v
import http.client
import json
import os
import random
import socket
import tempfile
import threading
import time
import unittest

from client import server as dash
from nodes.python import protocol_v02 as p
from nodes.python import transport as t
from nodes.python.client import V2Client
from tests.integration import procs
from tests.integration import ui_browser as ub

RPC_OFFSET = 1000
RAFT_MAIN = procs.ROOT / "build" / "java" / "sentinel" / "consensus" / "raft" / "RaftMain.class"


def bindable(port):
    with socket.socket() as s:
        try:
            s.bind(("127.0.0.1", port))
            return True
        except OSError:
            return False


def free_pair():
    # Puerto de aplicación libre (20000-40000, como el harness Java) cuyo puerto RPC (app + 1000) también esté libre.
    rnd = random.Random()
    for _ in range(500):
        port = rnd.randint(20000, 40000)
        if bindable(port) and bindable(port + RPC_OFFSET):
            return port
    raise RuntimeError("sin puertos libres")


def wait_until(fn, timeout, step=0.2):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if fn():
                return True
        except Exception:
            pass
        time.sleep(step)
    return False


class RaftCluster:
    """Tres procesos RaftMain reales; solo se detienen los procesos que esta clase inició."""

    def __init__(self, n=3):
        self.tmp = tempfile.TemporaryDirectory(prefix="sentinel-ui-raft-")
        self.ids = ["r%d" % (i + 1) for i in range(n)]
        self.ports = []
        while len(self.ports) < n:
            port = free_pair()
            if port not in self.ports and port + RPC_OFFSET not in self.ports:
                self.ports.append(port)
        lines = ["cluster.name = ui-raft", "cluster.algo = raft", "cluster.members = " + ", ".join(self.ids),
                 "timeout.connect_ms = 500", "timeout.read_ms = 2000", "timeout.request_ms = 1500",
                 "timeout.heartbeat_ms = 100", "timeout.election_min_ms = 500", "timeout.election_max_ms = 1000"]
        for nid, port in zip(self.ids, self.ports):
            data = os.path.join(self.tmp.name, nid).replace("\\", "/")
            lines += ["node.%s.host = 127.0.0.1" % nid, "node.%s.port = %d" % (nid, port),
                      "node.%s.lang = java" % nid, "node.%s.data_dir = %s" % (nid, data)]
        self.conf = os.path.join(self.tmp.name, "cluster.conf")
        with open(self.conf, "w", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
        self.procs = [None] * n
        self.starts = [0] * n

    def addr(self, i):
        return "127.0.0.1:%d" % self.ports[i]

    def start(self, i):
        self.starts[i] += 1
        self.procs[i] = procs.spawn("ui-raft-%s-%d" % (self.ids[i], self.starts[i]),
                                    [procs.java_bin(), "-cp", "build/java", "sentinel.consensus.raft.RaftMain",
                                     "--config", self.conf, "--id", self.ids[i], "--lab-faults"])
        if not wait_until(lambda: self.status(i) is not None, 30):
            raise RuntimeError("el nodo %s no respondió" % self.ids[i])

    def kill(self, i):
        procs.stop(self.procs[i])
        self.procs[i] = None

    def status(self, i):
        try:
            with V2Client.connect(self.addr(i), "ui-test", connect_timeout=0.5, read_timeout=1.5, attempts=1) as c:
                r = c.status()
            return r if r.type == "STATUS" else None
        except (t.TransportError, p.ProtocolError, OSError):
            return None

    def leader(self):
        # Líder según los propios nodos (independiente del dashboard).
        for i in range(len(self.ids)):
            if self.procs[i] is not None:
                s = self.status(i)
                if s is not None and s.get("role") == "leader":
                    return i
        return -1

    def lab_block(self, i, peers):
        # Inyección de laboratorio: el nodo i deja de enviar y aceptar RPC de esos peers (no toca la red del sistema).
        body = "RAFT/1 LAB block=" + (",".join(sorted(peers)) if peers else "-")
        with t.TcpClient("127.0.0.1", self.ports[i] + RPC_OFFSET, connect_timeout=0.5, read_timeout=2, attempts=1) as c:
            reply = c.request(body)
        if reply != "RAFT/1 OK":
            raise AssertionError("LAB rechazado: " + reply)

    def converged(self):
        seen = set()
        for i in range(len(self.ids)):
            if self.procs[i] is None:
                continue
            s = self.status(i)
            if s is None:
                return False
            seen.add((s.get("x_commit"), s.get("x_applied"), s.get("x_hash")))
        return len(seen) == 1

    def close(self):
        for i, proc in enumerate(self.procs):
            if proc is not None:
                self.kill(i)
        self.tmp.cleanup()


@unittest.skipIf(procs.java_bin() is None or not RAFT_MAIN.exists(),
                 "Java o build/java con RaftMain no disponibles (ejecutar nodes/java/build.ps1 o build.sh)")
class DashboardRaftTest(unittest.TestCase):
    """Demostración integrada: los casos se ejecutan en orden sobre el mismo clúster."""

    @classmethod
    def setUpClass(cls):
        cls.c = RaftCluster()
        for i in range(3):
            cls.c.start(i)
        if not wait_until(lambda: cls.c.leader() >= 0, 20):
            raise RuntimeError("sin líder inicial")
        cls.start_dashboard()
        cls.state = {}

    @classmethod
    def start_dashboard(cls):
        cls.srv = dash.build(cls.c.conf, port=0, demo=True, read_ms=2000)
        cls.thread = threading.Thread(target=cls.srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        cls.thread.start()
        cls.port = cls.srv.server_address[1]

    @classmethod
    def stop_dashboard(cls):
        cls.srv.shutdown()
        cls.srv.server_close()
        cls.srv.app.cluster.close()

    @classmethod
    def tearDownClass(cls):
        cls.stop_dashboard()
        cls.c.close()

    # ------------------------------------------------------------------ ayudas HTTP

    def http(self, method, path, body=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=60)
        try:
            headers = {"Content-Type": "application/json"} if body is not None else {}
            conn.request(method, path, body=None if body is None else json.dumps(body), headers=headers)
            r = conn.getresponse()
            return r.status, json.loads(r.read().decode("utf-8"))
        finally:
            conn.close()

    def cluster(self):
        status, data = self.http("GET", "/api/cluster")
        self.assertEqual(200, status)
        return data

    def demo(self, count):
        status, data = self.http("POST", "/api/demo/events", {"count": count})
        self.assertEqual(200, status, data)
        return data

    def all_events(self, node, start=0):
        out, cursor = [], start
        while True:
            status, page = self.http("GET", "/api/events?node=%s&from=%d&limit=100" % (node, cursor))
            self.assertEqual(200, status, page)
            out += page["events"]
            if page["count"] < 100:
                return out
            cursor = page["next"]

    def dashboard_leader(self):
        lead = self.cluster()["summary"]["leader"]
        return lead["id"] if lead else None

    def alive(self):
        return [i for i in range(3) if self.c.procs[i] is not None]

    # ------------------------------------------------------------------ casos

    def test_ui21_connected_to_three_processes(self):
        """UI-21: el dashboard consulta tres procesos RaftMain independientes por TCP."""
        data = self.cluster()
        self.assertEqual(3, data["summary"]["reachable"])
        self.assertEqual({"raft"}, {n["algo"] for n in data["nodes"]})
        pids = {pr.pid for pr in self.c.procs}
        self.assertEqual(3, len(pids), "tres procesos distintos")
        self.assertEqual({self.c.addr(i) for i in range(3)}, {n["addr"] for n in data["nodes"]})

    def test_ui22_real_leader(self):
        """UI-22: el líder que muestra el dashboard es el que los nodos informan."""
        self.assertTrue(wait_until(lambda: self.dashboard_leader() == self.c.ids[self.c.leader()], 10))
        data = self.cluster()
        roles = sorted(n["role"] for n in data["nodes"])
        self.assertEqual(["follower", "follower", "leader"], roles)

    def test_ui23_committed_events_visible(self):
        """UI-23: eventos confirmados por consenso aparecen en GET_EVENTS a través del dashboard."""
        r = self.demo(10)
        self.assertEqual(10, r["counts"]["committed"], r["counts"])
        lead = self.dashboard_leader()
        eids = {e["eid"] for e in self.all_events(lead)}
        self.assertTrue({x["eid"] for x in r["items"]} <= eids)
        self.state["expected"] = [x["eid"] for x in r["items"]]

    def test_ui24_hundred_events_by_consensus(self):
        """UI-24: 100 eventos sintéticos enviados por SUBMIT_EVENT y confirmados por mayoría."""
        r = self.demo(100)
        self.assertEqual({"sent": 100, "committed": 100, "pending": 0, "rejected": 0, "errors": 0}, r["counts"])
        self.assertTrue(all(x["index"] for x in r["items"]))
        self.state["expected"] += [x["eid"] for x in r["items"]]
        self.assertTrue(wait_until(self.c.converged, 10), "réplicas convergen")

    def test_ui25_no_duplicates(self):
        """UI-25: cada réplica tiene los 110 eventos una sola vez y en el mismo orden."""
        lists = [[e["eid"] for e in self.all_events(nid)] for nid in self.c.ids]
        for evs in lists:
            self.assertEqual(len(evs), len(set(evs)))
            self.assertEqual(set(self.state["expected"]), set(evs))
        self.assertEqual(lists[0], lists[1])
        self.assertEqual(lists[0], lists[2])

    def test_ui26_follower_down(self):
        """UI-26: caída de un seguidor: el dashboard lo marca desconectado y el líder sigue reconocido."""
        lead = self.c.leader()
        f = next(i for i in range(3) if i != lead)
        self.c.kill(f)
        self.state["follower"] = f
        self.assertTrue(wait_until(lambda: not self.cluster()["nodes"][f]["reachable"], 10))
        data = self.cluster()
        self.assertIn("node_down", [w["code"] for w in data["summary"]["warnings"]])
        self.assertEqual(self.c.ids[lead], data["summary"]["leader"]["id"])
        r = self.demo(10)
        self.assertEqual(10, r["counts"]["committed"], "confirma con 2 de 3")
        self.state["expected"] += [x["eid"] for x in r["items"]]

    def test_ui27_leader_down_new_leader(self):
        """UI-27: tras recuperar al seguidor, cae el líder y el dashboard detecta otro en un término mayor."""
        f = self.state["follower"]
        self.c.start(f)
        self.assertTrue(wait_until(self.c.converged, 20), "seguidor al día")
        before = self.cluster()["summary"]["leader"]
        lead = self.c.leader()
        self.c.kill(lead)
        self.state["old_leader"] = lead
        self.assertTrue(wait_until(lambda: (self.cluster()["summary"]["leader"] or {}).get("id") not in (None, before["id"]), 15))
        after = self.cluster()["summary"]["leader"]
        self.assertGreater(after["term"], before["term"])
        self.assertFalse(self.cluster()["nodes"][lead]["reachable"])

    def test_ui28_continuity_with_two_nodes(self):
        """UI-28: con dos nodos se siguen confirmando eventos y se conservan los anteriores."""
        r = self.demo(10)
        self.assertEqual(10, r["counts"]["committed"], r["counts"])
        self.state["expected"] += [x["eid"] for x in r["items"]]
        lead = self.dashboard_leader()
        self.assertEqual(set(self.state["expected"]), {e["eid"] for e in self.all_events(lead)})

    def test_ui29_quorum_loss(self):
        """UI-29: con un solo nodo vivo no hay líder reconocido ni mayoría alcanzable."""
        alive = self.alive()
        self.c.kill(alive[0])
        self.state["second_down"] = alive[0]
        self.assertTrue(wait_until(lambda: self.cluster()["summary"]["leader"] is None, 10))
        s = self.cluster()["summary"]
        self.assertFalse(s["majority_reachable"])
        self.assertEqual("none", s["quorum_evidence"])

    def test_ui30_no_false_confirmations(self):
        """UI-30: sin quorum ningún envío devuelve ACK_COMMITTED y el registro no crece."""
        only = self.alive()[0]
        before = len(self.all_events(self.c.ids[only]))
        r = self.demo(1)
        self.assertEqual(0, r["counts"]["committed"], r)
        self.assertEqual(1, r["counts"]["sent"])
        time.sleep(1.5)
        self.assertEqual(before, len(self.all_events(self.c.ids[only])))
        self.state["unconfirmed"] = r["items"][0]["eid"]

    def test_ui31_node_recovery(self):
        """UI-31: al volver los nodos hay líder, las réplicas convergen y conservan los eventos."""
        for i in (self.state["second_down"], self.state["old_leader"]):
            self.c.start(i)
        self.assertTrue(wait_until(lambda: self.dashboard_leader() is not None and self.c.converged(), 30))
        data = self.cluster()
        self.assertEqual(3, data["summary"]["reachable"])
        self.assertEqual(1, len({n["hash"] for n in data["nodes"]}), "mismo hash de estado")
        for nid in self.c.ids:
            evs = {e["eid"] for e in self.all_events(nid)}
            self.assertTrue(set(self.state["expected"]) <= evs, nid)

    def test_ui32_switch_source_keeps_history(self):
        """UI-32: leer desde otro nodo continúa el cursor sin perder ni repetir eventos."""
        first = self.all_events(self.c.ids[0])
        cursor = len(first)
        r = self.demo(10)
        self.assertEqual(10, r["counts"]["committed"])
        self.assertTrue(wait_until(self.c.converged, 10))
        rest = self.all_events(self.c.ids[1], start=cursor)
        merged = [e["eid"] for e in first] + [e["eid"] for e in rest]
        self.assertEqual(len(merged), len(set(merged)))
        self.assertEqual([e["eid"] for e in self.all_events(self.c.ids[2])], merged)
        self.assertEqual(list(range(cursor + 1, cursor + 1 + len(rest))), [e["seq"] for e in rest])

    def test_ui33_dashboard_restart(self):
        """UI-33: al reiniciar el dashboard el historial sale de los nodos (no de memoria del dashboard)."""
        before = [e["eid"] for e in self.all_events(self.c.ids[0])]
        type(self).stop_dashboard()
        type(self).start_dashboard()
        self.assertEqual(before, [e["eid"] for e in self.all_events(self.c.ids[0])])

    def test_ui34_lagging_node_detected(self):
        """UI-34: un nodo aislado queda atrasado; el dashboard lo identifica y no retrocede el historial."""
        lead = self.c.leader()
        lag = next(i for i in range(3) if i != lead)
        others = [self.c.ids[i] for i in range(3) if i != lag]
        self.c.lab_block(lag, others)
        for i in range(3):
            if i != lag:
                self.c.lab_block(i, [self.c.ids[lag]])
        try:
            self.assertTrue(wait_until(lambda: self.dashboard_leader() is not None, 10))
            r = self.demo(10)
            self.assertEqual(10, r["counts"]["committed"])
            total = len(self.all_events(self.dashboard_leader()))
            status, page = self.http("GET", "/api/events?node=%s&from=%d&limit=50" % (self.c.ids[lag], total))
            self.assertEqual(200, status)
            self.assertTrue(page["behind"], page)
            self.assertEqual([], page["events"])
            self.assertTrue(wait_until(lambda: self.c.ids[lag] in self.cluster()["summary"]["lagging"], 10))
        finally:
            for i in range(3):
                self.c.lab_block(i, [])
        self.assertTrue(wait_until(lambda: self.dashboard_leader() is not None and self.c.converged(), 30))

    def test_ui35_no_internet_dependency(self):
        """UI-35: todo el tráfico va a direcciones locales/privadas y la página no carga nada externo."""
        for _, addr in self.srv.app.cluster.members:
            self.assertTrue(dash.private_or_loopback(addr.rsplit(":", 1)[0]), addr)
        for route, (body, _) in self.srv.app.static.items():
            if route.startswith("/__check"):
                continue
            self.assertNotRegex(body.decode("utf-8"), r"https?://|//cdn|fonts\.googleapis", route)

    # ------------------------------------------------------------------ navegador headless (Edge/Chrome ya instalados)

    def browser(self):
        b = ub.find_browser()
        if b is None:
            self.skipTest("sin navegador headless instalado (Edge o Chrome): verificación visual PENDING")
        return b

    def test_ui36_navigation_and_refresh(self):
        """UI-36: la página carga, consulta la API y pinta nodos, líder y eventos reales."""
        dom = ub.run_headless(self.browser(), "http://127.0.0.1:%d/" % self.port, budget_ms=8000)
        self.assertEqual(3, dom.count('class="node '), dom[:500])
        lead = self.dashboard_leader()
        self.assertIn(">%s (" % lead, dom)
        self.assertIn("CONFIRMADO", dom)
        self.assertNotIn(">Conectando…<", dom)

    def test_ui37_responsive(self):
        """UI-37: sin desborde horizontal en 360, 390, 768, 1280 y 1920 px; botones táctiles de 44 px."""
        b = self.browser()
        self.addCleanup(ub.install_harness(dash, self.srv.app))
        res = ub.responsive_results(b, "http://127.0.0.1:%d" % self.port)
        self.assertIsNotNone(res, "el navegador no devolvió resultados")
        self.assertEqual(list(ub.WIDTHS), [r["width"] for r in res])
        for r in res:
            self.assertFalse(r["overflow"], r)
            self.assertEqual(3, r["cards"], r)
            self.assertGreater(r["rows"], 0, r)
            self.assertGreaterEqual(r["minButton"], 44, r)
        self.state["responsive"] = res

    def test_ui38_synthetic_data_labeled(self):
        """UI-38: los eventos sintéticos se marcan DEMO y no se inventan cámara, persona ni evidencia."""
        dom = ub.run_headless(self.browser(), "http://127.0.0.1:%d/" % self.port, budget_ms=8000)
        self.assertIn(">DEMO<", dom)
        self.assertIn(">sin evidencia<", dom)
        self.assertNotIn("archivo local", dom)

    def test_ui39_server_errors_shown(self):
        """UI-39: con todos los nodos caídos la página muestra la falta de datos, no valores viejos."""
        tmp = tempfile.TemporaryDirectory()
        try:
            dead = []
            for _ in range(3):
                s = socket.socket()
                s.bind(("127.0.0.1", 0))
                dead.append("127.0.0.1:%d" % s.getsockname()[1])
                s.close()
            lines = ["cluster.name = ui-dead", "cluster.algo = raft", "cluster.members = d1, d2, d3"]
            for i, a in enumerate(dead):
                lines += ["node.d%d.host = 127.0.0.1" % (i + 1), "node.d%d.port = %s" % (i + 1, a.rsplit(":", 1)[1]),
                          "node.d%d.lang = java" % (i + 1), "node.d%d.data_dir = data/d%d" % (i + 1, i + 1)]
            conf = os.path.join(tmp.name, "dead.conf")
            with open(conf, "w", encoding="utf-8") as f:
                f.write("\n".join(lines) + "\n")
            srv = dash.build(conf, port=0, connect_ms=200, read_ms=300)
            threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True).start()
            try:
                dom = ub.run_headless(self.browser(), "http://127.0.0.1:%d/" % srv.server_address[1], budget_ms=6000)
            finally:
                srv.shutdown()
                srv.server_close()
                srv.app.cluster.close()
            self.assertEqual(3, dom.count("DESCONECTADO"))
            self.assertIn("Sin mayoría alcanzable", dom)
            self.assertIn("Sin respuesta", dom)
        finally:
            tmp.cleanup()

    def test_ui40_no_overlapping_requests(self):
        """UI-40: el ciclo de sondeo nunca tiene más de una petición en curso."""
        res = self.state.get("responsive")
        if res is None:
            self.addCleanup(ub.install_harness(dash, self.srv.app))
            res = ub.responsive_results(self.browser(), "http://127.0.0.1:%d" % self.port)
        self.assertIsNotNone(res)
        self.assertEqual({1}, {r["maxInflight"] for r in res})


if __name__ == "__main__":
    unittest.main()
