# Fases IV y V: un mismo dashboard con un clúster Multi-Paxos real (3 procesos Java) y uno PBFT real (4 procesos Go).
# Los casos MA-01..MA-12 van en orden y comparten los clústeres; sin Java, build/java o Go se informan como skip (PENDING).
#   python -m unittest tests.integration.test_dashboard_multi -v
import http.client
import json
import os
import subprocess
import tempfile
import threading
import unittest

from client import server as dash
from nodes.python import protocol_v02 as p
from nodes.python import transport as t
from nodes.python.client import V2Client
from tests.integration import procs
from tests.integration.test_dashboard_raft import RPC_OFFSET, free_pair, wait_until

MP_MAIN = procs.ROOT / "build" / "java" / "sentinel" / "consensus" / "multipaxos" / "MultiPaxosMain.class"


def write_conf(tmp, name, algo, ids, lang, extra):
    ports = []
    while len(ports) < len(ids):
        port = free_pair()
        if port not in ports and all(abs(port - q) != RPC_OFFSET for q in ports):
            ports.append(port)
    lines = ["cluster.name = " + name, "cluster.algo = " + algo, "cluster.members = " + ", ".join(ids)] + extra
    for nid, port in zip(ids, ports):
        data = os.path.join(tmp, nid).replace("\\", "/")
        lines += ["node.%s.host = 127.0.0.1" % nid, "node.%s.port = %d" % (nid, port), "node.%s.lang = %s" % (nid, lang),
                  "node.%s.data_dir = %s" % (nid, data)]
    conf = os.path.join(tmp, "cluster.conf")
    with open(conf, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    return conf, ports


def status(addr):
    try:
        with V2Client.connect(addr, "ma-test", connect_timeout=0.5, read_timeout=1.5, attempts=1) as c:
            r = c.status()
        return r if r.type == "STATUS" else None
    except (t.TransportError, p.ProtocolError, OSError):
        return None


class Cluster:
    """Procesos reales; solo se detienen los que esta clase inició."""

    def __init__(self, name, algo, ids, lang, extra, cmd):
        self.tmp = tempfile.TemporaryDirectory(prefix="sentinel-ma-%s-" % algo)
        self.ids = ids
        self.conf, self.ports = write_conf(self.tmp.name, name, algo, ids, lang, extra)
        self.cmd = cmd
        self.procs = [None] * len(ids)

    def addr(self, i):
        return "127.0.0.1:%d" % self.ports[i]

    def start(self, i):
        self.procs[i] = procs.spawn("ma-%s-%s" % (self.ids[i], os.path.basename(self.tmp.name)), self.cmd(self, i))
        if not wait_until(lambda: status(self.addr(i)) is not None, 30):
            raise RuntimeError("el nodo %s no respondió" % self.ids[i])

    def kill(self, i):
        procs.stop(self.procs[i])
        self.procs[i] = None

    def close(self):
        for i, proc in enumerate(self.procs):
            if proc is not None:
                self.kill(i)
        self.tmp.cleanup()


def pbft_bin():
    try:
        return procs.go_build("./nodes/go/cmd/pbft", "pbft-ma", flags=("-trimpath", "-ldflags=-s"))
    except Exception:
        return None


@unittest.skipIf(procs.java_bin() is None or not MP_MAIN.exists() or procs.go_bin() is None,
                 "faltan Java, build/java con MultiPaxosMain o Go (PENDING)")
class DashboardMultiTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        binary = pbft_bin()
        if binary is None:
            raise unittest.SkipTest("no se pudo compilar cmd/pbft (PENDING)")
        cls.mp = Cluster("ma-paxos", "multipaxos", ["p1", "p2", "p3"], "java",
                         ["timeout.connect_ms = 500", "timeout.read_ms = 2000", "timeout.request_ms = 2000",
                          "timeout.heartbeat_ms = 100", "timeout.election_min_ms = 500", "timeout.election_max_ms = 1000"],
                         lambda c, i: [procs.java_bin(), "-cp", "build/java", "sentinel.consensus.multipaxos.MultiPaxosMain",
                                       "--config", c.conf, "--id", c.ids[i]])
        cls.bft = Cluster("ma-pbft", "pbft", ["b1", "b2", "b3", "b4"], "go",
                          ["timeout.connect_ms = 500", "timeout.read_ms = 3000", "timeout.request_ms = 3000",
                           "timeout.election_min_ms = 700", "timeout.election_max_ms = 1400"],
                          lambda c, i: [binary, "node", "-config", c.conf, "-id", c.ids[i], "-keys", c.keys])
        cls.bft.keys = os.path.join(cls.bft.tmp.name, "keys")
        subprocess.run([binary, "keygen", "-config", cls.bft.conf, "-keys", cls.bft.keys], check=True, cwd=procs.ROOT,
                       capture_output=True, timeout=60)
        for i in range(3):
            cls.mp.start(i)
        for i in range(4):
            cls.bft.start(i)
        cls.srv = dash.build([cls.mp.conf, cls.bft.conf], port=0, demo=True, read_ms=3000)
        cls.srv.app.features.pbft_binary = binary
        cls.srv.app.features.pbft_keys = cls.bft.keys
        cls.thread = threading.Thread(target=cls.srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        cls.thread.start()
        cls.port = cls.srv.server_address[1]

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        cls.srv.server_close()
        for c in cls.srv.app.clusters.values():
            c.close()
        cls.mp.close()
        cls.bft.close()

    def http(self, method, path, body=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=60)
        try:
            headers = {"Content-Type": "application/json"} if body is not None else {}
            conn.request(method, path, body=None if body is None else json.dumps(body), headers=headers)
            r = conn.getresponse()
            return r.status, json.loads(r.read().decode("utf-8"))
        finally:
            conn.close()

    def snap(self, name):
        st, data = self.http("GET", "/api/cluster?cluster=" + name)
        self.assertEqual(200, st, data)
        return data

    def events(self, name, node):
        out, cursor = [], 0
        while True:
            st, page = self.http("GET", "/api/events?cluster=%s&node=%s&from=%d&limit=100" % (name, node, cursor))
            self.assertEqual(200, st, page)
            out += page["events"]
            if page["count"] < 100:
                return out
            cursor = page["next"]

    def test_ma01_health_lists_authorized_clusters(self):
        st, h = self.http("GET", "/api/health")
        self.assertEqual(200, st)
        self.assertEqual({("ma-paxos", "multipaxos"), ("ma-pbft", "pbft")}, {(c["name"], c["algo"]) for c in h["clusters"]})

    def test_ma02_pbft_primary_and_bft_quorum(self):
        ok = wait_until(lambda: self.snap("ma-pbft")["summary"]["leader"] is not None, 15)
        s = self.snap("ma-pbft")
        self.assertTrue(ok, s["summary"])
        self.assertTrue(s["implemented"])
        self.assertEqual(3, s["summary"]["quorum"])
        self.assertIn("2f+1", s["summary"]["quorum_rule"])
        self.assertEqual("primario", s["summary"]["leader_label"])
        self.assertGreaterEqual(s["summary"]["leader"]["acknowledged_by"], 3)
        roles = sorted(n["role"] for n in s["nodes"])
        self.assertEqual(["leader", "replica", "replica", "replica"], roles)
        self.assertIn("x_view", s["nodes"][0]["extra"])

    def test_ma03_multipaxos_leader_by_majority(self):
        ok = wait_until(lambda: self.snap("ma-paxos")["summary"]["leader"] is not None, 20)
        s = self.snap("ma-paxos")
        self.assertTrue(ok, s["summary"])
        self.assertEqual(2, s["summary"]["quorum"])
        self.assertEqual("ballot", s["summary"]["term_label"])
        self.assertIn("x_ballot", next(n for n in s["nodes"] if n["role"] == "leader")["extra"])

    def test_ma04_unknown_cluster_rejected(self):
        for path in ("/api/cluster?cluster=otro", "/api/metrics?cluster=127.0.0.1:9401",
                     "/api/events?cluster=otro&node=p1", "/api/cluster?cluster=ma-pbft&cluster=ma-paxos",
                     "/api/cluster?host=127.0.0.1"):
            st, data = self.http("GET", path)
            self.assertEqual(400, st, (path, data))
        st, data = self.http("POST", "/api/demo/events", {"count": 1, "cluster": "otro"})
        self.assertEqual(400, st)

    def test_ma05_demo_to_pbft_is_committed(self):
        st, r = self.http("POST", "/api/demo/events", {"count": 10, "cluster": "ma-pbft"})
        self.assertEqual(200, st, r)
        self.assertEqual(10, r["counts"]["committed"], r)
        self.assertTrue(wait_until(lambda: len(self.events("ma-pbft", "b4")) == 10, 10))

    def test_ma06_demo_to_multipaxos_is_committed(self):
        st, r = self.http("POST", "/api/demo/events", {"count": 10, "cluster": "ma-paxos"})
        self.assertEqual(200, st, r)
        self.assertEqual(10, r["counts"]["committed"], r)
        self.assertTrue(wait_until(lambda: len(self.events("ma-paxos", "p3")) == 10, 10))

    def test_ma07_histories_are_separate(self):
        pb = {e["eid"] for e in self.events("ma-pbft", "b1")}
        mp = {e["eid"] for e in self.events("ma-paxos", "p1")}
        self.assertTrue(pb and mp)
        self.assertFalse(pb & mp)

    def test_ma08_same_order_on_all_pbft_replicas(self):
        ref = [e["eid"] for e in self.events("ma-pbft", "b1")]
        for node in ("b2", "b3", "b4"):
            self.assertEqual(ref, [e["eid"] for e in self.events("ma-pbft", node)])

    def test_ma09_metrics_per_cluster(self):
        st, m = self.http("GET", "/api/metrics?cluster=ma-pbft")
        self.assertEqual(200, st)
        backups = [n for n in m["nodes"] if n["metrics"] and n["metrics"].get("x_prepare_sent", 0) > 0]
        self.assertGreaterEqual(len(backups), 2)

    def test_ma10_pbft_primary_crash_shown(self):
        s = self.snap("ma-pbft")
        primary = s["summary"]["leader"]["id"]
        idx = self.bft.ids.index(primary)
        self.bft.kill(idx)
        # Una solicitud pendiente activa los temporizadores de las réplicas.
        self.http("POST", "/api/demo/events", {"count": 1, "cluster": "ma-pbft"})

        def changed():
            x = self.snap("ma-pbft")["summary"]
            return x["leader"] is not None and x["leader"]["id"] != primary
        self.assertTrue(wait_until(changed, 30), self.snap("ma-pbft")["summary"])
        x = self.snap("ma-pbft")["summary"]
        self.assertIn("node_down", [w["code"] for w in x["warnings"]])
        self.assertGreaterEqual(x["leader"]["term"], 1)

    def test_ma11_events_kept_after_primary_change(self):
        alive = [i for i, pr in enumerate(self.bft.procs) if pr is not None]
        evs = self.events("ma-pbft", self.bft.ids[alive[0]])
        self.assertGreaterEqual(len(evs), 10)
        st, r = self.http("POST", "/api/demo/events", {"count": 10, "cluster": "ma-pbft"})
        self.assertEqual(10, r["counts"]["committed"], r)

    def test_ma12_restarted_replica_converges(self):
        down = [i for i, pr in enumerate(self.bft.procs) if pr is None]
        for i in down:
            self.bft.start(i)
        alive = self.bft.ids

        def same():
            hist = {status(self.bft.addr(i)).get("x_history") for i in range(4)}
            return len(hist) == 1
        self.assertTrue(wait_until(same, 30))
        self.assertEqual(len(self.events("ma-pbft", alive[0])), len(self.events("ma-pbft", alive[-1])))


if __name__ == "__main__":
    unittest.main()
