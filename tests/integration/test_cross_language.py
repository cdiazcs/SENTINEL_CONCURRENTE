# Matriz 3x3 cliente/servidor y conformidad de tramas con procesos reales Python, Java y Go.
# python -m unittest tests.integration.test_cross_language -v   (los casos sin Go o sin Java se informan como skip = PENDING)
import socket
import struct
import subprocess
import threading
import time
import unittest

from nodes.python import protocol_v02 as p
from nodes.python.transport import TcpClient, TransportError, read_frame
from tests.integration import procs

LANGS = ("python", "java", "go")
SERVERS = {}


def setUpModule():
    for lang in LANGS:
        if procs.missing_reason(lang) is None:
            proc, port = procs.start_server(lang, "srv-" + lang, lang + "-it")
            SERVERS[lang] = (proc, port)


def tearDownModule():
    procs.stop_all()


def target(lang):
    return "127.0.0.1:%d" % SERVERS[lang][1]


class InteropMatrixTest(unittest.TestCase):
    """Cada cliente CLI ejecuta su batería interop-check (10 comprobaciones) contra cada servidor."""


def _matrix_case(client, server):
    def test(self):
        for lang in (client, server):
            reason = procs.missing_reason(lang)
            if reason:
                self.skipTest("PENDING: " + reason)
        cmd = procs.client_cmd(client, target(server))
        r = subprocess.run(cmd, cwd=procs.ROOT, capture_output=True, timeout=120)
        out = r.stdout.decode("utf-8", "replace")
        self.assertEqual(0, r.returncode, out + r.stderr.decode("utf-8", "replace"))
        self.assertIn("SUMMARY client=%s" % client, out)
        self.assertIn("pass=10 fail=0", out)
        self.assertNotIn("ACK_COMMITTED", out)
    test.__doc__ = "cliente %s -> servidor %s" % (client, server)
    return test


for _c in LANGS:
    for _s in LANGS:
        setattr(InteropMatrixTest, "test_%s_client_to_%s_server" % (_c, _s), _matrix_case(_c, _s))


def raw_conn(lang, timeout=5.0):
    s = socket.create_connection(("127.0.0.1", SERVERS[lang][1]), timeout=timeout)
    s.settimeout(timeout)
    return s


def frame(body):
    data = body if isinstance(body, bytes) else body.encode("utf-8")
    return struct.pack(">I", len(data)) + data


def closed_by_peer(sock):
    # True si el servidor cerró la conexión (EOF o reset) sin enviar una trama.
    try:
        return sock.recv(1) == b""
    except (ConnectionResetError, ConnectionAbortedError):
        return True


class WireConformanceTest(unittest.TestCase):
    """Comportamiento de tramas idéntico en los servidores de los tres lenguajes."""

    def each_server(self):
        # Servidores disponibles; los ausentes se registran como subcaso skip (PENDING), nunca como PASS.
        for lang in LANGS:
            if lang not in SERVERS:
                with self.subTest(server=lang):
                    self.skipTest("PENDING: " + str(procs.missing_reason(lang)))
        if not SERVERS:
            self.skipTest("PENDING: ningún servidor disponible")
        return [lang for lang in LANGS if lang in SERVERS]

    def test_fragmented_header_and_body(self):
        for lang in self.each_server():
            with self.subTest(server=lang):
                with raw_conn(lang) as s:
                    for b in frame("ECHO fragmentado ñ 日本"):
                        s.sendall(bytes([b]))
                        time.sleep(0.002)
                    self.assertEqual("ECHO fragmentado ñ 日本", read_frame(s))

    def test_several_frames_in_one_write(self):
        for lang in self.each_server():
            with self.subTest(server=lang):
                with raw_conn(lang) as s:
                    rid = p.new_request_id()
                    s.sendall(frame("PING") + frame("ECHO uno") + frame("SENTINEL/0.2 type=PING rid=%s sid=it" % rid) + frame("ECHO dos"))
                    self.assertEqual("PONG", read_frame(s))
                    self.assertEqual("ECHO uno", read_frame(s))
                    env = p.decode(read_frame(s))
                    self.assertEqual(("PONG", rid), (env.type, env.rid))
                    self.assertEqual("ECHO dos", read_frame(s))

    def test_maximum_body(self):
        for lang in self.each_server():
            with self.subTest(server=lang):
                with raw_conn(lang) as s:
                    body = "ECHO " + "x" * (p.MAX_BODY_BYTES - 5)
                    s.sendall(frame(body))
                    self.assertEqual(body, read_frame(s))

    def test_invalid_lengths_close_the_connection(self):
        for lang in self.each_server():
            with self.subTest(server=lang):
                for header in (b"\x00\x00\x00\x00", struct.pack(">I", 65537), b"\xff\xff\xff\xff"):
                    with raw_conn(lang) as s:
                        s.sendall(header)
                        self.assertTrue(closed_by_peer(s), header)

    def test_invalid_utf8_closes_the_connection(self):
        for lang in self.each_server():
            with self.subTest(server=lang):
                with raw_conn(lang) as s:
                    s.sendall(frame(b"ECHO \xc3\x28"))
                    self.assertTrue(closed_by_peer(s))

    def test_protocol_errors_are_correlated_and_keep_the_connection(self):
        cases = {
            "SENTINEL/0.2 type=PING rid=r-dup sid=a sid=b": ("DUPLICATE_FIELD", "r-dup"),
            "SENTINEL/0.2 type=PING rid=r-pct sid=%4": ("MALFORMED", "r-pct"),
            "SENTINEL/0.2 type=PING rid=r-low sid=%c3%b1": ("NON_CANONICAL", "r-low"),
            "SENTINEL/0.2 type=PING rid=r-unr sid=%61": ("NON_CANONICAL", "r-unr"),
            "SENTINEL/0.2 type=NOPE rid=r-typ sid=a": ("UNKNOWN_TYPE", "r-typ"),
            "SENTINEL/0.2 type=PONG rid=r-rsp sid=a": ("UNEXPECTED_TYPE", "r-rsp"),
        }
        for lang in self.each_server():
            with self.subTest(server=lang):
                with raw_conn(lang) as s:
                    for body, (code, rid) in cases.items():
                        s.sendall(frame(body))
                        env = p.decode(read_frame(s))
                        self.assertEqual(("ERROR", code, rid), (env.type, env.get("code"), env.rid), body)
                    s.sendall(frame("PING"))
                    self.assertEqual("PONG", read_frame(s))

    def test_canonical_event_accepted_by_all_servers(self):
        ev = p.Event("evt-canon", "sim-1", 1700000000000, "synthetic.detection", {"zone": "lab 1/ñ", "conf": "0.5"})
        self.assertEqual(ev.sha256(), p.event_hash(ev.canonical()))
        for lang in self.each_server():
            with self.subTest(server=lang):
                with raw_conn(lang) as s:
                    rid = p.new_request_id()
                    s.sendall(frame(p.encode(p.Envelope("SUBMIT_EVENT", rid, "it", {"event": ev.canonical()}))))
                    env = p.decode(read_frame(s))
                    self.assertEqual(("ERROR", "NOT_IMPLEMENTED", rid), (env.type, env.get("code"), env.rid))

    def test_concurrent_clients(self):
        for lang in self.each_server():
            with self.subTest(server=lang):
                errors = []
                port = SERVERS[lang][1]

                def worker(n, port=port, errors=errors):
                    try:
                        with TcpClient("127.0.0.1", port, attempts=1) as c:
                            for i in range(20):
                                text = "c%d-%d ñ" % (n, i)
                                if c.echo(text) != "ECHO " + text:
                                    errors.append("eco distinto")
                    except TransportError as e:
                        errors.append(str(e))

                threads = [threading.Thread(target=worker, args=(n,)) for n in range(16)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(60)
                self.assertEqual([], errors)

    def test_abrupt_disconnects_do_not_affect_the_server(self):
        for lang in self.each_server():
            with self.subTest(server=lang):
                for partial in (b"\x00\x00", frame("ECHO cortado")[:-3]):
                    s = raw_conn(lang)
                    s.sendall(partial)
                    s.close()
                with TcpClient("127.0.0.1", SERVERS[lang][1], attempts=1) as c:
                    self.assertEqual("PONG", c.ping())


class ProcessShutdownTest(unittest.TestCase):
    """Un proceso detenido deja de aceptar conexiones y el cliente falla de forma controlada."""

    def test_stopped_node_refuses_connections(self):
        for lang in LANGS:
            with self.subTest(server=lang):
                reason = procs.missing_reason(lang)
                if reason:
                    self.skipTest("PENDING: " + reason)
                proc, port = procs.start_server(lang, "shutdown-" + lang, lang + "-down")
                procs.stop(proc)
                self.assertIsNotNone(proc.poll(), "el proceso sigue vivo")
                t0 = time.monotonic()
                with self.assertRaises(TransportError) as ctx:
                    with TcpClient("127.0.0.1", port, connect_timeout=1.0, read_timeout=1.0, attempts=1) as c:
                        c.ping()
                # Windows reintenta el SYN a un puerto cerrado de loopback ~2 s: allí el rechazo llega como TIMEOUT acotado.
                self.assertIn(ctx.exception.kind, ("CONNECT", "CLOSED", "IO", "TIMEOUT"))
                self.assertLess(time.monotonic() - t0, 5.0, "el cliente no falló de forma acotada")


class ConfigCrossLanguageTest(unittest.TestCase):
    """El volcado canónico de config/*.example.conf coincide entre Python, Java y Go."""

    FILES = ("cluster.example.conf", "cluster-raft3.example.conf", "cluster-raft4.example.conf", "cluster-raft5.example.conf",
             "cluster-pbft4.example.conf")

    def run_dump(self, cmd):
        r = subprocess.run(cmd, cwd=procs.ROOT, capture_output=True, timeout=600)
        self.assertEqual(0, r.returncode, r.stderr.decode("utf-8", "replace"))
        return r.stdout.decode("utf-8").replace("\r\n", "\n").strip()

    def test_java_matches_python(self):
        if procs.missing_reason("java"):
            self.skipTest("PENDING: " + procs.missing_reason("java"))
        for f in self.FILES:
            py = self.run_dump([procs.sys.executable, "-m", "nodes.python.config", "dump", "config/" + f])
            java = self.run_dump([procs.java_bin(), "-cp", "build/java", "sentinel.config.ClusterConfig", "dump", "config/" + f])
            self.assertEqual(py, java, f)

    def test_go_matches_python(self):
        if procs.missing_reason("go"):
            self.skipTest("PENDING: " + procs.missing_reason("go"))
        exe = procs.go_build("./nodes/go/cmd/configdump", "configdump")
        for f in self.FILES:
            py = self.run_dump([procs.sys.executable, "-m", "nodes.python.config", "dump", "config/" + f])
            self.assertEqual(py, self.run_dump([exe, "dump", "config/" + f]), f)


if __name__ == "__main__":
    unittest.main()
