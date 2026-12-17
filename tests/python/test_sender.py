"""A1: lecturas TCP completas en ai/vision/sender.py y nodes/python/transport.py (servidores falsos locales)."""
import os
import socket
import struct
import sys
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)

from ai.vision import sender  # noqa: E402
from nodes.python import transport as t  # noqa: E402


class FakeServer:
    """Servidor de un solo uso: lee una trama y ejecuta `behaviour(conn, body)`."""

    def __init__(self, behaviour):
        self.behaviour = behaviour
        self.srv = socket.socket()
        self.srv.bind(("127.0.0.1", 0))
        self.srv.listen(4)
        self.port = self.srv.getsockname()[1]
        self.error = None
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self):
        try:
            conn, _ = self.srv.accept()
            with conn:
                n = struct.unpack("!I", t.read_exact(conn, 4))[0]
                body = t.read_exact(conn, n).decode("utf-8")
                self.behaviour(conn, body)
        except Exception as e:  # se informa al hilo de la prueba
            self.error = e
        finally:
            self.srv.close()

    def join(self):
        self.thread.join(5)
        if self.error:
            raise self.error


def frame(body):
    raw = body.encode("utf-8")
    return struct.pack("!I", len(raw)) + raw


class SenderTest(unittest.TestCase):
    def test_header_and_body_fragmented_byte_by_byte(self):
        def slow(conn, body):
            for b in frame(body):
                conn.sendall(bytes([b]))
                time.sleep(0.005)
        s = FakeServer(slow)
        self.assertEqual("ECHO fragmentado ñ", sender.send_message("127.0.0.1", s.port, "ECHO fragmentado ñ"))
        s.join()

    def test_header_split_in_two_writes(self):
        def split(conn, body):
            f = frame(body)
            conn.sendall(f[:2])
            time.sleep(0.2)
            conn.sendall(f[2:])
        s = FakeServer(split)
        self.assertEqual("ECHO x", sender.send_message("127.0.0.1", s.port, "ECHO x"))
        s.join()

    def test_eof_before_header_is_an_error_not_empty_string(self):
        s = FakeServer(lambda conn, body: None)
        with self.assertRaises(t.TransportError) as cm:
            sender.send_message("127.0.0.1", s.port, "PING")
        self.assertEqual("CLOSED", cm.exception.kind)
        s.join()

    def test_eof_in_the_middle_of_the_body(self):
        s = FakeServer(lambda conn, body: conn.sendall(struct.pack("!I", 10) + b"abc"))
        with self.assertRaises(t.TransportError) as cm:
            sender.send_message("127.0.0.1", s.port, "PING")
        self.assertEqual("FRAME", cm.exception.kind)
        s.join()

    def test_invalid_lengths(self):
        for n in (0, 65537, 0xFFFFFFFF):
            s = FakeServer(lambda conn, body, n=n: conn.sendall(struct.pack("!I", n)))
            with self.assertRaises(t.TransportError, msg=n) as cm:
                sender.send_message("127.0.0.1", s.port, "PING")
            self.assertEqual("FRAME", cm.exception.kind)
            s.join()

    def test_invalid_utf8(self):
        s = FakeServer(lambda conn, body: conn.sendall(struct.pack("!I", 2) + b"\xc3\x28"))
        with self.assertRaises(t.TransportError) as cm:
            sender.send_message("127.0.0.1", s.port, "PING")
        self.assertEqual("FRAME", cm.exception.kind)
        s.join()

    def test_timeout(self):
        s = FakeServer(lambda conn, body: time.sleep(1.0))
        with self.assertRaises(t.TransportError) as cm:
            sender.send_message("127.0.0.1", s.port, "PING", timeout=0.3)
        self.assertEqual("TIMEOUT", cm.exception.kind)
        s.join()

    def test_connection_refused(self):
        tmp = socket.socket()
        tmp.bind(("127.0.0.1", 0))
        port = tmp.getsockname()[1]
        tmp.close()
        with self.assertRaises(t.TransportError) as cm:
            sender.send_message("127.0.0.1", port, "PING", timeout=1.0)
        self.assertIn(cm.exception.kind, ("CONNECT", "TIMEOUT"))

    def test_outgoing_frame_limits(self):
        with self.assertRaises(t.FrameError):
            t.encode_frame("")
        with self.assertRaises(t.FrameError):
            t.encode_frame("x" * 65537)
        self.assertEqual(4 + 65536, len(t.encode_frame("x" * 65536)))

    def test_v1_compatibility_with_real_python_node_handler(self):
        from nodes.python import app
        s = FakeServer(lambda conn, body: conn.sendall(frame(app.handle_v1(body))))
        self.assertEqual("PONG", sender.send_message("127.0.0.1", s.port, "PING"))
        s.join()


if __name__ == "__main__":
    unittest.main()
