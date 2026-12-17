"""Transporte TCP común (v0.1 y v0.2): trama de 4 bytes big-endian + cuerpo UTF-8 estricto de 1..65536 bytes.

Solo biblioteca estándar. El cliente serializa petición y respuesta con un lock por conexión y
descarta el socket ante cualquier error o respuesta incoherente (misma regla que TcpClient.java).
"""
import socket
import struct
import threading
import time

MAX_FRAME = 65536
_HEADER = struct.Struct("!I")


class FrameError(Exception):
    """Trama inválida o conexión cerrada a mitad de una trama: la conexión debe cerrarse."""


class TransportError(Exception):
    """Fallo de transporte. kind: CONNECT, TIMEOUT, CLOSED, IO, FRAME, UNEXPECTED_RESPONSE, CLIENT_CLOSED."""

    def __init__(self, kind, message, retryable=False):
        super().__init__("%s: %s" % (kind, message))
        self.kind = kind
        self.retryable = retryable


def read_exact(sock, n):
    """Lee exactamente n bytes. EOFError si el par cierra antes (incluido a mitad de la lectura)."""
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            if buf:
                raise FrameError("conexión cerrada tras %d de %d bytes" % (len(buf), n))
            raise EOFError("conexión cerrada")
        buf.extend(chunk)
    return bytes(buf)


def encode_frame(text):
    raw = text.encode("utf-8", "strict")
    if not 1 <= len(raw) <= MAX_FRAME:
        raise FrameError("cuerpo de %d bytes fuera de 1..%d" % (len(raw), MAX_FRAME))
    return _HEADER.pack(len(raw)) + raw


def write_frame(sock, text):
    sock.sendall(encode_frame(text))


def read_frame(sock):
    """Devuelve el cuerpo decodificado. EOFError si el par cerró limpiamente antes de una trama nueva."""
    header = read_exact(sock, 4)
    (n,) = _HEADER.unpack(header)
    if not 1 <= n <= MAX_FRAME:
        raise FrameError("longitud inválida: %d" % n)
    try:
        body = read_exact(sock, n)
    except EOFError:
        raise FrameError("conexión cerrada antes del cuerpo")
    try:
        return body.decode("utf-8", "strict")
    except UnicodeDecodeError:
        raise FrameError("cuerpo no es UTF-8 válido")


def parse_target(target):
    host, sep, port = target.rpartition(":")
    if not sep or not host:
        raise ValueError("destino inválido (se espera host:puerto): " + target)
    p = int(port)
    if not 1 <= p <= 65535:
        raise ValueError("puerto fuera de rango: " + port)
    return host, p


class RejectedReply(Exception):
    """El validador de la respuesta la rechaza: el socket se descarta dentro de la sección crítica."""


class TcpClient:
    """Cliente con una conexión reutilizable; una petición en curso a la vez (lock por cliente).

    exchange(): un único intento (escrituras). exchange_idempotent(): reintentos limitados ante
    errores reintentables, reenviando EXACTAMENTE el mismo cuerpo (mismo rid).
    """

    def __init__(self, host, port, connect_timeout=3.0, read_timeout=10.0, attempts=3, backoff=0.1):
        if attempts < 1:
            raise ValueError("attempts >= 1")
        self.host = host
        self.port = port
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.attempts = attempts
        self.backoff = backoff
        self._lock = threading.Lock()
        self._sock = None
        self._closed = False
        self.connections_opened = 0

    @classmethod
    def for_target(cls, target, **kw):
        host, port = parse_target(target)
        return cls(host, port, **kw)

    def _connect_locked(self):
        if self._closed:
            raise TransportError("CLIENT_CLOSED", "cliente cerrado")
        if self._sock is None:
            try:
                s = socket.create_connection((self.host, self.port), timeout=self.connect_timeout)
            except socket.timeout as e:
                raise TransportError("TIMEOUT", "conexión a %s:%d: %s" % (self.host, self.port, e), True)
            except OSError as e:
                raise TransportError("CONNECT", "conexión a %s:%d: %s" % (self.host, self.port, e), True)
            s.settimeout(self.read_timeout)
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self._sock = s
            self.connections_opened += 1
        return self._sock

    def _discard_locked(self):
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    def _once(self, body, validator):
        with self._lock:
            sock = self._connect_locked()
            try:
                write_frame(sock, body)
                reply = read_frame(sock)
            except socket.timeout as e:
                self._discard_locked()
                raise TransportError("TIMEOUT", "sin respuesta en %.1f s: %s" % (self.read_timeout, e), True)
            except EOFError:
                self._discard_locked()
                raise TransportError("CLOSED", "el par cerró la conexión sin responder", True)
            except FrameError as e:
                self._discard_locked()
                raise TransportError("FRAME", str(e), False)
            except OSError as e:
                self._discard_locked()
                raise TransportError("IO", str(e), True)
            if validator is None:
                return reply
            try:
                return validator(reply)
            except RejectedReply as e:
                self._discard_locked()
                raise TransportError("UNEXPECTED_RESPONSE", str(e), False)

    def exchange(self, body, validator=None):
        """Un solo intento: tras un fallo la petición pudo ejecutarse o no (resultado desconocido)."""
        return self._once(body, validator)

    def exchange_idempotent(self, body, validator=None):
        last = None
        for attempt in range(self.attempts):
            try:
                return self._once(body, validator)
            except TransportError as e:
                last = e
                if not e.retryable or attempt == self.attempts - 1:
                    raise
                time.sleep(self.backoff * (attempt + 1))
        raise last

    def request(self, text):
        return self.exchange(text)

    def ping(self):
        return self.exchange_idempotent("PING")

    def echo(self, text):
        expected = "ECHO " + text

        def check(reply):
            if reply != expected:
                raise RejectedReply("ECHO no coincide: %r" % reply[:60])
            return reply
        return self.exchange_idempotent(expected, check)

    def close(self):
        with self._lock:
            self._closed = True
            self._discard_locked()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
