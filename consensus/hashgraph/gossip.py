import socket, struct, json, threading

MAX_FRAME = 10 * 1024 * 1024  # 10 MB para lotes de eventos

def read_exact(conn, n):
    data = bytearray()
    while len(data) < n:
        chunk = conn.recv(n - len(data))
        if not chunk:
            raise EOFError()
        data.extend(chunk)
    return bytes(data)

def send_frame(conn, obj: dict):
    raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
    conn.sendall(struct.pack("!I", len(raw)) + raw)

def recv_frame(conn) -> dict:
    n = struct.unpack("!I", read_exact(conn, 4))[0]
    if n > MAX_FRAME:
        raise ValueError("frame too large")
    return json.loads(read_exact(conn, n).decode("utf-8"))

class GossipServer:
    def __init__(self, host: str, port: int, on_message):
        self.host = host
        self.port = port
        self.on_message = on_message
        self._sock = None
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        self._sock = socket.socket()
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((self.host, self.port))
        self._sock.listen(32)
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self):
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except OSError:
                break
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _handle(self, conn):
        with conn:
            conn.settimeout(10)
            try:
                msg = recv_frame(conn)
                resp = self.on_message(msg)
                send_frame(conn, resp)
            except (EOFError, OSError, ValueError, json.JSONDecodeError):
                return

    def stop(self):
        self._stop.set()
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass

def send_to_peer(host: str, port: int, msg: dict, timeout: float = 5.0) -> dict:
    with socket.create_connection((host, port), timeout=timeout) as s:
        s.settimeout(timeout)
        send_frame(s, msg)
        return recv_frame(s)