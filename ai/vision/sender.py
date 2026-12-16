import socket, struct

MAX_FRAME = 65536

def send_message(host: str, port: int, message: str, timeout: float = 5.0) -> str:
    with socket.create_connection((host, port), timeout=timeout) as s:
        s.settimeout(timeout)
        raw = message.encode("utf-8")
        s.sendall(struct.pack("!I", len(raw)) + raw)
        hdr = s.recv(4)
        if len(hdr) < 4:
            return ""
        n = struct.unpack("!I", hdr)[0]
        buf = bytearray()
        while len(buf) < n:
            chunk = s.recv(n - len(buf))
            if not chunk:
                break
            buf.extend(chunk)
        return buf.decode("utf-8", errors="replace")