import argparse
import socket
import struct
from concurrent.futures import ThreadPoolExecutor

MAX_FRAME = 65536

def read_exact(conn, n):
    data = bytearray()
    while len(data) < n:
        chunk = conn.recv(n - len(data))
        if not chunk:
            raise EOFError()
        data.extend(chunk)
    return bytes(data)

def handle(conn):
    with conn:
        conn.settimeout(10)
        try:
            while True:
                n = struct.unpack('!I', read_exact(conn, 4))[0]
                if not 1 <= n <= MAX_FRAME:
                    return
                msg = read_exact(conn, n).decode('utf-8')
                reply = 'PONG' if msg == 'PING' else msg if msg.startswith('ECHO ') else 'ERROR UNKNOWN_COMMAND'
                raw = reply.encode('utf-8')
                conn.sendall(struct.pack('!I', len(raw)) + raw)
        except (EOFError, OSError, UnicodeError):
            return

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=9101)
    args = parser.parse_args()
    with socket.socket() as server, ThreadPoolExecutor(max_workers=32) as pool:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((args.host, args.port))
        server.listen(64)
        print(f'Python TCP {args.host}:{args.port}', flush=True)
        while True:
            conn, _ = server.accept()
            pool.submit(handle, conn)

if __name__ == '__main__':
    main()
