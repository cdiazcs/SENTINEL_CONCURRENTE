import json
from nodes.python.node import NodeServer
from nodes.python.transport import TcpClient


def dumps(value):
    return json.dumps(value, separators=(',', ':'), ensure_ascii=False, allow_nan=False)


class JsonHandler:
    def __init__(self, callback):
        self.callback = callback

    def handle(self, body):
        try:
            request = json.loads(body)
            if not isinstance(request, dict):
                raise ValueError('se esperaba un objeto')
            return dumps(self.callback(request))
        except (ValueError, KeyError, TypeError) as error:
            return dumps({'ok': False, 'error': str(error)[:200]})


class GossipServer:
    def __init__(self, host, port, on_message):
        self.server = NodeServer(host, port, 'tcp-json', workers=8, queue_capacity=16, max_connections=32, read_timeout=3)
        self.server.handler = JsonHandler(on_message)
        self.thread = None

    def start(self):
        import threading
        self.server.start()
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def stop(self):
        if self.server._listener is None:
            return
        self.server.close()
        if self.thread:
            self.thread.join(4)


def send_to_peer(host, port, msg, timeout=3):
    with TcpClient(host, port, connect_timeout=timeout, read_timeout=timeout) as client:
        return json.loads(client.exchange(dumps(msg)))
