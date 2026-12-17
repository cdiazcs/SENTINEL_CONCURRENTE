import hashlib
import hmac
import json
import secrets
from pathlib import Path

from consensus.hashgraph.gossip import send_to_peer

VERSION = 'SENTINEL-TRAIN/1'


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False).encode()


def seal(message, token):
    body = dict(message, version=VERSION)
    raw = canonical(body)
    return dict(body=body, length=len(raw), sha256=hashlib.sha256(raw).hexdigest(),
                mac=hmac.new(token.encode(), raw, hashlib.sha256).hexdigest())


def unseal(message, token):
    body = message['body']
    raw = canonical(body)
    if body.get('version') != VERSION or message['length'] != len(raw) or message['sha256'] != hashlib.sha256(raw).hexdigest():
        raise ValueError('integridad o versión de entrenamiento inválida')
    if not hmac.compare_digest(message['mac'], hmac.new(token.encode(), raw, hashlib.sha256).hexdigest()):
        raise ValueError('autenticación de entrenamiento inválida')
    return body


def request(kind, **fields):
    return dict(kind=kind, request_id=secrets.token_hex(12), **fields)


def call(address, message, token, timeout=5):
    from nodes.python.transport import parse_target
    host, port = parse_target(address)
    reply = unseal(send_to_peer(host, port, seal(message, token), timeout), token)
    for key in ('request_id', 'job', 'task', 'attempt'):
        if key in message and reply.get(key) != message[key]:
            raise ValueError('respuesta de otro intento o solicitud')
    if reply.get('kind') == 'TASK_ERROR':
        raise ValueError(reply.get('error', 'error remoto'))
    return reply


def load_token(path):
    token = Path(path).read_text().strip()
    if len(token) < 32:
        raise ValueError('se requiere un token compartido de al menos 32 caracteres')
    return token
