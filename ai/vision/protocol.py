from ai.training.protocol import seal, unseal, request, load_token
from consensus.hashgraph.gossip import send_to_peer
from nodes.python.transport import parse_target


def call(address, message, token, timeout=3):
    host, port = parse_target(address)
    reply = unseal(send_to_peer(host, port, seal(dict(message, service='vision'), token), timeout), token)
    if reply.get('service') != 'vision' or reply.get('request_id') != message['request_id']:
        raise ValueError('respuesta de otro servicio o solicitud')
    if reply.get('kind') == 'ERROR':
        raise ValueError(reply.get('error', 'fallo de visión'))
    return reply
