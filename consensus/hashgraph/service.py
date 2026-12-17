from nodes.python.app import ApplicationHandler
from nodes.python import protocol_v02 as p


class HashgraphService(ApplicationHandler):
    def __init__(self, node, counters):
        super().__init__(node.node_id, counters)
        self.node = node

    def _dispatch(self, req):
        with self.node.lock:
            if req.type == 'PING':
                return req.reply('PONG', self.node_id)
            if req.type == 'GET_STATUS':
                return req.reply('STATUS', self.node_id, self.node.status())
            if req.type == 'GET_METRICS':
                fields = {k: str(v) for k, v in self.counters.snapshot().items()}
                fields.update({'x_gossip_' + k: str(v) for k, v in self.node.stats.items()})
                return req.reply('METRICS', self.node_id, fields)
            if self.node.failure:
                return p.error(req.rid, self.node_id, p.INTERNAL, 'almacenamiento o consenso no operativo')
            if req.type == 'SUBMIT_EVENT':
                return self.node.submit(req)
            if req.type == 'GET_EVENTS':
                start, limit = int(req.get('from')), int(req.get('limit'))
                events = []
                reply = req.reply('EVENTS', self.node_id, {'count': '0', 'next': str(start)})
                for record in self.node.applied[start:start + limit]:
                    candidate = events + [p.decode_event(record['event'])]
                    page = req.reply('EVENTS', self.node_id, dict(count=str(len(candidate)),
                                     next=str(start + len(candidate)), events=p.join_event_list(candidate)))
                    try:
                        p.encode(page)
                    except p.ProtocolError:
                        break
                    events, reply = candidate, page
                return reply
            return p.error(req.rid, self.node_id, p.UNEXPECTED_TYPE, 'se esperaba una petición')
