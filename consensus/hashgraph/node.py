import hashlib
import threading
import time

from nodes.python import protocol_v02 as p
from nodes.python.transport import TransportError
from .dag import DAG, ForkDetected
from .event import make_event
from .gossip import GossipServer, send_to_peer, dumps
from .identity import Identity
from .storage import Store
from .virtual_vote import Consensus


class HashgraphNode:
    def __init__(self, cluster, node_id, keys_dir):
        self.cluster, self.node_id = cluster, node_id
        me = cluster.member(node_id)
        self.identity = Identity(keys_dir, node_id, [m.id for m in cluster.members], cluster.name)
        self.store = Store(me.data_dir, node_id + ':' + self.identity.context.hex())
        self.dag = DAG([m.id for m in cluster.members], validator=self.identity.verify)
        self.consensus = Consensus(self.dag)
        self.lock = threading.RLock()
        self.records, self.included, self.requests = [], set(), {}
        self.applied, self.by_eid, self.by_rid = [], {}, {}
        self.history_hash = hashlib.sha256(b'SENTINEL-HG-STATE/1').hexdigest()
        self.stats = dict(messages=0, bytes=0, errors=0, sync_ms=0)
        self.failure, self.started = None, time.monotonic()
        self.cursor, self.peer_index = {}, 0
        self.stop_event = threading.Event()
        self.server = GossipServer(me.host, me.port + 1000, self._on_message)
        for event in self.store.values('events'):
            self._validate_payload(event)
            self.dag.add_event(event)
            self.records.append(event)
            self.included.update(t['rid'] for t in event['payload'].get('transactions', []))
        for request in self.store.values('requests'):
            self.requests[request['rid']] = request
        self.consensus.update()
        persisted = self.store.decisions()
        if self.consensus.order[:len(persisted)] != persisted:
            raise ValueError('decisiones durables incompatibles con el DAG')
        self._apply()

    def _validate_payload(self, event):
        payload = event['payload']
        if set(payload) - {'transactions'}:
            raise ValueError('payload Hashgraph desconocido')
        transactions = payload.get('transactions', [])
        if not isinstance(transactions, list) or len(transactions) > 32:
            raise ValueError('lote inválido')
        for transaction in transactions:
            if set(transaction) != {'rid', 'event'} or not p.is_id(transaction['rid']):
                raise ValueError('transacción inválida')
            p.decode_event(transaction['event'])

    def _accept(self, event):
        self._validate_payload(event)
        if event['id'] in self.dag.events or event['id'] in self.dag.pending or event['id'] in self.dag.rejected:
            return
        try:
            self.dag.add_event(event)
            self.store.event(event)
        except ForkDetected as error:
            self.failure = str(error)
            raise
        except OSError as error:
            self.failure = str(error)
            raise
        self.records.append(event)
        self.included.update(t['rid'] for t in event['payload'].get('transactions', []))

    def _create(self, other=None, transactions=None):
        sp = self.dag.last_event(self.node_id)
        stamp = max([time.time()] + [self.dag.events[x]['timestamp'] + 0.000001 for x in (sp, other) if x])
        event = make_event(self.node_id, sp, other, stamp, {'transactions': transactions or []})
        self.identity.sign(event)
        self._accept(event)
        return event

    def _apply(self):
        # Persistimos las decisiones antes de exponer confirmaciones.
        self.store.finalize(self.consensus.order)
        for eid in self.consensus.order[getattr(self, 'applied_dag', 0):]:
            for tx in self.dag.events[eid]['payload'].get('transactions', []):
                ev, rid = p.decode_event(tx['event']), tx['rid']
                old_rid, old_eid = self.by_rid.get(rid), self.by_eid.get(ev.eid)
                if old_rid and old_rid['event'] != ev.canonical():
                    result = 'RID_CONFLICT'
                elif old_eid and old_eid['hash'] != ev.sha256():
                    result = 'EID_CONFLICT'
                elif old_eid:
                    result = 'DUPLICATE'
                else:
                    result = 'APPLIED'
                record = dict(event=ev.canonical(), hash=ev.sha256(), eid=ev.eid, result=result,
                              index=len(self.applied) + 1)
                if result == 'APPLIED':
                    self.applied.append(record)
                    self.by_eid[ev.eid] = record
                self.by_rid.setdefault(rid, record)
                self.history_hash = hashlib.sha256(bytes.fromhex(self.history_hash) +
                                                  dumps([rid, ev.canonical(), result]).encode()).hexdigest()
        self.applied_dag = len(self.consensus.order)

    def _on_message(self, msg):
        if msg.get('cmd') != 'SYNC' or msg.get('cluster') != self.identity.context.hex():
            raise ValueError('sincronización no autorizada')
        offset = msg.get('offset')
        if type(offset) is not int or offset < 0:
            raise ValueError('cursor inválido')
        with self.lock:
            if self.failure:
                raise ValueError('nodo no operativo')
            selected, size = [], 0
            for event in self.records[offset:]:
                length = len(dumps(event).encode())
                if size + length > 48000:
                    break
                selected.append(event)
                size += length + 1
            result = dict(ok=True, node=self.node_id, events=selected, next=offset + len(selected),
                          head=self.dag.last_event(self.node_id), cluster=self.identity.context.hex())
            self.stats['messages'] += 1
            self.stats['bytes'] += len(dumps(msg).encode()) + len(dumps(result).encode()) + 8
            return result

    def tick(self):
        with self.lock:
            if self.failure:
                return
            pending, size = [], 0
            for rid, tx in self.requests.items():
                if rid in self.included:
                    continue
                n = len(dumps(tx).encode())
                if size + n > 10000 or len(pending) >= 32:
                    break
                pending.append(tx)
                size += n
            if pending or not self.dag.last_event(self.node_id):
                self._create(transactions=pending)
        peers = [m for m in self.cluster.members if m.id != self.node_id]
        peer = peers[self.peer_index % len(peers)]
        self.peer_index += 1
        start = time.monotonic()
        try:
            offset = self.cursor.get(peer.id, 0)
            response = send_to_peer(peer.host, peer.port + 1000,
                                    dict(cmd='SYNC', cluster=self.identity.context.hex(), offset=offset), timeout=1)
            if not response.get('ok') or response.get('node') != peer.id or response.get('cluster') != self.identity.context.hex():
                raise ValueError('respuesta gossip inválida')
            if response.get('next') != offset + len(response['events']):
                raise ValueError('cursor gossip incoherente')
            with self.lock:
                for event in response['events']:
                    self._accept(event)
                self.cursor[peer.id] = response['next']
                head = response.get('head')
                if head in self.dag.events:
                    own = self.dag.last_event(self.node_id)
                    if not own or head not in self.dag.ancestors[own]:
                        self._create(other=head)
                self.consensus.update()
                self._apply()
                self.stats['sync_ms'] = int((time.monotonic() - start) * 1000)
        except (OSError, ValueError, KeyError, TransportError, p.ProtocolError) as error:
            with self.lock:
                self.stats['errors'] += 1
                if isinstance(error, ForkDetected):
                    self.failure = str(error)

    def start(self):
        self.server.start()
        def run():
            while not self.stop_event.is_set():
                try:
                    self.tick()
                except Exception as error:
                    self.failure = str(error)
                    print('Hashgraph detenido: ' + repr(error), flush=True)
                self.stop_event.wait(0.1)
        self.thread = threading.Thread(target=run, daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        if hasattr(self, 'thread'):
            self.thread.join(15)
        self.server.stop()
        self.store.close()

    def submit(self, req):
        ev = p.decode_event(req.get('event'))
        old = self.by_rid.get(req.rid)
        existing = self.by_eid.get(ev.eid)
        if old and old['event'] != ev.canonical():
            return p.error(req.rid, self.node_id, p.INVALID_FIELD, 'RID_CONFLICT')
        if existing and existing['hash'] != ev.sha256():
            return p.error(req.rid, self.node_id, p.INVALID_FIELD, 'EID_CONFLICT')
        if existing:
            return req.reply('ACK_COMMITTED', self.node_id,
                             dict(eid=ev.eid, hash=ev.sha256(), index=str(existing['index'])))
        previous = self.requests.get(req.rid)
        tx = dict(rid=req.rid, event=ev.canonical())
        if previous and previous != tx:
            return p.error(req.rid, self.node_id, p.INVALID_FIELD, 'RID_PENDING_CONFLICT')
        if not previous:
            if sum(rid not in self.included for rid in self.requests) >= 2048:
                return req.reply('ERROR_BUSY', self.node_id, {'retry_after_ms': '250'})
            self.store.request(req.rid, tx)
            self.requests[req.rid] = tx
        return req.reply('ACK_PENDING', self.node_id, dict(eid=ev.eid, hash=ev.sha256()))

    def status(self):
        return dict(algo='hashgraph', role='replica', proto=p.VERSION,
                    uptime_ms=str(int((time.monotonic() - self.started) * 1000)),
                    x_commit=str(len(self.applied)), x_applied=str(len(self.applied)), x_events=str(len(self.applied)),
                    x_hash=self.history_hash, x_history=self.history_hash, x_health='failed' if self.failure else 'ok',
                    x_round=str(max(self.dag.rounds.values(), default=0)), x_dag=str(len(self.dag.events)),
                    x_witnesses=str(sum(map(len, self.dag.witnesses.values()))),
                    x_famous=str(sum(self.consensus.fame.values())), x_decided=str(self.consensus.decided_round + 1),
                    x_pending=str(sum(r not in self.by_rid for r in self.requests)), x_sync_ms=str(self.stats['sync_ms']),
                    x_failure=(self.failure or 'none')[:256], x_gossip_messages=str(self.stats['messages']),
                    x_gossip_bytes=str(self.stats['bytes']), x_gossip_errors=str(self.stats['errors']))
