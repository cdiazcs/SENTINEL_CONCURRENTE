"""Adaptador TCP de visión: trama v0.1 (4 bytes big-endian + UTF-8 estricto) y envío de eventos v0.2.

Reutiliza nodes/python/transport.py: lectura exacta de cabecera y cuerpo, validación de tamaño
(1..65536), UTF-8 estricto y errores explícitos (nunca devuelve una respuesta vacía en silencio).
"""
from nodes.python import transport as _t
from nodes.python.client import UnknownOutcome, V2Client

MAX_FRAME = _t.MAX_FRAME
TransportError = _t.TransportError


def send_message(host: str, port: int, message: str, timeout: float = 5.0) -> str:
    """Envía un mensaje v0.1 (p. ej. 'PING' o 'ECHO ...') y devuelve la respuesta completa.

    Lanza TransportError (TIMEOUT, CLOSED, CONNECT, IO o FRAME) en lugar de devolver ''.
    Un solo intento: el llamador decide si reintentar.
    """
    with _t.TcpClient(host, port, connect_timeout=timeout, read_timeout=timeout, attempts=1) as c:
        return c.request(message)


def submit_event(target: str, event, sender_id: str = "vision", timeout: float = 5.0):
    """Envía un evento canónico v0.2 (SUBMIT_EVENT). Devuelve el Envelope de respuesta.

    Hoy un nodo standalone responde ERROR NOT_IMPLEMENTED: no hay consenso ni almacenamiento.
    Un fallo tras enviar se informa como UnknownOutcome (no se reintenta automáticamente).
    """
    with V2Client.connect(target, sender_id, connect_timeout=timeout, read_timeout=timeout, attempts=1) as c:
        return c.submit_event(event)


__all__ = ["send_message", "submit_event", "TransportError", "UnknownOutcome", "MAX_FRAME"]


class ClusterSender:
    def __init__(self, config_path, pbft_binary=None, pbft_keys=None):
        from client.cluster_client import ClusterClient
        self.client = ClusterClient.from_file(config_path, sender_id='vision', connect_timeout=.5, read_timeout=2)
        self.config_path, self.pbft_binary, self.pbft_keys = str(config_path), pbft_binary, pbft_keys
        if self.client.algo not in ('raft', 'multipaxos', 'pbft', 'hashgraph'):
            raise ValueError('algoritmo sin deduplicación verificada')
        if self.client.algo == 'pbft' and (not pbft_binary or not pbft_keys):
            raise ValueError('PBFT requiere verificador Go y claves públicas')

    def submit(self, event, rid):
        if self.client.algo != 'pbft':
            result = self.client.submit(event, rid=rid, max_attempts=len(self.client.cluster.members), backoff=0)
            if result['outcome'] == 'rejected' and (result.get('detail') or '').startswith('INTERNAL:'):
                result.update(outcome='error', detail='fallo interno; el resultado requiere reintento con los mismos identificadores')
            return result
        import json, subprocess
        from nodes.python import protocol_v02 as p
        request = p.encode(p.Envelope('SUBMIT_EVENT', rid, 'vision', {'event':event.canonical()}))
        result = subprocess.run([str(self.pbft_binary), 'submit-event', '-config', self.config_path, '-keys', str(self.pbft_keys),
                                 '-deadline', '3s'], input=request, capture_output=True, text=True, timeout=8)
        if result.returncode:
            return dict(outcome='error', detail='verificador PBFT no disponible; no se confirma')
        response = json.loads(result.stdout)
        if response.get('eid') != event.eid or response.get('rid') != rid or response.get('hash') != event.sha256():
            return dict(outcome='error', detail='respuesta PBFT de otra operación')
        required=(len(self.client.cluster.members)-1)//3+1
        if response.get('outcome') == 'committed' and (response.get('verified') is not True or len(set(response.get('matching', []))) < required):
            return dict(outcome='error', detail='confirmación PBFT insuficiente')
        return response

    def close(self):
        self.client.close()


class OutboxSender:
    def __init__(self, outbox, sender, replicator=None):
        import threading
        self.outbox, self.sender = outbox, sender
        self.stop_event = threading.Event()
        self.thread = None
        self.failure = None
        self.replicator = replicator

    def once(self):
        from nodes.python import protocol_v02 as p
        row = self.outbox.claim()
        if not row:
            return False
        try:
            event = p.decode_event(row['canonical'])
            if self.replicator:
                sha = event.payload.get('evidence')
                if not sha:
                    result = dict(outcome='error', detail='WAITING_EVIDENCE: falta evidencia; evento conservado')
                else:
                    receipt = self.replicator.ensure(sha)
                    if receipt['policy_met']:
                        result = dict(self.sender.submit(event, row['rid']), evidence=receipt)
                    else:
                        result = dict(outcome='error', detail='WAITING_EVIDENCE: política sin cumplir', evidence=receipt)
            else:
                result = self.sender.submit(event, row['rid'])
        except Exception as error:
            result = dict(outcome='error', detail=type(error).__name__)
        self.outbox.finish(row['eid'], result)
        return True

    def start(self):
        import threading
        def run():
            while not self.stop_event.is_set():
                try:
                    if not self.once():
                        self.stop_event.wait(.1)
                except Exception as error:
                    self.failure = type(error).__name__
                    self.stop_event.set()
        self.thread = threading.Thread(target=run, daemon=True, name='vision-outbox')
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        if self.thread:
            self.thread.join(15)
            if self.thread.is_alive():
                raise RuntimeError('el emisor no terminó')
        self.sender.close()
