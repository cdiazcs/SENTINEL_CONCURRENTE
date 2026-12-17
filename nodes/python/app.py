"""Lógica de aplicación v0.1 + v0.2 de un nodo independiente (sin consenso ni almacenamiento).

Mismo comportamiento que ApplicationHandler.java (Fase II-A):
  PING -> PONG; GET_STATUS -> STATUS algo=none role=standalone; GET_METRICS -> contadores reales;
  SUBMIT_EVENT -> valida el evento y responde ERROR NOT_IMPLEMENTED; GET_EVENTS -> ERROR NOT_IMPLEMENTED;
  un tipo de respuesta como petición -> ERROR UNEXPECTED_TYPE.
Nunca emite ACK_PENDING ni ACK_COMMITTED: exigen una decisión de consenso que aún no existe.
"""
import threading
import time

from . import protocol_v02 as p

V1_PONG = "PONG"
V1_UNKNOWN = "ERROR UNKNOWN_COMMAND"


def handle_v1(body):
    if body == "PING":
        return V1_PONG
    if body.startswith("ECHO "):
        return body
    return V1_UNKNOWN


class Counters:
    """Contadores del transporte y del protocolo protegidos por un lock."""

    NAMES = ("accepted", "busy", "completed", "discarded", "open", "queued", "rejected_limit",
             "rejected_queue", "v1_requests", "v2_errors", "v2_requests")

    def __init__(self):
        self._lock = threading.Lock()
        self._v = {n: 0 for n in self.NAMES}

    def add(self, name, delta=1):
        with self._lock:
            self._v[name] += delta

    def snapshot(self):
        with self._lock:
            return dict(self._v)


class ApplicationHandler:
    def __init__(self, node_id, counters=None, v1_only=False):
        if not p.is_id(node_id):
            raise ValueError("node_id no cumple la gramática de identificador: %r" % (node_id,))
        self.node_id = node_id
        self.counters = counters or Counters()
        self.v1_only = v1_only
        self._start = time.monotonic()

    def handle(self, body):
        """Enrutado: cuerpos que empiezan por 'SENTINEL/' van a v0.2; el resto a v0.1 sin cambios."""
        if not self.v1_only and p.is_v2(body):
            return self.handle_v2(body)
        self.counters.add("v1_requests")
        return handle_v1(body)

    def handle_v2(self, body):
        self.counters.add("v2_requests")
        try:
            reply = self._dispatch(p.decode(body))
        except p.ProtocolError as e:
            reply = p.error_for(e, self.node_id)
        if reply.type == "ERROR":
            self.counters.add("v2_errors")
        try:
            return p.encode(reply)
        except p.ProtocolError:
            self.counters.add("v2_errors")
            return p.encode(p.error(reply.rid, self.node_id, p.INTERNAL, "respuesta interna inválida"))

    def _dispatch(self, req):
        if not p.is_request(req.type):
            return p.error(req.rid, self.node_id, p.UNEXPECTED_TYPE,
                           req.type + " es un tipo de respuesta, no de petición")
        if req.type == "PING":
            return req.reply("PONG", self.node_id)
        if req.type == "GET_STATUS":
            uptime = int((time.monotonic() - self._start) * 1000)
            return req.reply("STATUS", self.node_id, {"algo": "none", "proto": p.VERSION, "role": "standalone",
                                                      "uptime_ms": str(uptime)})
        if req.type == "GET_METRICS":
            snap = self.counters.snapshot()
            return req.reply("METRICS", self.node_id, {k: str(v) for k, v in snap.items()})
        if req.type == "SUBMIT_EVENT":
            # El evento ya fue validado por decode(); un evento inválido produce INVALID_FIELD.
            return p.error(req.rid, self.node_id, p.NOT_IMPLEMENTED,
                           "evento válido pero no registrado: sin consenso ni almacenamiento en la Fase I")
        if req.type == "GET_EVENTS":
            return p.error(req.rid, self.node_id, p.NOT_IMPLEMENTED, "no existe registro de eventos en la Fase I")
        raise AssertionError("petición sin manejar: " + req.type)
