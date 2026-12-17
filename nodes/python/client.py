"""Cliente v0.2 de SENTINEL-D (Python, solo biblioteca estándar) y CLI de eventos sintéticos.

Independiente del algoritmo: habla el contrato común y sirve igual contra un nodo standalone o,
en fases posteriores, contra Raft, Multi-Paxos, PBFT o Hashgraph.

  python -m nodes.python.client 127.0.0.1:9101 status
  python -m nodes.python.client 127.0.0.1:9102 submit-synthetic --count 3
  python -m nodes.python.client 127.0.0.1:9103 interop-check

Reglas de escritura: SUBMIT_EVENT nunca se reintenta automáticamente tras un fallo de transporte
(el resultado es DESCONOCIDO). Solo se reenvía ante NOT_LEADER, que significa "no ejecutada",
conservando el mismo eid y el mismo rid (es la misma operación lógica), y solo hacia direcciones
de la configuración autorizada (allowed). Sin allowed no se sigue ninguna redirección.
"""
import argparse
import os
import sys
import time
import uuid

if __package__ in (None, ""):
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    from nodes.python import protocol_v02 as p
    from nodes.python import transport as t
    from nodes.python import config as cfgmod
else:
    from . import protocol_v02 as p
    from . import transport as t
    from . import config as cfgmod


class UnknownOutcome(Exception):
    """La escritura pudo ejecutarse o no (timeout o conexión caída tras enviarla)."""


class RedirectRefused(Exception):
    """NOT_LEADER apuntó a una dirección no autorizada, a un nodo ya visitado o superó el límite."""


def normalize_addr(addr):
    # Normalizamos host:puerto para comparar con la lista autorizada.
    host, sep, port = str(addr).strip().rpartition(":")
    if not sep or not host or not port.isdigit() or not 1 <= int(port) <= 65535:
        raise RedirectRefused("dirección inválida: %r" % (addr,))
    return "%s:%d" % (host.lower(), int(port))


class V2Client:
    def __init__(self, transport, sender_id):
        if not p.is_id(sender_id):
            raise ValueError("sid inválido: %r" % (sender_id,))
        self.transport = transport
        self.sender_id = sender_id

    @classmethod
    def connect(cls, target, sender_id="py-cli", **kw):
        return cls(t.TcpClient.for_target(target, **kw), sender_id)

    def new_request(self, mtype, fields=None, rid=None):
        return p.Envelope(mtype, rid or p.new_request_id(), self.sender_id, fields)

    @staticmethod
    def _validator(request):
        def check(reply):
            verdict, env, detail = p.correlate(request, reply)
            if verdict != p.OK:
                raise t.RejectedReply(verdict + ": " + detail)
            return env
        return check

    def call(self, request):
        """Un intento. Para escrituras, un fallo de transporte se informa como UnknownOutcome."""
        if not p.is_request(request.type):
            raise ValueError(request.type + " no es un tipo de petición")
        body = p.encode(request)
        try:
            return self.transport.exchange(body, self._validator(request))
        except t.TransportError as e:
            if p.is_write(request.type) and e.kind in ("TIMEOUT", "CLOSED", "IO"):
                raise UnknownOutcome("resultado desconocido de %s rid=%s: %s" % (request.type, request.rid, e))
            raise

    def call_idempotent(self, request):
        if not p.is_idempotent(request.type):
            raise ValueError(request.type + " no es idempotente: use call()")
        return self.transport.exchange_idempotent(p.encode(request), self._validator(request))

    def ping(self):
        return self.call_idempotent(self.new_request("PING"))

    def status(self):
        return self.call_idempotent(self.new_request("GET_STATUS"))

    def metrics(self):
        return self.call_idempotent(self.new_request("GET_METRICS"))

    def get_events(self, start, limit):
        return self.call_idempotent(self.new_request("GET_EVENTS", {"from": str(start), "limit": str(limit)}))

    def submit_event(self, event, max_redirects=3, connect=None, allowed=None, rid=None, origin=None):
        """Envía un evento; sigue NOT_LEADER solo hacia direcciones de allowed, con el mismo eid y rid."""
        if not 0 <= max_redirects <= 10:
            raise ValueError("max_redirects fuera de 0..10")
        rid = rid or p.new_request_id()
        allow = None if allowed is None else {normalize_addr(a) for a in allowed}
        visited = set()
        start = origin or ("%s:%s" % (getattr(self.transport, "host", ""), getattr(self.transport, "port", "")))
        try:
            visited.add(normalize_addr(start))
        except RedirectRefused:
            pass
        client = self
        owned = []
        try:
            for hop in range(max_redirects + 1):
                # El mismo rid y el mismo evento en todos los saltos: es una sola operación lógica.
                reply = client.call(client.new_request("SUBMIT_EVENT", {"event": event.canonical()}, rid=rid))
                addr = reply.get("leader_addr") if reply.type == "NOT_LEADER" else None
                if addr is None or allow is None:
                    return reply
                target = normalize_addr(addr)
                if target not in allow:
                    raise RedirectRefused("redirección a una dirección no autorizada: " + target)
                if target in visited:
                    raise RedirectRefused("redirección circular hacia " + target)
                if hop == max_redirects:
                    raise RedirectRefused("se superó el límite de %d redirecciones" % max_redirects)
                visited.add(target)
                factory = connect or (lambda a: V2Client(t.TcpClient.for_target(
                    a, connect_timeout=self.transport.connect_timeout, read_timeout=self.transport.read_timeout,
                    attempts=self.transport.attempts), self.sender_id))
                client = factory(target)
                owned.append(client)
            return reply
        finally:
            for c in owned:
                c.close()

    def close(self):
        self.transport.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def synthetic_event(src="sim-py", seq=0):
    """Evento 100 % sintético: sin biometría, fotos, nombres ni datos personales."""
    return p.Event("syn-" + uuid.uuid4().hex[:16], src, int(time.time() * 1000), "synthetic.detection",
                   {"conf": "0.9000", "seq": str(seq), "zone": "lab-1"})


def interop_check(target, sid="py-cli", timeout=5.0):
    """Batería común de interoperabilidad; devuelve lista de (nombre, ok, detalle)."""
    results = []

    def check(name, fn):
        try:
            detail = fn()
            results.append((name, True, detail or ""))
        except Exception as e:  # cada fallo se informa; no se detiene la batería
            results.append((name, False, "%s: %s" % (type(e).__name__, e)))

    tc = t.TcpClient.for_target(target, connect_timeout=timeout, read_timeout=timeout)
    c = V2Client(tc, sid)
    with c:
        def v1_ping():
            r = tc.ping()
            assert r == "PONG", r

        def v1_echo(text):
            def f():
                r = tc.echo(text)
                assert r == "ECHO " + text, r
            return f

        def v2_ping():
            r = c.ping()
            assert r.type == "PONG", r

        def status():
            r = c.status()
            assert r.type == "STATUS" and r.get("proto") == "0.2", r
            return "algo=%s role=%s sid=%s" % (r.get("algo"), r.get("role"), r.sid)

        def correlation():
            req = c.new_request("PING", rid="rid-%s" % uuid.uuid4().hex[:12])
            r = c.call_idempotent(req)
            assert r.rid == req.rid, (r.rid, req.rid)
            return "rid=" + r.rid

        def submit_valid():
            ev = synthetic_event(src="sim-" + sid)
            r = c.call(c.new_request("SUBMIT_EVENT", {"event": ev.canonical()}))
            assert r.type == "ERROR" and r.get("code") == p.NOT_IMPLEMENTED, r
            return "eid=%s hash=%s" % (ev.eid, ev.sha256()[:16])

        def submit_invalid():
            rid = p.new_request_id()
            bad = "eid=e1 etype=BAD.TYPE schema=1 src=sim ts=1"
            body = "%s type=SUBMIT_EVENT rid=%s sid=%s event=%s" % (p.VERSION_TOKEN, rid, sid, p.percent_encode(bad))
            r = p.decode(tc.exchange(body))
            assert r.type == "ERROR" and r.get("code") == p.INVALID_FIELD and r.rid == rid, r

        def get_events():
            r = c.get_events(0, 10)
            assert r.type == "ERROR" and r.get("code") == p.NOT_IMPLEMENTED, r

        def no_ack():
            seen = []
            for i in range(5):
                ev = synthetic_event(src="sim-" + sid, seq=i)
                r = c.call(c.new_request("SUBMIT_EVENT", {"event": ev.canonical()}))
                seen.append(r.type)
            assert "ACK_COMMITTED" not in seen and "ACK_PENDING" not in seen, seen

        check("v1-ping", v1_ping)
        check("v1-echo-ascii", v1_echo("Hola UNI"))
        check("v1-echo-unicode", v1_echo("Ingeniería ñandú 日本 😀"))
        check("v2-ping", v2_ping)
        check("v2-status", status)
        check("v2-correlation", correlation)
        check("v2-submit-valid-not-implemented", submit_valid)
        check("v2-submit-invalid-event", submit_invalid)
        check("v2-get-events-not-implemented", get_events)
        check("v2-no-ack-without-consensus", no_ack)
    return results


def main(argv=None):
    ap = argparse.ArgumentParser(description="Cliente SENTINEL-D v0.2 (Python)")
    ap.add_argument("target", help="host:puerto")
    ap.add_argument("command", choices=["ping", "v2-ping", "status", "metrics", "submit-synthetic", "get-events",
                                        "interop-check"])
    ap.add_argument("--sid", default="py-cli")
    ap.add_argument("--count", type=int, default=1)
    ap.add_argument("--timeout-ms", type=int, default=5000)
    ap.add_argument("--config", help="clúster autorizado: NOT_LEADER solo se sigue hacia sus nodos")
    args = ap.parse_args(argv)
    timeout = args.timeout_ms / 1000.0
    allowed = None
    if args.config:
        allowed = [m.addr() for m in cfgmod.load_cluster(args.config).members]

    if args.command == "interop-check":
        results = interop_check(args.target, args.sid, timeout)
        for name, ok, detail in results:
            print("CHECK %s %s %s" % (name, "PASS" if ok else "FAIL", detail))
        failed = sum(1 for _, ok, _ in results if not ok)
        print("SUMMARY client=python target=%s pass=%d fail=%d" % (args.target, len(results) - failed, failed))
        return 0 if failed == 0 else 1

    errors = 0
    with V2Client.connect(args.target, args.sid, connect_timeout=timeout, read_timeout=timeout) as c:
        for i in range(args.count):
            try:
                if args.command == "ping":
                    print(args.target, "PING ->", c.transport.ping())
                    continue
                if args.command == "v2-ping":
                    r = c.ping()
                elif args.command == "status":
                    r = c.status()
                elif args.command == "metrics":
                    r = c.metrics()
                elif args.command == "get-events":
                    r = c.get_events(0, 10)
                else:
                    r = c.submit_event(synthetic_event(seq=i), allowed=allowed)
                print(args.target, args.command.upper(), "->", p.encode(r))
                if r.type in ("ERROR", "ERROR_BUSY"):
                    errors += 1
            except (t.TransportError, UnknownOutcome, p.ProtocolError, RedirectRefused) as e:
                print(args.target, "FALLO", e)
                return 1
    return 3 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
