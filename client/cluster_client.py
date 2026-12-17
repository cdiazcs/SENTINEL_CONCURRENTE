# Cliente de clúster de SENTINEL-D (Python, solo biblioteca estándar).
# Habla SENTINEL/0.2 por sockets TCP con cada nodo configurado; no conoce las clases internas del consenso.
# Lo usa el dashboard (client/server.py), pero no depende de HTTP.
import os
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from nodes.python import config as cfgmod  # noqa: E402
from nodes.python import protocol_v02 as p  # noqa: E402
from nodes.python import transport as t  # noqa: E402
from nodes.python.client import RedirectRefused, UnknownOutcome, V2Client  # noqa: E402

# Algoritmos con servicios TCP reales verificados.
IMPLEMENTED_ALGOS = frozenset({"raft", "multipaxos", "pbft", "hashgraph"})
# Algoritmos que deduplican por eid y rid (RF-61..65, MP-33, PB-21): reintentar con el mismo rid es seguro.
DEDUP_ALGOS = frozenset({"raft", "multipaxos", "pbft", "hashgraph"})
# Campos propios de cada algoritmo que el dashboard muestra tal cual los informa el nodo.
EXTRA_FIELDS = ("x_view", "x_status", "x_primary", "x_stable", "x_ballot", "x_decided", "x_history", "x_quorum", "x_f",
                "x_pending", "x_round", "x_dag", "x_witnesses", "x_famous", "x_sync_ms", "x_failure", "x_gossip_messages", "x_gossip_bytes", "x_gossip_errors")


def quorum_for(algo, n):
    # PBFT necesita 2f+1 réplicas con n = 3f+1; Raft y Multi-Paxos, una mayoría simple.
    if algo == "hashgraph":
        return 2 * n // 3 + 1
    if algo == "pbft":
        return 2 * ((n - 1) // 3) + 1
    return n // 2 + 1


def labels_for(algo):
    if algo == "hashgraph":
        return {"leader": "r?plicas", "term": "ronda", "quorum_rule": "m?s de 2n/3 creadores distintos"}
    if algo == "pbft":
        return {"leader": "primario", "term": "vista", "quorum_rule": "2f+1 de 3f+1 (BFT)"}
    if algo == "multipaxos":
        return {"leader": "líder", "term": "ballot", "quorum_rule": "mayoría n/2+1 (CFT)"}
    return {"leader": "líder", "term": "término", "quorum_rule": "mayoría n/2+1 (CFT)"}


def _int(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def iso_utc(ms):
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def event_view(ev, seq):
    # Solo mostramos lo que trae el evento: nada de nombres, cámaras o confianza inventados.
    payload = dict(ev.payload)
    vision = ev.etype.startswith("vision.")
    return {
        "seq": seq,
        "eid": ev.eid,
        "ts": ev.ts,
        "ts_utc": iso_utc(ev.ts),
        "src": ev.src,
        "etype": ev.etype,
        "synthetic": ev.etype.startswith("synthetic.") or ev.src.startswith("sim"),
        "camera": payload.get("cam") or payload.get("camera") or (ev.src if vision else None),
        "person": payload.get("pid") or payload.get("person"),
        "confidence": payload.get("conf"),
        "model_version": payload.get("model"),
        "result": payload.get("result"),
        "distance": payload.get("distance"),
        "evidence": payload.get("evidence"),
        "payload": payload,
        "hash": ev.sha256(),
        "status": "committed",
    }


def summarize(algo, nodes):
    # Resumen del clúster visto desde el dashboard: no es una prueba de consenso.
    n = len(nodes)
    majority = quorum_for(algo, n)
    labels = labels_for(algo)
    up = [x for x in nodes if x["reachable"]]
    claims = {}
    for x in up:
        if x.get("leader") and x.get("term") is not None:
            key = (x["leader"], x["term"])
            claims[key] = claims.get(key, 0) + 1
    agreed = None
    for (lid, term), count in sorted(claims.items(), key=lambda kv: -kv[1]):
        me = next((x for x in up if x["id"] == lid), None)
        if count >= majority and me is not None and me.get("role") == "leader" and me.get("term") == term:
            agreed = {"id": lid, "term": term, "acknowledged_by": count}
            break
    terms = sorted({x["term"] for x in up if x.get("term") is not None})
    commits = [x["commit"] for x in up if x.get("commit") is not None]
    top = max(commits) if commits else None
    lagging = [x["id"] for x in up if top is not None and x.get("commit") is not None and x["commit"] < top]
    failed = [x["id"] for x in up if x.get("health") not in (None, "ok")]
    warnings = []
    down = [x["id"] for x in nodes if not x["reachable"]]
    if down:
        warnings.append({"code": "node_down", "text": "Sin respuesta: " + ", ".join(down)})
    if algo not in IMPLEMENTED_ALGOS:
        warnings.append({"code": "algo_unavailable", "text": "Algoritmo '%s' aún no implementado en SENTINEL-D" % algo})
    elif agreed is None and algo != "hashgraph":
        warnings.append({"code": "no_leader", "text": "No hay un %s reconocido por un quorum (%s)" % (labels["leader"], labels["quorum_rule"])})
    if len(terms) > 1:
        warnings.append({"code": "terms_differ", "text": "Valores de %s distintos entre nodos: %s" % (labels["term"], terms)})
    if lagging:
        warnings.append({"code": "lagging", "text": "Nodos atrasados respecto al mayor commitIndex: " + ", ".join(lagging)})
    if failed:
        warnings.append({"code": "node_failed", "text": "Nodos no operativos: " + ", ".join(failed)})
    if len(up) < majority:
        warnings.append({"code": "no_majority", "text": "El dashboard no alcanza a un quorum de nodos (%d de %d)" % (majority, n)})
    matching = {}
    for node in up:
        if node.get("hash") and node.get("events") is not None:
            key = (node["events"], node["hash"])
            matching[key] = matching.get(key, 0) + 1
    return {
        "history_matches": max(matching.values(), default=0),
        "configured": n,
        "reachable": len(up),
        "majority": majority,
        "majority_reachable": len(up) >= majority,
        "quorum": majority,
        "quorum_rule": labels["quorum_rule"],
        "leader_label": labels["leader"],
        "term_label": labels["term"],
        "leader": agreed,
        "terms": terms,
        "max_commit": top,
        "lagging": lagging,
        "failed": failed,
        # Evidencia débil: una mayoría reconoce al mismo líder y término. No prueba que los nodos se vean entre sí.
        "quorum_evidence": ("primary-acknowledged-by-2f+1" if algo == "pbft" else "leader-acknowledged-by-majority") if agreed else "none",
        "warnings": warnings,
    }


class ClusterClient:
    def __init__(self, cluster, sender_id="dashboard", connect_timeout=1.0, read_timeout=2.0, max_workers=8):
        if not p.is_id(sender_id):
            raise ValueError("sid inválido")
        self.cluster = cluster
        self.sender_id = sender_id
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.members = [(m.id, m.addr()) for m in cluster.members]
        self.allowed = [a for _, a in self.members]
        # Un pool acotado: un nodo lento no bloquea a los demás y no se crean hilos sin límite.
        self._pool = ThreadPoolExecutor(max_workers=max(2, min(max_workers, 32)), thread_name_prefix="cluster")
        self._last_leader = None

    @classmethod
    def from_file(cls, path, **kw):
        return cls(cfgmod.load_cluster(path), **kw)

    @property
    def algo(self):
        return self.cluster.algo

    def addr_of(self, node_id):
        for mid, addr in self.members:
            if mid == node_id:
                return addr
        raise KeyError(node_id)

    def _client(self, addr, attempts=1):
        tc = t.TcpClient.for_target(addr, connect_timeout=self.connect_timeout, read_timeout=self.read_timeout,
                                    attempts=attempts, backoff=0.05)
        return V2Client(tc, self.sender_id)

    def close(self):
        self._pool.shutdown(wait=False, cancel_futures=True)

    # ------------------------------------------------------------------ estado

    def status_of(self, node_id, addr):
        view = {"id": node_id, "addr": addr, "reachable": False, "latency_ms": None, "error": None,
                "algo": None, "role": None, "leader": None, "term": None, "commit": None, "applied": None,
                "last": None, "events": None, "hash": None, "health": None, "uptime_ms": None, "extra": {}}
        t0 = time.monotonic()
        try:
            with self._client(addr) as c:
                r = c.status()
        except (t.TransportError, p.ProtocolError, OSError, ValueError) as e:
            view["error"] = "%s" % e
            return view
        view["latency_ms"] = round((time.monotonic() - t0) * 1000, 1)
        if r.type != "STATUS":
            view["error"] = "respuesta %s: %s" % (r.type, r.get("msg") or r.get("code") or "")
            return view
        view.update({
            "reachable": True,
            "sid": r.sid,
            "algo": r.get("algo"),
            "role": r.get("role"),
            "leader": r.get("leader"),
            "term": _int(r.get("term")),
            "commit": _int(r.get("x_commit")),
            "applied": _int(r.get("x_applied")),
            "last": _int(r.get("x_last")),
            "events": _int(r.get("x_events")),
            "hash": r.get("x_hash"),
            "health": r.get("x_health"),
            "uptime_ms": _int(r.get("uptime_ms")),
            "extra": {k: r.get(k) for k in EXTRA_FIELDS if r.get(k) is not None},
        })
        return view

    def snapshot(self):
        # Consultamos todos los nodos a la vez; cada consulta tiene su propio timeout.
        t0 = time.monotonic()
        futures = [self._pool.submit(self.status_of, mid, addr) for mid, addr in self.members]
        nodes = [f.result() for f in futures]
        summary = summarize(self.algo, nodes)
        if summary["leader"]:
            self._last_leader = summary["leader"]["id"]
        return {
            "cluster": self.cluster.name,
            "algo": self.algo,
            "implemented": self.algo in IMPLEMENTED_ALGOS,
            "taken_at": iso_utc(int(time.time() * 1000)),
            "elapsed_ms": round((time.monotonic() - t0) * 1000, 1),
            "nodes": nodes,
            "summary": summary,
        }

    def metrics(self):
        def one(mid, addr):
            try:
                with self._client(addr) as c:
                    r = c.metrics()
                if r.type != "METRICS":
                    return {"id": mid, "addr": addr, "reachable": True, "error": r.type, "metrics": None}
                return {"id": mid, "addr": addr, "reachable": True, "error": None,
                        "metrics": {k: _int(v) for k, v in sorted(r.fields.items())}}
            except (t.TransportError, p.ProtocolError, OSError, ValueError) as e:
                return {"id": mid, "addr": addr, "reachable": False, "error": str(e), "metrics": None}
        futures = [self._pool.submit(one, mid, addr) for mid, addr in self.members]
        return {"cluster": self.cluster.name, "algo": self.algo, "nodes": [f.result() for f in futures]}

    # ------------------------------------------------------------------ eventos

    def events(self, node_id, start, limit):
        # Página de eventos confirmados de un nodo concreto (lectura local, no linealizable).
        addr = self.addr_of(node_id)
        with self._client(addr, attempts=2) as c:
            st = c.status()
            r = c.get_events(start, limit)
        if r.type != "EVENTS":
            raise p.ProtocolError(r.get("code") or "INTERNAL", r.get("msg") or r.type)
        evs = p.decode_event_list(r.get("events")) if r.get("events") else []
        node_events = _int(st.get("x_events")) if st.type == "STATUS" else None
        return {
            "cluster": self.cluster.name,
            "source": node_id,
            "addr": addr,
            "from": start,
            "next": int(r.get("next")),
            "count": len(evs),
            "scope": r.get("x_scope") or "local",
            "applied": _int(r.get("x_applied")),
            "node_events": node_events,
            # El nodo tiene menos eventos que los que ya se mostraron: está atrasado.
            "behind": node_events is not None and node_events < start,
            "events": [event_view(ev, start + i + 1) for i, ev in enumerate(evs)],
        }

    # ------------------------------------------------------------------ escrituras

    def submit(self, event, rid=None, max_attempts=3, backoff=0.2):
        # Una operación lógica: el mismo eid y el mismo rid en todos los intentos.
        rid = rid or p.new_request_id()
        order = [a for _, a in self.members]
        if self._last_leader:
            lead = self.addr_of(self._last_leader)
            order = [lead] + [a for a in order if a != lead]
        result = {"eid": event.eid, "rid": rid, "hash": event.sha256(), "outcome": "error", "type": None,
                  "index": None, "attempts": 0, "target": None, "detail": None}
        retry_unknown = self.algo in DEDUP_ALGOS
        for attempt in range(max(1, min(max_attempts, 10))):
            addr = order[attempt % len(order)]
            result["attempts"] = attempt + 1
            result["target"] = addr
            try:
                with self._client(addr) as c:
                    r = c.submit_event(event, max_redirects=len(self.members), allowed=self.allowed, rid=rid)
            except RedirectRefused as e:
                result.update(outcome="error", detail="redirección rechazada: %s" % e)
                return result
            except UnknownOutcome as e:
                result.update(outcome="unknown", detail=str(e))
                if not retry_unknown:
                    return result
                time.sleep(backoff)
                continue
            except (t.TransportError, p.ProtocolError, OSError) as e:
                result.update(outcome="error", detail=str(e))
                time.sleep(backoff)
                continue
            result["type"] = r.type
            if r.type == "ACK_COMMITTED":
                result.update(outcome="committed", index=_int(r.get("index")), detail=None)
                return result
            if r.type == "ACK_PENDING":
                result.update(outcome="pending", detail="sin decisión de consenso dentro del plazo")
                return result
            if r.type == "ERROR_BUSY":
                result.update(outcome="busy", detail="nodo ocupado")
                time.sleep(min(2.0, (_int(r.get("retry_after_ms")) or 100) / 1000.0))
                continue
            if r.type == "NOT_LEADER":
                result.update(outcome="not_leader", detail="sin líder conocido")
                time.sleep(backoff)
                continue
            result.update(outcome="rejected", detail="%s: %s" % (r.get("code"), r.get("msg") or ""))
            return result
        return result


def synthetic_event(run, seq):
    # Evento 100 % sintético para demostraciones: sin biometría, fotos ni datos personales.
    return p.Event("demo-%s-%d" % (run, seq), "sim-dashboard", int(time.time() * 1000), "synthetic.demo",
                   {"seq": str(seq), "zone": "lab-%d" % (seq % 3)})


def new_run_id():
    return uuid.uuid4().hex[:10]
