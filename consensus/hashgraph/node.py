import time
import threading
from .event import make_event, verify_event
from .dag import DAG
from .gossip import GossipServer, send_to_peer
from .virtual_vote import total_order, verify_order, compute_famous_witnesses


class HashgraphNode:
    def __init__(self, node_id: str, host: str, port: int, peers: list[tuple[str, int]]):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.peers = peers
        self.dag = DAG()
        self.lock = threading.Lock()
        self.server = GossipServer(host, port, self._on_message)

    def start(self):
        self.server.start()

    def stop(self):
        self.server.stop()

    def _create_merge_event_locked(self):
        """Crea un evento propio que fusiona el último evento de otro creador."""
        sp = self.dag.last_event(self.node_id)
        op = None
        for c in self.dag.creators():
            if c == self.node_id:
                continue
            cand = self.dag.last_event(c)
            if cand and (
                op is None or self.dag.rounds.get(cand, 0) >= self.dag.rounds.get(op, 0)
            ):
                op = cand
        if op is None:
            return None
        ev = make_event(self.node_id, sp, op, time.time(), {"merge": True})
        self.dag.add_event(ev)
        return ev

    def _on_message(self, msg: dict) -> dict:
        cmd = msg.get("cmd")
        if cmd == "PING":
            return {"ok": True, "node": self.node_id, "events": len(self.dag.events)}
        if cmd == "SYNC":
            known = set(msg.get("known", []))
            with self.lock:
                missing = [
                    ev for eid, ev in self.dag.events.items() if eid not in known
                ]
            return {"ok": True, "events": missing, "node": self.node_id}
        if cmd == "EVENTS":
            added = 0
            with self.lock:
                for ev in msg.get("events", []):
                    if verify_event(ev) and self.dag.add_event(ev):
                        added += 1
                if added > 0:
                    self._create_merge_event_locked()
            return {"ok": True, "added": added, "node": self.node_id}
        return {"ok": False, "error": "unknown command"}

    def create_event(self, payload: dict | None = None) -> dict:
        with self.lock:
            sp = self.dag.last_event(self.node_id)
            op = None
            for c in self.dag.creators():
                if c == self.node_id:
                    continue
                cand = self.dag.last_event(c)
                if cand and (
                    op is None or self.dag.rounds.get(cand, 0) >= self.dag.rounds.get(op, 0)
                ):
                    op = cand
            ev = make_event(self.node_id, sp, op, time.time(), payload or {})
            self.dag.add_event(ev)
            return ev

    def gossip_once(self) -> dict:
        report = {}
        for host, port in self.peers:
            try:
                with self.lock:
                    known = list(self.dag.events.keys())
                resp = send_to_peer(host, port, {"cmd": "SYNC", "known": known})
                incoming = resp.get("events", [])
                added = 0
                with self.lock:
                    for ev in incoming:
                        if verify_event(ev) and self.dag.add_event(ev):
                            added += 1
                    if added > 0:
                        self._create_merge_event_locked()
                report[f"{host}:{port}"] = {
                    "added": added,
                    "received": len(incoming),
                }
                with self.lock:
                    outgoing = list(self.dag.events.values())
                if outgoing:
                    send_to_peer(host, port, {"cmd": "EVENTS", "events": outgoing})
            except OSError as e:
                report[f"{host}:{port}"] = {"error": str(e)}
        return report

    def order(self):
        with self.lock:
            order = total_order(self.dag)
            ok, msg = verify_order(self.dag, order)
            famous = compute_famous_witnesses(self.dag)
            return {
                "node": self.node_id,
                "events": len(self.dag.events),
                "order": order,
                "causal_ok": ok,
                "causal_msg": msg,
                "famous_count": sum(1 for v in famous.values() if v),
                "rounds": sorted(set(self.dag.rounds.values())),
            }