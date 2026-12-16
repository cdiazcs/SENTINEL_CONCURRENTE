import hashlib
import json


def canonical_event(ev: dict) -> bytes:
    """Excluye 'id' y campos derivados como 'round' para que el hash sea estable."""
    base = {k: v for k, v in ev.items() if k not in ("id", "round")}
    return json.dumps(
        base, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def compute_event_id(ev: dict) -> str:
    return hashlib.sha256(canonical_event(ev)).hexdigest()


def make_event(
    creator: str,
    self_parent: str | None,
    other_parent: str | None,
    timestamp: float,
    payload: dict | None = None,
) -> dict:
    ev = {
        "creator": creator,
        "self_parent": self_parent,
        "other_parent": other_parent,
        "timestamp": round(float(timestamp), 6),
        "payload": payload or {},
    }
    ev["id"] = compute_event_id(ev)
    return ev


def verify_event(ev: dict) -> bool:
    if "id" not in ev:
        return False
    return compute_event_id(ev) == ev["id"]