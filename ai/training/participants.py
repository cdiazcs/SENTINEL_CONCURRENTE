import json, os, uuid, threading
from datetime import datetime

LOCK = threading.Lock()
BASE = os.path.join("data", "participants.json")

def _load():
    if not os.path.exists(BASE):
        return {}
    with open(BASE, "r", encoding="utf-8") as f:
        return json.load(f)

def _save(data):
    os.makedirs(os.path.dirname(BASE), exist_ok=True)
    with open(BASE, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)

def register_participant(name: str, authorized: bool = True) -> dict:
    with LOCK:
        data = _load()
        pid = str(uuid.uuid4())[:8]
        data[pid] = {
            "id": pid,
            "name": name,
            "authorized": authorized,
            "registered_at": datetime.now().isoformat(timespec="seconds"),
        }
        _save(data)
        return data[pid]

def list_participants() -> dict:
    with LOCK:
        return _load()

def authorize_participant(pid: str, authorized: bool = True) -> dict:
    with LOCK:
        data = _load()
        if pid not in data:
            raise KeyError(pid)
        data[pid]["authorized"] = authorized
        _save(data)
        return data[pid]

def add_new_participant(name: str) -> dict:
    return register_participant(name, authorized=True)