"""Registro de participantes y su autorización (consentimiento).

data/participants.json se reescribe de forma atómica (archivo temporal + fsync + os.replace): una
caída a mitad de la escritura deja la versión anterior intacta, nunca un JSON cortado. Si el archivo
existente está corrupto se lanza ParticipantsCorrupted en lugar de reiniciarlo vacío, porque eso
borraría en silencio los registros de consentimiento y revocación.

Concurrencia: un lock protege la lectura-modificación-escritura dentro de un proceso. Entre procesos
distintos el reemplazo atómico evita la corrupción, pero dos escrituras simultáneas pueden perder una
actualización (gana la última); ejecutar los comandos de registro de uno en uno.
"""
import json
import os
import threading
import uuid
from datetime import datetime, timezone

LOCK = threading.Lock()


class ParticipantsCorrupted(Exception):
    pass


def _data_dir():
    return os.environ.get("SENTINEL_DATA_DIR", "data")


def registry_path():
    return os.path.join(_data_dir(), "participants.json")


def _load():
    path = registry_path()
    if not os.path.exists(path):
        return {}
    with open(path, "r", encoding="utf-8") as f:
        text = f.read()
    try:
        data = json.loads(text)
    except json.JSONDecodeError as e:
        raise ParticipantsCorrupted("%s no es JSON válido (%s); restaurar desde copia, no se sobrescribe" % (path, e))
    if not isinstance(data, dict):
        raise ParticipantsCorrupted("%s no contiene un objeto JSON" % path)
    return data


def atomic_write_json(path, data):
    folder = os.path.dirname(path) or "."
    os.makedirs(folder, exist_ok=True)
    tmp = os.path.join(folder, ".%s.%s.tmp" % (os.path.basename(path), uuid.uuid4().hex[:8]))
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def _save(data):
    atomic_write_json(registry_path(), data)


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def register_participant(name: str, authorized: bool = True, pid: str | None = None, synthetic: bool = False) -> dict:
    with LOCK:
        data = _load()
        pid = pid or str(uuid.uuid4())[:8]
        if pid in data:
            raise KeyError("participante ya registrado: " + pid)
        data[pid] = {
            "id": pid,
            "name": name,
            "authorized": bool(authorized),
            "synthetic": bool(synthetic),
            "registered_at": _now(),
        }
        _save(data)
        return data[pid]


def ensure_participant(pid: str, name: str, synthetic: bool = True) -> dict:
    """Registra pid si no existe; si existe, NO cambia su autorización (respeta revocaciones previas)."""
    with LOCK:
        data = _load()
        if pid not in data:
            data[pid] = {"id": pid, "name": name, "authorized": True, "synthetic": synthetic, "registered_at": _now()}
            _save(data)
        return data[pid]


def list_participants() -> dict:
    with LOCK:
        return _load()


def authorized_ids() -> set:
    with LOCK:
        return {pid for pid, info in _load().items() if info.get("authorized") is True}


def authorize_participant(pid: str, authorized: bool = True) -> dict:
    with LOCK:
        data = _load()
        if pid not in data:
            raise KeyError(pid)
        data[pid]["authorized"] = bool(authorized)
        data[pid]["changed_at"] = _now()
        _save(data)
        return data[pid]


def rename_participant(pid: str, name: str) -> dict:
    # El id no cambia: las fotos, el modelo y los eventos siguen siendo válidos.
    name = name.strip()
    if not 1 <= len(name) <= 80:
        raise ValueError("nombre vacío o mayor de 80 caracteres")
    with LOCK:
        data = _load()
        if pid not in data:
            raise KeyError(pid)
        data[pid]["name"] = name
        data[pid]["changed_at"] = _now()
        _save(data)
        return data[pid]


def add_new_participant(name: str) -> dict:
    return register_participant(name, authorized=True)
