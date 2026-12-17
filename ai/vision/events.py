"""Eventos de reconocimiento y evidencias locales del servidor de testeo.

Esquema del registro local (JSONL), compatible con el evento v0.2 (common/PROTOCOL-V02-DRAFT.md §7):
  eid        id estable del evento (no cambia entre reintentos; distinto del rid de cada solicitud)
  ts_ms      milisegundos UTC desde 1970-01-01T00:00:00Z (entero, sin zona ambigua)
  ts_utc     el mismo instante en ISO 8601 con sufijo Z (solo legible)
  camera_id  id de la cámara (gramática ID del protocolo)
  pid        id seudónimo del participante (gramática ID)
  evidence   {"sha256", "path", "bytes"} solo si la imagen se escribió y verificó; si no, null
  evidence_status  "stored" | "write_failed" | "none"
Se conservan las claves antiguas (event_id, participant_id, timestamp, photo_path) para compatibilidad.

Las evidencias se guardan con nombre <sha256>.jpg mediante archivo temporal + fsync + os.replace,
así un fallo a mitad de la escritura nunca deja un archivo incompleto con nombre definitivo.
"""
import hashlib
import json
import os
import threading
import time
import uuid
from datetime import datetime, timezone

from nodes.python import protocol_v02 as p

LOCK = threading.Lock()
EVENT_TYPE = "vision.detection"


def _data_dir():
    return os.environ.get("SENTINEL_DATA_DIR", "data")


def events_dir():
    return os.path.join(_data_dir(), "events")


def captures_dir():
    return os.path.join(_data_dir(), "vision", "captures")


def utc_now_ms():
    return time.time_ns() // 1_000_000


def iso_utc(ms):
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def new_event_id():
    return "ev-" + uuid.uuid4().hex


def _default_encoder(frame):
    import cv2
    ok, buf = cv2.imencode(".jpg", frame)
    return buf.tobytes() if ok else None


def _fsync_dir(path):
    if os.name == "nt":
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_evidence(data):
    """Escribe bytes de evidencia de forma atómica; devuelve {"sha256","path","bytes"}."""
    if not data:
        raise ValueError("evidencia vacía")
    digest = hashlib.sha256(data).hexdigest()
    folder = captures_dir()
    os.makedirs(folder, exist_ok=True)
    final = os.path.join(folder, digest + ".jpg")
    if not os.path.exists(final):
        tmp = os.path.join(folder, ".tmp-%s-%s" % (digest[:16], uuid.uuid4().hex[:8]))
        try:
            with open(tmp, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            try:
                os.replace(tmp, final)
            except OSError:
                # En Windows otro hilo pudo publicar el mismo contenido; se acepta solo si el hash coincide.
                with open(final, "rb") as f:
                    if hashlib.sha256(f.read()).hexdigest() != digest:
                        raise
            _fsync_dir(folder)
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)
    return {"sha256": digest, "path": final.replace("\\", "/"), "bytes": len(data)}


def verify_evidence(record):
    """True si la evidencia referenciada existe, está dentro de captures_dir y su SHA-256 coincide."""
    ev = record.get("evidence")
    if not ev:
        return False
    path = os.path.abspath(ev["path"])
    root = os.path.abspath(captures_dir())
    if os.path.dirname(path) != root or os.path.basename(path) != ev["sha256"] + ".jpg":
        return False
    try:
        with open(path, "rb") as f:
            return hashlib.sha256(f.read()).hexdigest() == ev["sha256"]
    except OSError:
        return False


def save_event(participant_id: str, camera_id: str, frame, confidence: float, encoder=None,
               ts_ms=None, event_id=None) -> dict:
    """Registra un evento local. Valida ids y confianza; la evidencia solo se declara si se escribió."""
    if not p.is_id(camera_id):
        raise ValueError("camera_id inválido (gramática ID del protocolo): %r" % (camera_id,))
    if not p.is_id(participant_id):
        raise ValueError("participant_id inválido (gramática ID del protocolo): %r" % (participant_id,))
    conf = float(confidence)
    if not 0.0 <= conf <= 1.0:
        raise ValueError("confianza fuera de [0, 1]: %r" % (confidence,))
    eid = event_id or new_event_id()
    if not p.is_id(eid):
        raise ValueError("event_id inválido: %r" % (eid,))
    ts = utc_now_ms() if ts_ms is None else int(ts_ms)
    if not 0 <= ts <= p.MAX_TIMESTAMP_MS:
        raise ValueError("ts_ms fuera de rango")

    evidence, status = None, "none"
    if frame is not None:
        try:
            data = (encoder or _default_encoder)(frame)
            if not data:
                raise ValueError("el codificador no produjo bytes")
            evidence, status = write_evidence(data), "stored"
        except (OSError, ValueError, RuntimeError):
            evidence, status = None, "write_failed"

    record = {
        "eid": eid, "ts_ms": ts, "ts_utc": iso_utc(ts), "camera_id": camera_id, "pid": participant_id,
        "confidence": round(conf, 4), "evidence": evidence, "evidence_status": status,
        "event_id": eid, "participant_id": participant_id, "timestamp": iso_utc(ts),
    }
    if evidence:
        record["photo_path"] = evidence["path"]
    line = json.dumps(record, ensure_ascii=False) + "\n"
    with LOCK:
        os.makedirs(events_dir(), exist_ok=True)
        with open(os.path.join(events_dir(), "events.jsonl"), "a", encoding="utf-8") as f:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())
    return record


def to_protocol_event(record) -> p.Event:
    """Evento canónico v0.2: src = cámara, ts = ts_ms; payload sin imágenes ni rutas (solo el hash)."""
    payload = {"conf": "%.4f" % record["confidence"], "pid": record["pid"]}
    if record.get("evidence"):
        payload["evidence"] = record["evidence"]["sha256"]
    return p.Event(record["eid"], record["camera_id"], record["ts_ms"], EVENT_TYPE, payload)


def list_events(limit: int = 50):
    """Últimos eventos; las líneas corruptas (p. ej. una escritura cortada) se omiten sin romper la lectura."""
    path = os.path.join(events_dir(), "events.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, "r", encoding="utf-8") as f:
        lines = f.readlines()[-limit:]
    out = []
    for line in lines:
        if not line.strip():
            continue
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return out


# El rid identifica la operación de envío y no forma parte del evento canónico.
def detection_event(camera_id, timestamp_ms, model_version, result, distance, evidence_hash, participant=None, synthetic=False):
    payload = dict(camera=camera_id, model=model_version, result=result, metric='distance_rms',
                   distance='%.6f' % float(distance), demo='true' if synthetic else 'false')
    if participant:
        payload['pid'] = participant
    if evidence_hash:
        payload['evidence'] = evidence_hash
    event = p.Event(new_event_id(), camera_id, timestamp_ms,
                    'synthetic.vision' if synthetic else 'vision.lab_result', payload)
    return event, p.new_request_id()
