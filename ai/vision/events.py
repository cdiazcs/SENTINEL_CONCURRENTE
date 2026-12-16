import os, json, uuid, threading
from datetime import datetime

LOCK = threading.Lock()
EVENTS_DIR = os.path.join("data", "events")
CAPTURES_DIR = os.path.join("data", "vision", "captures")

def save_event(participant_id: str, camera_id: str, frame, confidence: float) -> dict:
    os.makedirs(EVENTS_DIR, exist_ok=True)
    os.makedirs(CAPTURES_DIR, exist_ok=True)
    import cv2
    event_id = str(uuid.uuid4())[:12]
    ts = datetime.now()
    photo_name = f"{event_id}_{camera_id}.jpg"
    photo_path = os.path.join(CAPTURES_DIR, photo_name)
    cv2.imwrite(photo_path, frame)
    event = {
        "event_id": event_id,
        "participant_id": participant_id,
        "camera_id": camera_id,
        "timestamp": ts.isoformat(timespec="seconds"),
        "photo_path": photo_path.replace("\\", "/"),
        "confidence": round(confidence, 4),
    }
    with LOCK:
        with open(os.path.join(EVENTS_DIR, "events.jsonl"), "a", encoding="utf-8") as f:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")
    return event

def list_events(limit: int = 50):
    path = os.path.join(EVENTS_DIR, "events.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, "r", encoding="utf-8") as f:
        lines = f.readlines()[-limit:]
    return [json.loads(l) for l in lines if l.strip()]