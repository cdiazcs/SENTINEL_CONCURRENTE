import os, json, shutil
from datetime import datetime
import numpy as np

MODELS_DIR = os.path.join("data", "models")

def save_model(W, b, labels, metrics: dict, version: str | None = None) -> dict:
    os.makedirs(MODELS_DIR, exist_ok=True)
    version = version or datetime.now().strftime("%Y%m%d-%H%M%S")
    dest_dir = os.path.join(MODELS_DIR, version)
    os.makedirs(dest_dir, exist_ok=True)
    np.savez(os.path.join(dest_dir, "model.npz"), W=W, b=b)
    meta = {
        "version": version,
        "labels": labels,
        "metrics": metrics,
        "saved_at": datetime.now().isoformat(timespec="seconds"),
        "files": ["model.npz"],
    }
    with open(os.path.join(dest_dir, "meta.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2, ensure_ascii=False)
    return meta

def list_versions():
    if not os.path.isdir(MODELS_DIR):
        return []
    return sorted(os.listdir(MODELS_DIR))

def load_model(version: str):
    path = os.path.join(MODELS_DIR, version)
    if not os.path.isdir(path):
        raise FileNotFoundError(version)
    with open(os.path.join(path, "meta.json"), "r", encoding="utf-8") as f:
        meta = json.load(f)
    data = np.load(os.path.join(path, "model.npz"))
    return data["W"], data["b"], meta