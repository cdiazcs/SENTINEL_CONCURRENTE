"""Versionado persistente de modelos.

Cada versión se escribe primero en un directorio temporal oculto (.tmp-<id>) y se publica con un
único os.replace del directorio: una versión incompleta nunca aparece en list_versions().
Ids nuevos: <UTC aaaammddThhmmssmmmZ>-<6 hex aleatorios>, únicos aunque se creen en el mismo segundo
o en paralelo. Las versiones antiguas (aaaammdd-hhmmss, sin hash) se siguen listando y cargando.
"""
import hashlib
import json
import os
import secrets
import shutil
from datetime import datetime, timezone

import numpy as np

from nodes.python.protocol_v02 import is_id

_FILES = ("model.npz", "meta.json")


def _data_dir():
    return os.environ.get("SENTINEL_DATA_DIR", "data")


def models_dir():
    return os.path.join(_data_dir(), "models")


def __getattr__(name):
    if name == "MODELS_DIR":
        return models_dir()
    raise AttributeError(name)


def new_version_id():
    now = datetime.now(timezone.utc)
    return now.strftime("%Y%m%dT%H%M%S") + "%03dZ-%s" % (now.microsecond // 1000, secrets.token_hex(3))


def _sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _fsync_file(path):
    with open(path, "rb+") as f:
        os.fsync(f.fileno())


def save_model(W, b, labels, metrics: dict, version: str | None = None) -> dict:
    root = models_dir()
    os.makedirs(root, exist_ok=True)
    version = version or new_version_id()
    if not is_id(version):
        raise ValueError("versión inválida (gramática ID): %r" % (version,))
    final = os.path.join(root, version)
    if os.path.exists(final):
        raise FileExistsError("la versión ya existe y no se sobrescribe: " + version)
    tmp = os.path.join(root, ".tmp-%s-%s" % (version, secrets.token_hex(4)))
    os.makedirs(tmp)
    try:
        npz = os.path.join(tmp, "model.npz")
        np.savez(npz, W=W, b=b)
        _fsync_file(npz)
        meta = {
            "version": version,
            "labels": labels,
            "metrics": metrics,
            "saved_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "files": ["model.npz"],
            "sha256": {"model.npz": _sha256_file(npz)},
        }
        with open(os.path.join(tmp, "meta.json"), "w", encoding="utf-8") as f:
            json.dump(meta, f, indent=2, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, final)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    return meta


def _is_complete(path):
    if not all(os.path.isfile(os.path.join(path, f)) for f in _FILES):
        return False
    try:
        with open(os.path.join(path, "meta.json"), "r", encoding="utf-8") as f:
            return isinstance(json.load(f), dict)
    except (OSError, json.JSONDecodeError):
        return False


def list_versions():
    root = models_dir()
    if not os.path.isdir(root):
        return []
    return sorted(v for v in os.listdir(root)
                  if not v.startswith(".") and os.path.isdir(os.path.join(root, v)) and _is_complete(os.path.join(root, v)))


def load_model(version: str):
    if not is_id(version):
        raise FileNotFoundError(version)
    path = os.path.join(models_dir(), version)
    if not os.path.isdir(path) or not _is_complete(path):
        raise FileNotFoundError(version)
    with open(os.path.join(path, "meta.json"), "r", encoding="utf-8") as f:
        meta = json.load(f)
    expected = meta.get("sha256", {}).get("model.npz")
    if expected is not None and _sha256_file(os.path.join(path, "model.npz")) != expected:
        raise ValueError("model.npz de %s no coincide con su SHA-256 registrado" % version)
    with np.load(os.path.join(path, "model.npz")) as data:
        return data["W"].copy(), data["b"].copy(), meta
