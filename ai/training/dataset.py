import os, shutil
import numpy as np
import cv2

from .participants import authorized_ids, ensure_participant

IMG_SIZE = (32, 32)
_IMG_EXT = (".jpg", ".jpeg", ".png")


def _data_dir():
    return os.environ.get("SENTINEL_DATA_DIR", "data")


def dataset_dir():
    return os.path.join(_data_dir(), "dataset")


def __getattr__(name):
    # Compatibilidad: DATASET_DIR se resuelve en cada acceso (respeta SENTINEL_DATA_DIR).
    if name == "DATASET_DIR":
        return dataset_dir()
    raise AttributeError(name)


def prepare_dataset(participants: dict, source_dir: str | None = None) -> str:
    """Copia imágenes solo de participantes autorizados. No borra datos de revocados: load_dataset los excluye."""
    root = dataset_dir()
    os.makedirs(root, exist_ok=True)
    for pid, info in participants.items():
        if info.get("authorized") is not True:
            continue
        dest = os.path.join(root, pid)
        os.makedirs(dest, exist_ok=True)
        if source_dir:
            src = os.path.join(source_dir, pid)
            if os.path.isdir(src):
                for f in os.listdir(src):
                    if f.lower().endswith(_IMG_EXT):
                        shutil.copy2(os.path.join(src, f), os.path.join(dest, f))
    return root


def _imread(path):
    img = cv2.imread(path)
    if img is None:
        return None
    img = cv2.resize(img, IMG_SIZE)
    img = cv2.cvtColor(img, cv2.COLOR_BGR2GRAY)
    return img.astype(np.float32) / 255.0


def dataset_participants(allowed: set | None = None) -> tuple[list[str], list[str]]:
    """(incluidos, excluidos) entre las carpetas del dataset según la autorización vigente."""
    allowed = authorized_ids() if allowed is None else set(allowed)
    root = dataset_dir()
    if not os.path.isdir(root):
        return [], []
    dirs = sorted(d for d in os.listdir(root) if os.path.isdir(os.path.join(root, d)))
    return [d for d in dirs if d in allowed], [d for d in dirs if d not in allowed]


def load_dataset(allowed: set | None = None) -> tuple[np.ndarray, np.ndarray, list[str]]:
    """
    Devuelve X (n, d), y (n,), labels (lista de pids).
    Solo carga carpetas de participantes AUTORIZADOS en data/participants.json (o en `allowed`):
    un participante revocado o no registrado nunca entra al entrenamiento.
    """
    labels = []
    X, y = [], []
    empty = (np.zeros((0, IMG_SIZE[0] * IMG_SIZE[1]), np.float32), np.zeros((0,), np.int64), labels)
    included, _ = dataset_participants(allowed)
    for pid in included:
        p = os.path.join(dataset_dir(), pid)
        imgs = []
        for f in sorted(os.listdir(p)):
            if f.lower().endswith(_IMG_EXT):
                img = _imread(os.path.join(p, f))
                if img is not None:
                    imgs.append(img.flatten())
        if imgs:
            labels.append(pid)
            label_idx = len(labels) - 1
            X.extend(imgs)
            y.extend([label_idx] * len(imgs))
    if not X:
        return empty
    return np.stack(X).astype(np.float32), np.array(y, dtype=np.int64), labels


def make_synthetic_dataset(num_participants: int = 3, images_per_participant: int = 20) -> str:
    """
    Dataset sintético temporal (formas/colores) para validar el pipeline.
    No es biometría real; reemplazar por imágenes autorizadas para la demo final.
    Registra cada participante sintético (synth_XX) como autorizado, sin alterar una revocación previa.
    """
    root = dataset_dir()
    os.makedirs(root, exist_ok=True)
    rng = np.random.default_rng(123)
    for i in range(num_participants):
        pid = f"synth_{i:02d}"
        ensure_participant(pid, f"Sintético {i:02d}", synthetic=True)
        dest = os.path.join(root, pid)
        os.makedirs(dest, exist_ok=True)
        base_color = rng.integers(50, 200, size=3)
        for j in range(images_per_participant):
            img = np.zeros((64, 64, 3), np.uint8)
            color = tuple(int(c) for c in np.clip(base_color + rng.integers(-20, 20, 3), 0, 255))
            shape = (i + j) % 3
            if shape == 0:
                cv2.circle(img, (32, 32), 18, color, -1)
            elif shape == 1:
                cv2.rectangle(img, (14, 14), (50, 50), color, -1)
            else:
                pts = np.array([[32, 10], [54, 50], [10, 50]], np.int32)
                cv2.fillPoly(img, [pts], color)
            cv2.imwrite(os.path.join(dest, f"{j:03d}.png"), img)
    return root


def count_images(authorized_only: bool = False) -> int:
    total = 0
    root = dataset_dir()
    if not os.path.isdir(root):
        return 0
    pids = dataset_participants()[0] if authorized_only else os.listdir(root)
    for pid in pids:
        p = os.path.join(root, pid)
        if os.path.isdir(p):
            total += len([f for f in os.listdir(p) if f.lower().endswith(_IMG_EXT)])
    return total
