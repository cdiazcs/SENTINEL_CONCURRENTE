import os, shutil
import numpy as np
import cv2

DATASET_DIR = os.path.join("data", "dataset")
IMG_SIZE = (32, 32)

def prepare_dataset(participants: dict, source_dir: str | None = None) -> str:
    os.makedirs(DATASET_DIR, exist_ok=True)
    for pid, info in participants.items():
        if not info.get("authorized"):
            continue
        dest = os.path.join(DATASET_DIR, pid)
        os.makedirs(dest, exist_ok=True)
        if source_dir:
            src = os.path.join(source_dir, pid)
            if os.path.isdir(src):
                for f in os.listdir(src):
                    if f.lower().endswith((".jpg", ".jpeg", ".png")):
                        shutil.copy2(os.path.join(src, f), os.path.join(dest, f))
    return DATASET_DIR

def _imread(path):
    img = cv2.imread(path)
    if img is None:
        return None
    img = cv2.resize(img, IMG_SIZE)
    img = cv2.cvtColor(img, cv2.COLOR_BGR2GRAY)
    return img.astype(np.float32) / 255.0

def load_dataset() -> tuple[np.ndarray, np.ndarray, list[str]]:
    """
    Devuelve X (n, d), y (n,), labels (lista de pids).
    """
    labels = []
    X, y = [], []
    if not os.path.isdir(DATASET_DIR):
        return np.zeros((0, IMG_SIZE[0]*IMG_SIZE[1]), np.float32), np.zeros((0,), np.int64), labels
    for pid in sorted(os.listdir(DATASET_DIR)):
        p = os.path.join(DATASET_DIR, pid)
        if not os.path.isdir(p):
            continue
        imgs = []
        for f in os.listdir(p):
            if f.lower().endswith((".jpg", ".jpeg", ".png")):
                img = _imread(os.path.join(p, f))
                if img is not None:
                    imgs.append(img.flatten())
        if imgs:
            labels.append(pid)
            label_idx = len(labels) - 1
            X.extend(imgs)
            y.extend([label_idx] * len(imgs))
    if not X:
        return np.zeros((0, IMG_SIZE[0]*IMG_SIZE[1]), np.float32), np.zeros((0,), np.int64), labels
    return np.stack(X).astype(np.float32), np.array(y, dtype=np.int64), labels

def make_synthetic_dataset(num_participants: int = 3, images_per_participant: int = 20) -> str:
    """
    Dataset sintético temporal (formas/colores) para validar el pipeline.
    No es biometría real; reemplazar por imágenes autorizadas para la demo final.
    """
    os.makedirs(DATASET_DIR, exist_ok=True)
    rng = np.random.default_rng(123)
    for i in range(num_participants):
        pid = f"synth_{i:02d}"
        dest = os.path.join(DATASET_DIR, pid)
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
    return DATASET_DIR

def count_images() -> int:
    total = 0
    if not os.path.isdir(DATASET_DIR):
        return 0
    for pid in os.listdir(DATASET_DIR):
        p = os.path.join(DATASET_DIR, pid)
        if os.path.isdir(p):
            total += len([f for f in os.listdir(p) if f.lower().endswith((".jpg", ".jpeg", ".png"))])
    return total