from concurrent.futures import ProcessPoolExecutor
import time
import numpy as np
from .dataset import load_dataset
from .model import train_local, SoftmaxClassifier
from .model_store import save_model


def _worker(args):
    X, y, n_classes, epochs, lr, reg, seed = args
    return train_local(X, y, n_classes, epochs=epochs, lr=lr, reg=reg, seed=seed)


def _stratified_partition(y, n_workers, seed=0):
    """
    Reparte índices por clase en round-robin entre workers.
    Devuelve lista de arrays de índices, uno por worker.
    """
    rng = np.random.default_rng(seed)
    parts = [[] for _ in range(n_workers)]
    classes = np.unique(y)
    for c in classes:
        idx_c = np.where(y == c)[0]
        rng.shuffle(idx_c)
        for i, idx in enumerate(idx_c):
            parts[i % n_workers].append(idx)
    return [np.array(p, dtype=np.int64) for p in parts]


def train_parallel(workers=3, epochs=30, lr=0.5, reg=1e-4, val_split=0.2, seed=0, save=True):
    X, y, labels = load_dataset()
    if len(y) == 0:
        raise RuntimeError("Dataset vacío.")
    n_classes = len(labels)

    rng = np.random.default_rng(seed)
    idx = rng.permutation(len(y))
    split = int(len(y) * (1 - val_split))
    tr, va = idx[:split], idx[split:]

    # Partición estratificada sobre el conjunto de entrenamiento
    parts = _stratified_partition(y[tr], workers, seed=seed)

    t0 = time.perf_counter()
    tasks = []
    for i, p in enumerate(parts):
        if len(p) == 0:
            continue
        # p son índices relativos a tr
        tasks.append((X[tr[p]], y[tr[p]], n_classes, epochs, lr, reg, seed + i))
    with ProcessPoolExecutor(max_workers=workers) as ex:
        results = list(ex.map(_worker, tasks))
    # Agregación real ponderada por número de muestras
    total = sum(r[2] for r in results)
    W = sum(r[0] * r[2] for r in results) / total
    b = sum(r[1] * r[2] for r in results) / total
    t1 = time.perf_counter()

    model = SoftmaxClassifier(X.shape[1], n_classes)
    model.W, model.b = W, b
    acc = model.accuracy(X[va], y[va]) if len(va) else 0.0

    metrics = {
        "mode": "parallel",
        "workers": len(results),
        "elapsed_s": round(t1 - t0, 4),
        "n_train": int(len(tr)),
        "n_val": int(len(va)),
        "n_participants": n_classes,
        "val_accuracy": acc,
        "epochs": epochs,
        "lr": lr,
        "worker_samples": [int(r[2]) for r in results],
        "worker_losses": [round(r[3], 4) for r in results],
    }
    meta = save_model(W, b, labels, metrics) if save else None
    return metrics, meta