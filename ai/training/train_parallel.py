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
    parts = [part for part in _stratified_partition(y[tr], workers, seed=seed) if len(part)]
    model = SoftmaxClassifier(X.shape[1], n_classes, seed=seed)
    t0 = time.perf_counter()
    from concurrent.futures import ThreadPoolExecutor
    # Sumamos gradientes del mismo modelo global en cada epoca.
    with ThreadPoolExecutor(max_workers=workers) as executor:
        for _ in range(epochs):
            def gradient(part):
                loss, dW, db = model.loss_grad(X[tr[part]], y[tr[part]], reg)
                return loss, dW, db, len(part)
            gradients = list(executor.map(gradient, parts))
            total = sum(item[3] for item in gradients)
            dW = sum(item[1] * item[3] for item in gradients) / total
            db = sum(item[2] * item[3] for item in gradients) / total
            model.W -= lr * dW
            model.b -= lr * db
    W, b = model.W, model.b
    t1 = time.perf_counter()
    results = [(None, None, len(part), 0.0) for part in parts]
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
        "aggregation": "gradientes ponderados del mismo modelo en cada epoca",
    }
    meta = save_model(W, b, labels, metrics) if save else None
    return metrics, meta