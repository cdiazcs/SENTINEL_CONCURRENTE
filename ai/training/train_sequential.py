import time
import numpy as np
from .dataset import load_dataset
from .model import train_local, SoftmaxClassifier
from .model_store import save_model

def train_sequential(epochs=30, lr=0.5, reg=1e-4, val_split=0.2, seed=0, save=True):
    X, y, labels = load_dataset()
    if len(y) == 0:
        raise RuntimeError("Dataset vacío. Ejecuta make_synthetic_dataset o coloca imágenes.")
    n_classes = len(labels)
    rng = np.random.default_rng(seed)
    idx = rng.permutation(len(y))
    split = int(len(y) * (1 - val_split))
    tr, va = idx[:split], idx[split:]
    t0 = time.perf_counter()
    W, b, n_train, train_loss = train_local(
        X[tr], y[tr], n_classes, epochs=epochs, lr=lr, reg=reg, seed=seed
    )
    t1 = time.perf_counter()
    model = SoftmaxClassifier(X.shape[1], n_classes)
    model.W, model.b = W, b
    acc = model.accuracy(X[va], y[va]) if len(va) else 0.0
    metrics = {
        "mode": "sequential",
        "elapsed_s": round(t1 - t0, 4),
        "n_train": int(len(tr)),
        "n_val": int(len(va)),
        "n_participants": n_classes,
        "train_loss": train_loss,
        "val_accuracy": acc,
        "epochs": epochs,
        "lr": lr,
    }
    meta = save_model(W, b, labels, metrics) if save else None
    return metrics, meta