import numpy as np

from ai.training.model_store import load_model, load_active

IMG_SIZE = (32, 32)

class Recognizer:
    # Carga por model_store: solo versiones completas y con SHA-256 verificado (si lo registran).
    # Los modelos nuevos usan el preprocesamiento de entrenamiento y rechazo por distancia.
    def __init__(self, model_version: str | None = None):
        try:
            self.W, self.b, self.meta = load_model(model_version) if model_version else load_active()
        except FileNotFoundError:
            raise FileNotFoundError(f"Modelo no encontrado: {model_version}")
        self.labels = self.meta.get("labels", [])

    def reload_active(self):
        W, b, meta = load_active()
        self.W, self.b, self.meta, self.labels = W, b, meta, meta["labels"]

    def predict_features(self, x):
        from ai.training.pipeline import predict_features
        metrics = self.meta.get("metrics", {})
        if "centroids" not in metrics:
            raise ValueError("modelo histórico sin umbral de rechazo")
        labels, distances = predict_features(self.W, self.b, np.asarray(x, np.float32).reshape(-1, self.W.shape[0]),
                                            self.labels, np.asarray(metrics["centroids"]), metrics["rejection_threshold"])
        return labels, distances

    def _preprocess(self, frame):
        if self.meta.get("metrics", {}).get("dataset_kind") == "faces":
            from ai.training.manifest import features_from_frame
            return features_from_frame(frame).reshape(1, -1)
        if self.meta.get("metrics", {}).get("dataset_kind") == "synthetic":
            if frame.shape != (32, 32) or frame.dtype != np.uint8:
                raise ValueError("fixture incompatible con el extractor sintético")
            return frame.astype(np.float32).reshape(1, -1) / 255
        import cv2
        img = cv2.resize(frame, IMG_SIZE)
        img = cv2.cvtColor(img, cv2.COLOR_BGR2GRAY)
        img = img.astype(np.float32) / 255.0
        return img.flatten().reshape(1, -1)

    def predict(self, frame):
        if len(self.labels) == 0:
            return None, 0.0
        x = self._preprocess(frame)
        if "centroids" in self.meta.get("metrics", {}):
            labels, distances = self.predict_features(x)
            return labels[0], float(distances[0])
        z = x @ self.W + self.b
        z = z - z.max(axis=1, keepdims=True)
        exp = np.exp(z)
        probs = exp / exp.sum(axis=1, keepdims=True)
        idx = int(np.argmax(probs, axis=1)[0])
        conf = float(probs[0, idx])
        return self.labels[idx], conf

class ModelManager:
    def __init__(self, version=None):
        import threading
        self.lock, self.version = threading.Lock(), version
        self.current = self._candidate()
        self.last_error = None

    def _candidate(self):
        candidate = Recognizer(self.version)
        metrics = candidate.meta.get('metrics', {})
        if candidate.W.shape != (1024, len(candidate.labels)) or candidate.b.shape != (len(candidate.labels),):
            raise ValueError('dimensiones de modelo incompatibles')
        if metrics.get('dataset_kind') not in ('synthetic', 'faces') or 'centroids' not in metrics:
            raise ValueError('extractor o umbral del modelo incompatible')
        centroids = np.asarray(metrics['centroids'])
        if centroids.shape != (len(candidate.labels),1024) or not np.isfinite(centroids).all() or not np.isfinite(candidate.W).all() or not np.isfinite(candidate.b).all():
            raise ValueError('modelo no finito o centroides incompatibles')
        if not 0 <= metrics['rejection_threshold'] <= 1:
            raise ValueError('umbral de rechazo inválido')
        return candidate

    def snapshot(self):
        with self.lock:
            return self.current

    def reload(self):
        try:
            candidate = self._candidate()
            with self.lock:
                if candidate.meta['metrics']['dataset_kind'] != self.current.meta['metrics']['dataset_kind']:
                    raise ValueError('no se puede cambiar el extractor en caliente')
                self.current = candidate
                self.last_error = None
            return True
        except Exception as error:
            self.last_error = type(error).__name__
            return False
