import numpy as np
import cv2

from ai.training.model_store import load_model

IMG_SIZE = (32, 32)

class Recognizer:
    # Carga por model_store: solo versiones completas y con SHA-256 verificado (si lo registran).
    # Limitación conocida (Fase VIII): clasifica el frame completo, sin detección de rostros ni umbral de desconocido.
    def __init__(self, model_version: str):
        try:
            self.W, self.b, self.meta = load_model(model_version)
        except FileNotFoundError:
            raise FileNotFoundError(f"Modelo no encontrado: {model_version}")
        self.labels = self.meta.get("labels", [])

    def _preprocess(self, frame):
        img = cv2.resize(frame, IMG_SIZE)
        img = cv2.cvtColor(img, cv2.COLOR_BGR2GRAY)
        img = img.astype(np.float32) / 255.0
        return img.flatten().reshape(1, -1)

    def predict(self, frame):
        if len(self.labels) == 0:
            return None, 0.0
        x = self._preprocess(frame)
        z = x @ self.W + self.b
        z = z - z.max(axis=1, keepdims=True)
        exp = np.exp(z)
        probs = exp / exp.sum(axis=1, keepdims=True)
        idx = int(np.argmax(probs, axis=1)[0])
        conf = float(probs[0, idx])
        return self.labels[idx], conf