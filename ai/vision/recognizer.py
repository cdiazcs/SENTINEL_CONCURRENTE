import os, json
import numpy as np
import cv2

IMG_SIZE = (32, 32)

class Recognizer:
    def __init__(self, model_version: str, models_dir: str = os.path.join("data", "models")):
        self.model_dir = os.path.join(models_dir, model_version)
        meta_path = os.path.join(self.model_dir, "meta.json")
        npz_path = os.path.join(self.model_dir, "model.npz")
        if not (os.path.exists(meta_path) and os.path.exists(npz_path)):
            raise FileNotFoundError(f"Modelo no encontrado: {model_version}")
        with open(meta_path, "r", encoding="utf-8") as f:
            self.meta = json.load(f)
        data = np.load(npz_path)
        self.W = data["W"]
        self.b = data["b"]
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