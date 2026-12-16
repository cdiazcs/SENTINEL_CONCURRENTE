import cv2
import numpy as np
import os

class CameraSource:
    """
    Fuente de cámara. Soporta:
    - RTSP/URL: 'rtsp://...' o 'http://...'
    - Webcam: índice entero (0, 1, 2...)
    - Video local: ruta a archivo .mp4/.avi
    - Simulada: 'sim:<seed>' genera frames sintéticos (para pruebas sin hardware)
    """
    def __init__(self, camera_id: str, source):
        self.camera_id = camera_id
        self.source = source
        self.sim = isinstance(source, str) and source.startswith("sim:")
        self.cap = None
        self.rng = None
        if self.sim:
            seed = int(source.split(":", 1)[1]) if ":" in source else 0
            self.rng = np.random.default_rng(seed)
        else:
            src = int(source) if isinstance(source, str) and source.isdigit() else source
            self.cap = cv2.VideoCapture(src)
            if not self.cap.isOpened():
                raise RuntimeError(f"No se pudo abrir cámara {camera_id}: {source}")

    def read(self):
        if self.sim:
            # Genera un frame sintético 64x64 con una forma/color estable por seed
            img = np.zeros((64, 64, 3), np.uint8)
            base = int(self.rng.integers(0, 3))
            color = tuple(int(c) for c in self.rng.integers(50, 200, 3))
            shape = (base + int(self.rng.integers(0, 1))) % 3
            if shape == 0:
                cv2.circle(img, (32, 32), 18, color, -1)
            elif shape == 1:
                cv2.rectangle(img, (14, 14), (50, 50), color, -1)
            else:
                pts = np.array([[32, 10], [54, 50], [10, 50]], np.int32)
                cv2.fillPoly(img, [pts], color)
            return True, img
        ok, frame = self.cap.read()
        return ok, frame

    def release(self):
        if self.cap is not None:
            self.cap.release()