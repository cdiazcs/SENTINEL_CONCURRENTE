from concurrent.futures import ThreadPoolExecutor
import threading, time
from .camera import CameraSource
from .recognizer import Recognizer
from .events import save_event

class VisionProcessor:
    def __init__(self, cameras: dict, recognizer: Recognizer, min_confidence=0.3):
        """
        cameras: {"cam1": "sim:0", "cam2": "sim:1", "cam3": "sim:2"} o RTSP/índices.
        """
        self.cameras = cameras
        self.recognizer = recognizer
        self.min_confidence = min_confidence
        self._stop = threading.Event()
        self._events = []
        self._lock = threading.Lock()

    def _run_camera(self, cam_id, source, duration_s: float, fps: float):
        cam = CameraSource(cam_id, source)
        interval = 1.0 / max(fps, 1e-6)
        t0 = time.time()
        try:
            while not self._stop.is_set() and (time.time() - t0) < duration_s:
                ok, frame = cam.read()
                if not ok or frame is None:
                    break
                pid, conf = self.recognizer.predict(frame)
                if pid is not None and conf >= self.min_confidence:
                    ev = save_event(pid, cam_id, frame, conf)
                    with self._lock:
                        self._events.append(ev)
                time.sleep(interval)
        finally:
            cam.release()

    def run(self, duration_s: float = 3.0, fps: float = 5.0):
        with ThreadPoolExecutor(max_workers=len(self.cameras)) as ex:
            futs = [ex.submit(self._run_camera, cid, src, duration_s, fps)
                    for cid, src in self.cameras.items()]
            for f in futs:
                f.result()
        return list(self._events)

    def stop(self):
        self._stop.set()