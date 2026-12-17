from concurrent.futures import ThreadPoolExecutor
import threading, time
import numpy as np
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
                if pid is not None and ("centroids" in self.recognizer.meta.get("metrics", {}) or conf >= self.min_confidence):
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

class VisionEngine:
    def __init__(self, cameras, models, outbox, evidence, cooldown_s=1., factory=CameraSource):
        from .camera_manager import CameraManager
        if not .1 <= cooldown_s <= 3600:
            raise ValueError('intervalo de eventos inválido')
        self.manager = CameraManager(cameras, factory)
        self.models, self.outbox, self.evidence = models, outbox, evidence
        self.cooldown_s = cooldown_s
        self.stop_event, self.threads = threading.Event(), []
        self.generated, self.evidence_errors = 0, 0
        # Último cuadro analizado por cámara, solo en memoria, para la vista en vivo.
        self.latest, self.live_lock = {}, threading.Lock()
        self.started = time.monotonic()

    # Rostros menores de 60 px se ignoran: suelen ser falsas detecciones.
    MIN_FACE, MAX_FACES, LIVE_BYTES, LIVE_MAX_AGE = 60, 5, 30000, 3.

    def _recognize(self, model, frame, synthetic, allowed):
        # Lista de (resultado, participante, distancia, rostro); los no autorizados quedan como desconocidos.
        if synthetic:
            found = [(*model.predict(frame.image), None)]
        else:
            from ai.training.manifest import face_features, locate_faces
            gray, faces = locate_faces(frame.image)
            faces = sorted((f for f in faces if f[2] >= self.MIN_FACE), key=lambda f: -f[2])[:self.MAX_FACES]
            if not faces:
                return []
            labels, distances = model.predict_features(np.stack([face_features(gray, f) for f in faces]))
            found = [(label, float(distance), face) for label, distance, face in zip(labels, distances, faces)]
        result = []
        for pid, distance, face in found:
            pid = pid if pid in allowed else None
            result.append(('recognized' if pid is not None else 'rejected_unknown', pid, distance, face))
        return result

    def live(self, cid):
        # Vista previa reducida y acotada; nunca se guarda en disco.
        if cid not in self.manager.buffers:
            raise ValueError('cámara inválida')
        with self.live_lock:
            item = self.latest.get(cid)
        with self.manager.lock:
            paused = cid in self.manager.paused
        # Al apagarla, el último cuadro deja de servirse de inmediato.
        if item is None or paused or time.monotonic()-item['at'] > self.LIVE_MAX_AGE:
            return dict(camera=cid, available=False)
        import base64
        import cv2
        image = item['image']
        height, width = image.shape[:2]
        # Bajamos calidad y tamaño hasta entrar en un solo mensaje TCP.
        for target, quality in ((640, 70), (640, 45), (640, 25), (480, 25), (320, 25), (160, 25)):
            small = image
            if width > target:
                small = cv2.resize(image, (target, max(1, height*target//width)), interpolation=cv2.INTER_AREA)
            ok, encoded = cv2.imencode('.jpg', small, [cv2.IMWRITE_JPEG_QUALITY, quality])
            if ok and encoded.size <= self.LIVE_BYTES:
                break
        else:
            raise ValueError('vista previa excesiva')
        faces = [dict(result=r, pid=pid, distance=round(distance, 4),
                      box=[face[0]/width, face[1]/height, face[2]/width, face[3]/height] if face else None)
                 for r, pid, distance, face in item['faces']]
        return dict(camera=cid, available=True, sequence=item['sequence'], timestamp_ms=item['timestamp_ms'],
                    width=width, height=height, faces=faces, model=item['model'], threshold=item['threshold'],
                    image=base64.b64encode(encoded.tobytes()).decode())

    def _process(self, camera):
        from .events import detection_event
        from .evidence import synthetic_png
        from ai.training.participants import authorized_ids
        cid, last = camera['id'], {}
        while not self.stop_event.is_set():
            frame = self.manager.buffers[cid].get()
            if frame is None:
                continue
            try:
                model = self.models.snapshot()
                synthetic = camera['kind'] == 'synthetic'
                if synthetic != (model.meta['metrics']['dataset_kind'] == 'synthetic'):
                    raise ValueError('fuente y extractor de modelo incompatibles')
                faces = self._recognize(model, frame, synthetic, authorized_ids())
                with self.live_lock:
                    self.latest[cid] = dict(image=frame.image, faces=faces, at=frame.captured_at, sequence=frame.sequence,
                                            timestamp_ms=frame.timestamp_ms, model=model.meta['version'],
                                            threshold=model.meta['metrics']['rejection_threshold'])
                if not faces:
                    with self.manager.lock:
                        self.manager.stats[cid]['without_face'] = self.manager.stats[cid].get('without_face', 0) + 1
                evidence_hash = None
                for result, pid, distance, _ in faces:
                    key = (result, pid, model.meta['version'])
                    now = time.monotonic()
                    if key in last and now-last[key] < self.cooldown_s:
                        continue
                    if evidence_hash is None:
                        try:
                            if synthetic:
                                data = synthetic_png(frame.image)
                            else:
                                import cv2
                                ok, encoded = cv2.imencode('.jpg', frame.image)
                                if not ok:
                                    raise ValueError('no se codificó la evidencia')
                                data = encoded.tobytes()
                            evidence_hash = self.evidence.put(data)['sha256']
                        except Exception:
                            with self.manager.lock:
                                self.evidence_errors += 1
                    event, rid = detection_event(cid, frame.timestamp_ms, model.meta['version'], result, distance,
                                                 evidence_hash, pid, synthetic)
                    self.outbox.enqueue(event, rid)
                    last[key] = now
                    with self.manager.lock:
                        self.generated += 1
                        self.manager.stats[cid]['events'] += 1
                with self.manager.lock:
                    self.manager.stats[cid]['inference'] = 'DEMO' if synthetic else 'LABORATORY'
            except Exception as error:
                with self.manager.lock:
                    self.manager.stats[cid]['processing_errors'] += 1
                    self.manager.stats[cid]['inference'] = 'PENDING' if isinstance(error, (ImportError, RuntimeError)) else 'ERROR'
                    self.manager.stats[cid]['processing_error'] = type(error).__name__
            finally:
                with self.manager.lock:
                    self.manager.stats[cid]['processed'] += 1
                    self.manager.stats[cid]['latency_ms'] = (time.monotonic()-frame.captured_at)*1000
                    self.manager.stats[cid]['latency_sum_ms'] += self.manager.stats[cid]['latency_ms']

    def start(self):
        self.manager.start()
        for camera in self.manager.cameras:
            thread = threading.Thread(target=self._process, args=(camera,), daemon=True, name='process-'+camera['id'])
            self.threads.append(thread)
            thread.start()

    def stop(self):
        self.stop_event.set()
        self.manager.stop()
        for thread in self.threads:
            thread.join(15)
            if thread.is_alive():
                raise RuntimeError('procesamiento no terminó')

    def snapshot(self):
        cameras = self.manager.snapshot()
        model = self.models.snapshot()
        return dict(cameras=cameras, connected=sum(c['state']=='CONNECTED' for c in cameras),
                    configured=len(cameras), demo=any(c['kind']=='synthetic' for c in cameras),
                    generated=self.generated, evidence_errors=self.evidence_errors,
                    model=dict(version=model.meta['version'], dataset_kind=model.meta['metrics']['dataset_kind'],
                               sha256=model.meta['sha256']['model.npz'], participants=len(model.labels),
                               reload_error=self.models.last_error),
                    frames_captured=sum(c['captured'] for c in cameras), frames_processed=sum(c['processed'] for c in cameras),
                    frames_discarded=sum(c['discarded'] for c in cameras), capture_fps=sum(c['capture_fps'] for c in cameras),
                    processing_fps=sum(c['processing_fps'] for c in cameras), outbox=self.outbox.snapshot(20),
                    timestamp_ms=time.time_ns()//1000000, uptime_s=time.monotonic()-self.started)
