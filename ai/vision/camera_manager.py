import threading
import time
from .camera import CameraSource, CameraDependencyUnavailable
from .config import public_camera
from .frame_buffer import Frame, FrameBuffer


class CameraManager:
    def __init__(self, cameras, factory=CameraSource):
        self.cameras, self.factory = cameras, factory
        self.buffers = {c['id']: FrameBuffer() for c in cameras}
        self.lock, self.stop_event = threading.Lock(), threading.Event()
        self.paused, self.threads = set(), []
        self.started = time.monotonic()
        self.stats = {c['id']: dict(public_camera(c), state='DISABLED' if not c['enabled'] else 'CONNECTING',
                     captured=0, processed=0, errors=0, reconnects=0, last_frame_ms=None,
                     latency_ms=None, latency_sum_ms=0., events=0, processing_errors=0) for c in cameras}

    def _capture(self, config):
        cid, source, sequence = config['id'], None, 0
        connected_before = False
        try:
            while not self.stop_event.is_set():
                start = time.monotonic()
                with self.lock:
                    paused = cid in self.paused or not config['enabled']
                    if paused:
                        self.stats[cid]['state'] = 'DISABLED'
                if paused:
                    if source:
                        source.release()
                        source = None
                    self.stop_event.wait(.1)
                    continue
                try:
                    if source is None:
                        source = self.factory(cid, config['source'], config)
                        with self.lock:
                            self.stats[cid]['reconnects'] += int(connected_before)
                        connected_before = True
                    ok, image = source.read()
                    if not ok:
                        raise RuntimeError('fuente desconectada')
                    sequence += 1
                    stamp = time.time_ns() // 1000000
                    self.buffers[cid].put(Frame(cid, sequence, stamp, time.monotonic(), image))
                    with self.lock:
                        self.stats[cid].update(state='CONNECTED', last_frame_ms=stamp)
                        self.stats[cid].update(actual_width=image.shape[1], actual_height=image.shape[0])
                        self.stats[cid]['captured'] += 1
                except Exception as error:
                    with self.lock:
                        self.stats[cid]['errors'] += 1
                        self.stats[cid]['state'] = 'PENDING_DEPENDENCY' if isinstance(error, CameraDependencyUnavailable) else 'RECONNECTING'
                        self.stats[cid]['error'] = type(error).__name__
                    if source:
                        source.release()
                    source = None
                    self.stop_event.wait(config['reconnect_s'])
                self.stop_event.wait(max(0, 1/config['fps'] - (time.monotonic()-start)))
        finally:
            if source:
                source.release()
            with self.lock:
                self.stats[cid]['state'] = 'STOPPED'

    def start(self):
        for camera in self.cameras:
            thread = threading.Thread(target=self._capture, args=(camera,), daemon=True, name='capture-'+camera['id'])
            self.threads.append(thread)
            thread.start()

    def set_enabled(self, cid, enabled):
        if cid not in self.stats or type(enabled) is not bool:
            raise ValueError('cámara o estado inválido')
        with self.lock:
            if enabled:
                self.paused.discard(cid)
            else:
                self.paused.add(cid)

    def snapshot(self):
        elapsed = max(.001, time.monotonic()-self.started)
        with self.lock:
            return [dict(stats, discarded=self.buffers[cid].discarded,
                         capture_fps=stats['captured']/elapsed, processing_fps=stats['processed']/elapsed)
                    for cid, stats in self.stats.items()]

    def stop(self):
        self.stop_event.set()
        for buffer in self.buffers.values():
            buffer.close()
        for thread in self.threads:
            thread.join(40)
            if thread.is_alive():
                raise RuntimeError('captura no terminó: '+thread.name)
