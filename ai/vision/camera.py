import multiprocessing as mp
import queue
import time
import numpy as np
from .frame_buffer import validate_frame


class CameraDependencyUnavailable(RuntimeError):
    pass


def native_capture(config, frames):
    cap = None
    try:
        import cv2
        cv2.setNumThreads(1)
        source = config['source']
        if config['kind'] in ('rtsp', 'mjpeg'):
            params = [cv2.CAP_PROP_OPEN_TIMEOUT_MSEC, int(config['timeout_s'] * 1000),
                      cv2.CAP_PROP_READ_TIMEOUT_MSEC, int(config['timeout_s'] * 1000)]
            cap = cv2.VideoCapture(source, cv2.CAP_FFMPEG, params)
        else:
            cap = cv2.VideoCapture(source)
        if not cap.isOpened():
            raise RuntimeError('no se pudo abrir la fuente autorizada')
        cap.set(cv2.CAP_PROP_FRAME_WIDTH, config['width'])
        cap.set(cv2.CAP_PROP_FRAME_HEIGHT, config['height'])
        while True:
            ok, image = cap.read()
            if not ok:
                raise RuntimeError('fuente sin frames')
            validate_frame(image)
            try:
                frames.put_nowait(('FRAME', image))
            except queue.Full:
                try:
                    frames.get_nowait()
                    frames.put_nowait(('FRAME', image))
                except (queue.Empty, queue.Full):
                    pass
            time.sleep(1 / config['fps'])
    except Exception as error:
        try:
            frames.put(('ERROR', type(error).__name__), timeout=.1)
        except queue.Full:
            pass
    finally:
        if cap is not None:
            cap.release()


class CameraSource:
    def __init__(self, camera_id, source, config=None):
        self.camera_id, self.source = camera_id, source
        self.config = config or dict(id=camera_id, source=source, kind='synthetic' if str(source).startswith('sim:') else 'video',
                                     width=32, height=32, timeout_s=3)
        self.sim = self.config['kind'] == 'synthetic'
        self.process, self.frames = None, None
        if self.sim:
            seed = int(str(source).split(':')[-1])
            self.rng = np.random.default_rng(seed)
        else:
            context = mp.get_context('spawn')
            self.frames = context.Queue(maxsize=1)
            self.process = context.Process(target=native_capture, args=(self.config, self.frames), daemon=True)
            self.process.start()

    def read(self):
        if self.sim:
            # Estas imágenes son fixtures explícitos, nunca rostros reales.
            base = 40 + (int(str(self.source).split(':')[-1]) % 3) * 80
            image = np.clip(base + self.rng.integers(-12, 13, (32, 32)), 0, 255).astype(np.uint8)
            return True, image
        try:
            kind, value = self.frames.get(timeout=self.config['timeout_s'])
            if kind == 'ERROR':
                if value in ('ImportError', 'ModuleNotFoundError'):
                    raise CameraDependencyUnavailable('dependencia nativa no disponible')
                raise RuntimeError('captura nativa no disponible: ' + value)
            return True, value
        except queue.Empty:
            raise TimeoutError('captura excedió su plazo')

    def release(self):
        if self.process is not None:
            if self.process.is_alive():
                self.process.terminate()
            self.process.join(3)
            if self.process.is_alive():
                self.process.kill()
                self.process.join(3)
            self.frames.close()
            self.frames.cancel_join_thread()
