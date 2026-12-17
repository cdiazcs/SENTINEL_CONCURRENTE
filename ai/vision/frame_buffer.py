import threading
import time
from dataclasses import dataclass
import numpy as np


@dataclass(frozen=True)
class Frame:
    camera_id: str
    sequence: int
    timestamp_ms: int
    captured_at: float
    image: object


def validate_frame(image):
    if not isinstance(image, np.ndarray) or image.dtype != np.uint8 or image.ndim not in (2, 3):
        raise ValueError('frame inválido')
    if not 16 <= image.shape[0] <= 4096 or not 16 <= image.shape[1] <= 4096 or image.size > 24000000:
        raise ValueError('resolución de frame inválida')
    if image.ndim == 3 and image.shape[2] != 3:
        raise ValueError('se requieren tres canales BGR')
    return image


class FrameBuffer:
    def __init__(self):
        self.condition = threading.Condition()
        self.latest, self.closed, self.discarded = None, False, 0

    def put(self, frame):
        validate_frame(frame.image)
        with self.condition:
            if self.closed:
                return
            if self.latest is not None:
                self.discarded += 1
            self.latest = frame
            self.condition.notify()

    def get(self, timeout=.2):
        with self.condition:
            self.condition.wait_for(lambda: self.latest is not None or self.closed, timeout)
            frame, self.latest = self.latest, None
            return frame

    def close(self):
        with self.condition:
            self.closed = True
            self.condition.notify_all()
