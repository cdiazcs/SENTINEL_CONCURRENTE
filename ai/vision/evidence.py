import hashlib
import os
import re
import struct
import uuid
import zlib
from pathlib import Path

SHA = re.compile(r'^[0-9a-f]{64}$')
MAX_BYTES = 4 * 1024 * 1024


def content_type(data):
    if data.startswith(b'\x89PNG\r\n\x1a\n') and len(data) >= 45 and data[12:16] == b'IHDR':
        width, height = struct.unpack('!II', data[16:24])
        if 0 < width <= 4096 and 0 < height <= 4096 and data[-8:-4] == b'IEND':
            return 'image/png'
    if len(data) >= 4 and data[:2] == b'\xff\xd8' and data[-2:] == b'\xff\xd9':
        return 'image/jpeg'
    raise ValueError('formato de evidencia no permitido')


def synthetic_png(image):
    from .frame_buffer import validate_frame
    validate_frame(image)
    if image.ndim != 2:
        raise ValueError('fixture PNG requiere escala gris')
    def chunk(kind, body):
        return struct.pack('!I', len(body)) + kind + body + struct.pack('!I', zlib.crc32(kind+body) & 0xffffffff)
    raw = b''.join(b'\x00'+row.tobytes() for row in image)
    return b'\x89PNG\r\n\x1a\n' + chunk(b'IHDR', struct.pack('!IIBBBBB', image.shape[1], image.shape[0], 8, 0, 0, 0, 0)) + chunk(b'IDAT', zlib.compress(raw)) + chunk(b'IEND', b'')


class EvidenceStore:
    def __init__(self, root, max_disk_bytes=256*1024*1024):
        self.root, self.max_disk_bytes = Path(root).resolve(), max_disk_bytes
        self.root.mkdir(parents=True, exist_ok=True)
        import threading
        self.lock = threading.Lock()

    def _path(self, sha):
        if not isinstance(sha, str) or not SHA.fullmatch(sha):
            raise ValueError('hash inválido')
        path = self.root / sha[:2] / sha
        if not path.resolve().is_relative_to(self.root):
            raise ValueError('ruta de evidencia fuera del almacén')
        return path

    def put(self, data):
        if not isinstance(data, bytes) or not 1 <= len(data) <= MAX_BYTES:
            raise ValueError('tamaño de evidencia inválido')
        mime = content_type(data)
        sha = hashlib.sha256(data).hexdigest()
        path = self._path(sha)
        with self.lock:
            if path.exists():
                self.get(sha)
                return dict(sha256=sha, bytes=len(data), content_type=mime, replicated=False)
            if sum(p.stat().st_size for p in self.root.rglob('*') if p.is_file()) + len(data) > self.max_disk_bytes:
                raise ValueError('capacidad de evidencias agotada')
            path.parent.mkdir(parents=True, exist_ok=True)
            temporary = path.parent / ('.tmp-' + uuid.uuid4().hex)
            try:
                with temporary.open('xb') as output:
                    output.write(data)
                    output.flush()
                    os.fsync(output.fileno())
                os.replace(temporary, path)
                if os.name != 'nt':
                    for directory in (path.parent,self.root,self.root.parent):
                        fd = os.open(directory, os.O_RDONLY)
                        try:
                            os.fsync(fd)
                        finally:
                            os.close(fd)
            finally:
                if temporary.exists():
                    temporary.unlink()
        return dict(sha256=sha, bytes=len(data), content_type=mime, replicated=False)

    def get(self, sha):
        path = self._path(sha)
        if not path.is_file():
            raise FileNotFoundError(sha)
        if path.stat().st_size > MAX_BYTES:
            raise ValueError('evidencia excesiva')
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != sha:
            raise ValueError('evidencia corrupta')
        return data, content_type(data)
