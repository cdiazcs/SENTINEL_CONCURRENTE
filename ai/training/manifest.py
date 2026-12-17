import hashlib
import json
from pathlib import Path

import numpy as np
from nodes.python.protocol_v02 import is_id
from .participants import authorized_ids, atomic_write_json, ensure_participant

MAX_IMAGE_BYTES = 8 * 1024 * 1024


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def manifest_hash(manifest):
    return digest(json.dumps(manifest, sort_keys=True, separators=(',', ':')).encode())


def controlled_path(root, relative):
    base = Path(root).resolve()
    path = (base / relative).resolve()
    if not path.is_relative_to(base) or path == base or Path(relative).is_absolute():
        raise ValueError('ruta fuera del dataset')
    return path


def load_manifest(root, verify=True):
    root = Path(root)
    manifest = json.loads((root / 'manifest.json').read_text(encoding='utf-8'))
    if manifest.get('version') != 1 or manifest.get('kind') not in ('synthetic', 'faces'):
        raise ValueError('manifiesto incompatible')
    samples = manifest.get('samples', [])
    if not 1 <= len(samples) <= 100000:
        raise ValueError('cantidad de muestras inválida')
    ids, hashes, paths = set(), set(), set()
    allowed = authorized_ids()
    for sample in samples:
        if not is_id(sample['id']) or not is_id(sample['pid']) or sample['pid'] not in allowed:
            raise ValueError('participante no autorizado o identificador inválido')
        if sample['split'] not in ('train', 'evaluation', 'unknown'):
            raise ValueError('partición inválida')
        if sample['id'] in ids or sample['sha256'] in hashes or sample['path'] in paths:
            raise ValueError('muestra, imagen o ruta duplicada')
        ids.add(sample['id']); hashes.add(sample['sha256']); paths.add(sample['path'])
        path = controlled_path(root, sample['path'])
        if not path.is_file() or path.stat().st_size > MAX_IMAGE_BYTES:
            raise ValueError('imagen ausente o excesiva')
        if verify and digest(path.read_bytes()) != sample['sha256']:
            raise ValueError('hash de muestra incompatible')
    train_pids = {s['pid'] for s in samples if s['split'] == 'train'}
    if not train_pids or any(s['pid'] not in train_pids for s in samples if s['split'] == 'evaluation'):
        raise ValueError('evaluación sin entrenamiento para ese participante')
    if any(s['pid'] in train_pids for s in samples if s['split'] == 'unknown'):
        raise ValueError('persona desconocida presente en entrenamiento')
    return manifest


def read_sample(root, sample, kind):
    path = controlled_path(root, sample['path'])
    raw = path.read_bytes()
    if len(raw) > MAX_IMAGE_BYTES or digest(raw) != sample['sha256']:
        raise ValueError('muestra corrupta o excesiva')
    if kind == 'synthetic':
        parts = raw.split(b'\n', 3)
        if len(parts) != 4 or parts[:3] != [b'P5', b'32 32', b'255'] or len(parts[3]) != 1024:
            raise ValueError('fixture PGM inválido')
        return np.frombuffer(parts[3], dtype=np.uint8).astype(np.float32) / 255
    # Las imágenes reales deben contener un único rostro detectable.
    try:
        import cv2
    except ImportError as error:
        raise RuntimeError('OpenCV no disponible: evaluación facial real PENDING') from error
    image = cv2.imdecode(np.frombuffer(raw, np.uint8), cv2.IMREAD_COLOR)
    return features_from_frame(image)


def locate_faces(image):
    # Devuelve la imagen gris y los rostros (x, y, ancho, alto).
    import cv2
    cv2.setNumThreads(1)
    if image is None or image.size > 24000000:
        raise ValueError('imagen invalida o resolucion excesiva')
    gray = cv2.cvtColor(image, cv2.COLOR_BGR2GRAY)
    import os
    candidates = [os.environ.get('SENTINEL_FACE_CASCADE', ''),
                  str(Path(getattr(getattr(cv2, 'data', None), 'haarcascades', '')) / 'haarcascade_frontalface_default.xml'),
                  '/usr/share/opencv4/haarcascades/haarcascade_frontalface_default.xml']
    cascade = next((path for path in candidates if path and Path(path).is_file()), None)
    if cascade is None:
        raise RuntimeError('clasificador Haar local no disponible')
    detector = cv2.CascadeClassifier(cascade)
    if detector.empty():
        raise RuntimeError('clasificador Haar local inválido')
    return gray, [tuple(int(v) for v in face) for face in detector.detectMultiScale(gray, scaleFactor=1.1, minNeighbors=5)]


def features_from_frame(image):
    gray, faces = locate_faces(image)
    if len(faces) != 1:
        raise ValueError('se requiere exactamente un rostro')
    return face_features(gray, faces[0])


def face_features(gray, face):
    import cv2
    x, y, width, height = face
    return cv2.resize(gray[y:y+height, x:x+width], (32, 32)).astype(np.float32).ravel() / 255


def create_fixture(root, participants=3, per_participant=12, seed=123):
    root = Path(root)
    if (root / 'manifest.json').exists():
        raise FileExistsError('el manifiesto ya existe; no se sobrescribe')
    root.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)
    samples = []
    for index in range(participants):
        pid = f'fixture_{index:02d}'
        ensure_participant(pid, 'Fixture sintético', synthetic=True)
        folder = root / pid
        folder.mkdir(exist_ok=True)
        for i in range(per_participant):
            pixels = np.clip(40 + index * (160 // max(1, participants - 1)) + rng.integers(-12, 13, (32, 32)), 0, 255).astype(np.uint8)
            raw = b'P5\n32 32\n255\n' + pixels.tobytes()
            relative = f'{pid}/{i:04d}.pgm'
            path = root / relative
            if path.exists():
                raise FileExistsError(path)
            path.write_bytes(raw)
            samples.append(dict(id=f'{pid}-{i}', pid=pid, path=relative, sha256=digest(raw),
                                split='evaluation' if i % 4 == 0 else 'train'))
    manifest = dict(version=1, kind='synthetic', samples=samples)
    atomic_write_json(str(root / 'manifest.json'), manifest)
    return manifest


def build_manifest(root):
    root = Path(root)
    if (root / 'manifest.json').exists():
        raise FileExistsError('manifiesto existente; conservar particiones explícitas')
    samples = []
    for pid in sorted(authorized_ids()):
        files = sorted(p for p in (root / pid).glob('*') if p.suffix.lower() in ('.png', '.jpg', '.jpeg'))
        if files and len(files) < 2:
            raise ValueError('se requieren muestras separadas para entrenamiento y evaluación')
        for i, path in enumerate(files):
            sample = dict(id=f'{pid}-{i}', pid=pid, path=path.relative_to(root).as_posix(),
                          sha256=digest(path.read_bytes()), split='evaluation' if i % 4 == 0 else 'train')
            read_sample(root, sample, 'faces')
            samples.append(sample)
    manifest = dict(version=1, kind='faces', samples=samples)
    atomic_write_json(str(root / 'manifest.json'), manifest)
    return load_manifest(root)
