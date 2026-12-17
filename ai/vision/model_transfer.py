import base64
import hashlib
import json
import os
import shutil
import uuid
from pathlib import Path

from ai.training.model_store import models_dir, load_model
from ai.training.participants import atomic_write_json
from ai.training.protocol import call, request
from nodes.python.protocol_v02 import is_id


def download_model(address, token):
    response = call(address, request('MODEL_MANIFEST'), token)
    meta = response['meta']
    version = meta['version']
    if not is_id(version):
        raise ValueError('versi?n remota inv?lida')
    root = Path(models_dir())
    root.mkdir(parents=True, exist_ok=True)
    temporary = root / ('.tmp-download-' + uuid.uuid4().hex)
    temporary.mkdir()
    try:
        for filename in ('model.npz', 'meta.json'):
            with (temporary / filename).open('wb') as output:
                index, total = 0, 1
                while index < total:
                    chunk = call(address, request('MODEL_GET', model_version=version, file=filename, index=index), token)
                    data = base64.b64decode(chunk['data'], validate=True)
                    if chunk['index'] != index or chunk['file'] != filename or chunk['model_version'] != version:
                        raise ValueError('fragmento de otra transferencia')
                    if hashlib.sha256(data).hexdigest() != chunk['sha256'] or len(data) > 24000:
                        raise ValueError('fragmento corrupto')
                    if not 1 <= chunk['total'] <= 1400 or chunk['size'] > 32*1024*1024:
                        raise ValueError('transferencia excesiva')
                    if index and total != chunk['total']:
                        raise ValueError('transferencia cambi? de tama?o')
                    total = chunk['total']
                    output.write(data)
                    index += 1
                output.flush()
                os.fsync(output.fileno())
            if (temporary / filename).stat().st_size != chunk['size']:
                raise ValueError('transferencia truncada')
        metadata = (temporary / 'meta.json').read_bytes()
        received_meta = json.loads(metadata)
        if hashlib.sha256(metadata).hexdigest() != response['metadata_sha256'] or received_meta['version'] != version:
            raise ValueError('metadatos recibidos corruptos')
        if hashlib.sha256((temporary / 'model.npz').read_bytes()).hexdigest() != meta['sha256']['model.npz']:
            raise ValueError('modelo recibido incompatible con manifiesto')
        meta = received_meta
        final = root / version
        if not final.exists():
            os.replace(temporary, final)
        import numpy as np
        W, b, local_meta = load_model(version)
        if local_meta != meta or W.shape != (meta['feature_dimension'], len(meta['labels'])) or b.shape != (len(meta['labels']),):
            raise ValueError('dimensiones o metadatos del modelo incompatibles')
        if not np.isfinite(W).all() or not np.isfinite(b).all():
            raise ValueError('modelo remoto no finito')
        atomic_write_json(str(root / 'current.json'), {'version': version, 'sha256': meta['sha256']['model.npz']})
        return meta
    finally:
        if temporary.exists() and temporary.resolve().is_relative_to(root.resolve()):
            shutil.rmtree(temporary)
