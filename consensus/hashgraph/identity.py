import base64
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from .event import verify_event


def openssl(*args):
    binary = shutil.which('openssl')
    if not binary:
        raise RuntimeError('OpenSSL no disponible; no se aceptan eventos sin firma')
    return subprocess.run([binary, *map(str, args)], capture_output=True, timeout=10, check=True).stdout


def initialize_keys(folder, members):
    root = Path(folder)
    root.mkdir(parents=True, exist_ok=True)
    for member in members:
        private, public = root / (member + '.pem'), root / (member + '.pub.pem')
        if not private.exists():
            if public.exists():
                raise ValueError('falta la clave privada existente: ' + member)
            openssl('genpkey', '-algorithm', 'ED25519', '-out', private)
            if os.name != 'nt':
                private.chmod(0o600)
        generated = openssl('pkey', '-in', private, '-pubout')
        if public.exists() and public.read_bytes() != generated:
            raise ValueError('clave pública incompatible: ' + member)
        if not public.exists():
            public.write_bytes(generated)


class Identity:
    def __init__(self, folder, node_id, members, cluster_name):
        self.root, self.node_id = Path(folder), node_id
        self.public = {m: (self.root / (m + '.pub.pem')).read_bytes().decode() for m in members}
        self.context = hashlib.sha256(json.dumps([cluster_name, self.public], sort_keys=True).encode()).digest()
        self.private = self.root / (node_id + '.pem')
        if openssl('pkey', '-in', self.private, '-pubout').decode() != self.public[node_id]:
            raise ValueError('identidad privada incompatible')
        self.cache = set()

    def sign(self, event):
        with tempfile.TemporaryDirectory(prefix='sentinel-sign-') as folder:
            data = Path(folder) / 'digest'
            data.write_bytes(self.context + bytes.fromhex(event['id']))
            signature = openssl('pkeyutl', '-sign', '-rawin', '-inkey', self.private, '-in', data)
        event['signature'] = base64.b64encode(signature).decode()
        self.cache.add((event['id'], event['signature']))
        return event

    def verify(self, event):
        if not verify_event(event) or event['creator'] not in self.public:
            return False
        signature = event.get('signature', '')
        if (event['id'], signature) in self.cache:
            return True
        try:
            raw = base64.b64decode(signature, validate=True)
            if len(raw) != 64:
                return False
            with tempfile.TemporaryDirectory(prefix='sentinel-verify-') as folder:
                data, sig = Path(folder) / 'digest', Path(folder) / 'signature'
                data.write_bytes(self.context + bytes.fromhex(event['id']))
                sig.write_bytes(raw)
                openssl('pkeyutl', '-verify', '-pubin', '-inkey', self.root / (event['creator'] + '.pub.pem'),
                        '-rawin', '-in', data, '-sigfile', sig)
            self.cache.add((event['id'], signature))
            return True
        except (ValueError, OSError, subprocess.SubprocessError):
            return False
