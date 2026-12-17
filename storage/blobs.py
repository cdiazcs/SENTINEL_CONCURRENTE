import argparse
import base64
import hashlib
import ipaddress
import json
import os
import re
import secrets
import signal
import sqlite3
import threading
import time
from pathlib import Path

from ai.training.protocol import seal, unseal, request, load_token
from ai.vision.evidence import EvidenceStore, SHA, MAX_BYTES, content_type
from ai.vision.outbox import Outbox
from consensus.hashgraph.gossip import GossipServer, send_to_peer
from nodes.python.transport import parse_target

CHUNK = 24000
TX = re.compile(r'^[0-9a-f]{32}$')


def load_config(path):
    source = Path(path).resolve()
    value = json.loads(source.read_text(encoding='utf-8'))
    if value.get('mode') not in ('local-demo', 'physical') or not 2 <= value.get('copies', 0) <= 3:
        raise ValueError('política de réplicas inválida')
    repos = value['repositories']
    if len(repos) != 3 or len({r['id'] for r in repos}) != 3 or len({r['address'] for r in repos}) != 3:
        raise ValueError('se requieren tres repositorios distintos')
    for repo in repos:
        parse_target(repo['address'])
        if not re.fullmatch(r'[a-zA-Z0-9_-]{1,32}', repo['id']) or not repo['domain']:
            raise ValueError('identidad de repositorio inválida')
    value['token'] = load_token(source.parent / value['token_file'])
    return value


def call(repo, config, kind, **fields):
    message = request(kind, service='blob', cluster=config['cluster'], repository=repo['id'], **fields)
    host, port = parse_target(repo['address'])
    reply = unseal(send_to_peer(host, port, seal(message, config['token']), 2), config['token'])
    if any(reply.get(k) != message[k] for k in ('request_id', 'service', 'cluster', 'repository')):
        raise ValueError('respuesta de otro repositorio')
    if reply.get('kind') == 'BLOB_ERROR':
        raise ValueError(reply.get('error', 'error de repositorio'))
    return reply


class BlobServer:
    def __init__(self, root, config, repository, max_disk=256*1024*1024):
        self.config = config
        self.repo = next(r for r in config['repositories'] if r['id'] == repository)
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.owner = Outbox(self.root / 'owner', config['cluster'] + '/' + repository)
        self.store = EvidenceStore(self.root / 'objects', max_disk)
        self.partial = self.root / 'partial'
        self.partial.mkdir(exist_ok=True)
        self.max_disk = max_disk
        self.lock = threading.RLock()
        self.db = sqlite3.connect(self.root / 'transfers.sqlite', check_same_thread=False)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('CREATE TABLE IF NOT EXISTS transfers (tx TEXT PRIMARY KEY, sha TEXT, size INTEGER, mime TEXT, offset INTEGER, updated REAL)')
        self.db.commit()
        if self.db.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
            raise ValueError('registro de transferencias corrupto')
        self.server = GossipServer(*parse_target(self.repo['address']), self.handle)

    def info(self, sha):
        data, mime = self.store.get(sha)
        return dict(sha256=sha, size=len(data), content_type=mime, durable=True, domain=self.repo['domain'])

    def _transfer(self, tx):
        if not isinstance(tx, str) or not TX.fullmatch(tx):
            raise ValueError('transferencia inválida')
        row = self.db.execute('SELECT sha,size,mime,offset FROM transfers WHERE tx=?', (tx,)).fetchone()
        if not row:
            raise ValueError('transferencia desconocida')
        path = self.partial / tx
        if not path.resolve().is_relative_to(self.partial.resolve()):
            raise ValueError('ruta fuera del repositorio')
        return row, path

    def handle(self, envelope):
        message = unseal(envelope, self.config['token'])
        if message.get('service') != 'blob' or message.get('cluster') != self.config['cluster'] or message.get('repository') != self.repo['id']:
            raise ValueError('destino no autorizado')
        reply = {k: message[k] for k in ('request_id', 'service', 'cluster', 'repository')}
        try:
            with self.lock:
                reply.update(self.dispatch(message))
        except (ValueError, KeyError, OSError, TypeError) as error:
            reply.update(kind='BLOB_ERROR', error=str(error)[:160])
        return seal(reply, self.config['token'])

    def dispatch(self, message):
        kind = message['kind']
        if kind == 'BLOB_STATUS':
            return dict(kind=kind, domain=self.repo['domain'], active_transfers=self.db.execute('SELECT count(*) FROM transfers').fetchone()[0])
        sha = message.get('sha256')
        if not isinstance(sha, str) or not SHA.fullmatch(sha):
            raise ValueError('hash inválido')
        if kind in ('BLOB_HAS', 'BLOB_GET'):
            try:
                info = self.info(sha)
            except FileNotFoundError:
                return dict(kind=kind, available=False, sha256=sha)
            if kind == 'BLOB_GET':
                index = message['index']
                if type(index) is not int or not 0 <= index < (info['size']+CHUNK-1)//CHUNK:
                    raise ValueError('índice inválido')
                data, _ = self.store.get(sha)
                part = data[index*CHUNK:(index+1)*CHUNK]
                info.update(index=index, data=base64.b64encode(part).decode(), chunk_sha256=hashlib.sha256(part).hexdigest())
            return dict(info, kind=kind, available=True)
        tx = message['transfer']
        if not isinstance(tx, str) or not TX.fullmatch(tx):
            raise ValueError('transferencia inválida')
        if kind == 'BLOB_BEGIN':
            size, mime = message['size'], message['content_type']
            if type(size) is not int or not 1 <= size <= MAX_BYTES or mime not in ('image/png', 'image/jpeg'):
                raise ValueError('tamaño o tipo inválido')
            previous = self.db.execute('SELECT sha,size,mime,offset FROM transfers WHERE tx=?', (tx,)).fetchone()
            if previous:
                if previous[:3] != (sha, size, mime):
                    raise ValueError('conflicto de transferencia')
                _, path = self._transfer(tx)
                if path.stat().st_size < previous[3]:
                    raise ValueError('transferencia incompleta en disco')
                with path.open('r+b') as output:
                    output.truncate(previous[3])
                return dict(kind=kind, offset=previous[3])
            # Solo limpiamos temporales propios vencidos.
            for (expired,) in self.db.execute('SELECT tx FROM transfers WHERE updated<?', (time.time()-600,)).fetchall():
                if TX.fullmatch(expired):
                    (self.partial/expired).unlink(missing_ok=True)
                    self.db.execute('DELETE FROM transfers WHERE tx=?', (expired,))
            reserved = self.db.execute('SELECT coalesce(sum(size),0),count(*) FROM transfers').fetchone()
            used = sum(p.stat().st_size for p in self.store.root.rglob('*') if p.is_file())
            if reserved[1] >= 16 or used+reserved[0]+size*2 > self.max_disk:
                self.db.commit()
                raise ValueError('capacidad de transferencias agotada')
            with (self.partial/tx).open('xb') as output:
                output.flush()
                os.fsync(output.fileno())
            with self.db:
                self.db.execute('INSERT INTO transfers VALUES (?,?,?,?,0,?)', (tx, sha, size, mime, time.time()))
            return dict(kind=kind, offset=0)
        row, path = self._transfer(tx)
        if row[0] != sha:
            raise ValueError('hash de otra transferencia')
        if kind == 'BLOB_CHUNK':
            raw = base64.b64decode(message['data'], validate=True)
            offset = message['offset']
            if type(offset) is not int or offset != row[3] or not 1 <= len(raw) <= CHUNK or offset+len(raw) > row[1]:
                raise ValueError('orden o longitud incorrectos')
            if hashlib.sha256(raw).hexdigest() != message['chunk_sha256']:
                raise ValueError('fragmento corrupto')
            with path.open('r+b') as output:
                output.seek(offset)
                output.write(raw)
                output.flush()
                os.fsync(output.fileno())
            with self.db:
                self.db.execute('UPDATE transfers SET offset=?,updated=? WHERE tx=?', (offset+len(raw), time.time(), tx))
            return dict(kind=kind, offset=offset+len(raw))
        if kind == 'BLOB_FINISH':
            if row[3] != row[1] or path.stat().st_size != row[1]:
                raise ValueError('archivo incompleto')
            data = path.read_bytes()
            if hashlib.sha256(data).hexdigest() != sha or content_type(data) != row[2]:
                raise ValueError('integridad final incorrecta')
            self.store.put(data)
            with self.db:
                self.db.execute('DELETE FROM transfers WHERE tx=?', (tx,))
            path.unlink(missing_ok=True)
            return dict(self.info(sha), kind=kind)
        raise ValueError('operación no autorizada')

    def start(self):
        self.server.start()

    def close(self):
        self.server.stop()
        self.db.close()
        self.owner.close()


class Replicator:
    def __init__(self, root, store, config):
        self.root, self.store, self.config = Path(root), store, config
        self.root.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.db = sqlite3.connect(self.root/'replication.sqlite', check_same_thread=False)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('CREATE TABLE IF NOT EXISTS jobs (sha TEXT, repo TEXT, transfer TEXT, receipt TEXT, PRIMARY KEY(sha,repo))')
        self.db.commit()

    def ensure(self, sha):
        data, mime = self.store.get(sha)
        receipts, errors = [], []
        deadline = time.monotonic()+8
        with self.lock:
            for repo in self.config['repositories']:
                try:
                    if time.monotonic() >= deadline:
                        raise TimeoutError('presupuesto de replicación agotado')
                    info = call(repo, self.config, 'BLOB_HAS', sha256=sha)
                    if not info.get('available'):
                        row = self.db.execute('SELECT transfer FROM jobs WHERE sha=? AND repo=?', (sha, repo['id'])).fetchone()
                        tx = row[0] if row else secrets.token_hex(16)
                        if not row and self.db.execute('SELECT count(*) FROM jobs').fetchone()[0] >= 30000:
                            raise ValueError('cola de replicación llena')
                        with self.db:
                            self.db.execute('INSERT OR IGNORE INTO jobs VALUES (?,?,?,?)', (sha, repo['id'], tx, '{}'))
                        try:
                            begin = call(repo, self.config, 'BLOB_BEGIN', sha256=sha, transfer=tx, size=len(data), content_type=mime)
                        except ValueError:
                            tx = secrets.token_hex(16)
                            with self.db:
                                self.db.execute('UPDATE jobs SET transfer=? WHERE sha=? AND repo=?', (tx, sha, repo['id']))
                            begin = call(repo, self.config, 'BLOB_BEGIN', sha256=sha, transfer=tx, size=len(data), content_type=mime)
                        offset = begin['offset']
                        if type(offset) is not int or not 0 <= offset <= len(data):
                            raise ValueError('offset remoto inválido')
                        while offset < len(data):
                            if time.monotonic() >= deadline:
                                raise TimeoutError('transferencia conservada para reintento')
                            part = data[offset:offset+CHUNK]
                            answer = call(repo, self.config, 'BLOB_CHUNK', sha256=sha, transfer=tx, offset=offset,
                                          data=base64.b64encode(part).decode(), chunk_sha256=hashlib.sha256(part).hexdigest())
                            if answer.get('offset') != offset+len(part):
                                raise ValueError('confirmación de fragmento inválida')
                            offset += len(part)
                        call(repo, self.config, 'BLOB_FINISH', sha256=sha, transfer=tx)
                        info = call(repo, self.config, 'BLOB_HAS', sha256=sha)
                    if info.get('sha256') != sha or info.get('size') != len(data) or info.get('durable') is not True or info.get('domain') != repo['domain']:
                        raise ValueError('copia no verificada')
                    receipts.append(dict(repository=repo['id'], domain=repo['domain']))
                    with self.db:
                        self.db.execute('INSERT INTO jobs VALUES (?,?,?,?) ON CONFLICT(sha,repo) DO UPDATE SET receipt=excluded.receipt',
                                        (sha, repo['id'], secrets.token_hex(16), json.dumps(info)))
                except Exception as error:
                    errors.append(dict(repository=repo['id'], error=type(error).__name__))
            domains = {r['domain'] for r in receipts}
            remote_hosts = {parse_target(r['address'])[0] for r in self.config['repositories'] if any(x['repository'] == r['id'] for x in receipts)}
            physical = (self.config.get('physical_verified') is True and len(domains) >= 2 and len(remote_hosts) >= 2
                        and all(h not in ('localhost', '127.0.0.1', '::1') and not ipaddress.ip_address(h).is_loopback for h in remote_hosts))
            met = len(receipts) >= self.config['copies'] and (self.config['mode'] == 'local-demo' or physical)
            return dict(policy_met=met, replicated=physical and met, logical_copies=len(receipts), configured_domains=len(domains),
                        physical_verified=physical, mode=self.config['mode'], replicas=receipts, errors=errors)

    def close(self):
        self.db.close()


def fetch(config, sha):
    failures = []
    for repo in config['repositories']:
        try:
            info = call(repo, config, 'BLOB_HAS', sha256=sha)
            if not info.get('available'):
                raise FileNotFoundError(sha)
            if type(info.get('size')) is not int or not 1 <= info['size'] <= MAX_BYTES:
                raise ValueError('tamaño inválido')
            data = bytearray()
            for index in range((info['size']+CHUNK-1)//CHUNK):
                part = call(repo, config, 'BLOB_GET', sha256=sha, index=index)
                raw = base64.b64decode(part['data'], validate=True)
                if part['sha256'] != sha or part['index'] != index or part['size'] != info['size'] or not 1 <= len(raw) <= CHUNK or hashlib.sha256(raw).hexdigest() != part['chunk_sha256']:
                    raise ValueError('fragmento remoto inválido')
                data.extend(raw)
            data = bytes(data)
            if len(data) != info['size'] or hashlib.sha256(data).hexdigest() != sha or content_type(data) != info['content_type']:
                raise ValueError('evidencia remota corrupta')
            return data, info['content_type'], dict(repository=repo['id'], fallback_errors=failures)
        except Exception as error:
            failures.append(dict(repository=repo['id'], error=type(error).__name__))
    raise FileNotFoundError('ninguna copia íntegra disponible: '+json.dumps(failures))


def main():
    parser = argparse.ArgumentParser(description='Repositorio TCP de evidencia sintética')
    parser.add_argument('--config', required=True)
    parser.add_argument('--id', required=True)
    parser.add_argument('--data', required=True)
    args = parser.parse_args()
    service = BlobServer(args.data, load_config(args.config), args.id)
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *unused: stop.set())
    signal.signal(signal.SIGTERM, lambda *unused: stop.set())
    try:
        service.start()
        while not stop.wait(1):
            pass
    finally:
        service.close()


if __name__ == '__main__':
    main()
