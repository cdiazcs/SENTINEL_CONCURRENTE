import argparse
import base64
import hashlib
import json
import threading
import time
import uuid
from pathlib import Path

from consensus.hashgraph.gossip import GossipServer
from nodes.python.protocol_v02 import is_id
from .pipeline import train
from .protocol import unseal, seal, load_token
from .scheduler import Scheduler
from .model_store import load_active, models_dir


class Coordinator:
    def __init__(self, root, endpoints, token, host='127.0.0.1', port=9600):
        self.root, self.endpoints, self.token = root, endpoints, token
        self.lock = threading.RLock()
        self.state = dict(state='IDLE', job=None, completed=0, total=0)
        self.scheduler, self.thread = None, None
        self.cancelled = threading.Event()
        self.server = GossipServer(host, port, self.handle)

    def snapshot(self):
        with self.lock:
            state = dict(self.state)
            if self.scheduler:
                state['tasks'] = self.scheduler.snapshot()
            try:
                _, _, meta = load_active()
                state['active_model'] = {key: meta[key] for key in ('model_id', 'version', 'algorithm', 'size', 'feature_dimension', 'sha256')}
            except FileNotFoundError:
                state['active_model'] = None
            state['elapsed_s'] = time.time() - state['started'] if state.get('state') == 'RUNNING' else state.get('elapsed_s', 0)
            return state

    def start_job(self, mode, workers=1, epochs=30):
        with self.lock:
            if self.thread and self.thread.is_alive():
                raise ValueError('ya hay un trabajo en curso')
            job = uuid.uuid4().hex
            self.cancelled.clear()
            self.state = dict(state='RUNNING', job=job, mode=mode, completed=0, total=0, started=time.time())
            self.scheduler = Scheduler(self.endpoints, self.token) if mode == 'distributed' else None
            def progress(done, total):
                if self.cancelled.is_set():
                    raise RuntimeError('trabajo cancelado')
                with self.lock:
                    self.state.update(completed=done, total=total)
            def run():
                try:
                    metrics, meta, _ = train(self.root, mode, workers, self.endpoints, self.token, epochs=epochs,
                                              job=job, scheduler=self.scheduler, on_progress=progress)
                    metrics = {k: v for k, v in metrics.items() if k != 'centroids'}
                    with self.lock:
                        self.state.update(state='COMPLETED', metrics=metrics, model=meta['version'],
                                          completed=metrics['n_train']+metrics['n_evaluation'],
                                          total=metrics['n_train']+metrics['n_evaluation'])
                except Exception as error:
                    with self.lock:
                        self.state.update(state='CANCELLED' if self.cancelled.is_set() else 'FAILED', error=str(error)[:400])
                finally:
                    with self.lock:
                        self.state['elapsed_s'] = time.time() - self.state['started']
            self.thread = threading.Thread(target=run, daemon=True)
            self.thread.start()
            return job

    def handle(self, envelope):
        message = unseal(envelope, self.token)
        reply = {'request_id': message['request_id']}
        kind = message['kind']
        if kind == 'TRAIN_JOB':
            job = self.start_job(message['mode'], message.get('workers', 1), message.get('epochs', 30))
            reply.update(kind='JOB_ACCEPTED', job=job)
        elif kind == 'TASK_CANCEL':
            self.cancelled.set()
            if self.scheduler:
                self.scheduler.cancelled.set()
            reply.update(kind='CANCEL_REQUESTED')
        elif kind in ('WORKER_STATUS', 'JOB_STATUS', 'HEARTBEAT'):
            reply.update(kind='JOB_STATUS', status=self.snapshot())
        elif kind == 'MODEL_MANIFEST':
            _, _, meta = load_active()
            metadata = Path(models_dir()) / meta['version'] / 'meta.json'
            reply.update(kind='MODEL_MANIFEST', meta={key: meta[key] for key in ('version', 'sha256')},
                         metadata_sha256=hashlib.sha256(metadata.read_bytes()).hexdigest())
        elif kind == 'MODEL_GET':
            version, index, filename = message['model_version'], message['index'], message['file']
            if not is_id(version) or filename not in ('model.npz', 'meta.json') or type(index) is not int or index < 0:
                raise ValueError('transferencia de modelo inválida')
            from .model_store import load_model
            load_model(version)
            path = Path(models_dir()) / version / filename
            size = path.stat().st_size
            if size > 32 * 1024 * 1024 or index * 24000 >= size:
                raise ValueError('fragmento fuera de rango')
            with path.open('rb') as source:
                source.seek(index * 24000)
                data = source.read(24000)
            reply.update(kind='MODEL_CHUNK', model_version=version, file=filename, index=index, total=(size+23999)//24000,
                          size=size, sha256=hashlib.sha256(data).hexdigest(), data=base64.b64encode(data).decode())
        else:
            raise ValueError('mensaje de coordinador desconocido')
        return seal(reply, self.token)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--dataset', required=True)
    parser.add_argument('--workers', nargs='*', default=[])
    parser.add_argument('--token-file', default='data/training.token')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=9600)
    args = parser.parse_args()
    coordinator = Coordinator(args.dataset, args.workers, load_token(args.token_file), args.host, args.port)
    coordinator.server.start()
    try:
        while True:
            print(json.dumps(coordinator.snapshot()), flush=True)
            time.sleep(2)
    except KeyboardInterrupt:
        pass
    finally:
        coordinator.cancelled.set()
        if coordinator.scheduler:
            coordinator.scheduler.cancelled.set()
        if coordinator.thread:
            coordinator.thread.join(15)
        coordinator.server.stop()


if __name__ == '__main__':
    main()
