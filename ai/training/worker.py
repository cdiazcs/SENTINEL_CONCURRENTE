import argparse
import json
import threading
import time
from collections import OrderedDict

from consensus.hashgraph.gossip import GossipServer
from .manifest import load_manifest, manifest_hash, read_sample
from .protocol import unseal, seal, load_token


class Worker:
    def __init__(self, worker_id, root, token, host='127.0.0.1', port=9601, delay=0):
        self.worker_id, self.root, self.token = worker_id, root, token
        self.manifest = load_manifest(root)
        self.dataset_hash = manifest_hash(self.manifest)
        self.samples = {s['id']: s for s in self.manifest['samples']}
        self.lock, self.busy = threading.Lock(), threading.Lock()
        self.cache = OrderedDict()
        self.delay = delay
        self.state = dict(worker=worker_id, state='IDLE', completed=0, errors=0, processing_s=0., current=None)
        self.server = GossipServer(host, port, self.handle)

    def handle(self, envelope):
        message = unseal(envelope, self.token)
        reply = {k: message[k] for k in ('request_id', 'job', 'task', 'attempt') if k in message}
        reply['worker'] = self.worker_id
        if message['kind'] in ('WORKER_HELLO', 'HEARTBEAT', 'WORKER_STATUS', 'TASK_PROGRESS'):
            with self.lock:
                reply.update(kind='WORKER_STATUS', dataset_hash=self.dataset_hash, **self.state)
            return seal(reply, self.token)
        if message['kind'] != 'TASK_ASSIGN':
            raise ValueError('tipo de tarea desconocido')
        key = (message['job'], message['task'], message['attempt'])
        if not self.busy.acquire(blocking=False):
            reply.update(kind='TASK_ERROR', error='worker ocupado')
            return seal(reply, self.token)
        start = time.monotonic()
        try:
            with self.lock:
                if key in self.cache:
                    reply.update(self.cache[key])
                    return seal(reply, self.token)
                self.state.update(state='RUNNING', current=message['task'])
            if message['dataset_hash'] != self.dataset_hash:
                raise ValueError('manifiesto del worker diferente')
            sample = self.samples[message['sample_id']]
            if message.get('sample_hash') != sample['sha256']:
                raise ValueError('hash de tarea incompatible')
            if self.delay:
                time.sleep(self.delay)
            features = read_sample(self.root, sample, self.manifest['kind'])
            result = dict(kind='TASK_RESULT', sample_id=sample['id'], sample_hash=sample['sha256'],
                          features=features.tolist(), processing_s=time.monotonic() - start)
            with self.lock:
                self.cache[key] = result
                if len(self.cache) > 1024:
                    self.cache.popitem(last=False)
                self.state['completed'] += 1
                self.state['processing_s'] += result['processing_s']
            reply.update(result)
        except Exception as error:
            with self.lock:
                self.state['errors'] += 1
            reply.update(kind='TASK_ERROR', error=str(error)[:200])
        finally:
            with self.lock:
                self.state.update(state='IDLE', current=None)
            self.busy.release()
        return seal(reply, self.token)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--id', required=True)
    parser.add_argument('--dataset', required=True)
    parser.add_argument('--token-file', default='data/training.token')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=9601)
    parser.add_argument('--lab-delay', type=float, default=0)
    args = parser.parse_args()
    worker = Worker(args.id, args.dataset, load_token(args.token_file), args.host, args.port, args.lab_delay)
    worker.server.start()
    try:
        while True:
            with worker.lock:
                print(json.dumps(worker.state), flush=True)
            time.sleep(2)
    except KeyboardInterrupt:
        pass
    finally:
        worker.server.stop()


if __name__ == '__main__':
    main()
