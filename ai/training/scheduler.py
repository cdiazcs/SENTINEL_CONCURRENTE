import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor

import numpy as np
from .protocol import call, request


class Scheduler:
    def __init__(self, endpoints, token, timeout=5, max_attempts=6):
        if not 1 <= len(endpoints) <= 8 or len(set(endpoints)) != len(endpoints):
            raise ValueError('se requieren entre uno y ocho workers distintos')
        self.endpoints, self.token = endpoints, token
        self.timeout, self.max_attempts = timeout, max_attempts
        self.lock, self.cancelled = threading.RLock(), threading.Event()
        self.tasks, self.workers = {}, {}
        self.rpc_elapsed_s, self.worker_processing_s = 0., 0.

    def snapshot(self):
        with self.lock:
            states = [t['state'] for t in self.tasks.values()]
            return dict(total=len(states), completed=states.count('COMPLETED'), failed=states.count('FAILED'),
                        pending=states.count('PENDING'), running=states.count('RUNNING'),
                        assigned=states.count('ASSIGNED'), workers={k: dict(v) for k, v in self.workers.items()})

    def run(self, job, manifest, dataset_hash):
        samples = manifest['samples']
        if len(samples) > 100000:
            raise ValueError('cola de entrenamiento excesiva')
        pending, results = deque(s['id'] for s in samples), {}
        self.tasks = {s['id']: dict(state='PENDING', attempt=0, sample=s) for s in samples}
        fatal = []
        def loop(address):
            failures = 0
            while not self.cancelled.is_set():
                with self.lock:
                    if not pending:
                        if all(t['state'] in ('COMPLETED', 'FAILED') for t in self.tasks.values()):
                            return
                        task_id = None
                    else:
                        task_id = pending.popleft()
                if task_id is None:
                    time.sleep(.02)
                    continue
                with self.lock:
                    task = self.tasks[task_id]
                    task['attempt'] += 1
                    attempt = task['attempt']
                    task.update(state='ASSIGNED', worker=address)
                try:
                    hello = call(address, request('HEARTBEAT'), self.token, self.timeout)
                    if hello.get('dataset_hash') != dataset_hash:
                        raise ValueError('dataset remoto diferente')
                    with self.lock:
                        self.workers[address] = dict(id=hello['worker'], state='RUNNING', last_heartbeat=time.time(),
                                                     completed=hello['completed'], errors=hello['errors'],
                                                     processing_s=hello['processing_s'])
                        task['state'] = 'RUNNING'
                    sample = task['sample']
                    rpc_started = time.perf_counter()
                    response = call(address, request('TASK_ASSIGN', job=job, task=task_id, attempt=attempt,
                                    dataset_hash=dataset_hash, sample_id=task_id, sample_hash=sample['sha256']),
                                    self.token, self.timeout)
                    with self.lock:
                        self.rpc_elapsed_s += time.perf_counter() - rpc_started
                        self.worker_processing_s += response['processing_s']
                    features = np.asarray(response['features'], dtype=np.float32)
                    if response['kind'] != 'TASK_RESULT' or response['sample_id'] != task_id or response['sample_hash'] != sample['sha256']:
                        raise ValueError('resultado de otra muestra')
                    if features.shape != (1024,) or not np.isfinite(features).all() or np.any((features < 0) | (features > 1)):
                        raise ValueError('características inválidas')
                    with self.lock:
                        if task['attempt'] == attempt and task['state'] == 'RUNNING' and not self.cancelled.is_set():
                            results[task_id] = features
                            task['state'] = 'COMPLETED'
                            worker = self.workers[address]
                            worker['completed'] += 1
                            worker['processing_s'] += response['processing_s']
                            worker['last_heartbeat'] = time.time()
                            worker['state'] = 'IDLE'
                    failures = 0
                except Exception as error:
                    with self.lock:
                        task['error'] = str(error)
                        self.workers.setdefault(address, {})['state'] = 'UNAVAILABLE'
                        if attempt < self.max_attempts:
                            task['state'] = 'PENDING'
                            pending.append(task_id)
                        else:
                            task['state'] = 'FAILED'
                            fatal.append(task_id)
                    failures += 1
                    if failures >= 2:
                        return
        with ThreadPoolExecutor(max_workers=len(self.endpoints)) as pool:
            futures = [pool.submit(loop, address) for address in self.endpoints]
            for future in futures:
                future.result()
        if self.cancelled.is_set():
            raise RuntimeError('entrenamiento cancelado')
        if fatal or len(results) != len(samples):
            raise RuntimeError('faltan resultados obligatorios; no se publica modelo')
        return results
