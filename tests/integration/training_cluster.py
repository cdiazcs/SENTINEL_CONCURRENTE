import os
import subprocess
import sys
import time
from pathlib import Path
from ai.training.protocol import call, request
from tests.integration.procs import free_port


class TrainingCluster:
    def __init__(self, root, dataset, workers=3, delay=0):
        self.root, self.dataset, self.token = Path(root), str(dataset), 'test-token-' + 'a' * 64
        self.root.mkdir(parents=True, exist_ok=True)
        self.token_file = self.root / 'training.token'
        self.token_file.write_text(self.token)
        self.endpoints = ['127.0.0.1:' + str(free_port()) for _ in range(workers)]
        self.address = '127.0.0.1:' + str(free_port())
        self.processes, self.logs = {}, {}
        self.delay = delay

    def spawn(self, name, command):
        log = open(self.root / (name + '.log'), 'ab')
        self.processes[name] = subprocess.Popen([sys.executable, '-m', *command], stdout=log, stderr=subprocess.STDOUT)
        self.logs[name] = log

    def start_worker(self, index):
        self.spawn('w' + str(index), ['ai.training.worker', '--id', 'worker-' + str(index), '--dataset', self.dataset,
                   '--port', self.endpoints[index].split(':')[1], '--token-file', str(self.token_file),
                   '--lab-delay', str(self.delay)])
        self.wait(lambda: self.ready(self.endpoints[index]), 20)

    def start(self):
        for index in range(len(self.endpoints)):
            self.start_worker(index)
        self.spawn('coordinator', ['ai.training.coordinator', '--dataset', self.dataset, '--port', self.address.split(':')[1],
                                  '--token-file', str(self.token_file), '--workers', *self.endpoints])
        self.wait(lambda: self.ready(self.address), 20)

    def ready(self, address):
        try:
            call(address, request('HEARTBEAT'), self.token, 1)
            return True
        except Exception:
            return False

    def wait(self, condition, timeout=30):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if condition():
                return
            time.sleep(.03)
        raise AssertionError('timeout entrenamiento: ' + str(self.root))

    def status(self):
        return call(self.address, request('JOB_STATUS'), self.token)['status']

    def stop(self, name):
        process = self.processes.pop(name)
        if process.poll() is None:
            process.terminate()
            process.wait(10)
        self.logs.pop(name).close()

    def close(self):
        for name in list(self.processes):
            self.stop(name)
