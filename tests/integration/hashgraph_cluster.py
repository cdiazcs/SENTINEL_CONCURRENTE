import subprocess
import sys
import tempfile
import time
from pathlib import Path

from consensus.hashgraph.identity import initialize_keys
from nodes.python.config import load_cluster
from nodes.python.transport import TcpClient
from nodes.python.client import V2Client
from tests.integration.procs import free_port


class HashgraphCluster:
    def __init__(self, root=None):
        self.temp = tempfile.TemporaryDirectory(prefix='sentinel-hg-') if root is None else None
        self.root = Path(self.temp.name if self.temp else root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.members = ['h1', 'h2', 'h3', 'h4']
        ports = []
        import socket
        for _ in self.members:
            while True:
                port = free_port()
                if port > 64000 or port in ports:
                    continue
                try:
                    with socket.socket() as s:
                        s.bind(('127.0.0.1', port + 1000))
                    ports.append(port)
                    break
                except OSError:
                    pass
        lines = ['cluster.name=hg-test', 'cluster.algo=hashgraph', 'cluster.members=' + ','.join(self.members)]
        for member, port in zip(self.members, ports):
            lines += [f'node.{member}.host=127.0.0.1', f'node.{member}.port={port}',
                      f'node.{member}.lang=python', f'node.{member}.data_dir=' + str(self.root / member)]
        self.config = self.root / 'cluster.conf'
        self.config.write_text('\n'.join(lines) + '\n')
        self.cluster = load_cluster(str(self.config))
        self.keys = self.root / 'keys'
        initialize_keys(self.keys, self.members)
        self.processes, self.logs = {}, {}

    def client(self, member):
        m = self.cluster.member(member)
        return V2Client(TcpClient(m.host, m.port, connect_timeout=1, read_timeout=10), 'hg-test-client')

    def start(self, member=None):
        for mid in ([member] if member else self.members):
            log = open(self.root / (mid + '.log'), 'ab')
            proc = subprocess.Popen([sys.executable, '-m', 'nodes.python.hashgraph_main', '--config', str(self.config),
                                     '--keys', str(self.keys), '--id', mid], stdout=log, stderr=subprocess.STDOUT)
            self.processes[mid], self.logs[mid] = proc, log
        self.wait(lambda: all(self.status(mid) is not None for mid in ([member] if member else self.members)), 30)

    def status(self, member):
        try:
            with self.client(member) as c:
                return c.status()
        except Exception:
            return None

    def stop(self, member):
        proc = self.processes.pop(member)
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(10)
        self.logs.pop(member).close()

    def wait(self, condition, timeout=60):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if condition():
                return
            for mid, proc in self.processes.items():
                if proc.poll() is not None:
                    raise AssertionError((self.root / (mid + '.log')).read_text(errors='replace'))
            time.sleep(0.1)
        raise AssertionError('timeout Hashgraph: ' + str(self.root))

    def close(self):
        for member in list(self.processes):
            self.stop(member)
        if self.temp:
            self.temp.cleanup()
