import base64
import hashlib
import http.client
import json
import secrets
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

import numpy as np
from ai.vision.evidence import EvidenceStore, synthetic_png
from ai.vision.outbox import Outbox
from ai.vision.sender import ClusterSender, OutboxSender
from client import server as dashboard
from nodes.python import protocol_v02 as p
from storage.blobs import CHUNK, Replicator, call, fetch, load_config
from tests.integration import procs
from tests.integration.test_dashboard_raft import RaftCluster, wait_until
from tests.integration.test_vision import history


class Repositories:
    def __init__(self, root, cluster='blob-test'):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        (self.root/'blob.token').write_text(secrets.token_hex(32))
        self.path = self.root/'blobs.json'
        self.path.write_text(json.dumps(dict(cluster=cluster, mode='local-demo', copies=2, token_file='blob.token',
            repositories=[dict(id='e'+str(i), address='127.0.0.1:'+str(procs.free_port()), domain='host-local') for i in (1,2,3)])))
        self.config = load_config(self.path)
        self.processes = {}
        for i in range(3):
            self.start(i)

    def start(self, i):
        repo = self.config['repositories'][i]
        self.processes[i] = procs.spawn('blob-'+repo['id']+'-'+self.root.name,
            [sys.executable, '-m', 'storage.blobs', '--config', str(self.path), '--id', repo['id'], '--data', str(self.root/repo['id'])])
        def ready():
            try:
                return call(repo, self.config, 'BLOB_STATUS')['kind'] == 'BLOB_STATUS'
            except Exception:
                return False
        if not wait_until(ready, 15):
            raise AssertionError('repositorio no inició')

    def stop(self, i):
        proc = self.processes.pop(i, None)
        if proc:
            procs.stop(proc)

    def close(self):
        for i in list(self.processes):
            self.stop(i)


class BlobIntegration(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='sentinel-blobs-')
        self.root = Path(self.temp.name)
        self.repos = Repositories(self.root/'repos')
        self.store = EvidenceStore(self.root/'source')
        self.data = synthetic_png(np.random.default_rng(1).integers(0,256,(512,512),dtype=np.uint8))
        self.sha = self.store.put(self.data)['sha256']
        self.replication = Replicator(self.root/'queue', self.store, self.repos.config)

    def tearDown(self):
        self.replication.close()
        self.repos.close()
        self.temp.cleanup()

    def test_in01_large_chunked_dedup_restart_and_corrupt_fallback(self):
        self.assertGreater(len(self.data), 65536)
        result = self.replication.ensure(self.sha)
        self.assertTrue(result['policy_met'])
        self.assertEqual(3, result['logical_copies'])
        self.assertFalse(result['replicated'])
        self.assertEqual(1, result['configured_domains'])
        self.assertEqual(self.data, fetch(self.repos.config, self.sha)[0])
        self.assertEqual(3, self.replication.ensure(self.sha)['logical_copies'])
        self.repos.stop(0)
        self.repos.start(0)
        self.assertTrue(call(self.repos.config['repositories'][0], self.repos.config, 'BLOB_HAS', sha256=self.sha)['durable'])
        path = self.root/'repos'/'e1'/'objects'/self.sha[:2]/self.sha
        path.write_bytes(b'corrupto')
        data, mime, origin = fetch(self.repos.config, self.sha)
        self.assertEqual(self.data, data)
        self.assertEqual('e2', origin['repository'])
        self.assertEqual(1, len(origin['fallback_errors']))
        self.repos.stop(0)
        self.assertEqual(self.data, fetch(self.repos.config, self.sha)[0])

    def test_in02_order_length_hash_incomplete_and_resume(self):
        repo, config = self.repos.config['repositories'][0], self.repos.config
        tx = secrets.token_hex(16)
        fields = dict(sha256=self.sha, transfer=tx)
        call(repo, config, 'BLOB_BEGIN', **fields, size=len(self.data), content_type='image/png')
        self.assertFalse(call(repo, config, 'BLOB_HAS', sha256=self.sha)['available'])
        with self.assertRaises(ValueError):
            call(repo, config, 'BLOB_FINISH', **fields)
        raw = self.data[:CHUNK]
        values = dict(data=base64.b64encode(raw).decode(), chunk_sha256=hashlib.sha256(raw).hexdigest())
        with self.assertRaises(ValueError):
            call(repo, config, 'BLOB_CHUNK', **fields, offset=1, **values)
        with self.assertRaises(ValueError):
            call(repo, config, 'BLOB_CHUNK', **fields, offset=0, **dict(values, chunk_sha256='0'*64))
        call(repo, config, 'BLOB_CHUNK', **fields, offset=0, **values)
        self.repos.stop(0)
        self.repos.start(0)
        self.assertEqual(CHUNK, call(repo, config, 'BLOB_BEGIN', **fields, size=len(self.data), content_type='image/png')['offset'])
        for offset in range(CHUNK,len(self.data),CHUNK):
            part = self.data[offset:offset+CHUNK]
            call(repo, config, 'BLOB_CHUNK', **fields, offset=offset, data=base64.b64encode(part).decode(), chunk_sha256=hashlib.sha256(part).hexdigest())
        call(repo, config, 'BLOB_FINISH', **fields)
        self.assertEqual(self.data, fetch(config, self.sha)[0])

    def test_in03_authorization_paths_limits_and_physical_policy(self):
        repo, config = self.repos.config['repositories'][0], self.repos.config
        for sha in ('../secret', 'A'*64, ''):
            with self.assertRaises(ValueError):
                call(repo, config, 'BLOB_HAS', sha256=sha)
        with self.assertRaises((ValueError, KeyError)):
            call(repo, dict(config,token='wrong'*20), 'BLOB_STATUS')
        with self.assertRaises(ValueError):
            call(repo, config, 'BLOB_BEGIN', sha256=self.sha, transfer=secrets.token_hex(16), size=4194305, content_type='image/png')
        self.replication.config = dict(config, mode='physical', physical_verified=True)
        result = self.replication.ensure(self.sha)
        self.assertFalse(result['policy_met'])
        self.assertFalse(result['replicated'])

    def test_in06_final_hash_mismatch_never_publishes(self):
        repo,config=self.repos.config['repositories'][0],self.repos.config
        tx=secrets.token_hex(16);sha='0'*64
        fields=dict(sha256=sha,transfer=tx)
        call(repo,config,'BLOB_BEGIN',**fields,size=len(self.data),content_type='image/png')
        for offset in range(0,len(self.data),CHUNK):
            part=self.data[offset:offset+CHUNK]
            call(repo,config,'BLOB_CHUNK',**fields,offset=offset,data=base64.b64encode(part).decode(),chunk_sha256=hashlib.sha256(part).hexdigest())
        with self.assertRaises(ValueError):call(repo,config,'BLOB_FINISH',**fields)
        self.assertFalse(call(repo,config,'BLOB_HAS',sha256=sha)['available'])

    def test_in07_transfer_reservations_are_bounded(self):
        repo,config=self.repos.config['repositories'][0],self.repos.config
        for _ in range(16):
            call(repo,config,'BLOB_BEGIN',sha256=self.sha,transfer=secrets.token_hex(16),size=4194304,content_type='image/png')
        with self.assertRaises(ValueError):
            call(repo,config,'BLOB_BEGIN',sha256=self.sha,transfer=secrets.token_hex(16),size=100,content_type='image/png')
        self.assertEqual(16,call(repo,config,'BLOB_STATUS')['active_transfers'])

    def test_in04_outbox_gates_consensus_and_preserves_identity(self):
        class Sender:
            def __init__(self): self.calls=[]
            def submit(self, event, rid):
                self.calls.append((event.eid,rid,event.sha256()))
                return dict(outcome='committed')
        outbox = Outbox(self.root/'outbox','test')
        event = p.Event('blob-e1','synthetic',1,'synthetic.evidence',dict(evidence=self.sha,demo='true'))
        outbox.enqueue(event,'blob-r1')
        sender = Sender()
        dispatcher = OutboxSender(outbox,sender,self.replication)
        self.repos.stop(0);self.repos.stop(1)
        try:
            dispatcher.once()
            self.assertEqual([],sender.calls)
            self.assertEqual(0,outbox.snapshot()['counts']['COMMITTED'])
            outbox.close()
            outbox = Outbox(self.root/'outbox','test')
            dispatcher.outbox = outbox
            self.repos.start(1)
            outbox.retry(event.eid)
            dispatcher.once()
            self.assertEqual([(event.eid,'blob-r1',event.sha256())],sender.calls)
            self.assertEqual(1,outbox.snapshot()['counts']['COMMITTED'])
        finally:
            outbox.close()

    def test_in05_raft_confirmed_reference_alternate_dashboard_vision_down(self):
        cluster = RaftCluster()
        servers, threads = [], []
        outbox = None
        sender = None
        try:
            for i in range(3): cluster.start(i)
            self.assertTrue(wait_until(lambda:cluster.leader() >= 0,20))
            from nodes.python.config import load_cluster
            self.repos.close()
            self.repos = Repositories(self.root/'repos-raft', load_cluster(cluster.conf).name)
            self.replication.config = self.repos.config
            outbox = Outbox(self.root/'raft-outbox','raft')
            event = p.Event('integration-e1','synthetic',1,'synthetic.evidence',dict(evidence=self.sha,demo='true'))
            outbox.enqueue(event,'integration-r1')
            sender = ClusterSender(cluster.conf)
            dispatcher = OutboxSender(outbox,sender,self.replication)
            def confirmed():
                dispatcher.once()
                return outbox.snapshot()['counts']['COMMITTED']==1
            self.assertTrue(wait_until(confirmed,30))
            self.assertTrue(wait_until(lambda:all(len(page)==1 for page in history(cluster.conf)),20))
            for _ in range(2):
                service = dashboard.build([cluster.conf],port=0,demo=False)
                service.app.features.blob_config=self.repos.config
                thread=threading.Thread(target=service.serve_forever,daemon=True)
                thread.start();servers.append(service);threads.append(thread)
                conn=http.client.HTTPConnection('127.0.0.1',service.server_address[1],timeout=10)
                conn.request('GET','/api/evidence/'+self.sha+'?content=1')
                response=conn.getresponse();response.read();self.assertEqual(403,response.status)
                conn.request('GET','/api/events?limit=100')
                response=conn.getresponse();response.read();self.assertEqual(200,response.status)
                conn.close()
            servers[0].shutdown();servers[0].server_close();threads[0].join(5)
            self.repos.stop(0)
            conn=http.client.HTTPConnection('127.0.0.1',servers[1].server_address[1],timeout=15)
            conn.request('GET','/api/evidence/'+self.sha+'?content=1')
            response=conn.getresponse()
            self.assertEqual(200,response.status);self.assertEqual(self.data,response.read());conn.close()
        finally:
            for service,thread in zip(servers,threads):
                if thread.is_alive(): service.shutdown();service.server_close();thread.join(5)
            if outbox: outbox.close()
            if sender: sender.close()
            cluster.close()


if __name__ == '__main__':
    unittest.main()
