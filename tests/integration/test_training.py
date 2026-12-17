import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import numpy as np
from ai.training.manifest import create_fixture, load_manifest, manifest_hash
from ai.training.pipeline import train
from ai.training.protocol import call, request
from ai.training.model_store import load_active
from ai.vision.model_transfer import download_model
from tests.integration.training_cluster import TrainingCluster


class TrainingProcesses(unittest.TestCase):
    def test_tr17_coordinator_crash_keeps_active_model_requires_new_job(self):
        with tempfile.TemporaryDirectory(prefix='sentinel-coordinator-restart-') as folder, patch.dict(os.environ,SENTINEL_DATA_DIR=folder):
            root=Path(folder)
            create_fixture(root/'dataset',per_participant=24)
            train(root/'dataset')
            original=load_active()[2]['version']
            cluster=TrainingCluster(root/'processes',root/'dataset',delay=.08)
            try:
                cluster.start()
                call(cluster.address,request('TRAIN_JOB',mode='distributed',workers=3),cluster.token)
                cluster.wait(lambda:cluster.status().get('tasks',{}).get('running',0)>0)
                cluster.stop('coordinator')
                self.assertEqual(original,load_active()[2]['version'])
                cluster.spawn('coordinator',['ai.training.coordinator','--dataset',cluster.dataset,'--port',cluster.address.split(':')[1],
                    '--token-file',str(cluster.token_file),'--workers',*cluster.endpoints])
                cluster.wait(lambda:cluster.ready(cluster.address),20)
                self.assertNotEqual('COMPLETED',cluster.status()['state'])
                self.assertEqual(original,load_active()[2]['version'])
                call(cluster.address,request('TRAIN_JOB',mode='distributed',workers=3),cluster.token)
                cluster.wait(lambda:cluster.status()['state'] in ('COMPLETED','FAILED'),60)
                self.assertEqual('COMPLETED',cluster.status()['state'])
                self.assertNotEqual(original,load_active()[2]['version'])
            finally:
                cluster.close()

    def test_tr13_three_workers_coordinator_failover_and_model_chunks(self):
        with tempfile.TemporaryDirectory(prefix='sentinel-tr-process-') as folder, patch.dict(os.environ, SENTINEL_DATA_DIR=folder):
            root = Path(folder)
            dataset = root / 'dataset'
            create_fixture(dataset, per_participant=24)
            baseline, _, (W, b) = train(dataset, save=False)
            cluster = TrainingCluster(root / 'processes', dataset, delay=.03)
            try:
                cluster.start()
                call(cluster.address, request('TRAIN_JOB', mode='distributed', workers=3), cluster.token)
                cluster.wait(lambda: cluster.status().get('tasks', {}).get('running', 0) > 0)
                cluster.stop('w0')
                cluster.wait(lambda: cluster.status()['state'] in ('COMPLETED', 'FAILED'), 60)
                status = cluster.status()
                self.assertEqual(status['state'], 'COMPLETED', status)
                self.assertEqual(status['tasks']['completed'], 72)
                self.assertEqual(status['metrics']['weights_hash'], baseline['weights_hash'])
                other_W, other_b, meta = load_active()
                np.testing.assert_array_equal(W, other_W)
                np.testing.assert_array_equal(b, other_b)
                self.assertGreaterEqual(len(status['tasks']['workers']), 2)
                import threading, json
                from urllib.request import urlopen
                from client.server import build
                server = build('config/cluster-hashgraph4.example.conf', port=0)
                server.app.training_address, server.app.training_token = cluster.address, cluster.token
                http = threading.Thread(target=server.serve_forever, daemon=True)
                http.start()
                try:
                    with urlopen('http://127.0.0.1:' + str(server.server_port) + '/api/training') as response:
                        self.assertEqual(json.load(response)['state'], 'COMPLETED')
                finally:
                    server.shutdown()
                    server.server_close()
                    http.join(5)
                    for client in server.app.clusters.values():
                        client.close()
                cluster.start_worker(0)
                self.assertTrue(cluster.ready(cluster.endpoints[0]))
                with patch.dict(os.environ, SENTINEL_DATA_DIR=str(root / 'download')):
                    downloaded = download_model(cluster.address, cluster.token)
                    self.assertEqual(downloaded['version'], meta['version'])
                    self.assertEqual(load_active()[2]['version'], meta['version'])
            finally:
                cluster.close()

    def test_tr14_duplicate_attempt_and_unauthorized_sample(self):
        from ai.training.worker import Worker
        from ai.training.protocol import seal, unseal
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, SENTINEL_DATA_DIR=folder):
            root = Path(folder)
            manifest = create_fixture(root / 'dataset')
            worker = Worker('w1', root / 'dataset', 'x'*64)
            sample = manifest['samples'][0]
            msg = request('TASK_ASSIGN', job='job', task='task', attempt=1, dataset_hash=manifest_hash(manifest),
                          sample_id=sample['id'], sample_hash=sample['sha256'])
            first = unseal(worker.handle(seal(msg, 'x'*64)), 'x'*64)
            second = unseal(worker.handle(seal(msg, 'x'*64)), 'x'*64)
            self.assertEqual(first, second)
            self.assertEqual(worker.state['completed'], 1)
            msg['sample_id'] = '../outside'
            msg['attempt'] = 2
            reply = unseal(worker.handle(seal(msg, 'x'*64)), 'x'*64)
            self.assertEqual(reply['kind'], 'TASK_ERROR')
