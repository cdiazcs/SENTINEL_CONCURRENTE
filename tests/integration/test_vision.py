import hashlib
import json
import os
import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from ai.training.manifest import create_fixture
from ai.training.pipeline import train
from ai.vision.protocol import call, request
from client.cluster_client import ClusterClient
from tests.integration import procs
from tests.integration.test_dashboard_raft import RaftCluster, wait_until
from tests.integration.test_dashboard_multi import Cluster, pbft_bin
from tests.integration.hashgraph_cluster import HashgraphCluster


class VisionProcess:
    def __init__(self, root, config, pbft_binary=None, pbft_keys=None, count=3):
        self.root=Path(root)
        self.root.mkdir(parents=True,exist_ok=True)
        self.config=str(config)
        self.token='vision-test-'+'a'*64
        self.token_file=self.root/'vision.token'
        self.token_file.write_text(self.token)
        self.cameras=json.loads(Path('config/cameras-synthetic.example.json').read_text())
        self.cameras['cameras']=self.cameras['cameras'][:count]
        self.camera_path=self.root/'cameras.json'
        self.camera_path.write_text(json.dumps(self.cameras))
        self.port=procs.free_port()
        self.address='127.0.0.1:'+str(self.port)
        self.pbft_binary,self.pbft_keys=pbft_binary,pbft_keys
        self.proc=None

    def start(self):
        command=[sys.executable,'-m','ai.vision.server','--cameras',str(self.camera_path),'--cluster',self.config,
                 '--data',str(self.root/'vision'),'--token-file',str(self.token_file),'--port',str(self.port),'--cooldown','.25','--lab']
        if self.pbft_binary:
            command+=['--pbft-binary',str(self.pbft_binary),'--pbft-keys',str(self.pbft_keys)]
        self.proc=procs.spawn('vision-'+self.root.name,command)
        if not wait_until(lambda:self.status() is not None,20):
            raise AssertionError('visión no arrancó: '+str(self.root))

    def status(self):
        try:
            return call(self.address,request('VISION_STATUS'),self.token)['status']
        except Exception:
            return None

    def enable(self,camera,enabled):
        call(self.address,request('SOURCE_SET',camera=camera,enabled=enabled),self.token)

    def freeze(self):
        for camera in self.cameras['cameras']:
            self.enable(camera['id'],False)
            camera['enabled']=False
        self.camera_path.write_text(json.dumps(self.cameras))
        time.sleep(.3)

    def operations(self):
        from contextlib import closing
        with closing(sqlite3.connect(self.root/'vision'/'outbox'/'outbox.sqlite')) as db:
            return db.execute('SELECT eid,rid,canonical,hash,state FROM operations').fetchall()

    def stop(self):
        if self.proc:
            procs.stop(self.proc)
            self.proc=None


def history(config):
    client=ClusterClient.from_file(str(config),connect_timeout=.5,read_timeout=2)
    try:
        pages=[]
        for mid,_ in client.members:
            items,cursor=[],0
            while True:
                page=client.events(mid,cursor,100)
                items+=page['events']
                if page['count']<100:
                    break
                cursor=page['next']
            pages.append(items)
        return pages
    finally:
        client.close()


class VisionIntegration(unittest.TestCase):
    def test_vs17_raft_demo_camera_loss_leader_quorum_restart_exact_history(self):
        if not procs.java_bin():
            self.skipTest('Java no disponible: PENDING')
        with tempfile.TemporaryDirectory(prefix='sentinel-vs-demo-') as folder, patch.dict(os.environ,SENTINEL_DATA_DIR=folder):
            root=Path(folder)
            create_fixture(root/'dataset');train(root/'dataset')
            cluster=RaftCluster()
            vision=VisionProcess(root/'run',cluster.conf)
            dashboard=None
            try:
                for i in range(3):cluster.start(i)
                self.assertTrue(wait_until(lambda:cluster.leader()>=0,15))
                vision.start()
                from client.server import build
                import threading
                from urllib.request import urlopen
                dashboard=build(cluster.conf,port=0,demo=True)
                dashboard.app.features.vision_address=vision.address
                dashboard.app.features.vision_token=vision.token
                threading.Thread(target=dashboard.serve_forever,daemon=True).start()
                base='http://127.0.0.1:'+str(dashboard.server_port)
                self.assertTrue(wait_until(lambda:vision.status()['outbox']['counts']['COMMITTED']>=3,30))
                with urlopen(base+'/api/vision') as response:
                    state=json.load(response)
                    self.assertTrue(state['configured'])
                    self.assertEqual(state['camera_count'],3)
                with urlopen(base+'/api/events?limit=100') as response:
                    self.assertGreaterEqual(json.load(response)['count'],3)
                vision.enable('CAM-01',False)
                self.assertTrue(wait_until(lambda:vision.status()['cameras'][0]['state']=='DISABLED',5))
                baseline=vision.status()['cameras'][1]['captured']
                self.assertTrue(wait_until(lambda:vision.status()['cameras'][1]['captured']>baseline+2,5))
                vision.enable('CAM-01',True)
                self.assertTrue(wait_until(lambda:vision.status()['cameras'][0]['state']=='CONNECTED',5))
                old=cluster.leader();cluster.kill(old)
                self.assertTrue(wait_until(lambda:cluster.leader()>=0 and cluster.leader()!=old,20))
                second=next(i for i,p in enumerate(cluster.procs) if p is not None and i!=cluster.leader())
                cluster.kill(second)
                self.assertTrue(wait_until(lambda:vision.status()['outbox']['pending']>0,15))
                vision.freeze()
                time.sleep(2)
                confirmed=vision.status()['outbox']['counts']['COMMITTED']
                time.sleep(.5)
                self.assertEqual(vision.status()['outbox']['counts']['COMMITTED'],confirmed)
                before=vision.operations()
                vision.stop();vision.start()
                self.assertEqual({row[:4] for row in vision.operations()},{row[:4] for row in before})
                cluster.start(old);cluster.start(second)
                self.assertTrue(wait_until(lambda:vision.status()['outbox']['pending']==0,60))
                final=vision.status()
                self.assertEqual(final['outbox']['counts']['COMMITTED'],final['outbox']['total'])
                self.assertTrue(wait_until(cluster.converged,15))
                pages=history(cluster.conf)
                expected={row[0] for row in before}
                self.assertTrue(all(len(page)==len(expected) and {e['eid'] for e in page}==expected for page in pages))
                self.assertEqual(len({tuple(e['eid'] for e in page) for page in pages}),1)
                evidence=next(e['evidence'] for e in pages[0] if e['evidence'])
                info=call(vision.address,request('EVIDENCE_INFO',sha256=evidence),vision.token)
                data=b''
                import base64
                for index in range((info['size']+23999)//24000):
                    chunk=call(vision.address,request('EVIDENCE_GET',sha256=evidence,index=index),vision.token)
                    raw=base64.b64decode(chunk['data'])
                    self.assertEqual(hashlib.sha256(raw).hexdigest(),chunk['chunk_sha256'])
                    data+=raw
                self.assertEqual(hashlib.sha256(data).hexdigest(),evidence)
                with urlopen(base+'/api/evidence/'+evidence+'?content=1') as response:
                    self.assertEqual(response.headers['Content-Type'],'image/png')
                    self.assertEqual(hashlib.sha256(response.read()).hexdigest(),evidence)
                report=dict(scenario='24 pasos Raft, tres fuentes sintéticas',status='PASS',events=len(expected),
                            confirmed=final['outbox']['counts']['COMMITTED'],pending=final['outbox']['pending'],
                            model=final['model'],cameras=final['cameras'],evidence_sha256=evidence)
                Path('build/vision-demo-raft.json').write_text(json.dumps(report,indent=2))
            finally:
                if dashboard:
                    dashboard.shutdown();dashboard.server_close()
                    for client in dashboard.app.clusters.values():client.close()
                vision.stop();cluster.close()

    def test_vs18_minimal_other_consensus_real_tcp(self):
        with tempfile.TemporaryDirectory(prefix='sentinel-vs-multi-') as folder, patch.dict(os.environ,SENTINEL_DATA_DIR=folder):
            root=Path(folder)
            create_fixture(root/'dataset');train(root/'dataset')
            reports=[]
            for algo in ('multipaxos','pbft','hashgraph'):
                with self.subTest(algorithm=algo):
                    binary=keys=None
                    if algo=='hashgraph':
                        cluster=HashgraphCluster();config=cluster.config
                        cluster.start()
                    else:
                        if algo=='multipaxos':
                            if not procs.java_bin():self.skipTest('Java ausente: PENDING')
                            cluster=Cluster('vision-mp',algo,['p1','p2','p3'],'java',[],
                                lambda c,i:[procs.java_bin(),'-cp','build/java','sentinel.consensus.multipaxos.MultiPaxosMain','--config',c.conf,'--id',c.ids[i]])
                        else:
                            binary=pbft_bin()
                            if not binary:self.skipTest('Go ausente: PENDING')
                            cluster=Cluster('vision-pbft',algo,['b1','b2','b3','b4'],'go',[],
                                lambda c,i:[binary,'node','-config',c.conf,'-id',c.ids[i],'-keys',str(keys)])
                            keys=Path(cluster.tmp.name)/'keys'
                            import subprocess
                            subprocess.run([binary,'keygen','-config',cluster.conf,'-keys',str(keys)],check=True,capture_output=True)
                        config=cluster.conf
                        for i in range(len(cluster.ids)):cluster.start(i)
                    vision=VisionProcess(root/algo,config,binary,keys)
                    try:
                        vision.start()
                        self.assertTrue(wait_until(lambda:vision.status()['generated']>=3,10))
                        vision.freeze()
                        self.assertTrue(wait_until(lambda:vision.status()['outbox']['pending']==0,60),vision.status())
                        state=vision.status()
                        self.assertEqual(state['outbox']['counts']['COMMITTED'],state['outbox']['total'])
                        self.assertGreaterEqual(state['outbox']['total'],3)
                        pages=history(config)
                        expected={row[0] for row in vision.operations()}
                        self.assertTrue(all({e['eid'] for e in page}==expected and len(page)==len(expected) for page in pages))
                        reports.append(dict(algorithm=algo,generated=len(expected),confirmed=state['outbox']['counts']['COMMITTED'],status='PASS'))
                    finally:
                        vision.stop();cluster.close()
            Path('build/vision-demo-algorithms.json').write_text(json.dumps(reports,indent=2))
