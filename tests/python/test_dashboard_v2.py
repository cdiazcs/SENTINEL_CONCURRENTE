import hashlib
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
from ai.vision.evidence import EvidenceStore,synthetic_png
from nodes.python import protocol_v02 as p
from tests.python.test_dashboard import HttpFixture, synthetic


class DashboardV2(HttpFixture):
    def test_ui2_01_views_manifest_and_service_worker(self):
        for route in ('/','/manifest.webmanifest','/service-worker.js','/static/icon.svg'):
            status,headers,body=self.request('GET',route)
            self.assertEqual(status,200,route)
            self.assertNotIn('Access-Control-Allow-Origin',headers)
        status,_,body=self.request('GET','/service-worker.js')
        self.assertIn(b'!SHELL.includes(url.pathname)',body)
        self.assertNotIn(b'/api/',body.split(b'const SHELL =')[1].split(b';')[0])
        _,_,body=self.request('GET','/')
        for name in (b'camera-cards',b'individual-form',b'filter-camera',b'filter-date',b'filter-eid',b'filter-type',b'training-monitor'):
            self.assertIn(name,body)

    def test_ui2_02_no_vision_and_no_fake_cameras(self):
        status,data=self.get_json('/api/vision')
        self.assertEqual(status,200)
        self.assertFalse(data['configured'])
        self.assertNotIn('cameras',data)

    def test_ui2_03_laboratory_disabled_by_default(self):
        status,_,_=self.request('POST','/api/lab/event','{}',{'Content-Type':'application/json'})
        self.assertEqual(status,403)

    def test_ui2_04_authorization_and_csrf(self):
        self.srv.app.features.access_token='x'*64
        status,_,_=self.request('GET','/api/events')
        self.assertEqual(status,401)
        status,_,_=self.request('GET','/api/events',headers={'X-Lab-Token':'x'*64})
        self.assertEqual(status,200)
        status,_,_=self.request('POST','/api/lab/event','{}',{'Content-Type':'application/json','X-Lab-Token':'x'*64,'Origin':'http://untrusted.invalid'})
        self.assertEqual(status,403)

    def test_ui2_05_evidence_requires_confirmed_reference(self):
        with tempfile.TemporaryDirectory() as folder:
            store=EvidenceStore(folder)
            raw=synthetic_png(np.zeros((32,32),np.uint8))
            sha=store.put(raw)['sha256']
            self.srv.app.evidence_dir=folder
            status,_,_=self.request('GET','/api/evidence/'+sha+'?content=1')
            self.assertEqual(status,403)
            event=p.Event('image-event','sim-lab',1700000000000,'synthetic.evidence',{'evidence':sha})
            self.nodes[0].events=[event]
            self.get_json('/api/events?node=r1')
            status,headers,body=self.request('GET','/api/evidence/'+sha+'?content=1')
            self.assertEqual(status,200)
            self.assertEqual(headers['Content-Type'],'image/png')
            self.assertEqual(hashlib.sha256(body).hexdigest(),sha)
            store._path(sha).write_bytes(b'corrupt')
            status,data=self.get_json('/api/evidence/'+sha+'?content=1')
            self.assertEqual(status,422)
            self.assertEqual(data['status'],'integrity_error')

    def test_ui2_06_invalid_evidence_paths_and_unavailable(self):
        for route in ('/api/evidence/../secret','/api/evidence/not-a-hash','/api/evidence/'+'a'*64+'?content=2'):
            status,_,_=self.request('GET',route)
            self.assertEqual(status,400,route)
        status,data=self.get_json('/api/evidence/'+'a'*64)
        self.assertEqual(status,200)
        self.assertFalse(data['replicated'])

    def test_ui2_07_benchmarks_are_real_csv(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'result.csv'
            path.write_text('algorithm,events,committed,seconds,status\nraft,100,100,2,PASS\n')
            self.srv.app.features.load_benchmarks([path])
            status,data=self.get_json('/api/benchmarks')
            self.assertEqual(status,200)
            self.assertEqual(data['reports'][0]['rows'][0]['events'],'100')
            self.assertTrue(data['reports'][0]['preliminary'])

    def test_ui2_08_individual_operation_persists_and_confirms(self):
        with tempfile.TemporaryDirectory() as folder:
            self.srv.app.demo=True
            self.srv.app.features.lab_root=folder
            body=dict(src='sim-input',etype='synthetic.manual',eid='manual-ui2',rid='rid-ui2',ts=1700000000000,payload={'zone':'laboratory'})
            status,_,raw=self.request('POST','/api/lab/event',json.dumps(body),{'Content-Type':'application/json'})
            self.assertEqual(status,202)
            self.assertEqual(json.loads(raw)['state'],'PENDING')
            import time
            end=time.monotonic()+5
            while time.monotonic()<end:
                _,state=self.get_json('/api/lab/status')
                if state['outbox']['counts']['COMMITTED']==1:break
                time.sleep(.02)
            self.assertEqual(state['outbox']['counts']['COMMITTED'],1)
            status,_,_=self.request('POST','/api/lab/event',json.dumps(body),{'Content-Type':'application/json'})
            self.assertEqual(status,202)
            self.assertEqual(self.get_json('/api/lab/status')[1]['outbox']['total'],1)
            body['etype']='vision.personal'
            status,_,_=self.request('POST','/api/lab/event',json.dumps(body),{'Content-Type':'application/json'})
            self.assertEqual(status,400)
            self.srv.app.features.close()
            self.srv.app.features.labs.clear()

    def test_ui2_09_hashgraph_does_not_require_a_leader(self):
        from client.cluster_client import summarize
        nodes=[dict(id='h'+str(i),reachable=True,role='replica',leader=None,term=None,commit=3,events=3,hash='a'*64,health='ok') for i in range(4)]
        summary=summarize('hashgraph',nodes)
        self.assertIsNone(summary['leader'])
        self.assertEqual(summary['history_matches'],4)
        self.assertNotIn('no_leader',[warning['code'] for warning in summary['warnings']])

    def test_ui2_11_camera_control_and_live_names(self):
        # Sin visión no se finge una cámara; con visión el nombre sale del registro local.
        head={'Content-Type':'application/json'}
        on=json.dumps(dict(camera='CAM-01',enabled=True))
        self.assertEqual(self.request('POST','/api/vision/camera',on,head)[0],409)
        self.assertEqual(self.get_json('/api/vision/live?camera=CAM-01'),(200,dict(available=False)))
        calls=[]
        def fake(address,message,token,timeout=3):
            calls.append(message)
            if message['kind']=='SOURCE_SET':return dict(kind='OK')
            return dict(live=dict(available=True,faces=[dict(pid='p1',result='recognized'),dict(pid=None,result='rejected_unknown')]))
        self.srv.app.features.vision_address='127.0.0.1:1'
        with patch('ai.vision.protocol.call',fake),patch('client.server.participant_names',lambda:{'p1':'Persona Uno'}):
            self.assertEqual(self.request('POST','/api/vision/camera',on,head)[0],200)
            self.assertEqual((calls[0]['camera'],calls[0]['enabled']),('CAM-01',True))
            status,live=self.get_json('/api/vision/live?camera=CAM-01')
            self.assertEqual([face['name'] for face in live['faces']],['Persona Uno',None])
            for bad in ('{}','[]','{"camera":"CAM-01","enabled":1}','{"camera":"../x","enabled":true}'):
                self.assertEqual(self.request('POST','/api/vision/camera',bad,head)[0],400,bad)
            self.assertEqual(self.request('POST','/api/vision/camera',on,dict(head,Origin='http://untrusted.invalid'))[0],403)
        self.assertEqual(len(calls),2)
        self.srv.app.features.access_token='x'*64
        self.assertEqual(self.request('POST','/api/vision/camera',on,head)[0],401)

    def test_ui2_10_frontend_filters_and_pagination_logic(self):
        source=Path('client/static/app.js').resolve()
        script="""
const fs=require('fs'),vm=require('vm');
const elements={};const get=(id)=>elements[id]||(elements[id]={value:'',textContent:'',disabled:false});
const context={document:{body:{dataset:{}},getElementById:get,addEventListener(){}},fetch:()=>new Promise(()=>{}),setTimeout:()=>1,clearTimeout(){},console,AbortController};
vm.createContext(context);vm.runInContext(fs.readFileSync(process.argv[1],'utf8'),context);
const result=vm.runInContext(`S.history=Array.from({length:120},(_,i)=>({eid:'ev-'+i,src:'CAM-01',camera:'CAM-01',etype:'synthetic.vision',ts:1700000000000}));
let first=visibleEvents();S.page=1;let second=visibleEvents();$('filter-eid').value='ev-119';S.page=0;let filtered=visibleEvents();
JSON.stringify({first:first.length,second:second.length,filtered:filtered.map(e=>e.eid)})`,context);
process.stdout.write(result);
"""
        result=subprocess.run(['node','-e',script,str(source)],capture_output=True,text=True,timeout=10)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout),dict(first=50,second=50,filtered=['ev-119']))
