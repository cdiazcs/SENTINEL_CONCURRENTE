import copy
import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch
import numpy as np

from ai.training.manifest import create_fixture
from ai.training.pipeline import train
from ai.vision.camera import CameraSource
from ai.vision.camera_manager import CameraManager
from ai.vision.config import load_cameras
from ai.vision.evidence import EvidenceStore, synthetic_png
from ai.vision.events import detection_event
from ai.vision.frame_buffer import Frame, FrameBuffer, validate_frame
from ai.vision.outbox import Outbox
from ai.vision.recognizer import ModelManager
from ai.vision.sender import OutboxSender


def cameras():
    return json.loads(Path('config/cameras-synthetic.example.json').read_text())['cameras']


def wait(condition, timeout=5):
    end = time.monotonic()+timeout
    while time.monotonic()<end:
        if condition():
            return True
        time.sleep(.02)
    return False


class VisionTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='sentinel-vs-')
        self.root = Path(self.temp.name)
        self.env = patch.dict(os.environ, SENTINEL_DATA_DIR=self.temp.name)
        self.env.start()

    def tearDown(self):
        self.env.stop()
        self.temp.cleanup()

    def event(self):
        return detection_event('CAM-01', 1700000000000, 'test-model', 'rejected_unknown', .2, None, synthetic=True)

    def test_vs01_configuration(self):
        self.assertEqual(3, len(load_cameras('config/cameras-synthetic.example.json')))
        self.assertTrue(all(not c['enabled'] for c in load_cameras('config/cameras-ip.example.json')))

    def test_vs02_duplicate_camera_and_invalid_limits(self):
        cfg = dict(version=1,cameras=cameras())
        cfg['cameras'][1]['id'] = cfg['cameras'][0]['id']
        path = self.root/'cameras.json'
        path.write_text(json.dumps(cfg))
        with self.assertRaises(ValueError):
            load_cameras(path)
        cfg['cameras'] = cameras()
        cfg['cameras'][0]['fps'] = 10000
        path.write_text(json.dumps(cfg))
        with self.assertRaises(ValueError):
            load_cameras(path)

    def test_vs03_credentials_not_in_configuration(self):
        cfg = json.loads(Path('config/cameras-ip.example.json').read_text())
        cfg['cameras'][0]['source'] = 'rtsp://user:secret@192.0.2.21/live'
        path = self.root/'cameras.json'
        path.write_text(json.dumps(cfg))
        with self.assertRaises(ValueError):
            load_cameras(path)

    def test_vs04_synthetic_capture_without_opencv(self):
        camera = CameraSource('CAM-01', 0, cameras()[0])
        ok, image = camera.read()
        self.assertTrue(ok)
        self.assertEqual(image.shape, (32,32))
        validate_frame(image)
        camera.release()

    def test_vs05_latest_frame_buffer(self):
        buffer = FrameBuffer()
        for i in range(10):
            buffer.put(Frame('CAM-01',i,1,1,np.zeros((32,32),np.uint8)))
        self.assertEqual(buffer.discarded, 9)
        self.assertEqual(buffer.get().sequence, 9)
        buffer.close()
        self.assertIsNone(buffer.get())

    def test_vs06_invalid_frames(self):
        for image in (None, np.zeros((0,32),np.uint8), np.zeros((32,32),np.float64), np.zeros((32,32,4),np.uint8)):
            with self.assertRaises(ValueError):
                validate_frame(image)

    def test_vs07_three_concurrent_sources_disconnect_recovery_stop(self):
        manager = CameraManager(cameras())
        manager.start()
        try:
            self.assertTrue(wait(lambda: all(c['captured']>=2 for c in manager.snapshot())))
            manager.set_enabled('CAM-01',False)
            self.assertTrue(wait(lambda: manager.snapshot()[0]['state']=='DISABLED'))
            before = manager.snapshot()
            self.assertTrue(wait(lambda: all(manager.snapshot()[i]['captured']>before[i]['captured'] for i in (1,2))))
            manager.set_enabled('CAM-01',True)
            self.assertTrue(wait(lambda: manager.snapshot()[0]['state']=='CONNECTED'))
            self.assertGreaterEqual(manager.snapshot()[0]['reconnects'],1)
        finally:
            manager.stop()
        self.assertTrue(all(not t.is_alive() for t in manager.threads))

    def test_vs08_capture_error_does_not_stop_others(self):
        def factory(cid,source,config):
            if cid=='CAM-01':
                raise RuntimeError('desconectada')
            return CameraSource(cid,source,config)
        manager = CameraManager(cameras(),factory)
        manager.start()
        try:
            self.assertTrue(wait(lambda: all(manager.snapshot()[i]['captured']>=2 for i in (1,2))))
            self.assertGreater(manager.snapshot()[0]['errors'],0)
        finally:
            manager.stop()

    def test_vs09_evidence_dedup_integrity_and_paths(self):
        store=EvidenceStore(self.root/'evidence')
        data=synthetic_png(np.zeros((32,32),np.uint8))
        record=store.put(data)
        self.assertEqual(store.put(data),record)
        self.assertEqual(store.get(record['sha256']),(data,'image/png'))
        with self.assertRaises(ValueError):
            store.get('../secret')
        store._path(record['sha256']).write_bytes(b'corrupt')
        with self.assertRaises(ValueError):
            store.get(record['sha256'])

    def test_vs10_evidence_limits_and_format(self):
        store=EvidenceStore(self.root/'evidence',max_disk_bytes=1)
        with self.assertRaises(ValueError):
            store.put(synthetic_png(np.zeros((32,32),np.uint8)))
        with self.assertRaises(ValueError):
            store.put(b'<html>no image</html>')

    def test_vs11_stable_event_and_request_persistence(self):
        event,rid=self.event()
        store=Outbox(self.root/'outbox','raft-test')
        store.enqueue(event,rid)
        row=store.claim()
        store.close()
        store=Outbox(self.root/'outbox','raft-test')
        recovered=store.claim()
        self.assertEqual((row['eid'],row['rid'],row['canonical'],row['hash']),
                         (recovered['eid'],recovered['rid'],recovered['canonical'],recovered['hash']))
        store.close()

    def test_vs12_outbox_dedup_conflicts_and_cluster_identity(self):
        event,rid=self.event()
        store=Outbox(self.root/'outbox','raft-test')
        store.enqueue(event,rid);store.enqueue(event,rid)
        self.assertEqual(store.snapshot()['total'],1)
        with self.assertRaises(ValueError):
            store.enqueue(event,'another-rid')
        store.close()
        with self.assertRaises(ValueError):
            Outbox(self.root/'outbox','hashgraph-test')

    def test_vs13_outbox_capacity(self):
        store=Outbox(self.root/'outbox','raft-test',max_rows=1)
        event,rid=self.event();store.enqueue(event,rid)
        event,rid=self.event()
        with self.assertRaises(ValueError):
            store.enqueue(event,rid)
        store.close()

    def test_vs14_pending_is_not_committed(self):
        store=Outbox(self.root/'outbox','raft-test')
        event,rid=self.event();store.enqueue(event,rid);store.claim()
        store.finish(event.eid,dict(outcome='pending'),base_delay=0)
        self.assertEqual(store.snapshot()['counts']['ACK_PENDING'],1)
        store.claim();store.finish(event.eid,dict(outcome='error'),base_delay=0)
        self.assertEqual(store.snapshot()['counts']['ERROR_RETRYABLE'],1)
        store.claim();store.finish(event.eid,dict(outcome='committed',index=1))
        self.assertEqual(store.snapshot()['counts']['COMMITTED'],1)
        store.close()

    def test_vs15_model_reload_preserves_previous_on_corruption(self):
        create_fixture(self.root/'dataset')
        _,meta,_=train(self.root/'dataset')
        manager=ModelManager()
        original=manager.snapshot()
        path=self.root/'models'/meta['version']/'model.npz'
        path.write_bytes(b'corrupt')
        self.assertFalse(manager.reload())
        self.assertIs(manager.snapshot(),original)

    def test_vs16_synthetic_model_inference_is_explicit(self):
        create_fixture(self.root/'dataset')
        train(self.root/'dataset')
        model=ModelManager().snapshot()
        source=CameraSource('CAM-01',0,cameras()[0])
        pid,distance=model.predict(source.read()[1])
        self.assertTrue(np.isfinite(distance))
        self.assertEqual(model.meta['metrics']['dataset_kind'],'synthetic')
        event,rid=self.event()
        self.assertEqual(event.etype,'synthetic.vision')
        self.assertEqual(event.payload['demo'],'true')


    def test_vs24_several_faces_live_view_and_authorization(self):
        # Varios rostros por cuadro; un participante no autorizado se trata como desconocido.
        try:
            import cv2
        except ImportError:
            self.skipTest('OpenCV no disponible')
        from types import SimpleNamespace
        from unittest.mock import patch
        from ai.vision.processor import VisionEngine
        camera=dict(id='CAM-01',name='x',source=0,kind='usb',fps=5,width=640,height=480,timeout_s=1,reconnect_s=1,enabled=True)
        engine=VisionEngine([camera],None,None,None)
        model=SimpleNamespace(predict_features=lambda x:(['p1','p2'][:len(x)],[.1,.2][:len(x)]))
        image=np.random.default_rng(1).integers(0,255,(480,640,3),np.uint8)
        frame=SimpleNamespace(image=image)
        faces=[(10,10,20,20),(300,100,100,100),(50,100,200,200)]
        with patch('ai.training.manifest.locate_faces',return_value=(image[:,:,0],faces)):
            found=engine._recognize(model,frame,False,{'p1'})
        self.assertEqual([(r,p) for r,p,_,_ in found],[('recognized','p1'),('rejected_unknown',None)])
        self.assertEqual(found[0][3],faces[2])
        with patch('ai.training.manifest.locate_faces',return_value=(image[:,:,0],[])):
            self.assertEqual(engine._recognize(model,frame,False,{'p1'}),[])
        self.assertFalse(engine.live('CAM-01')['available'])
        with self.assertRaises(ValueError):engine.live('CAM-99')
        item=dict(image=image,faces=found,at=time.monotonic(),sequence=1,timestamp_ms=1,model='m',threshold=.3)
        engine.latest['CAM-01']=item
        live=engine.live('CAM-01')
        self.assertLessEqual(len(live['image']),40004)
        self.assertEqual(live['faces'][0]['box'],[50/640,100/480,200/640,200/480])
        engine.manager.set_enabled('CAM-01',False)
        self.assertFalse(engine.live('CAM-01')['available'])
        engine.manager.set_enabled('CAM-01',True)
        self.assertTrue(engine.live('CAM-01')['available'])
        engine.latest['CAM-01']=dict(item,at=time.monotonic()-10)
        self.assertFalse(engine.live('CAM-01')['available'])

    def test_vs23_native_opencv_no_face_validation(self):
        try:
            import cv2
        except ImportError as error:
            self.skipTest('OpenCV no operativo: '+str(error))
        from ai.training.manifest import features_from_frame
        with self.assertRaisesRegex(ValueError,'exactamente un rostro'):
            features_from_frame(np.zeros((64,64,3),np.uint8))
