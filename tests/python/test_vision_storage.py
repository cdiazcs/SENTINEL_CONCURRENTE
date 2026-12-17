import base64
import tempfile
import unittest
from pathlib import Path
from ai.vision.evidence import EvidenceStore
from ai.vision.events import detection_event
from ai.vision.outbox import Outbox


class VisionPortableStorage(unittest.TestCase):
    def test_vs19_durable_sending_becomes_retryable(self):
        with tempfile.TemporaryDirectory() as folder:
            event,rid=detection_event('CAM-01',1700000000000,'model','rejected_unknown',.5,None,synthetic=True)
            store=Outbox(folder,'portable-test')
            store.enqueue(event,rid)
            first=store.claim()
            store.close()
            store=Outbox(folder,'portable-test')
            self.assertEqual(store.snapshot()['counts']['ERROR_RETRYABLE'],1)
            second=store.claim()
            self.assertEqual(first['canonical'],second['canonical'])
            self.assertEqual(first['rid'],second['rid'])
            store.finish(event.eid,{'outcome':'committed','index':1})
            store.close()

    def test_vs20_pending_evidence_is_not_authorized(self):
        with tempfile.TemporaryDirectory() as folder:
            sha='a'*64
            event,rid=detection_event('CAM-01',1700000000000,'model','rejected_unknown',.5,sha,synthetic=True)
            store=Outbox(folder,'portable-test')
            store.enqueue(event,rid)
            self.assertFalse(store.authorized_evidence(sha))
            store.claim();store.finish(event.eid,{'outcome':'pending'},base_delay=0)
            self.assertFalse(store.authorized_evidence(sha))
            store.claim();store.finish(event.eid,{'outcome':'committed','index':1})
            self.assertTrue(store.authorized_evidence(sha))
            store.close()

    def test_vs21_attempt_limit_preserves_operation(self):
        with tempfile.TemporaryDirectory() as folder:
            event,rid=detection_event('CAM-01',1700000000000,'model','rejected_unknown',.5,None,synthetic=True)
            store=Outbox(folder,'portable-test')
            store.enqueue(event,rid);store.claim()
            store.finish(event.eid,{'outcome':'error'},max_attempts=1)
            self.assertEqual(store.snapshot()['counts']['ERROR_TERMINAL'],1)
            self.assertEqual(store.snapshot()['total'],1)
            self.assertIsNone(store.claim())
            store.retry(event.eid)
            retried=store.claim()
            self.assertEqual(retried['rid'],rid)
            self.assertEqual(retried['canonical'],event.canonical())
            store.close()

    def test_vs22_content_hash_verification(self):
        with tempfile.TemporaryDirectory() as folder:
            raw=base64.b64decode('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aKd8AAAAASUVORK5CYII=')
            store=EvidenceStore(folder)
            record=store.put(raw)
            self.assertEqual(store.get(record['sha256']),(raw,'image/png'))
