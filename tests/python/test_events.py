"""A4: eventos de visión con UTC inequívoco, eid estable, validación de ids y evidencia verificable.

Las "imágenes" son bytes sintéticos (no biométricos); no se necesita OpenCV.
"""
import json
import os
import shutil
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)

from ai.vision import events  # noqa: E402
from nodes.python import protocol_v02 as p  # noqa: E402

FAKE_JPEG = b"\xff\xd8\xff\xe0" + b"SINTETICO-NO-BIOMETRICO" * 4 + b"\xff\xd9"


class EventsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="sentinel-ev-")
        self._old = os.environ.get("SENTINEL_DATA_DIR")
        os.environ["SENTINEL_DATA_DIR"] = self.tmp

    def tearDown(self):
        if self._old is None:
            os.environ.pop("SENTINEL_DATA_DIR", None)
        else:
            os.environ["SENTINEL_DATA_DIR"] = self._old
        shutil.rmtree(self.tmp, ignore_errors=True)

    def save(self, **kw):
        args = dict(participant_id="synth_01", camera_id="cam1", frame=object(), confidence=0.93571,
                    encoder=lambda f: FAKE_JPEG, ts_ms=1767225601234)
        args.update(kw)
        return events.save_event(**args)

    def test_utc_timestamp_is_unambiguous(self):
        r = self.save()
        self.assertEqual(1767225601234, r["ts_ms"])
        self.assertEqual("2026-01-01T00:00:01.234Z", r["ts_utc"])
        self.assertIsInstance(events.utc_now_ms(), int)

    def test_event_maps_to_canonical_protocol_event(self):
        r = self.save(event_id="ev-fixed-0001")
        ev = events.to_protocol_event(r)
        self.assertEqual("ev-fixed-0001", ev.eid)
        self.assertEqual("cam1", ev.src)
        self.assertEqual(1767225601234, ev.ts)
        self.assertEqual({"conf": "0.9357", "evidence": r["evidence"]["sha256"], "pid": "synth_01"}, ev.payload)
        self.assertEqual(ev, p.decode_event(ev.canonical()))
        self.assertNotIn("/", ev.canonical().replace("%2F", ""), "no viaja la ruta del archivo")

    def test_eid_is_stable_across_retries_and_distinct_from_rid(self):
        ev = events.to_protocol_event(self.save())
        rids = {p.new_request_id() for _ in range(3)}
        bodies = [p.encode(p.Envelope("SUBMIT_EVENT", rid, "vision", {"event": ev.canonical()})) for rid in rids]
        eids = {p.decode_event(p.decode(b).get("event")).eid for b in bodies}
        self.assertEqual(1, len(eids))
        self.assertEqual(3, len(rids))
        self.assertNotIn(ev.eid, rids)

    def test_invalid_identifiers_are_rejected(self):
        for bad in ({"camera_id": "cam 1"}, {"camera_id": "../cam"}, {"participant_id": ""},
                    {"participant_id": "ñ"}, {"event_id": "-x"}, {"confidence": 1.5}):
            with self.assertRaises(ValueError, msg=bad):
                self.save(**bad)
        self.assertFalse(os.path.exists(os.path.join(events.events_dir(), "events.jsonl")))

    def test_evidence_is_content_addressed_and_verifiable(self):
        r = self.save()
        self.assertEqual("stored", r["evidence_status"])
        self.assertTrue(r["evidence"]["path"].endswith(r["evidence"]["sha256"] + ".jpg"))
        self.assertTrue(events.verify_evidence(r))
        with open(r["evidence"]["path"], "ab") as f:
            f.write(b"alterado")
        self.assertFalse(events.verify_evidence(r))

    def test_failed_evidence_write_is_not_declared_available(self):
        def failing(frame):
            raise OSError("disco lleno simulado")
        r = self.save(encoder=failing)
        self.assertEqual("write_failed", r["evidence_status"])
        self.assertIsNone(r["evidence"])
        self.assertNotIn("photo_path", r)
        self.assertNotIn("evidence", events.to_protocol_event(r).payload)
        r2 = self.save(encoder=lambda f: None)
        self.assertEqual("write_failed", r2["evidence_status"])
        folder = events.captures_dir()
        leftovers = os.listdir(folder) if os.path.isdir(folder) else []
        self.assertEqual([], leftovers, "ningún archivo parcial ni temporal")

    def test_reference_outside_captures_dir_is_rejected(self):
        r = self.save()
        forged = dict(r, evidence=dict(r["evidence"], path=os.path.join(self.tmp, r["evidence"]["sha256"] + ".jpg")))
        shutil.copy(r["evidence"]["path"], forged["evidence"]["path"])
        self.assertFalse(events.verify_evidence(forged))

    def test_list_events_survives_a_truncated_line(self):
        self.save()
        with open(os.path.join(events.events_dir(), "events.jsonl"), "a", encoding="utf-8") as f:
            f.write('{"eid": "cortad')
        got = events.list_events()
        self.assertEqual(1, len(got))
        self.assertEqual(json.loads(json.dumps(got[0]))["camera_id"], "cam1")

    def test_legacy_keys_are_kept(self):
        r = self.save()
        for k in ("event_id", "participant_id", "camera_id", "timestamp", "photo_path", "confidence"):
            self.assertIn(k, r)


if __name__ == "__main__":
    unittest.main()
