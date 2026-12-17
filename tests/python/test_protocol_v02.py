"""Codec Python v0.2 contra los test vectors comunes (los mismos que P-28a en Java y vectors_test.go en Go)."""
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)

from nodes.python import protocol_v02 as p  # noqa: E402

VECTORS = os.path.join(ROOT, "common", "test-vectors", "v02-draft")


def rows(name):
    with open(os.path.join(VECTORS, name), "r", encoding="utf-8", newline="") as f:
        for line in f:
            line = line.rstrip("\n").rstrip("\r")
            if line and not line.startswith("#"):
                yield line.split("\t")


def unhex(h):
    return "" if h == "-" else bytes.fromhex(h).decode("utf-8")


def fields_col(col):
    if col == "-":
        return {}
    out = {}
    for item in col.split(","):
        k, h = item.split(":", 1)
        out[k] = unhex(h)
    return out


class VectorTest(unittest.TestCase):
    """Cada archivo .tsv; el número total de casos debe ser 148, como el oráculo."""

    counted = {}

    def code_of(self, fn):
        try:
            fn()
        except p.ProtocolError as e:
            return e.code
        return None

    def test_percent_valid(self):
        n = 0
        for r in rows("percent-valid.tsv"):
            n += 1
            text = unhex(r[1])
            self.assertEqual(r[2], p.percent_encode(text), r[0])
            self.assertEqual(text, p.percent_decode(r[2]), r[0])
        self.counted["percent-valid"] = n

    def test_percent_invalid(self):
        n = 0
        for r in rows("percent-invalid.tsv"):
            n += 1
            self.assertEqual(r[2], self.code_of(lambda: p.percent_decode(unhex(r[1]))), r[0])
        self.counted["percent-invalid"] = n

    def test_envelope_valid(self):
        n = 0
        for r in rows("envelope-valid.tsv"):
            n += 1
            body, frame_hex, mtype, rid, sid, fcol = r[1], r[2], r[3], r[4], r[5], r[6]
            rid = None if rid == "-" else rid
            env = p.decode(body)
            self.assertEqual((mtype, rid, sid, fields_col(fcol)), (env.type, env.rid, env.sid, env.fields), r[0])
            self.assertEqual(body, p.encode(p.Envelope(mtype, rid, sid, fields_col(fcol))), r[0])
            raw = body.encode("utf-8")
            self.assertEqual(frame_hex, (len(raw).to_bytes(4, "big") + raw).hex(), r[0])
        self.counted["envelope-valid"] = n

    def test_envelope_invalid(self):
        n = 0
        for r in rows("envelope-invalid.tsv"):
            n += 1
            body = unhex(r[1])
            expected_rid = None if r[3] == "-" else r[3]
            with self.assertRaises(p.ProtocolError, msg=r[0]) as cm:
                p.decode(body)
            self.assertEqual(r[2], cm.exception.code, r[0])
            self.assertEqual(expected_rid, cm.exception.request_id, r[0])
        self.counted["envelope-invalid"] = n

    def test_event_valid(self):
        n = 0
        for r in rows("event-valid.tsv"):
            n += 1
            canon, sha = r[1], r[2]
            ev = p.decode_event(canon)
            self.assertEqual((r[3], r[4], int(r[5]), r[6], int(r[7]), fields_col(r[8])),
                             (ev.eid, ev.src, ev.ts, ev.etype, ev.schema, ev.payload), r[0])
            built = p.Event(r[3], r[4], int(r[5]), r[6], fields_col(r[8]), int(r[7]))
            self.assertEqual(canon, built.canonical(), r[0])
            self.assertEqual(sha, built.sha256(), r[0])
        self.counted["event-valid"] = n

    def test_event_invalid(self):
        n = 0
        for r in rows("event-invalid.tsv"):
            n += 1
            self.assertEqual(r[2], self.code_of(lambda: p.decode_event(unhex(r[1]))), r[0])
        self.counted["event-invalid"] = n

    def test_correlation(self):
        n = 0
        for r in rows("correlation.tsv"):
            n += 1
            verdict, _, _ = p.correlate(p.decode(r[1]), r[2])
            self.assertEqual(r[3], verdict, r[0])
        self.counted["correlation"] = n

    @classmethod
    def tearDownClass(cls):
        if len(cls.counted) == 7:
            total = sum(cls.counted.values())
            print("\n[vectores v0.2] Python: %d casos verificados %s" % (total, cls.counted))
            assert total == 148, "se esperaban 148 casos, hay %d" % total


class CodecBehaviourTest(unittest.TestCase):
    def test_round_trip_unicode_payload(self):
        ev = p.Event("evt-x", "sim-1", 0, "synthetic.detection", {"note": "ñandú 日本 😀 a=b%c"})
        self.assertEqual(ev, p.decode_event(ev.canonical()))
        env = p.Envelope("SUBMIT_EVENT", "r-1", "c-1", {"event": ev.canonical()})
        self.assertEqual(env, p.decode(p.encode(env)))

    def test_event_id_differs_from_request_id(self):
        ev = p.Event("evt-stable", "sim-1", 1, "synthetic.detection")
        a = p.Envelope("SUBMIT_EVENT", p.new_request_id(), "c", {"event": ev.canonical()})
        b = p.Envelope("SUBMIT_EVENT", p.new_request_id(), "c", {"event": ev.canonical()})
        self.assertNotEqual(a.rid, b.rid)
        self.assertEqual(p.decode_event(a.get("event")).eid, p.decode_event(b.get("event")).eid)

    def test_too_large_on_encode(self):
        env = p.Envelope("ERROR", None, "n1", {"code": "INTERNAL", "x_pad": "a" * 65536})
        with self.assertRaises(p.ProtocolError) as cm:
            p.encode(env)
        self.assertEqual(p.TOO_LARGE, cm.exception.code)

    def test_duplicate_key_reports_recoverable_rid(self):
        with self.assertRaises(p.ProtocolError) as cm:
            p.decode("SENTINEL/0.2 type=PING rid=r9 sid=a sid=b")
        self.assertEqual((p.DUPLICATE_FIELD, "r9"), (cm.exception.code, cm.exception.request_id))

    def test_invalid_event_inside_message_is_invalid_field(self):
        body = "SENTINEL/0.2 type=SUBMIT_EVENT rid=r1 sid=c event=" + p.percent_encode("eid=e etype=X schema=1 src=s ts=1")
        with self.assertRaises(p.ProtocolError) as cm:
            p.decode(body)
        self.assertEqual((p.INVALID_FIELD, "r1"), (cm.exception.code, cm.exception.request_id))

    def test_surrogate_is_rejected_on_encode(self):
        with self.assertRaises(p.ProtocolError):
            p.percent_encode("\ud800")

    def test_allowed_responses(self):
        self.assertIn("NOT_LEADER", p.allowed_responses("SUBMIT_EVENT"))
        self.assertNotIn("NOT_LEADER", p.allowed_responses("PING"))
        self.assertEqual(frozenset(), p.allowed_responses("PONG"))
        self.assertTrue(p.is_idempotent("GET_EVENTS"))
        self.assertFalse(p.is_idempotent("SUBMIT_EVENT"))


class ImmutabilityTest(unittest.TestCase):
    # Un Event o Envelope no puede cambiar después de creado: su forma canónica y su hash quedan fijos.

    def test_event_payload_cannot_be_mutated(self):
        source = {"zone": "lab-1"}
        ev = p.Event("e1", "s1", 1, "synthetic.detection", source)
        canonical, digest = ev.canonical(), ev.sha256()
        source["zone"] = "otra"
        with self.assertRaises(TypeError):
            ev.payload["zone"] = "otra"
        with self.assertRaises(TypeError):
            ev.payload["nueva"] = "x"
        with self.assertRaises(AttributeError):
            ev.payload.clear()
        with self.assertRaises(AttributeError):
            ev.eid = "e2"
        with self.assertRaises(AttributeError):
            del ev.payload
        self.assertEqual({"zone": "lab-1"}, dict(ev.payload))
        self.assertEqual((canonical, digest), (ev.canonical(), ev.sha256()))
        self.assertEqual(ev, p.decode_event(canonical))

    def test_envelope_fields_cannot_be_mutated(self):
        source = {"code": "INTERNAL"}
        env = p.Envelope("ERROR", "r1", "n1", source)
        body = p.encode(env)
        source["code"] = "TOO_LARGE"
        with self.assertRaises(TypeError):
            env.fields["code"] = "TOO_LARGE"
        with self.assertRaises(AttributeError):
            env.fields.pop("code")
        with self.assertRaises(AttributeError):
            del env.fields
        self.assertEqual(body, p.encode(env))
        self.assertEqual(env, p.decode(body))


if __name__ == "__main__":
    unittest.main()
