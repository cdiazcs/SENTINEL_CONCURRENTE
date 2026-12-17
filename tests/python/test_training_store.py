"""A2 (consentimiento y dataset) y A3 (versionado) con participantes ficticios e imágenes sintéticas no biométricas."""
import json
import os
import shutil
import sys
import tempfile
import threading
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)

try:
    import numpy as np
    HAVE_NUMPY = True
    import cv2  # noqa: F401
    HAVE_AI = True
except ImportError:  # Python sin numpy/opencv (p. ej. 3.14 en Ubuntu): pruebas omitidas, no aprobadas
    HAVE_AI = False
    HAVE_NUMPY = "np" in globals()


class TempDataDir(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="sentinel-test-")
        self._old = os.environ.get("SENTINEL_DATA_DIR")
        os.environ["SENTINEL_DATA_DIR"] = self.tmp

    def tearDown(self):
        if self._old is None:
            os.environ.pop("SENTINEL_DATA_DIR", None)
        else:
            os.environ["SENTINEL_DATA_DIR"] = self._old
        shutil.rmtree(self.tmp, ignore_errors=True)


class ParticipantsTest(TempDataDir):
    def setUp(self):
        super().setUp()
        from ai.training import participants
        self.pt = participants

    def _read(self):
        with open(self.pt.registry_path(), encoding="utf-8") as f:
            return f.read()

    def test_register_authorize_revoke(self):
        a = self.pt.register_participant("Ficticio A", pid="fict_a")
        self.pt.register_participant("Ficticio B", pid="fict_b", authorized=False)
        self.assertTrue(a["authorized"])
        self.assertEqual({"fict_a"}, self.pt.authorized_ids())
        self.pt.authorize_participant("fict_b")
        self.pt.authorize_participant("fict_a", False)
        self.assertEqual({"fict_b"}, self.pt.authorized_ids())
        with self.assertRaises(KeyError):
            self.pt.register_participant("dup", pid="fict_a")

    def test_ensure_does_not_undo_revocation(self):
        self.pt.ensure_participant("synth_00", "S0")
        self.pt.authorize_participant("synth_00", False)
        self.pt.ensure_participant("synth_00", "S0")
        self.assertNotIn("synth_00", self.pt.authorized_ids())

    def test_interrupted_write_keeps_previous_version(self):
        self.pt.register_participant("Ficticio A", pid="fict_a")
        before = self._read()
        real_dump = json.dump

        def crash(*a, **k):
            raise OSError("disco lleno simulado")
        json.dump = crash
        try:
            with self.assertRaises(OSError):
                self.pt.register_participant("Ficticio B", pid="fict_b")
        finally:
            json.dump = real_dump
        self.assertEqual(before, self._read())
        self.assertEqual([], [f for f in os.listdir(self.tmp) if f.endswith(".tmp")], "sin temporales huérfanos")

    def test_corrupted_registry_is_reported_not_reset(self):
        with open(self.pt.registry_path(), "w", encoding="utf-8") as f:
            f.write('{"fict_a": {"authorized": tru')
        with self.assertRaises(self.pt.ParticipantsCorrupted):
            self.pt.register_participant("X", pid="x")
        with open(self.pt.registry_path(), encoding="utf-8") as f:
            self.assertIn("fict_a", f.read(), "el archivo corrupto no se sobrescribe")

    def test_concurrent_registrations_are_not_lost(self):
        errors = []

        def reg(i):
            try:
                self.pt.register_participant("F%d" % i, pid="f%02d" % i)
            except Exception as e:
                errors.append(e)
        threads = [threading.Thread(target=reg, args=(i,)) for i in range(20)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        self.assertEqual([], errors)
        self.assertEqual(20, len(self.pt.list_participants()))


@unittest.skipUnless(HAVE_AI, "numpy/opencv no disponibles en este intérprete")
class DatasetConsentTest(TempDataDir):
    def setUp(self):
        super().setUp()
        from ai.training import dataset, participants
        self.ds, self.pt = dataset, participants

    def _images(self, pid, n=4, value=100):
        d = os.path.join(self.ds.dataset_dir(), pid)
        os.makedirs(d, exist_ok=True)
        for j in range(n):
            img = np.full((16, 16, 3), value + j, np.uint8)
            cv2.imwrite(os.path.join(d, "%03d.png" % j), img)

    def test_only_authorized_participants_are_loaded(self):
        self.pt.register_participant("Autorizado", pid="fict_ok")
        self.pt.register_participant("Revocado", pid="fict_rev")
        self.pt.register_participant("Nunca autorizado", pid="fict_no", authorized=False)
        self.pt.authorize_participant("fict_rev", False)
        for pid in ("fict_ok", "fict_rev", "fict_no", "fict_unregistered"):
            self._images(pid)
        X, y, labels = self.ds.load_dataset()
        self.assertEqual(["fict_ok"], labels)
        self.assertEqual(4, len(y))
        inc, exc = self.ds.dataset_participants()
        self.assertEqual(["fict_ok"], inc)
        self.assertEqual(["fict_no", "fict_rev", "fict_unregistered"], exc)
        self.assertEqual(16, self.ds.count_images())
        self.assertEqual(4, self.ds.count_images(authorized_only=True))

    def test_revocation_takes_effect_on_next_load(self):
        self.pt.register_participant("A", pid="fict_a")
        self.pt.register_participant("B", pid="fict_b")
        self._images("fict_a")
        self._images("fict_b", value=200)
        self.assertEqual(["fict_a", "fict_b"], self.ds.load_dataset()[2])
        self.pt.authorize_participant("fict_b", False)
        self.assertEqual(["fict_a"], self.ds.load_dataset()[2])

    def test_synthetic_dataset_registers_its_participants(self):
        self.ds.make_synthetic_dataset(num_participants=3, images_per_participant=2)
        self.assertEqual({"synth_00", "synth_01", "synth_02"}, self.pt.authorized_ids())
        self.assertEqual(["synth_00", "synth_01", "synth_02"], self.ds.load_dataset()[2])


@unittest.skipUnless(HAVE_NUMPY, "numpy no disponible en este intérprete")
class ModelStoreTest(TempDataDir):
    def setUp(self):
        super().setUp()
        from ai.training import model_store
        self.ms = model_store
        self.W = np.arange(12, dtype=np.float32).reshape(4, 3)
        self.b = np.zeros(3, np.float32)

    def test_two_consecutive_saves_in_the_same_second_do_not_collide(self):
        a = self.ms.save_model(self.W, self.b, ["x", "y", "z"], {"m": 1})
        b = self.ms.save_model(self.W + 1, self.b, ["x", "y", "z"], {"m": 2})
        self.assertNotEqual(a["version"], b["version"])
        self.assertEqual(sorted([a["version"], b["version"]]), self.ms.list_versions())
        W2, _, meta = self.ms.load_model(b["version"])
        self.assertTrue(np.array_equal(self.W + 1, W2))
        self.assertEqual(2, meta["metrics"]["m"])

    def test_concurrent_saves_produce_distinct_complete_versions(self):
        out, errors = [], []

        def save(i):
            try:
                out.append(self.ms.save_model(self.W * i, self.b, ["x"], {"i": i})["version"])
            except Exception as e:
                errors.append(e)
        threads = [threading.Thread(target=save, args=(i,)) for i in range(16)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        self.assertEqual([], errors)
        self.assertEqual(16, len(set(out)))
        self.assertEqual(sorted(out), self.ms.list_versions())
        for v in out:
            self.ms.load_model(v)

    def test_incomplete_version_is_not_listed(self):
        root = self.ms.models_dir()
        os.makedirs(os.path.join(root, "20261217-000000"))
        os.makedirs(os.path.join(root, ".tmp-20261217T000000000Z-abcdef-1234"))
        with open(os.path.join(root, "20261217-000000", "model.npz"), "wb") as f:
            f.write(b"incompleto")
        self.assertEqual([], self.ms.list_versions())
        with self.assertRaises(FileNotFoundError):
            self.ms.load_model("20261217-000000")

    def test_failed_save_leaves_nothing_visible(self):
        real = np.savez

        def boom(*a, **k):
            raise OSError("fallo simulado de escritura")
        np.savez = boom
        try:
            with self.assertRaises(OSError):
                self.ms.save_model(self.W, self.b, ["x"], {})
        finally:
            np.savez = real
        self.assertEqual([], self.ms.list_versions())
        self.assertEqual([], os.listdir(self.ms.models_dir()))

    def test_legacy_version_without_hash_still_loads(self):
        d = os.path.join(self.ms.models_dir(), "20261217-013653")
        os.makedirs(d)
        np.savez(os.path.join(d, "model.npz"), W=self.W, b=self.b)
        with open(os.path.join(d, "meta.json"), "w", encoding="utf-8") as f:
            json.dump({"version": "20261217-013653", "labels": ["x"], "metrics": {}}, f)
        self.assertEqual(["20261217-013653"], self.ms.list_versions())
        W, _, _ = self.ms.load_model("20261217-013653")
        self.assertTrue(np.array_equal(self.W, W))

    def test_tampered_model_is_rejected(self):
        v = self.ms.save_model(self.W, self.b, ["x"], {})["version"]
        with open(os.path.join(self.ms.models_dir(), v, "model.npz"), "ab") as f:
            f.write(b"x")
        with self.assertRaises(ValueError):
            self.ms.load_model(v)

    def test_explicit_version_is_validated_and_not_overwritten(self):
        self.ms.save_model(self.W, self.b, ["x"], {}, version="v1")
        with self.assertRaises(FileExistsError):
            self.ms.save_model(self.W, self.b, ["x"], {}, version="v1")
        with self.assertRaises(ValueError):
            self.ms.save_model(self.W, self.b, ["x"], {}, version="../escape")


if __name__ == "__main__":
    unittest.main()
