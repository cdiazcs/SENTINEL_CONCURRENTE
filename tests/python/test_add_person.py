# Alta de personas con una cámara falsa; no usa la webcam ni datos reales.
import contextlib
import importlib.util
import io
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import numpy as np

try:
    import cv2
except ImportError:
    cv2 = None

ROOT = Path(__file__).resolve().parents[2]


class FakeCamera:
    def __init__(self, *_):
        self.rng = np.random.default_rng(4)
        self.released = False

    def isOpened(self):
        return True

    def read(self):
        return True, self.rng.integers(0, 255, (240, 320, 3), dtype=np.uint8)

    def release(self):
        self.released = True


@unittest.skipIf(cv2 is None, "OpenCV no disponible")
class AddPersonTest(unittest.TestCase):
    def setUp(self):
        cwd = os.getcwd()
        self.addCleanup(os.chdir, cwd)
        spec = importlib.util.spec_from_file_location("agregar_persona", ROOT / "scripts" / "agregar-persona.py")
        self.mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.mod)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.data = Path(temp.name)
        one = lambda image: (cv2.cvtColor(image, cv2.COLOR_BGR2GRAY), [(60, 40, 120, 120)])
        self.camera = FakeCamera()
        wait = self.mod.capture
        for item in (mock.patch.dict(os.environ, SENTINEL_DATA_DIR=str(self.data)),
                     mock.patch("ai.training.manifest.locate_faces", one),
                     mock.patch.object(self.mod, "locate_faces", one),
                     mock.patch.object(self.mod, "capture", lambda cap, n, **kw: wait(cap, n, **dict(kw, interval=0))),
                     mock.patch.object(self.mod.cv2, "VideoCapture", lambda *_: self.camera)):
            item.start()
            self.addCleanup(item.stop)

    def run_main(self, *args, answer="si"):
        with mock.patch("sys.argv", ["agregar-persona.py", *args]), mock.patch("builtins.input", return_value=answer), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            return self.mod.main()

    def photos(self):
        return sorted((self.data / "dataset").glob("*/*.jpg"))

    def test_ap01_without_consent_nothing_is_saved(self):
        self.assertEqual(1, self.run_main("Persona Uno", answer="no"))
        self.assertEqual([], list(self.data.iterdir()))

    def test_ap02_capture_register_and_train(self):
        self.assertEqual(0, self.run_main("Persona Uno", "--fotos", "8", "--sin-entrenar"))
        self.assertTrue(self.camera.released)
        self.assertEqual(0, self.run_main("Persona Dos", "--fotos", "8"))
        people = self.mod.list_participants()
        self.assertEqual({"Persona Uno", "Persona Dos"}, {p["name"] for p in people.values()})
        self.assertEqual(16, len(self.photos()))
        from ai.training.model_store import load_active
        self.assertEqual(set(people), set(load_active()[2]["labels"]))
        # Repetir el nombre suma fotos a la misma persona y conserva la lista anterior.
        with mock.patch.object(self.mod.time, "strftime", return_value="otra"):
            self.assertEqual(0, self.run_main("persona uno", "--fotos", "4"))
        self.assertEqual(set(people), set(self.mod.list_participants()))
        self.assertEqual(20, len(self.photos()))
        self.assertTrue((self.data / "manifest-anterior-otra.json").is_file())

    def test_ap03_failed_training_keeps_previous_list_and_model(self):
        self.run_main("Persona Uno", "--fotos", "4", "--sin-entrenar")
        self.assertEqual(0, self.run_main("Persona Dos", "--fotos", "4"))
        from ai.training.model_store import load_active
        manifest = self.data / "dataset" / "manifest.json"
        before, version = manifest.read_bytes(), load_active()[2]["version"]
        with mock.patch.object(self.mod, "train", side_effect=ValueError("fallo")), \
                mock.patch.object(self.mod.time, "strftime", return_value="otra"):
            self.assertEqual(1, self.run_main("--solo-entrenar"))
        self.assertEqual(before, manifest.read_bytes())
        self.assertEqual(version, load_active()[2]["version"])

    def test_ap04_revoked_person_is_rejected(self):
        self.run_main("Persona Uno", "--fotos", "4", "--sin-entrenar")
        from ai.training.participants import authorize_participant
        authorize_participant(next(iter(self.mod.list_participants())), False)
        self.assertEqual(1, self.run_main("Persona Uno", "--fotos", "4", "--sin-entrenar"))
        self.assertEqual(4, len(self.photos()))

    def test_ap05_recorded_video(self):
        path = str(self.data / "video.avi")
        mock.patch.stopall()
        with self.subTest("video real"):
            out = cv2.VideoWriter(path, cv2.VideoWriter_fourcc(*"MJPG"), 30, (320, 240))
            for _ in range(90):
                out.write(FakeCamera().read()[1])
            out.release()
            one = lambda image: (cv2.cvtColor(image, cv2.COLOR_BGR2GRAY), [(60, 40, 120, 120)])
            video = self.mod.Video(path)
            self.addCleanup(video.release)
            self.assertTrue(video.isOpened())
            with mock.patch("ai.training.manifest.locate_faces", one), mock.patch.object(self.mod, "locate_faces", one), \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(9, len(self.mod.capture(video, 20, interval=0, video=True)))
                with self.assertRaises(ValueError):
                    self.mod.capture(video, 20, interval=0, video=True)


if __name__ == "__main__":
    unittest.main()
