# Captura fotos de una persona con la webcam y vuelve a entrenar. La cámara de la web debe estar apagada.
#   .venv/Scripts/python scripts/agregar-persona.py "Enoc Rosales"
#   Con un video ya grabado: agregar --video ruta/video.mp4
#   Varias personas: usar --sin-entrenar en todas y al final --solo-entrenar
import argparse
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))

import cv2
import numpy as np
from ai.training.manifest import build_manifest, features_from_frame, locate_faces
from ai.training.participants import list_participants, register_participant
from ai.training.pipeline import train

TIPS = ("mira de frente", "gira un poco a la izquierda", "gira un poco a la derecha", "acércate un poco", "aléjate un poco")


def dataset():
    return Path(os.environ.get("SENTINEL_DATA_DIR", "data")) / "dataset"


def find(name):
    found = [p for p in list_participants().values() if p["name"].casefold() == name.casefold()]
    if len(found) > 1:
        raise ValueError("hay dos personas registradas con ese nombre")
    if found and found[0].get("authorized") is not True:
        raise ValueError("esa persona retiró su autorización")
    return found[0]["id"] if found else None


def capture(cap, count, interval=1.0, limit=180, video=False):
    photos, last, start = [], 0, time.monotonic()
    while len(photos) < count:
        if time.monotonic() - start > limit:
            raise ValueError("solo se lograron %d de %d fotos; mejora la luz y repite" % (len(photos), count))
        ok, frame = cap.read()
        if not ok and video:
            if len(photos) < 4:
                raise ValueError("el video solo dio %d fotos con un rostro claro; graba otro con más luz" % len(photos))
            return photos
        if not ok:
            raise ValueError("la webcam dejó de responder")
        if time.monotonic() - last < interval:
            continue
        faces = locate_faces(frame)[1]
        if len(faces) != 1 or faces[0][2] < 80:
            continue
        ok, jpg = cv2.imencode(".jpg", frame, [cv2.IMWRITE_JPEG_QUALITY, 95])
        try:
            # Se comprueba el JPEG final, que es lo que leerá el entrenamiento.
            features_from_frame(cv2.imdecode(jpg, cv2.IMREAD_COLOR))
        except ValueError:
            continue
        photos.append(jpg.tobytes())
        last = time.monotonic()
        tip = "" if video else ": " + TIPS[len(photos) * len(TIPS) // (count + 1)]
        print("  foto %d de %d%s" % (len(photos), count, tip), flush=True)
    return photos


class Video:
    # Entrega unos 3 cuadros por segundo de video y avisa cuando termina.
    def __init__(self, path):
        self.cap = cv2.VideoCapture(path)
        fps = self.cap.get(cv2.CAP_PROP_FPS)
        self.step = max(1, round((fps if 1 <= fps <= 240 else 30) / 3))

    def isOpened(self):
        return self.cap.isOpened()

    def read(self):
        for _ in range(self.step - 1):
            if not self.cap.grab():
                return False, None
        ok, frame = self.cap.read()
        if ok and max(frame.shape[:2]) > 1280:
            scale = 1280 / max(frame.shape[:2])
            frame = cv2.resize(frame, None, fx=scale, fy=scale, interpolation=cv2.INTER_AREA)
        return ok, frame

    def release(self):
        self.cap.release()


def save(pid, photos):
    folder = dataset() / pid
    folder.mkdir(parents=True, exist_ok=True)
    stamp = time.strftime("%Y%m%d-%H%M%S")
    for i, raw in enumerate(photos, 1):
        with (folder / ("cam_%s_%02d.jpg" % (stamp, i))).open("xb") as output:
            output.write(raw)


def retrain():
    root = dataset()
    manifest = root / "manifest.json"
    old = None
    if manifest.exists():
        # La lista anterior se conserva y vuelve a su sitio si algo falla.
        old = root.parent / ("manifest-anterior-%s.json" % time.strftime("%Y%m%d-%H%M%S"))
        if old.exists():
            raise ValueError("espera un segundo y repite")
        manifest.rename(old)
    try:
        build_manifest(root)
        # Con 30 épocas el modelo se queda corto; medido con validación cruzada.
        metrics, meta, _ = train(str(root), epochs=1000, lr=.05)
    except BaseException:
        if old:
            old.replace(manifest)
        raise
    return metrics, meta


def main():
    ap = argparse.ArgumentParser(description="Agregar fotos de una persona y entrenar")
    ap.add_argument("nombre", nargs="?", help="nombre completo, entre comillas")
    ap.add_argument("--fotos", type=int, default=20)
    ap.add_argument("--camera", type=int, default=0)
    ap.add_argument("--video", help="usar un video grabado en lugar de la webcam")
    ap.add_argument("--sin-entrenar", action="store_true")
    ap.add_argument("--solo-entrenar", action="store_true")
    args = ap.parse_args()
    name = (args.nombre or "").strip()
    if not args.solo_entrenar and not 1 <= len(name) <= 80:
        ap.error("falta el nombre")
    if not 4 <= args.fotos <= 100:
        ap.error("--fotos debe estar entre 4 y 100")
    if args.video and not Path(args.video).is_file():
        ap.error("no existe " + args.video)
    try:
        if not args.solo_entrenar:
            pid = find(name)
            print("%s: %s" % (name, "ya está registrado, se suman fotos" if pid else "persona nueva"))
            if input("¿%s autoriza que se guarden sus fotos para reconocimiento? (si/no): " % name).strip().lower() not in ("si", "sí"):
                print("Cancelado, no se guardó nada.")
                return 1
            cap = Video(args.video) if args.video else cv2.VideoCapture(args.camera)
            try:
                if not cap.isOpened():
                    raise ValueError("no se pudo leer el video" if args.video else
                                     "no se pudo abrir la webcam; apágala en la web o cierra otros programas")
                if args.video:
                    photos = capture(cap, args.fotos, interval=0, video=True)
                else:
                    print("Solo una persona frente a la cámara.")
                    photos = capture(cap, args.fotos)
            finally:
                cap.release()
            pid = pid or register_participant(name)["id"]
            save(pid, photos)
            print("Guardadas %d fotos de %s." % (len(photos), name))
        if args.sin_entrenar:
            return 0
        print("Entrenando...", flush=True)
        metrics, meta = retrain()
    except (ValueError, RuntimeError, OSError) as error:
        print("Error: %s" % error, file=sys.stderr)
        return 1
    print("Modelo nuevo: " + meta["version"])
    print("Detén y vuelve a iniciar start-vigilante.py para usarlo.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
