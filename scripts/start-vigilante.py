# Inicia en esta laptop la cámara (apagada) y la web del vigilante. Ctrl+C detiene solo estos dos procesos.
#   .venv/Scripts/python scripts/start-vigilante.py --config config/cluster-raft3.conf --camera-id CAM-01
#   Para abrirla desde otra laptop o el teléfono: agregar --host <IP privada de esta laptop>
import argparse
import hashlib
import ipaddress
import json
import os
import secrets
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))


def token(path):
    path = Path(path)
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(secrets.token_hex(32))
    return str(path)


def busy(host, port):
    with socket.socket() as s:
        s.settimeout(.5)
        return s.connect_ex((host, port)) == 0


def main():
    ap = argparse.ArgumentParser(description="Cámara y web del vigilante en esta laptop")
    ap.add_argument("--config", default="data/raft-local/cluster.conf", help="configuración del clúster (la misma en todas)")
    ap.add_argument("--camera-id", default="CAM-01", help="distinto en cada laptop: CAM-01, CAM-02, CAM-03")
    ap.add_argument("--camera-name", help="nombre visible de la cámara")
    ap.add_argument("--camera", type=int, default=0, help="número de webcam")
    ap.add_argument("--host", default="127.0.0.1", help="IP privada para compartir la web en la LAN")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--vision-port", type=int, default=9700)
    ap.add_argument("--demo", action="store_true", help="agrega la sección Laboratorio")
    args = ap.parse_args()

    from ai.training.model_store import load_active
    from nodes.python.config import load_cluster
    from nodes.python.protocol_v02 import is_id
    if not is_id(args.camera_id):
        ap.error("--camera-id inválido")
    if not Path(args.config).is_file():
        ap.error("no existe " + args.config)
    try:
        load_active()
    except (FileNotFoundError, ValueError) as error:
        ap.error("no hay un modelo entrenado en data/models (%s): entrénalo o cópialo de otra laptop" % error)
    for host, port in ((args.host, args.port), ("127.0.0.1", args.vision_port)):
        if busy(host, port):
            ap.error("el puerto %d ya está en uso" % port)

    # Los envíos pendientes son de un clúster concreto: otra red u otras IP usan otra carpeta.
    cluster = load_cluster(args.config)
    key = hashlib.sha256(cluster.dump().encode()).hexdigest()[:8]
    base = Path("data") / ("vigilante-%s-%s-%s" % (args.camera_id.lower(), cluster.name, key))
    base.mkdir(parents=True, exist_ok=True)
    cameras = base / "camera.json"
    cameras.write_text(json.dumps(dict(version=1, cameras=[dict(
        id=args.camera_id, name=args.camera_name or "Cámara de " + socket.gethostname(), source=args.camera, kind="usb",
        fps=8, width=640, height=480, timeout_s=15, reconnect_s=2, enabled=True)]), ensure_ascii=False), encoding="utf-8")
    vision_token = token("data/vision.token")
    web = [sys.executable, "client/server.py", "--config", args.config, "--host", args.host, "--port", str(args.port),
           "--vision", "127.0.0.1:%d" % args.vision_port, "--vision-token", vision_token]
    if args.demo:
        web.append("--demo")
    shared = not ipaddress.ip_address(args.host).is_loopback
    if shared:
        web += ["--access-token-file", token("data/dashboard.token")]
    log = open(base / "vision.log", "a", encoding="utf-8")
    procs = []
    try:
        procs.append(subprocess.Popen([sys.executable, "-m", "ai.vision.server", "--cameras", str(cameras), "--cluster", args.config,
                                       "--data", str(base), "--token-file", vision_token, "--port", str(args.vision_port),
                                       "--cooldown", "3", "--lab", "--start-paused"], stdout=log, stderr=subprocess.STDOUT))
        procs.append(subprocess.Popen(web))
        print("Abre http://%s:%d y entra a \"Cámara en vivo\". Ctrl+C para detener." % (args.host, args.port), flush=True)
        if shared:
            print("Token de acceso: " + Path("data/dashboard.token").read_text().strip(), flush=True)
        while all(p.poll() is None for p in procs):
            time.sleep(.5)
        print("Un componente terminó; revisa " + str(base / "vision.log"), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 0
    finally:
        for p in procs:
            if p.poll() is None:
                p.terminate()
        for p in procs:
            try:
                p.wait(20)
            except subprocess.TimeoutExpired:
                p.kill()
        log.close()


if __name__ == "__main__":
    sys.exit(main())
