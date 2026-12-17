# Arranque y cierre de procesos de prueba: solo se cierran los procesos que este módulo inició.
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

from nodes.python.transport import TcpClient, TransportError

ROOT = Path(__file__).resolve().parents[2]
LOG_DIR = ROOT / "build" / "test-logs" / "integration"
EXE = ".exe" if os.name == "nt" else ""
_started = []


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def java_bin():
    java = shutil.which("java")
    return java if java and (ROOT / "build" / "java" / "Node.class").exists() else None


def go_bin():
    # En Windows Go suele quedar fuera del PATH de la sesión; probamos la ruta del instalador.
    found = shutil.which("go")
    if found is None and os.name == "nt" and os.path.exists(r"C:\Program Files\Go\bin\go.exe"):
        found = r"C:\Program Files\Go\bin\go.exe"
    return found


_go_built = {}


def go_build(pkg, name, flags=()):
    # Compila una vez a build/go para no pagar 'go run' en cada caso; None si Go no está instalado.
    go = go_bin()
    if go is None:
        return None
    if name not in _go_built:
        out = ROOT / "build" / "go" / (name + EXE)
        env = dict(os.environ)
        env.setdefault("GOCACHE", str(ROOT / "build" / "go-cache"))
        subprocess.run([go, "build", *flags, "-o", str(out), pkg], cwd=ROOT, env=env, check=True, timeout=600)
        _go_built[name] = str(out)
    return _go_built[name]


def spawn(log_name, cmd):
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log = open(LOG_DIR / (log_name + ".log"), "wb")
    try:
        proc = subprocess.Popen(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    except OSError:
        log.close()
        raise
    proc._sentinel_log = log
    _started.append(proc)
    return proc


def stop(proc):
    if proc not in _started:
        raise ValueError("solo se detienen procesos iniciados por las pruebas")
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(10)
    proc._sentinel_log.close()
    _started.remove(proc)


def stop_all():
    for proc in list(_started):
        stop(proc)


def server_cmd(lang, port, node_id, extra=()):
    if lang == "python":
        return [sys.executable, "nodes/python/node.py", "--host", "127.0.0.1", "--port", str(port), "--id", node_id, *extra]
    if lang == "java":
        java = java_bin()
        return None if java is None else [java, "-cp", "build/java", "Node", "127.0.0.1", str(port), "--id", node_id, *extra]
    exe = go_build("./nodes/go", "node")
    return None if exe is None else [exe, "-host", "127.0.0.1", "-port", str(port), "-id", node_id, *extra]


def client_cmd(lang, target, command="interop-check", sid=None):
    sid = sid or "cli-" + lang
    if lang == "python":
        return [sys.executable, "-m", "nodes.python.client", target, command, "--sid", sid]
    if lang == "java":
        java = java_bin()
        return None if java is None else [java, "-cp", "build/java", "Client", "--sid", sid, target, command]
    exe = go_build("./nodes/go/cmd/client", "client")
    return None if exe is None else [exe, "-target", target, "-sid", sid, command]


def wait_ready(proc, port, timeout=30.0, log_name=""):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("el proceso terminó con código %s; ver %s" % (proc.returncode, LOG_DIR / (log_name + ".log")))
        try:
            with TcpClient("127.0.0.1", port, connect_timeout=0.5, read_timeout=1.0, attempts=1) as c:
                if c.ping() == "PONG":
                    return
        except TransportError:
            time.sleep(0.1)
    raise RuntimeError("el nodo no respondió PING en %.0f s" % timeout)


def start_server(lang, log_name, node_id, extra=()):
    port = free_port()
    cmd = server_cmd(lang, port, node_id, extra)
    if cmd is None:
        return None, port
    proc = spawn(log_name, cmd)
    wait_ready(proc, port, 30.0, log_name)
    return proc, port


def missing_reason(lang):
    if lang == "java" and java_bin() is None:
        return "Java o build/java no disponibles (ejecutar nodes/java/build.ps1 o build.sh)"
    if lang == "go" and go_bin() is None:
        return "Go no está instalado en esta máquina"
    return None
