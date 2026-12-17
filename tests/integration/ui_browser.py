# Ayuda de pruebas del dashboard con un navegador headless ya instalado (Edge o Chrome), sin instalar nada.
# Añade a un servidor de prueba una página que carga el dashboard en iframes de varios anchos y mide desbordes.
# Solo para pruebas: relaja X-Frame-Options a SAMEORIGIN en ese proceso; el servidor normal no cambia.
import json
import os
import re
import shutil
import subprocess
import tempfile
import unittest

WIDTHS = (360, 390, 768, 1280, 1920)
UNAVAILABLE = {}

HARNESS_HTML = b"""<!DOCTYPE html><html lang="es"><head><meta charset="utf-8"><title>PENDIENTE</title></head>
<body><pre id="result">pendiente</pre><div id="frames"></div><script src="/__check/responsive.js"></script></body></html>"""

HARNESS_JS = """
// Carga el dashboard en iframes de varios anchos y mide si la pagina desborda horizontalmente.
const widths = %s;
const box = document.getElementById("frames");
const frames = widths.map((w) => {
  const f = document.createElement("iframe");
  f.width = String(w); f.height = "900"; f.src = "/";
  f.style.border = "1px solid #888"; f.style.display = "block";
  box.append(f);
  return f;
});
setTimeout(() => {
  const out = frames.map((f, i) => {
    const d = f.contentDocument;
    const root = d.documentElement;
    // Recorremos cada seccion: ninguna puede desbordar, no solo la inicial.
    const views = Array.from(d.querySelectorAll("nav [data-view]")).filter((b) => !b.hidden);
    const bad = []; let wrapScroll = null, minButton = null;
    for (const v of views) {
      v.click();
      if (root.scrollWidth > root.clientWidth) bad.push(v.dataset.view);
      if (v.dataset.view === "history") { const t = d.querySelector(".table-wrap"); wrapScroll = t.scrollWidth > t.clientWidth; }
      if (v.dataset.view === "laboratory") {
        const hs = Array.from(d.querySelectorAll("#demo button")).map((b) => b.getBoundingClientRect().height);
        minButton = hs.length ? Math.min(...hs) : null;
      }
    }
    const rows = d.querySelectorAll("#events tbody tr").length;
    const cards = d.querySelectorAll(".node").length;
    return { width: widths[i], client: root.clientWidth, scroll: root.scrollWidth, overflow: bad.length > 0, bad, views: views.length,
             cards, rows, tableScrolls: wrapScroll,
             minButton,
             maxInflight: Number(d.body.dataset.maxInflight || "0") };
  });
  document.getElementById("result").textContent = JSON.stringify(out);
  document.title = "LISTO";
}, %d);
"""


def find_browser():
    # Edge o Chrome instalados en las rutas habituales de Windows o Linux.
    for cand in (r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
                 r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
                 r"C:\Program Files\Google\Chrome\Application\chrome.exe",
                 shutil.which("microsoft-edge") or "", shutil.which("google-chrome") or "",
                 shutil.which("chromium") or "", shutil.which("chromium-browser") or ""):
        if cand and os.path.isfile(cand):
            return cand
    return None


def install_harness(server_module, app, wait_ms=6000):
    # Devuelve una función que deja el módulo y el servidor como estaban.
    saved = (server_module.FRAME_OPTIONS, server_module.CSP)
    server_module.FRAME_OPTIONS = "SAMEORIGIN"
    server_module.CSP = server_module.CSP.replace("frame-ancestors 'none'", "frame-ancestors 'self'")
    app.static["/__check/responsive.html"] = (HARNESS_HTML, "text/html; charset=utf-8")
    app.static["/__check/responsive.js"] = ((HARNESS_JS % (json.dumps(list(WIDTHS)), wait_ms)).encode("utf-8"),
                                            "text/javascript; charset=utf-8")

    def restore():
        server_module.FRAME_OPTIONS, server_module.CSP = saved
        app.static.pop("/__check/responsive.html", None)
        app.static.pop("/__check/responsive.js", None)
    return restore


def run_headless(browser, url, budget_ms=20000, screenshot=None, window=(1920, 1200), timeout=90):
    # Ejecuta el navegador headless con un perfil temporal propio y devuelve el DOM final.
    if browser in UNAVAILABLE:
        raise unittest.SkipTest(UNAVAILABLE[browser])
    prof = tempfile.mkdtemp(prefix="sentinel-edge-")
    try:
        args = [browser, "--headless=new", "--disable-gpu", "--no-first-run", "--no-default-browser-check",
                "--user-data-dir=" + prof, "--window-size=%d,%d" % window, "--virtual-time-budget=%d" % budget_ms]
        args += ["--screenshot=" + screenshot] if screenshot else ["--dump-dom"]
        r = subprocess.run(args + [url], capture_output=True, timeout=timeout)
        if not r.stdout and r.returncode != 0:
            # Solo marcamos PENDING si tampoco puede abrir una pagina vacia.
            probe = subprocess.run(args + ["about:blank"], capture_output=True, timeout=timeout)
            if not probe.stdout and probe.returncode != 0:
                reason = "navegador no operativo incluso en about:blank; exit=%s: %s" % (
                    probe.returncode, probe.stderr.decode("utf-8", "replace")[:180])
                UNAVAILABLE[browser] = reason
                raise unittest.SkipTest(reason)
            raise AssertionError("el navegador fallo al abrir el dashboard: " + r.stderr.decode("utf-8", "replace")[-400:])
        return r.stdout.decode("utf-8", "replace")
    finally:
        shutil.rmtree(prof, ignore_errors=True)


def responsive_results(browser, base_url):
    dom = run_headless(browser, base_url + "/__check/responsive.html")
    m = re.search(r'<pre id="result">(.*?)</pre>', dom, re.S)
    if not m or m.group(1).strip() == "pendiente":
        return None
    return json.loads(m.group(1).replace("&quot;", '"').replace("&amp;", "&"))
