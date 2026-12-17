# ai/vision — Módulo de visión (Integrante 1)

Adquisición concurrente de mínimo tres cámaras (IP/RTSP, webcam, video local o simuladas),
reconocimiento con modelo versionado y generación de eventos con fotografía, ID,
fecha, hora y cámara. Los eventos se guardan localmente en `data/events/events.jsonl`.
La integración con el consenso todavía no existe: hoy `sender.py` solo envía un
mensaje `ECHO` de prueba por TCP a un nodo y no envía eventos.

> Restricciones: solo OpenCV/NumPy y sockets TCP nativos. No se suben biometría ni
> pesos al repositorio (`data/` está en `.gitignore`).

## Estructura

| Archivo | Responsabilidad |
|---|---|
| `camera.py` | Fuente de cámara (RTSP, índice, video o `sim:<seed>`). |
| `recognizer.py` | Carga modelo versionado y predice ID + confianza. |
| `events.py` | Estructura y persistencia de eventos (`data/events/events.jsonl`). |
| `processor.py` | Procesamiento concurrente de N cámaras con `ThreadPoolExecutor`. |
| `sender.py` | Adaptador TCP nativo (framing 4 bytes + UTF-8). |
| `cli.py` | Interfaz de línea de comandos. |

## Comandos

```powershell
# Procesar 3 cámaras simuladas
py -m ai.vision.cli run --version <version> --duration 3 --fps 5

# Ver eventos generados
py -m ai.vision.cli list-events

# Enviar un ECHO de prueba a un nodo (no envía eventos ni pasa por consenso)
py -m ai.vision.cli send-test --host 127.0.0.1 --port 9101 --msg "ECHO hola-vision"