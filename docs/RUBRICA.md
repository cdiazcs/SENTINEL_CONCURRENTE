# Matriz de cumplimiento — Final CC4P1 2026-II
Fuente: Final262_cc4P1-v07, páginas 1–6. No presenta puntuación detallada. Estado revisado el 2026-12-17 sobre la rama `dev` (base f77f2b2 + cambios de la Fase I de integración sin commit): solo se marca como implementado lo que existe en el código; "verificado" indica que se ejecutó (Windows y, donde se indica, WSL Ubuntu). Detalle de la Fase I: `docs/integration/FASE-I-INTEROPERABILIDAD.md`.

| Requisito | Evidencia prevista | Responsable | Estado actual |
|---|---|---|---|
| Modelo entrenado, pesos persistentes y accesibles | registro de versiones y prueba de recarga | I1 | Parcial: versiones con id único, publicación atómica, SHA-256 verificado al cargar y versiones incompletas ocultas (`ai/training/model_store.py`; 16 escrituras concurrentes probadas con artefactos sintéticos); falta entrenar con datos reales autorizados y replicar los pesos |
| Entrenamiento secuencial y distribuido | tiempos y workers en máquinas distintas | I1 | Parcial: secuencial y paralelo local multiproceso (`ProcessPoolExecutor`) verificados; no hay workers en máquinas distintas |
| Incorporar nuevas personas y evaluar n | prueba autorizada, conteo y métricas | I1 | Parcial: registro, autorización y revocación con escritura JSON atómica (`ai/training/participants.py`); el dataset solo carga participantes autorizados (probado con participantes ficticios); sin evaluación de n ni métricas |
| Mínimo tres cámaras IP y procesamiento simultáneo | demo física y FPS | I1 | Parcial: tres fuentes concurrentes con hilos en `ai/vision/processor.py`, verificado solo con cámaras simuladas; sin prueba con cámaras IP |
| Foto, fecha, hora, cámara y registro continuo | cliente desktop/web y móvil | I1/I3 | Parcial: eventos con `eid` estable, hora UTC (`ts_ms`, `ts_utc` con Z) y evidencia direccionada por SHA-256 en almacenamiento local (`ai/vision/events.py`); sin replicación ni cliente |
| Raft explícito p.2 | caída y recuperación | I2 | Pendiente: solo README |
| CFT + BFT + DAG p.1 | Multi-Paxos, PBFT, Hashgraph | I2/I3/I1 | Decisión: cuatro algoritmos (Raft, Multi-Paxos, PBFT, Hashgraph). Multi-Paxos pendiente. PBFT parcial: modelo en un solo proceso, sin red (`consensus/pbft/pbft.go`). Hashgraph parcial: DAG y gossip TCP, pero el orden total no coincide entre nodos |
| Consumo del modelo y eventos con consenso | integración de versiones y registros confirmados | Todos | Pendiente: visión ya puede convertir y enviar eventos (`python -m ai.vision.cli submit-events`), pero los nodos de los tres lenguajes responden `NOT_IMPLEMENTED` (nunca `ACK_COMMITTED`) hasta que exista consenso |
| Tres lenguajes, tercero en otro nodo | Python, Java, Go | Todos | Cumplido en una sola máquina: Python, Java y Go interoperan con v0.1 y v0.2 (matriz 3x3 con procesos reales en Windows, 9/9 celdas PASS; `go test -race` OK). Falta repetirlo con cada lenguaje en otra laptop (Fase XIII) |
| Dos SO y lenguajes en ambos | matriz Windows/Ubuntu | Todos | Parcial: Java (suite completa) y Python (nodos, protocolo, pruebas cruzadas) probados en Windows y WSL Ubuntu; Go verificado solo en Windows; en WSL faltan Go y numpy/opencv (pruebas de IA en skip) |
| Solo sockets nativos, hilos, sin frameworks de comunicación | revisión de código | Todos | Cumplido en el código actual (sockets nativos en los tres lenguajes) |
| LAN y Wi-Fi, sin Internet, sin contenedor obligatorio | ensayo offline | Todos | Pendiente: sin prueba entre equipos; existe la configuración común de 3 y 4 nodos (`config/*.example.conf`) leída igual por Python, Java y Go (verificado) |
| Iniciar servidores/workers antes de clientes | script y demo | Todos | Pendiente |
| Ingreso individual de registros y monitor de workers | demo cliente | I3 | Pendiente |
| 1k, 10k, 100k, 1M transacciones (ejemplos); detener si >10 min | CSV y gráficas | I3 | Pendiente |
| Continuidad ante fallo | pruebas por protocolo | Todos | Parcial: solo a nivel de transporte Java y en el modelo PBFT; ningún log replicado todavía |
| Arquitectura y diagramas de protocolo | docs | Todos | Parcial: diagramas de transporte y protocolo v0.2 en `docs/cristian/`; falta la arquitectura integrada |
| Informe PDF, presentación PDF, código fuente, video vertical ~1 min | entrega Univirtual | Todos | Pendiente |

Ambigüedades a confirmar: aceptación de librerías IA/captura IP y cómo se aplica restricción sockets a cliente web/cámara; aceptación de celular como cámara IP; cómo entregar pesos necesarios si solo se solicitan fuentes en ZIP. No asumir que una VM equivale a equipo físico independiente para pruebas de fallo físico.
