# Matriz de cumplimiento — Final CC4P1 2026-II
Fuente: Final262_cc4P1-v07, páginas 1–6. No presenta puntuación detallada. Estado revisado el 2026-12-17 sobre la rama `dev` (commit 7c3bf78): solo se marca como implementado lo que existe en el código; "verificado" indica que se ejecutó en Windows.

| Requisito | Evidencia prevista | Responsable | Estado actual |
|---|---|---|---|
| Modelo entrenado, pesos persistentes y accesibles | registro de versiones y prueba de recarga | I1 | Parcial: guardado, listado y recarga en `ai/training/model_store.py`, verificado con dataset sintético; falta entrenar con datos reales autorizados |
| Entrenamiento secuencial y distribuido | tiempos y workers en máquinas distintas | I1 | Parcial: secuencial y paralelo local multiproceso (`ProcessPoolExecutor`) verificados; no hay workers en máquinas distintas |
| Incorporar nuevas personas y evaluar n | prueba autorizada, conteo y métricas | I1 | Parcial: registro y autorización en `ai/training/participants.py`; sin evaluación de n ni métricas |
| Mínimo tres cámaras IP y procesamiento simultáneo | demo física y FPS | I1 | Parcial: tres fuentes concurrentes con hilos en `ai/vision/processor.py`, verificado solo con cámaras simuladas; sin prueba con cámaras IP |
| Foto, fecha, hora, cámara y registro continuo | cliente desktop/web y móvil | I1/I3 | Parcial: los eventos se guardan en un JSONL local; no hay cliente |
| Raft explícito p.2 | caída y recuperación | I2 | Pendiente: solo README |
| CFT + BFT + DAG p.1 | Multi-Paxos, PBFT, Hashgraph | I2/I3/I1 | Multi-Paxos pendiente. PBFT parcial: modelo en un solo proceso, sin red (`consensus/pbft/pbft.go`). Hashgraph parcial: DAG y gossip TCP, pero el orden total no coincide entre nodos |
| Consumo del modelo y eventos con consenso | integración de versiones y registros confirmados | Todos | Pendiente: visión no envía eventos; el nodo Java valida `SUBMIT_EVENT` y responde `NOT_IMPLEMENTED` |
| Tres lenguajes, tercero en otro nodo | Python, Java, Go | Todos | Parcial: Python y Java interoperan por TCP (verificado); el nodo Go solo responde PING/ECHO y no se ha probado aquí (Go no instalado) |
| Dos SO y lenguajes en ambos | matriz Windows/Ubuntu | Todos | Parcial: Java probado en Windows y WSL; Python y Go sin matriz |
| Solo sockets nativos, hilos, sin frameworks de comunicación | revisión de código | Todos | Cumplido en el código actual (sockets nativos en los tres lenguajes) |
| LAN y Wi-Fi, sin Internet, sin contenedor obligatorio | ensayo offline | Todos | Pendiente: sin prueba entre equipos |
| Iniciar servidores/workers antes de clientes | script y demo | Todos | Pendiente |
| Ingreso individual de registros y monitor de workers | demo cliente | I3 | Pendiente |
| 1k, 10k, 100k, 1M transacciones (ejemplos); detener si >10 min | CSV y gráficas | I3 | Pendiente |
| Continuidad ante fallo | pruebas por protocolo | Todos | Parcial: solo a nivel de transporte Java y en el modelo PBFT; ningún log replicado todavía |
| Arquitectura y diagramas de protocolo | docs | Todos | Parcial: diagramas de transporte y protocolo v0.2 en `docs/cristian/`; falta la arquitectura integrada |
| Informe PDF, presentación PDF, código fuente, video vertical ~1 min | entrega Univirtual | Todos | Pendiente |

Ambigüedades a confirmar: Raft adicional a tres algoritmos (plan conservador: cuatro); aceptación de librerías IA/captura IP y cómo se aplica restricción sockets a cliente web/cámara; aceptación de celular como cámara IP; cómo entregar pesos necesarios si solo se solicitan fuentes en ZIP. No asumir que una VM equivale a equipo físico independiente para pruebas de fallo físico.
