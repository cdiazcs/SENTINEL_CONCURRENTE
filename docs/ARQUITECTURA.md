# Arquitectura objetivo (implementada solo en parte; ver "Estado actual")
```mermaid
flowchart TD
 T[Coordinador entrenamiento Python] --> W[Workers entrenamiento]
 W --> M[Modelo versionado]
 M --> V[Servidores testeo]
 C[3 cámaras IP] --> V
 V --> Q[Adaptador consenso TCP]
 Q --> R[Modo Raft o Multi-Paxos o PBFT o Hashgraph]
 R --> S[Estado replicado y persistencia]
 S --> D[Cliente vigilante web o escritorio y móvil]
```
Una configuración experimental por algoritmo, no cuatro algoritmos votando simultáneamente. Mismo contrato de aplicación, cargas y criterios de medición. Modelo y evidencias deben sobrevivir fallos según diseño documentado; un hash por sí solo no replica datos.

## Estado actual (2026-12-17, rama dev)
El diagrama anterior es el objetivo. Estado de cada bloque en el código:

| Bloque del diagrama | Estado | Dónde |
|---|---|---|
| Coordinador y workers de entrenamiento | Parcial: secuencial y paralelo local multiproceso en una sola máquina; sin workers remotos | `ai/training/` |
| Modelo versionado | Implementado: guardado, listado y recarga por versión (verificado con dataset sintético) | `ai/training/model_store.py` |
| 3 cámaras y servidores de testeo | Parcial: tres fuentes concurrentes con hilos; probado solo con cámaras simuladas | `ai/vision/` |
| Adaptador de consenso TCP | Pendiente: visión guarda eventos en JSONL local y solo envía un `ECHO` de prueba. El nodo Java ya entiende el protocolo v0.2 (borrador) y valida `SUBMIT_EVENT`, pero responde `NOT_IMPLEMENTED` | `ai/vision/sender.py`, `nodes/java/src/sentinel/protocol/v2/`, `common/PROTOCOL-V02-DRAFT.md` |
| Raft | Pendiente | `consensus/raft/` |
| Multi-Paxos | Pendiente | `consensus/multipaxos/` |
| PBFT | Parcial: modelo en un solo proceso (fases, HMAC, cambio de vista entre peticiones), sin transporte entre nodos | `consensus/pbft/` |
| Hashgraph | Parcial: DAG, gossip TCP entre nodos y votación virtual simplificada; el orden causal es correcto en cada nodo, pero el orden total aún no coincide entre nodos | `consensus/hashgraph/` |
| Estado replicado y persistencia | Pendiente | `storage/` |
| Cliente vigilante | Pendiente | `client/` |

Transporte: los nodos Python, Java y Go escuchan en 9101/9102/9103 con el protocolo v0.1 (PING/ECHO). El nodo Java está modularizado, con servidor y cliente concurrentes y el protocolo v0.2 en borrador. La única comunicación nodo a nodo que existe hoy es el gossip de Hashgraph, en otros puertos y con mensajes JSON propios.

## Benchmarks
Usar 4 nodos como configuración común inicial, 7 opcional. 3 repeticiones por carga, mismo hardware/condiciones/payload/durabilidad; medir throughput, p50/p95/p99, completadas, fallidas, duplicadas, CPU/memoria, tiempo de recuperación. Límite 600 s por corrida; indicar censura y completadas. Separar benchmark sintético de prueba multicámara. Guardar CSV sin datos biométricos. No inventar resultados.
