# consensus/hashgraph — Hashgraph DAG (Integrante 1)

Implementación real (no simulada) de un **DAG tipo Hashgraph** sobre sockets TCP nativos para SENTINEL-D.

## Qué incluye

- Eventos con `self_parent`, `other_parent`, `timestamp`, `payload`, `round` e `id` generado mediante SHA-256.
- DAG con relaciones de ancestros (*see*) y *strongly see*, basadas en la supermayoría de creadores.
- Gossip entre nodos mediante TCP nativo, utilizando framing de 4 bytes big-endian + UTF-8 (`PING`, `SYNC`, `EVENTS`).
- Creación automática de eventos de fusión (`other_parent`) al recibir eventos nuevos.
- Votación virtual determinista para identificar *famous witnesses* y producir un **orden total** que respeta la causalidad.
- Verificación de causalidad del orden mediante `verify_order` y tolerancia a la caída de nodos.

## Estructura

| Archivo | Responsabilidad |
|---|---|
| `event.py` | Canonicalización y generación del hash SHA-256 del evento. |
| `dag.py` | Almacenamiento del DAG, gestión de padres, rondas y witnesses. |
| `gossip.py` | Implementación del servidor y cliente TCP nativo para gossip. |
| `virtual_vote.py` | Implementación de `sees`, `strongly_sees`, fama y orden total topológico. |
| `node.py` | Implementación del nodo Hashgraph (DAG + gossip + votación). |
| `cli.py` | Ejecución del nodo y generación de eventos de prueba. |

## Ejecución de prueba (3 nodos en 3 terminales)

Puertos: desde la Fase I de integración Hashgraph usa 9501-9504 (antes 9201-9203, que pasan a Raft). Solo cambian los comandos: el puerto se pasa con `--port` y el código no se modificó. La evidencia de abajo se obtuvo con los puertos anteriores.

Ejecutar cada comando en una terminal independiente:

**Terminal 1 — Nodo n1**
```powershell
py -m consensus.hashgraph.cli run --id n1 --port 9501 --peers 127.0.0.1:9502,127.0.0.1:9503 --gossip-interval 1 --demo-events 3 --duration 12
```

**Terminal 2 — Nodo n2**
```powershell
py -m consensus.hashgraph.cli run --id n2 --port 9502 --peers 127.0.0.1:9501,127.0.0.1:9503 --gossip-interval 1 --demo-events 3 --duration 12
```

**Terminal 3 — Nodo n3**
```powershell
py -m consensus.hashgraph.cli run --id n3 --port 9503 --peers 127.0.0.1:9501,127.0.0.1:9502 --gossip-interval 1 --demo-events 3 --duration 12
```

## Evidencia de prueba (3 nodos, 12 segundos, gossip cada 1 segundo)

| Nodo | Eventos | Rondas | Famous witnesses | `causal_ok` |
|---|---:|---|---:|---|
| n1 | 98 | 0–19 | 17 | `true` |
| n2 | 97 | 0–19 | 17 | `true` |
| n3 | 100 | 0–18 | 18 | `true` |

### Resultados observados

- El orden causal es correcto en cada nodo (`causal_ok: true`), pero el orden total todavía no coincide entre nodos: en una prueba posterior con 3 nodos locales durante 12 segundos, de 115 eventos comunes solo los 9 primeros aparecieron en la misma posición en los tres nodos. Por tanto, aún no hay acuerdo de orden entre réplicas; se corregirá en la Fase 1B.
- Se comprobó tolerancia a fallos: al detenerse los nodos n1 y n2, el nodo n3 capturó el error `WinError 10061` sin detenerse y finalizó su ordenamiento con `causal_ok: true`.

## Limitaciones y notas técnicas

- La votación virtual implementada es una versión determinista y simplificada del mecanismo de *famous witnesses* y del ordenamiento por rondas. No pretende ser una implementación completa del protocolo Swirlds/Hedera.
- No se simula el consenso: los cálculos de `see`, `strongly see` y fama se realizan sobre el DAG efectivamente recibido mediante gossip.
- El campo `payload` permite transportar eventos de reconocimiento con información como:
  - `participant_id`
  - `camera_id`
  - `timestamp`
  - `photo_path`
  - `confidence`

## Pendientes y siguientes pasos

- Integrar el envío de eventos del módulo `ai/vision` al DAG mediante un adaptador TCP.
- Realizar pruebas de fallos bizantinos y particiones de red, según lo acordado con el profesor.
- Documentar los diagramas del protocolo y los flujos de comunicación para el informe final.
