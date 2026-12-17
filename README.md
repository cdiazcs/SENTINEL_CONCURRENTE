# SENTINEL-D

**Examen Final CC4P1 — Programación Concurrente y Distribuida**  
Universidad Nacional de Ingeniería — 2026-II  
Equipo de 3 integrantes

Este README es el documento central del proyecto. Los demás archivos de `docs/` son históricos y no se actualizan.

## 1. Descripción del proyecto

SENTINEL-D es un sistema distribuido de reconocimiento facial multicámara. Entrena modelos de IA de forma secuencial y paralela distribuida, y usa algoritmos de consenso para que los registros de detección sean consistentes y tolerantes a fallos.

Cada lenguaje tiene un papel:

- **Python:** inteligencia artificial y consenso Hashgraph.
- **Java:** comunicación distribuida, persistencia, Raft y Multi-Paxos.
- **Go:** consenso PBFT, clientes y evaluación de rendimiento.

## 2. Objetivos

Metas del equipo para aspirar a 20/20:

- Tres lenguajes interoperables.
- Dos sistemas operativos.
- Mínimo tres cámaras IP.
- Entrenamiento con 30 o más participantes voluntarios, según disponibilidad.
- Entrenamiento secuencial y paralelo distribuido.
- Cuatro algoritmos de consenso: Raft, Multi-Paxos, PBFT y Hashgraph.
- Persistencia de modelos, registros e imágenes.
- Tolerancia a fallos demostrada en vivo.
- Cliente vigilante web y móvil.
- Evaluación experimental con cargas crecientes.
- Funcionamiento completamente local mediante LAN y Wi-Fi.

La cantidad de participantes y las pruebas adicionales son metas propias. Primero se cumplen los requisitos obligatorios del examen.

## 3. Integrantes y responsabilidades

| Integrante | Lenguaje | Responsabilidades | Carpetas |
|---|---|---|---|
| 1 | Python | Registro de participantes autorizados, dataset, entrenamiento secuencial y distribuido, versiones de modelos, tres cámaras IP, eventos de reconocimiento, Hashgraph | `nodes/python/`, `ai/training/`, `ai/vision/`, `consensus/hashgraph/` |
| 2 — Cristian | Java | Protocolo TCP común, interoperabilidad, concurrencia, Raft, Multi-Paxos, replicación, persistencia, recuperación, deduplicación, integración general y diagramas | `common/`, `nodes/java/`, `consensus/raft/`, `consensus/multipaxos/`, `storage/`, `tests/` |
| 3 | Go | Nodo Go, PBFT (Pre-Prepare, Prepare, Commit) y fallos bizantinos, cliente vigilante web y móvil, generador de carga, benchmarks de 1 000 a 1 000 000 de transacciones con un límite de 10 minutos | `nodes/go/`, `consensus/pbft/`, `client/`, `benchmark/` |

Desde la integración, Cristian coordina el sistema completo en los tres lenguajes.

**Ramas Git.** `main` es la versión estable y `dev` es la rama de integración. Las ramas de cada funcionalidad son:

- **Integrante 1:** `feature/python-training`, `feature/python-vision` y `feature/hashgraph`.
- **Integrante 2:** `feature/java-transport`, `feature/raft` y `feature/multipaxos`.
- **Integrante 3:** `feature/go-pbft`, `feature/dashboard` y `feature/benchmark`.
- **Todo el equipo:** `feature/integration` y `docs/final`.

Todo se integra en `dev` mediante Pull Requests. Para empezar: `git clone URL_DEL_REPOSITORIO`, luego `git switch dev`, y `git switch -c <rama>` (o `git switch <rama>` si la rama ya existe).

## 4. Arquitectura general

```mermaid
flowchart LR
    subgraph Clientes
        CLI["CLI Python / Java / Go"]
        VIS["ai/vision (cámaras)"]
        WEB["Dashboard web<br/>client/server.py (HTTP)"]
    end
    subgraph Nodo["Nodo (uno por laptop)"]
        TCP["Servidor TCP<br/>v0.1 + v0.2"]
        APP["ApplicationHandler"]
        CS["ConsensusService<br/>(Standalone o RaftService)"]
        RAFT["RaftNode<br/>RPC RAFT/1 (puerto app + 1000)"]
        WAL[("WAL + metadatos<br/>data_dir/")]
        SM["Máquina de estado<br/>determinista"]
        OBJ[("Evidencias<br/>SHA-256")]
    end
    NAV["Navegador / teléfono"] -->|"HTTP + JSON (fetch)"| WEB
    CLI & VIS & WEB -->|"SENTINEL/0.2 por TCP"| TCP --> APP --> CS
    CS --> RAFT -->|"anexa y confirma por mayoría"| WAL
    RAFT <-->|"RequestVote / AppendEntries (TCP)"| PEERS["Otros nodos Raft"]
    WAL -->|"solo entradas confirmadas"| SM
    CS -.-> OBJ
```

| Bloque | Estado real |
|---|---|
| Transporte TCP y protocolo v0.2 en Python, Java y Go | Implementado y probado entre procesos reales (matriz 3x3) |
| WAL, metadatos, recuperación, máquina de estado y evidencias (Java) | Implementado y probado localmente (Fase II) |
| `ConsensusService` | `StandaloneService` (nodos base, no confirma nada), `RaftService` (Fase III) y `MultiPaxosService` (Fase IV) |
| Raft (Java, membresía fija) | Implementado y probado con 3 procesos reales en una laptop (Windows y WSL). Falta probarlo entre laptops |
| Multi-Paxos (Java, membresía fija) | Implementado y probado con 3 procesos reales en una laptop (Windows). Falta WSL y entre laptops |
| PBFT (Go, 4 réplicas, f = 1) | Implementado y probado con 4 procesos reales en una laptop (Windows), con firmas Ed25519 y fallos bizantinos de laboratorio. Falta Ubuntu (Go no instalado en WSL) y entre laptops |
| Hashgraph corregido | Pendiente (Fase VI) |
| Dashboard web responsive (Fase IX-A, multialgoritmo en IV/V) | Implementado: lee clústeres Raft, Multi-Paxos y PBFT reales por SENTINEL/0.2. Falta prueba en teléfono físico y entre laptops |
| Entrenamiento distribuido, cámaras IP, aplicación móvil nativa y benchmarks comparativos | Pendientes (fases VII, VIII, IX y XII) |

## 5. Tecnologías utilizadas

- **Lenguajes:** Python 3.12 (IA y nodo Python), Java con `javac --release 21` (JDK 21 o posterior) y Go 1.23 o posterior. En Go solo se usa la biblioteca estándar.
- **Comunicación:** solo sockets TCP nativos; ni gRPC, ni WebSocket, ni Socket.IO, ni RabbitMQ, ni frameworks de comunicación.
- **Concurrencia:**
  - Java: pools de hilos, `ReentrantReadWriteLock` y atómicos.
  - Python: `ThreadPoolExecutor` y locks.
  - Go: goroutines, semáforos con canales y `sync/atomic`.
- **Persistencia:** `FileChannel` con `force`, CRC32C (`java.util.zip.CRC32C`), rename atómico y SHA-256.
- **IA:** numpy 1.26.4 y opencv-python 4.10.0.84 (`requirements.txt`).
- **Despliegue:** sin Docker y sin Internet.

## 6. Estructura del repositorio

| Ruta | Contenido |
|---|---|
| `common/` | Protocolo v0.1 (`PROTOCOL.md`), borrador v0.2 (`PROTOCOL-V02-DRAFT.md`) y test vectors con su oráculo |
| `config/` | Configuración de despliegue común (`*.example.conf`) |
| `nodes/python/` | Nodo, codec v0.2, transporte, cliente y configuración en Python |
| `nodes/java/src/sentinel/` | `transport`, `protocol/v2`, `event`, `config`, `node`, `consensus` (incluye `consensus/raft`), `storage` y `statemachine` |
| `nodes/java/test/sentinel/` | Suite Java propia (sin dependencias), con el harness y el benchmark de almacenamiento |
| `nodes/go/` | Nodo Go: `protocol`, `transport`, `app`, `client`, `config` y `cmd` |
| `ai/training/`, `ai/vision/` | Entrenamiento y visión |
| `consensus/` | `pbft/` (Go, modelo de un solo proceso) y `hashgraph/` (Python, parcial) |
| `client/` | Cliente de clúster (`cluster_client.py`), dashboard HTTP (`server.py`) y página (`static/`) |
| `tests/` | `smoke.py` original, pruebas Python (`tests/python`), cruzadas y del dashboard con Raft real (`tests/integration`) |
| `scripts/` | `check-env`, `verify-phase1`, `start-raft`, `verify-raft`, `start-dashboard` y `verify-dashboard` (PowerShell y Bash) |

Los directorios de ejecución (`data/`, `storage/data/`, `build/`, `.venv/`) están ignorados por Git. No se versionan fotos, modelos ni registros.

## 7. Requisitos de instalación

- Git.
- Python 3.12 (obligatorio para `ai/`). NumPy 2.2.6 no carga en Python 3.14 en Windows; las versiones fijadas sí tienen paquetes para 3.12 en Windows y Linux.
- JDK 21 o posterior.
- Go 1.23 o posterior. En Windows, `go test -race` además necesita gcc, por ejemplo el de MSYS2.

```powershell
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
```

En Ubuntu: `python3.12 -m venv .venv` y luego `.venv/bin/python -m pip install -r requirements.txt`. Los nodos de `nodes/python`, `tests/smoke.py` y `consensus/hashgraph` solo usan la biblioteca estándar.

## 8. Configuración del entorno Windows y Ubuntu

```powershell
powershell -ExecutionPolicy Bypass -File scripts/check-env.ps1 -Config config/local.example.conf
```

En Ubuntu: `sh scripts/check-env.sh config/local.example.conf`.

El script revisa:
- Versiones mínimas, módulos de IA y `javac --release 21`.
- Go.
- Puertos del proyecto y la configuración local.

No instala nada ni toca el firewall. Windows es el entorno principal y Ubuntu el secundario. Hoy Ubuntu se prueba en WSL2 Ubuntu 26.04 con OpenJDK 21; ahí todavía faltan Go, numpy y opencv.

## 9. Protocolo de comunicación

- **Trama:** 4 bytes big-endian sin signo, seguidos de un cuerpo UTF-8 estricto de 1 a 65536 bytes. Una trama inválida cierra la conexión.
- **v0.1:** `PING` → `PONG`, y `ECHO <texto>` → el mismo texto.
- **v0.2 (borrador, `common/PROTOCOL-V02-DRAFT.md`):** el formato es `SENTINEL/0.2 type=… rid=… sid=… clave=valor…`, con percent-encoding canónico.
  - `rid` identifica una solicitud y se repite al reintentar una lectura.
  - `eid` identifica el evento y nunca cambia entre reintentos.
  - El hash de un evento es `SHA-256("SENTINEL-EVENT/1\n" + forma canónica)`.
- **Implementaciones:** Java, Python y Go cumplen los 148 test vectors. El protocolo sigue siendo un borrador hasta que el equipo lo acepte.
- **Sin consenso:**
  - `SUBMIT_EVENT` valida el evento y responde `ERROR code=NOT_IMPLEMENTED`. `GET_EVENTS` también responde `NOT_IMPLEMENTED`.
  - Ningún nodo emite `ACK_PENDING` ni `ACK_COMMITTED`.
  - En Java, `ACK_COMMITTED` solo puede salir de un `ConsensusService.Committed`, que exige una `CommitProof` de un algoritmo real (`algo != none`).
- **Cursor de `GET_EVENTS`** (definido en la Fase II):
  - `from` es exclusivo y cuenta solo eventos de usuario: se devuelven los eventos con `seq` en `(from, from+limit]`.
  - `next` es el `seq` del último evento entregado, o `from` si la página está vacía. Es el `from` de la página siguiente.
  - Las entradas internas (`NO_OP`) no cuentan.
  - `limit` está entre 1 y 100. La respuesta nunca supera 65536 bytes: si la página no cabe, se recorta y `next` apunta al último evento incluido.

## 10. Persistencia y máquina de estado (Fase II, Java)

Paquetes `sentinel.storage` y `sentinel.statemachine`. Cada nodo tiene su propio directorio; nunca hay un almacén compartido entre réplicas.

```
data_dir/LOCK                 bloqueo exclusivo (FileChannel.tryLock; el SO lo libera si el proceso muere)
data_dir/wal/wal.log          WAL binario de solo anexado
data_dir/wal/quarantine/      copia de colas no confirmadas descartadas por la recuperación
data_dir/metadata/state.meta  versión, id del nodo, commitIndex, lastApplied
data_dir/metadata/raft.meta   currentTerm y votedFor (solo Raft)
data_dir/objects/aa/<sha256>  evidencias por contenido (objects/tmp: escrituras en curso)
```

**Conceptos separados:**

| Concepto | Dónde vive |
|---|---|
| Evento de aplicación | `SyntheticEvent` canónico v0.2, identificado por `eid` |
| Solicitud de cliente | Mensaje v0.2 con `rid`. Se guarda en la entrada solo para detectar `rid` reutilizados |
| Entrada de almacenamiento | `LogEntry`: `index`, tipo (`EVENT`, `NO_OP`, `COMMAND`), `opId`, `rid`, `meta` y `payload` |
| Metadatos del consenso | `epoch` (término, ballot o vista), `meta` opaco por algoritmo, y `raft.meta` o `MultiPaxosAcceptorStore` |
| Confirmación | `NodeStorage.markCommitted(index)`. Solo la llama un algoritmo de consenso (o el harness de pruebas) |
| Aplicación | `EventStateMachine.applyCommitted()`, que aplica en orden hasta `commitIndex` y nunca más allá |
| Evidencia binaria | `EvidenceStore`, por SHA-256. El evento solo lleva el hash; los bytes nunca viajan en una trama de eventos |

**Formato del WAL (versión 1, big-endian):**

| Offset | Campo |
|---|---|
| 0 | magic `0x53574C31` ("SWL1") |
| 4 | u8 versión = 1 |
| 5 | u8 tipo |
| 6 | u16 reservado = 0 |
| 8 | u32 longitud del cuerpo B (29 a 1 MiB) |
| 12 | cuerpo: u64 index, u64 epoch, u16 + opId, u16 + rid, u32 + meta (≤ 64 KiB), u32 + payload (≤ 256 KiB) |
| 12 + B | u32 CRC32C de los bytes [4, 12 + B) |

**Invariantes garantizadas y probadas:**

1. Los índices son consecutivos desde 1, sin huecos ni repetidos, incluso con 8 hilos escribiendo (S-10, S-11).
2. `0 <= lastApplied <= commitIndex <= lastLogIndex`.
3. `commitIndex` nunca baja, y una entrada `<= commitIndex` nunca se trunca (S-15).
4. La máquina de estado solo aplica entradas confirmadas y en orden (SM-01, SM-02).
5. El mismo prefijo confirmado produce el mismo hash de estado en cualquier réplica y sistema operativo (SM-07, benchmark).
6. Si algo dañado cae dentro de lo confirmado, la apertura falla y no se modifica ningún archivo (S-08, M-03, M-04, M-08).

**Orden de persistencia de una confirmación y efecto de un corte en cada punto:**

| Paso | Operación | Si el proceso muere justo después |
|---|---|---|
| 1 | Anexar las entradas al WAL y `force` | Las entradas quedan pendientes y no se aplican (M-05) |
| 2 | Escribir `state.meta.tmp` y `force` | Se ignora el temporal y sigue valiendo el `commitIndex` anterior (M-08) |
| 3 | Rename atómico a `state.meta` | El `commitIndex` nuevo es válido |
| 4 | `force` del directorio (Linux; en Windows Java no lo permite) | Igual que el paso 3 |
| 5 | Aplicar a la máquina de estado y responder al cliente | Al reiniciar se vuelve a aplicar todo lo confirmado (M-06) |

La máquina de estado vive en memoria y se reconstruye desde el WAL al arrancar. `lastApplied` en disco solo es informativo.

Garantía real: sobrevive a la terminación abrupta del proceso, probada con procesos reales en Windows (`TerminateProcess`) y en Ubuntu (`SIGKILL`) (M-07). **No** se afirma tolerancia a cortes de energía: depende de la caché del disco y no se probó.

**Algoritmo de recuperación (`RecoveryManager`):**

1. Toma el `LOCK`. Si otro proceso lo tiene, falla con `LOCKED`.
2. Revisa los metadatos:
   - Sin metadatos y con WAL vacío: es un nodo nuevo y se escribe `commit=0`.
   - Sin metadatos y con WAL con datos: falla con `MISSING_METADATA`.
   - Metadatos dañados o de otro nodo: falla y conserva el archivo.
3. Recorre el WAL verificando magic, versión, longitud, CRC32C e índice esperado.
4. Si `commitIndex` es mayor que las entradas válidas, falla con `CORRUPTED_COMMITTED` sin tocar nada.
5. Si hay una cola incompleta (`TORN`) o dañada (`CORRUPT`), todos sus índices son mayores que `commitIndex`, porque el paso 4 descartó el otro caso. Entonces se copia completa a `wal/quarantine/` (por bloques de 1 MiB, sin límite de tamaño, verificando la longitud) y se trunca, y la recuperación verifica de nuevo el archivo.

**Política conservadora para Raft (Fase III, `RecoveryPolicy.CONSENSUS`):** una entrada por encima del `commitIndex` local pudo haber sido reconocida al líder y estar confirmada en el clúster, así que el `commitIndex` local no basta para borrarla.
- Solo se repara una cola `TORN`: el último registro quedó a medio escribir, por lo que nunca se respondió `success` por él (se persiste antes de responder).
- Una cola `CORRUPT` (CRC o cabecera inválidos en un registro completo) detiene el arranque con `CORRUPTED` y no toca ningún archivo. El nodo no vota, no lidera y no confirma hasta una revisión manual.
- Si falta `raft.meta` en un directorio ya usado, el arranque falla (`MISSING_METADATA`): no se supone `currentTerm = 0`, porque eso permitiría votar dos veces en un término.
- Un error de `force`, `truncate` o metadatos deja el nodo **no operativo** (`failure`): no confirma, no vota, no lidera, responde `ERR` a los RPC y rechaza escrituras. Solo vuelve tras reiniciar y pasar la recuperación (RS-03, RS-05, RF-34, M-09).

**Deduplicación (determinista, reconstruida solo con lo confirmado):**

| Caso | Resultado |
|---|---|
| Mismo `eid` y mismo hash | `DUPLICATE`: no se repite el evento y se devuelve la referencia al original (SM-04, SM-11) |
| Mismo `eid` con otro hash | `EID_CONFLICT`: gana siempre el primero confirmado (SM-05) |
| Distinto `eid` con mismo contenido | Son operaciones distintas: la identidad es el `eid` |
| `rid` ya usado para otro `eid` | `RID_CONFLICT`: no se aplica. El alcance es todo el log confirmado del clúster (SM-13). Desde la Fase III se revisa antes que el `eid`, así un duplicado que reutiliza el `rid` de otro evento también es conflicto (RS-07, RF-44, antes y después de reiniciar) |
| Reintento después de reiniciar | Se detecta igual, porque el índice se reconstruye del WAL confirmado |

**Concurrencia:**

| Componente | Mecanismo |
|---|---|
| `DurableLog` | `ReentrantReadWriteLock`: un escritor y lectores en paralelo |
| `NodeStorage` | Monitor para `commitIndex` y `lastApplied`, con lecturas `volatile` |
| `EventStateMachine` | `ReentrantReadWriteLock` y un lock de aplicador: solo un hilo ejecuta `applyCommitted` (RS-06) |
| `EvidenceStore` | Temporal único por escritura más rename. Dos escrituras del mismo contenido producen un solo objeto (B-06) |

**Qué cubre el hash de estado:** `h0 = SHA-256("SENTINEL-STATE/1")` y por cada entrada aplicada `h(i) = SHA-256(h(i-1) || "index RESULTADO opId hashEvento|- seq\n")`. Incluye índice, resultado de la deduplicación, `opId`, hash del evento y número de secuencia. **No** incluye `rid`, término, índices internos de deduplicación ni evidencias: dos réplicas con el mismo hash aplicaron la misma secuencia de resultados, no se afirma más.

**Defecto encontrado y corregido:** en Windows, el rename que reemplaza `state.meta` falló con `AccessDenied` durante el benchmark de 100 000 eventos, porque otro proceso tenía el archivo abierto un instante. Ahora `AtomicFile` reintenta el rename hasta 20 veces con espera creciente. Es seguro porque el temporal ya está completo. Si el bloqueo persiste, falla sin cambiar `commitIndex` (M-09).

**Integración prevista:**

| Algoritmo | Cómo usará esta capa |
|---|---|
| Raft (Fase III) | `epoch` = término. `raft.meta` se guarda antes de votar. `truncateSuffix` borra conflictos no confirmados. `markCommitted` se llama al tener mayoría. Un líder nuevo escribe `NO_OP` |
| Multi-Paxos (Fase IV) | `epoch` = ballot e `index` = slot. `MultiPaxosAcceptorStore` (interfaz reservada) guarda promesas y valores aceptados antes de responder |
| PBFT y Hashgraph | `epoch` = vista o ronda. Certificados o firmas en `meta`. El orden final decidido se anexa y se confirma igual |

**Contrato para Python y Go:** para garantías equivalentes deben cumplir cuatro reglas:
- El mismo formato de registro (incluido el CRC32C Castagnoli) y el mismo orden de persistencia.
- Bloqueo exclusivo del directorio.
- La misma regla de recuperación (solo se descarta lo que está por encima de `commitIndex`).
- El mismo hash de estado: `h0 = SHA-256("SENTINEL-STATE/1")` y `h(i) = SHA-256(h(i-1) || "index RESULTADO opId hashEvento|- seq\n")`.

Hoy solo Java lo implementa.

## 11. Algoritmos de consenso

Decisión del equipo: cuatro algoritmos.
- El enunciado pide Raft explícitamente (p. 2) y además un CFT, un BFT y un DAG (p. 1). Multi-Paxos cubre el CFT sin depender de esa interpretación.
- Raft será el consenso del servidor de testeo, y cada algoritmo correrá en su propio clúster para los benchmarks.

| Algoritmo | Estado |
|---|---|
| Raft | IMPLEMENTADO (Fase III, Java). Probado con 3 procesos reales en una laptop (Windows y WSL); falta la prueba entre laptops físicas |
| Multi-Paxos | IMPLEMENTADO (Fase IV, Java). Probado con 3 procesos reales en una laptop (Windows); falta la prueba entre laptops físicas |
| PBFT | IMPLEMENTADO (Fase V, Go, `nodes/go/consensus/pbft`): 4 procesos independientes por TCP con firmas Ed25519. Probado en una laptop (Windows); falta Ubuntu y laptops físicas. El modelo anterior en un solo proceso (`consensus/pbft`) se conserva como referencia y **no** es la versión distribuida |
| Hashgraph | PARCIAL: DAG y gossip TCP. El orden total no coincide entre nodos (Fase VI) |

### 11.1 Raft (Fase III)

Paquete `nodes/java/src/sentinel/consensus/raft/`. Membresía fija leída de `config/cluster-raft*.conf`. Cada nodo es un proceso Java con su propio directorio de datos (WAL, `state.meta`, `raft.meta`).

| Componente | Responsabilidad |
|---|---|
| `RaftConfig` | Membresía validada: ids, direcciones y directorios únicos, el propio nodo es miembro, `0 < heartbeat < election_min < election_max`. Quorum = `n/2 + 1` de la configuración, nunca de los nodos conectados |
| `RaftNode` | Estado y reglas de Raft: roles, elección, replicación, commit, aplicación y estado de fallo |
| `RaftLogic` | Reglas puras: `upToDate` (log del candidato) y `commitCandidate` (mayoría + término actual) |
| `RaftRpcCodec`, `messages/*` | RPC internos `RAFT/1` en texto, separados de SENTINEL/0.2 |
| `RaftTransport` | Sockets TCP: un servidor RPC propio y un cliente por peer para replicación y otro para votos |
| `PeerProgress` | `nextIndex`, `matchIndex` y ritmo de heartbeat de cada seguidor |
| `RaftService` | `ConsensusService` para `ApplicationHandler` (GET_STATUS, SUBMIT_EVENT, GET_EVENTS, métricas) |
| `RaftMain`, `RaftCli`, `RaftClient` | Proceso del nodo, cliente de línea de comandos y cliente reutilizable con descubrimiento del líder |
| `RaftHardStateStore` | `currentTerm` y `votedFor` en `raft.meta`, escritos atómicamente antes de responder |

**Estados y transiciones:**

```mermaid
stateDiagram-v2
    [*] --> Follower: arranque o reinicio
    Follower --> Candidate: vence el election timeout
    Candidate --> Candidate: elección dividida (nuevo timeout aleatorio)
    Candidate --> Leader: votos de una mayoría
    Candidate --> Follower: AppendEntries válido o término mayor
    Leader --> Follower: término mayor o sin contacto con una mayoría
    Follower --> NoOperativo: fallo de force, truncate o metadatos
    Candidate --> NoOperativo: fallo de almacenamiento
    Leader --> NoOperativo: fallo de almacenamiento
    NoOperativo --> [*]: reinicio y recuperación
```

**Puertos y RPC.** El puerto de aplicación (v0.1/v0.2) es el de la configuración (9201..9203). Los RPC entre nodos usan otro servidor TCP en `puerto + 1000` (10201..10203), así los clientes no pueden agotar los hilos de los RPC. Tramas iguales a las de la aplicación (4 bytes + UTF-8, máximo 65536 bytes):

```
RAFT/1 RV term= cand= lli= llt=                → RAFT/1 RVR term= granted=0|1 from=
RAFT/1 AE term= leader= prev= pterm= commit= n= → RAFT/1 AER term= ok=0|1 match= hint= from=
   (n líneas: cada entrada es un registro SWL1 del WAL en Base64, con su CRC32C)
RAFT/1 LAB block=a,b|-   solo con --lab-faults (particiones de laboratorio)
RAFT/1 ERR <motivo>      nodo no operativo o mensaje inválido
```

**RequestVote** (`onRequestVote`):
1. Término menor: se rechaza. Término mayor: se adopta, se pasa a follower y se persiste.
2. Un voto por término: solo se concede si `votedFor` está vacío o ya es ese candidato.
3. El log del candidato debe estar al día: se compara primero `lastLogTerm` y luego `lastLogIndex`.
4. `currentTerm` y `votedFor` se escriben en `raft.meta` (rename atómico) **antes** de responder `granted=1`. `RaftHardStateStore` rechaza bajar el término o cambiar/borrar el voto del mismo término, comparando con lo persistido (no con lo que diga el llamador).
5. Al votar se reinicia el election timeout.
6. Candidato: incrementa el término, vota por sí mismo (persistido), pide votos en paralelo y solo cuenta votos de miembros distintos del término vigente; ignora respuestas atrasadas. Con mayoría pasa a líder. Los timeouts aleatorios (`election_min_ms`..`election_max_ms`, tiempo monotónico) rompen las elecciones divididas.

**AppendEntries** (`onAppendEntries`):
1. Término menor: `ok=0`. Término mayor o igual: se reconoce al líder y se vuelve a follower.
2. Si falta `prev` o su término no coincide: `ok=0` con `hint` (primer índice del término conflictivo) para que el líder retroceda rápido.
3. Solo se truncan entradas que realmente difieren en término; un heartbeat o un AE repetido nunca borra entradas válidas. Un AE que intente reemplazar una entrada ya confirmada se rechaza y se registra; si falla el truncamiento en disco, el nodo pasa a no operativo.
4. Las entradas nuevas se escriben en el WAL con `force` **antes** de responder `ok=1`.
5. `commitIndex = min(leaderCommit, último índice validado por esta petición)`, persistido y luego aplicado en orden.

Líder: al ganar, inicializa `nextIndex = last + 1` y `matchIndex = 0` y anexa un `NO_OP` del término (no es un evento de usuario). Un hilo de replicación por peer, con un solo RPC en curso, envía lotes de hasta 256 entradas recortados para no superar 65536 bytes (`RaftRpcCodec.fitting`). Ante conflicto baja `nextIndex`; `matchIndex` solo sube con respuestas válidas del término vigente.

**Confirmación por mayoría.** El líder sube `commitIndex` a `N` cuando una mayoría de miembros tiene `matchIndex >= N` y `log[N].term == currentTerm` (`RaftLogic.commitCandidate`). Las entradas de términos anteriores se confirman indirectamente. Orden de una escritura:

```mermaid
sequenceDiagram
    participant C as Cliente
    participant L as Líder
    participant F as Seguidores
    C->>L: SUBMIT_EVENT (eid, rid)
    L->>L: 1. WAL + force (lotes de hasta 128 solicitudes)
    L->>F: 2. AppendEntries
    F->>F: WAL + force
    F-->>L: ok=1 match=N
    L->>L: 3. mayoría y término actual
    L->>L: 4. state.meta (commitIndex) atómico
    L->>L: 5. aplicar a la máquina de estado
    L-->>C: 6. ACK_COMMITTED index=N (o ERROR si es conflicto eid/rid)
```

`ACK_COMMITTED` lleva una `CommitProof(algoritmo, índice, término, votantes, quorum, tamaño)` creada por el motor a partir de los `matchIndex` reales. `CommitProof` rechaza listas vacías, votantes repetidos, quorum distinto de `n/2+1` o término/índice inválidos, y `RaftService` además exige que los votantes sean miembros de la configuración. Un conflicto de `eid` o `rid` se confirma en el log (es una decisión del clúster) pero se responde `ERROR INVALID_FIELD`, nunca `ACK_COMMITTED`.

**Respuestas a SUBMIT_EVENT:**

| Situación | Respuesta |
|---|---|
| Follower con líder conocido | `NOT_LEADER leader=<id> leader_addr=<ip:puerto>` |
| Candidate o sin líder | `NOT_LEADER` sin dirección |
| Confirmado y aplicado | `ACK_COMMITTED index=N` |
| Vence `timeout.request_ms` sin mayoría | `ACK_PENDING` (el hilo del transporte no se bloquea más) |
| Mismo `eid` y mismo hash ya confirmado | `ACK_COMMITTED` con el índice original, sin duplicar |
| Conflicto de `eid` o de `rid` | `ERROR code=INVALID_FIELD` |
| Cola llena (1024) | `ERROR_BUSY retry_after_ms` |
| Nodo no operativo | `ERROR code=INTERNAL` |

**Consistencia de GET_EVENTS.** Devuelve solo eventos confirmados y aplicados **en el nodo consultado** (`x_scope=local-committed`, `x_applied=n`). Un seguidor atrasado puede devolver un prefijo más corto: estas lecturas **no son linealizables**. No se implementó ReadIndex ni lease.

**GET_STATUS** sale de una sola instantánea tomada bajo el lock: `role`, `term` y `leader` siempre del mismo instante, más `x_commit`, `x_last`, `x_applied`, `x_events`, `x_hash` y `x_health`.

**Concurrencia.** Un `ReentrantLock` serializa las transiciones de estado; la red nunca se usa con el lock tomado. Hilos: temporizador (10 ms), anexador (agrupa solicitudes en un solo `force`), aplicador único, un replicador por peer y un ejecutor de votos. Colas acotadas (1024). Las respuestas de términos anteriores se descartan. El líder deja de serlo si no contacta a una mayoría durante `election_max_ms` (check-quorum).

**Recuperación de un nodo.** Al reiniciar: lee `raft.meta` (término y voto), recupera el WAL con la política conservadora (sección 10), reconstruye la máquina de estado aplicando lo confirmado y arranca como follower. Lo que le falta lo recibe del líder por AppendEntries; nunca se copian archivos WAL de otro nodo.

**Clientes.** `RaftClient`/`RaftCli` (Java) descubren al líder con GET_STATUS, siguen `NOT_LEADER` solo hacia direcciones de la configuración, reintentan con un límite manteniendo el mismo `eid` y `rid`, y paginan GET_EVENTS. Los clientes v0.2 de Python (`nodes/python/client.py`, opción `--config`) y Go (`nodes/go/client`, opción `-config` o campo `Allowed`) también siguen `NOT_LEADER` (RF-45, RF-47), desde la Fase IX-A con las mismas reglas: solo hacia direcciones de la configuración, sin ciclos, con un máximo de saltos y con el mismo `eid` y `rid`. Sin configuración no siguen ninguna redirección.

**Solicitudes concurrentes con el mismo `eid` (corregido en IX-A).** El líder solo agrupa en una espera común las solicitudes con el mismo `eid`, el mismo hash **y** el mismo `rid`. Antes agrupaba también con otro `rid`: ese `rid` no quedaba registrado (luego podía reutilizarse para otro evento) y un `rid` ya usado por otro evento recibía `ACK_COMMITTED`. Ahora esas solicitudes van al log y la máquina de estado decide `DUPLICATE` o `RID_CONFLICT` (RF-61..RF-65; con el código anterior fallan RF-62, RF-64 y RF-65).

### 11.2 Multi-Paxos (Fase IV)

Paquete `sentinel.consensus.multipaxos` (Java, membresía fija). No es una copia de Raft: no hay términos, votos ni truncamiento de log; hay ballots, promesas, slots y valores aceptados que pueden llegar en cualquier orden.

| Componente | Archivo | Función |
|---|---|---|
| Ballot | `Ballot.java` | `(contador, nodo)`, orden total y único; se escribe `7.p2`; `Math.addExact` evita desbordes |
| Journal del aceptador | `PaxosJournal.java` | `metadata/paxos.journal`: cabecera (clúster y nodo), contador de ballots, promesa y valores aceptados por slot; registros `[largo][~largo][CRC32C][cuerpo]` con `force` antes de responder |
| Nodo | `MultiPaxosNode.java` | Proponente, aceptador y aprendiz en el mismo proceso |
| RPC MPX/1 | `MultiPaxosRpcCodec.java`, `MultiPaxosTransport.java` | PREPARE, PROMISE, ACCEPT, ACCEPTED y LAB sobre los sockets TCP del proyecto; tramas de 65 536 bytes como máximo |
| Servicio v0.2 | `MultiPaxosService.java` | GET_STATUS, GET_METRICS, SUBMIT_EVENT y GET_EVENTS |
| Proceso y CLI | `MultiPaxosMain.java`, `MultiPaxosCli.java` | Igual que Raft; el CLI solo usa SENTINEL/0.2 |

```mermaid
sequenceDiagram
    participant C as Cliente
    participant L as Líder (p1)
    participant A2 as Aceptador p2
    participant A3 as Aceptador p3
    Note over L,A3: Fase 1 (una sola vez por liderazgo)
    L->>A2: PREPARE b=4.p1 slot=prefijo+1
    L->>A3: PREPARE b=4.p1
    A2-->>L: PROMISE (guardada) + aceptados con su ballot
    Note over L: recupera cada slot: decidido, aceptado con mayor ballot o NO_OP
    Note over L,A3: Fase 2 (cada evento)
    C->>L: SUBMIT_EVENT
    L->>L: acepta en su journal (force)
    L->>A2: ACCEPT b=4.p1 [A slot 7]
    A2-->>L: ACCEPTED ok=1 digest=...
    Note over L: mayoría (p1, p2): slot 7 decidido
    L->>L: WAL (prefijo continuo) + máquina de estado
    L-->>C: ACK_COMMITTED index=7
    L->>A3: ACCEPT [D slot 7] (aprendizaje)
```

**Fase 1 (PREPARE/PROMISE):**
- Un nodo intenta liderar cuando pasa un plazo aleatorio (`election_min_ms`..`election_max_ms`) sin latidos de un líder.
- Antes de enviar PREPARE guarda en disco un contador mayor que todos los ballots vistos.
- Cada aceptador promete solo si el ballot no es menor que su promesa, la guarda con `force` y responde. La respuesta incluye los slots ya decididos de su WAL (`D`) y los aceptados con su ballot (`A`) desde el slot pedido, paginada para no pasar de 65 536 bytes. El rechazo informa la promesa vigente.
- Con promesas de una mayoría de aceptadores distintos, el nuevo líder recupera cada slot:
  - si alguien lo informó decidido, lo aprende;
  - si no, vuelve a proponer el valor aceptado con el **mayor ballot**;
  - solo un slot sin ningún valor se llena con `NO_OP`.

**Fase 2 (ACCEPT/ACCEPTED):**
- El líder acepta cada propuesta en su propio journal y la envía por lotes a cada aceptador.
- El aceptador comprueba el emisor (debe ser miembro y dueño del ballot) y que el ballot no sea menor que su promesa. Guarda ballot y valores con **un solo `force`** y responde ACCEPTED con un resumen SHA-256 de lo que guardó.
- El líder cuenta el voto solo si el resumen coincide con lo que propuso y el aceptador no había votado ya. Un slot queda decidido con ACCEPTED de una mayoría de aceptadores distintos con el mismo ballot y valor.
- Un ACCEPTED aislado nunca es una decisión.

**Multi-Paxos con líder estable:**
- La fase 1 se hace una sola vez por liderazgo y cubre todos los slots desde el prefijo decidido. Después cada evento solo usa la fase 2 (MP-18: 100 eventos sin ningún PREPARE nuevo).
- Los ACCEPT vacíos sirven de latido.
- Un líder que conoce un ballot mayor, o que no recibe respuestas de una mayoría durante `election_max_ms`, deja de liderar. Sus solicitudes pendientes quedan en `ACK_PENDING` y el cliente reintenta con el mismo `eid` y `rid`.

**Aprendizaje y aplicación:**
- Los slots pueden aceptarse y decidirse fuera de orden.
- Solo el **prefijo continuo** de slots decididos se escribe en el WAL de `NodeStorage` (índice = slot) y se aplica a `EventStateMachine`.
- El líder envía a cada aceptador los decididos que le faltan (líneas `D`).
- Un aprendiz que recibe dos valores decididos distintos para un mismo slot deja de operar.

**Persistencia y recuperación:**
- Promesas y aceptaciones se guardan antes de responder.
- El WAL solo contiene valores decididos, por eso al reabrir se marca como confirmado todo el WAL.
- El journal se compacta al abrir: se descartan los slots que ya están en el WAL.
- Solo se descarta un último registro incompleto. Un registro con CRC incorrecto o con el largo dañado detiene el nodo (código 3).
- Si el directorio tiene datos pero falta `paxos.journal`, el nodo no arranca: podría contradecir una promesa.
- Raft y Multi-Paxos rechazan el directorio del otro algoritmo.

**Garantías.** Seguridad ante caídas y reinicios de procesos con su disco intacto, y ante mensajes perdidos o retrasados. Con 3 nodos tolera 1 caído. **No** tolera fallos bizantinos, corrupción silenciosa que pase el CRC ni pérdida del disco.

**SENTINEL/0.2:**
- `GET_STATUS`: `algo=multipaxos`, `role=leader|candidate|follower`, `leader`, `term` = contador del ballot prometido. Extensiones: `x_ballot`, `x_decided` (= `x_commit`), `x_last`, `x_applied`, `x_events`, `x_hash`, `x_history`, `x_quorum`, `x_members`, `x_pending` y `x_health`.
- `GET_METRICS` añade `x_prepare_sent`, `x_promise_received`, `x_promise_rejected`, `x_accept_sent`, `x_accepted_received`, `x_accept_rejected`, `x_digest_mismatch`, `x_decisions`, `x_learned`, `x_recovered_values`, `x_noops_proposed`, `x_leader_changes`, `x_elections`, `x_pending_requests`, `x_acks_committed`, `x_rpc_sent`, `x_bytes_sent`, `x_journal_forces`, `x_journal_bytes` y `x_wal_bytes`.
- `SUBMIT_EVENT`: un seguidor responde `NOT_LEADER` con la dirección del líder. El líder responde `ACK_COMMITTED` solo tras la decisión por mayoría **y** la aplicación. La `CommitProof` lleva `algorithm=multipaxos`, el slot, el contador del ballot y los aceptadores que votaron.
- La deduplicación por `eid` y `rid` es la misma máquina de estado de Raft.
- `GET_EVENTS`: lectura local (`x_scope=local-committed`), no linealizable.

**Puertos:** aplicación 9301..9305; RPC 10301..10305 (aplicación + 1000). Configuraciones: `config/cluster-multipaxos3.example.conf`, `cluster-multipaxos4.example.conf` y `cluster-multipaxos5.example.conf`.

**Laboratorio (`--lab-faults`, desactivado por defecto):** `MPX/1 LAB block=... crash=after-promise|after-accept|before-decide`. Los puntos de caída terminan el proceso con `halt` (código 137) justo después de guardar y antes de responder o de comunicar la decisión.

### 11.3 PBFT distribuido (Fase V, Go)

Paquete `nodes/go/consensus/pbft` y ejecutable `nodes/go/cmd/pbft` (solo biblioteca estándar). Cada réplica es un proceso con su clave privada, su WAL y dos puertos TCP: el de aplicación (SENTINEL/0.2) y el RPC (aplicación + 1000).

**CFT y BFT.** Raft y Multi-Paxos toleran caídas con mayoría (n = 2f+1) y suponen que ningún nodo miente. PBFT tolera hasta f réplicas **bizantinas** (que mienten, firman cosas contradictorias o no responden) con n = 3f+1 y quorums de 2f+1. Dos quorums cualquiera se cruzan en al menos f+1 réplicas, es decir, en al menos una correcta. Aquí n = 4 y f = 1.

| Archivo | Función |
|---|---|
| `config.go` | Membresía fija, f = (n-1)/3, primario de la vista v = `members[v mod n]` |
| `authentication.go` | Claves Ed25519 **una por réplica** (`<id>.key` privada, `<id>.pub` pública) y bytes firmados |
| `messages.go` | Mensajes firmados, lotes, certificados compactos, VIEW_CHANGE y NEW_VIEW, cálculo determinista de O |
| `persistence.go` | WAL `pbft.wal`: `[largo][~largo][CRC32C][cuerpo]`, `fsync` antes de responder, cola incompleta frente a archivo dañado |
| `statemachine.go` | Deduplicación por `eid` y `rid`, historial con la misma regla que Java (`x_history`) |
| `node.go` | Primario, respaldos, checkpoints, cambio de vista, retransmisión, recuperación y laboratorio |
| `service.go` | GET_STATUS, GET_METRICS, SUBMIT_EVENT y GET_EVENTS de SENTINEL/0.2 |
| `client.go` | Verificación del cliente: certificado de commit y f+1 respuestas firmadas iguales |

**Autenticación:**
- `pbft keygen` crea un par de claves distinto por réplica en un directorio ignorado por Git (`data/...`).
- Cada mensaje firma `SENTINEL-PBFT/1 | clúster | tipo | vista | secuencia | resumen | emisor`. Si lleva cuerpo (un lote, un VIEW_CHANGE o un NEW_VIEW), el resumen es su SHA-256, así que el cuerpo también queda firmado.
- Una réplica solo acepta mensajes de miembros, del mismo clúster y con firma válida. Un emisor no puede firmar en nombre de otro (PB-34).
- Las solicitudes de los clientes **no** están firmadas: no hay claves de cliente. Un primario bizantino podría proponer eventos sintéticos inventados, pero no puede hacer que las réplicas correctas diverjan.

```mermaid
sequenceDiagram
    participant C as Cliente
    participant P as Primario p1
    participant B2 as p2
    participant B3 as p3
    participant B4 as p4
    C->>B2: SUBMIT_EVENT
    B2->>P: REQUEST firmado (también a p3 y p4: todos vigilan al primario)
    P->>B2: PRE_PREPARE(v, n, d, lote) firmado
    P->>B3: PRE_PREPARE
    P->>B4: PRE_PREPARE
    Note over B2,B4: guardan el PRE_PREPARE (fsync) y responden
    B2->>B3: PREPARE(v, n, d)
    B3->>B4: PREPARE
    Note over P,B4: preparado = PRE_PREPARE + 2f PREPARE de respaldos distintos; se guarda el certificado
    B2->>P: COMMIT(v, n, d)
    Note over P,B4: confirmado = 2f+1 COMMIT iguales (incluido el propio); se guarda con el lote
    B2-->>C: ACK_COMMITTED + x_cert (2f+1 COMMIT) + x_sig
```

**Caso normal:**
- El primario agrupa hasta 64 solicitudes (24 KB) por lote y asigna secuencias dentro de la ventana (h, h+32].
- Un respaldo acepta el PRE_PREPARE si cumple todo esto:
  - viene del primario de la vista actual;
  - la secuencia está dentro de la ventana;
  - el resumen corresponde al lote;
  - todos los eventos del lote pasan el decodificador estricto v0.2;
  - no aceptó otro lote para la misma vista y secuencia (si lo hizo, cuenta una equivocación).
- **Convención de "preparado":** PRE_PREPARE del primario más 2f PREPARE coincidentes de respaldos **distintos del primario**. El primario no envía PREPARE.
- **Confirmado:** preparado más 2f+1 COMMIT coincidentes. Se ejecuta en orden estricto de secuencia; los lotes nulos (NOOP) solo avanzan la secuencia.
- **Orden de persistencia:** PRE_PREPARE aceptado, luego certificado preparado y luego lote confirmado con su certificado. Cada paso queda en el WAL **antes** de enviar el voto siguiente.

**Checkpoints:**
- Cada 16 secuencias ejecutadas se difunde `CHECKPOINT(n, hash de estado)`. Con 2f+1 iguales el checkpoint queda estable: sube el límite inferior de la ventana y se descartan los votos viejos.
- Si una réplica ve un checkpoint estable distinto a su propio estado, deja de operar.
- Los lotes confirmados se conservan siempre: no hay snapshots.

**Cambio de vista:**
- Una réplica que conoce una solicitud sin ejecutar arranca un temporizador (`election_min_ms`). Este se reinicia cada vez que algo se ejecuta, es decir, mide progreso.
- Si vence, la réplica guarda la vista nueva, difunde `VIEW_CHANGE(v+1)` y deja de aceptar mensajes de la vista vieja. El mensaje lleva su checkpoint estable con 2f+1 firmas y sus certificados preparados, cada uno con el PRE_PREPARE del primario y 2f PREPARE.
- Si f+1 réplicas piden una vista mayor, las demás se suman a la menor de ellas.
- El primario nuevo junta 2f+1 VIEW_CHANGE y calcula O:
  - para cada secuencia por encima del checkpoint, el certificado de **mayor vista**;
  - si no hay ninguno, un NOOP.
  Luego difunde `NEW_VIEW` (los resúmenes de los VIEW_CHANGE usados más O) y vuelve a proponer O como PRE_PREPARE de la vista nueva.
- Cada respaldo verifica el NEW_VIEW: obtiene cada VIEW_CHANGE citado (lo pide por `GETVC` si no lo tiene), verifica sus firmas y certificados y **recalcula O**. Si no coincide, lo rechaza.
- Si el NEW_VIEW no llega a tiempo, la réplica pasa a v+2, duplicando la espera cada vez.
- Una réplica en la vista vigente reenvía el NEW_VIEW a quien todavía le pide esa vista.

**Recuperación:**
- Al arrancar, la réplica reconstruye desde el WAL vista, votos, certificados y lotes confirmados, y vuelve a ejecutar estos últimos. Después compacta el WAL.
- Por TCP pide `FETCH` a las demás: recibe lotes confirmados con su certificado de 2f+1 COMMIT y **verifica cada firma** antes de guardarlos y ejecutarlos. Una réplica bizantina no puede inyectarle un lote.
- Solo adopta una vista si f+1 réplicas la informan en estado normal.
- Mensajes perdidos: cada 400 ms se retransmiten los propios PRE_PREPARE, PREPARE y COMMIT de las secuencias sin confirmar, y el VIEW_CHANGE durante un cambio de vista.

**Cliente y respuestas verificables:**
- Cualquier réplica acepta `SUBMIT_EVENT` y difunde la solicitud a las demás (no hay `NOT_LEADER`).
- `ACK_COMMITTED` sale solo con un lote confirmado e incluye:
  - `x_seq`, `x_view` y `x_digest`;
  - `x_cert`: las 2f+1 firmas COMMIT;
  - `x_sig`: firma de la réplica sobre la respuesta.
- `pbft.CheckAck` valida firma y certificado; `pbft.Verifier` envía la misma solicitud a todas y exige **f+1 respuestas válidas iguales** de réplicas distintas (PB-18, PB-33).
- Los clientes Python y Java genéricos reciben la misma respuesta v0.2, pero **no** verifican firmas: confían en la réplica a la que hablan.

**SENTINEL/0.2:**
- `GET_STATUS`: `algo=pbft`, `role=leader` (primario) o `replica`, `leader` (solo en estado normal) y `term` = vista. Extensiones: `x_view`, `x_status` (normal o view-change), `x_primary`, `x_commit` y `x_applied` (secuencia ejecutada), `x_last`, `x_stable`, `x_events`, `x_hash`, `x_history`, `x_quorum` (= 3), `x_f`, `x_members`, `x_pending` y `x_health`.
- `GET_METRICS`: `x_pre_prepare_sent`, `x_prepare_sent`, `x_commit_sent`, `x_checkpoint_sent`, `x_view_change_sent`, `x_new_view_sent`, `x_bad_signature`, `x_rejected_msgs`, `x_equivocations`, `x_view_changes`, `x_stable_checkpoints`, `x_batches_executed`, `x_requests_executed`, `x_fetched_batches`, `x_rpc_sent`, `x_rpc_failed`, `x_bytes_sent`, `x_dropped_msgs`, `x_forwarded`, `x_acks_committed`, `x_acks_pending`, `x_wal_syncs` y `x_wal_bytes`.

**Laboratorio de fallos bizantinos (`-lab-faults`, desactivado por defecto; PB-41).** Se activa por RPC `LAB byz=<modo> block=<ids> crash=<punto>` o al arrancar con `-byzantine <modo>`. Solo afecta al propio proceso: no toca la red ni el firewall.

| Modo | Comportamiento | Prueba |
|---|---|---|
| `silent` | El primario descarta las solicitudes | PB-29: vista nueva en ~0,7 s |
| `equivocate` | El primario envía un lote distinto a cada respaldo para la misma secuencia | PB-30: ninguna réplica correcta ejecuta lotes distintos; vista nueva |
| `bad-sig` | Firmas corruptas | PB-31: rechazadas (`x_bad_signature`) |
| `wrong-digest` | PREPARE y COMMIT con otro resumen | PB-32: votos ignorados |
| `fake-reply` | `ACK_COMMITTED` sin consenso | PB-33: el cliente lo rechaza y sigue con f+1 respuestas válidas |
| `crash=after-pre-prepare / after-prepare / after-commit` | `exit 137` tras guardar y antes de enviar | PB-37..39: reinicio y convergencia |

**Garantías y límites.** Con a lo sumo f = 1 réplica bizantina:
- las réplicas correctas ejecutan los mismos lotes en el mismo orden;
- un cliente que verifica no acepta una confirmación falsa.

La vida depende de que la red termine entregando los mensajes. No se protege contra:
- más de f réplicas comprometidas;
- el robo de claves privadas;
- clientes maliciosos, porque las solicitudes no se firman;
- la denegación de servicio.

**Puertos:** aplicación 9401..9404, RPC 10401..10404. Configuración: `config/cluster-pbft4.example.conf` (4 réplicas; con 3 laptops, una ejecuta dos).

## 12. Entrenamiento distribuido

PARCIAL:
- El entrenamiento secuencial y el paralelo con varios procesos de una misma máquina están verificados con datos sintéticos.
- Hay versiones de modelo únicas y atómicas, con SHA-256 verificado al cargarlas, y el dataset excluye a participantes revocados o no autorizados.
- **Pendiente (Fase VII):** workers en otras máquinas.

## 13. Procesamiento multicámara

PARCIAL:
- Tres fuentes concurrentes, probadas solo con cámaras simuladas.
- Los eventos tienen hora UTC, `eid` estable y evidencia por SHA-256, y se pueden enviar con `python -m ai.vision.cli submit-events`.
- **Pendiente (Fase VIII):** detección de rostros con umbral de desconocidos y cámaras IP reales.

## 14. Cliente vigilante

**Fase IX-A: dashboard web responsive** (`client/`, Python con biblioteca estándar; HTML, CSS y JavaScript nativos, sin CDN, fuentes ni imágenes externas).

```mermaid
flowchart LR
    B["Navegador o teléfono<br/>(fetch cada 1-2 s)"] -->|"HTTP/JSON"| S["client/server.py<br/>ThreadingHTTPServer"]
    S --> C["cluster_client.py<br/>ThreadPoolExecutor"]
    C -->|"SENTINEL/0.2 por TCP<br/>GET_STATUS, GET_METRICS, GET_EVENTS, SUBMIT_EVENT"| N1["r1"] & N2["r2"] & N3["r3"]
```

- **Separación:** `cluster_client.py` no sabe nada de HTTP y reutiliza el codec, el transporte y el cliente v0.2 de `nodes/python`. `server.py` solo adapta a JSON. Ninguno usa clases internas de los algoritmos; el algoritmo se toma de `cluster.algo`.
- **Varios algoritmos (fases IV y V):**
  - `--config` puede repetirse (Raft, Multi-Paxos y PBFT) y la página muestra un selector **solo** con esos clústeres. Un nombre desconocido responde 400 sin abrir conexiones, y el navegador nunca indica direcciones.
  - Cada clúster tiene su propio historial.
  - El quorum depende del algoritmo: mayoría n/2+1 en Raft y Multi-Paxos, 2f+1 en PBFT.
  - Las etiquetas también cambian:
    - Raft: líder y término;
    - Multi-Paxos: líder y ballot;
    - PBFT: primario, vista, estado de vista y checkpoint estable.
  - Hashgraph se sigue mostrando como "no implementado".
- **Estado del clúster (`/api/cluster`):** consulta los nodos en paralelo con su propio timeout, así un nodo caído no bloquea a los demás. Muestra solo lo que cada nodo informa; un nodo sin respuesta aparece **desconectado** con todos sus valores vacíos.
- **Líder reconocido:** solo si una mayoría de nodos informa el mismo líder y término y ese nodo dice ser líder. La conectividad del dashboard **no** prueba que los nodos se comuniquen entre sí, y la página lo indica.
- **Avisos:** nodo caído, sin líder, términos distintos, nodo atrasado, nodo no operativo y sin mayoría alcanzable. La página además registra cambios de líder y nodos que caen o vuelven.
- **Eventos (`/api/events`):** paginados por el cursor de GET_EVENTS desde un nodo fuente elegido (por defecto el líder). Indican el nodo fuente y el alcance `local-committed`. Al cambiar de nodo, el cursor continúa; si el nodo nuevo tiene menos eventos que los ya mostrados, se marca `behind`, se muestra una advertencia y el historial no retrocede. No se mezclan historiales de clústeres distintos.
- **Datos mostrados:** cámara, persona, confianza y evidencia solo si el evento los trae. Los sintéticos llevan la marca DEMO o SINTÉTICO. La evidencia se muestra por su SHA-256 como "no disponible" salvo que exista en un `--evidence-dir` local; no se replica ni se sirve.
- **Generador de demostración (`--demo`, deshabilitado por defecto):** 1, 10 o 100 eventos sintéticos por `SUBMIT_EVENT` real, con un `rid` estable por evento y conteo separado de enviados, confirmados, pendientes, rechazados y errores. Un evento solo aparece en el registro cuando GET_EVENTS lo devuelve. No hay botones para matar procesos ni borrar datos.
- **Seguridad básica:**
  - Escucha en `127.0.0.1` por defecto; para la LAN hay que pasar una IP privada explícita (se rechazan `0.0.0.0` y las IP públicas). Solo atiende a clientes locales o de red privada.
  - Solo sirve tres archivos de una lista blanca.
  - Parámetros validados; cuerpo máximo de 1 KiB; 32 peticiones simultáneas; una generación de demo a la vez.
  - Cabeceras CSP `'self'`, `nosniff` y `X-Frame-Options DENY`; sin CORS.
  - La página nunca usa `innerHTML`.
- **Lecturas:** son locales y no linealizables (sección 11.1).

| Distinción | Estado |
|---|---|
| Cliente web funcional contra Raft real | CUMPLIDO en multiproceso (UI-21..UI-36) |
| Mismo dashboard con Multi-Paxos y PBFT reales | CUMPLIDO en multiproceso (MA-01..MA-12) |
| Interfaz responsive (360, 390, 768, 1280 y 1920 px) | CUMPLIDO en navegador headless (UI-37) |
| Prueba en un teléfono físico | PENDIENTE |
| Aplicación móvil independiente (Android) | PENDIENTE; la web responsive es la base |
| Integración con reconocimiento facial | PENDIENTE (Fase VIII y X) |
| Evidencias binarias disponibles y replicadas | PENDIENTE: solo se muestra el hash |

## 15. Configuración de las tres laptops

Formato común (Python, Java y Go leen lo mismo):
- `clave = valor`, con `#` para comentarios.
- Una clave repetida o desconocida es un error.

| Archivo | Contenido |
|---|---|
| `config/cluster.example.conf` | 3 nodos base en 127.0.0.1 (9101 a 9103) |
| `config/cluster-raft3.example.conf` | 3 nodos Raft (9201 a 9203; heartbeat 150 ms, elección 600-1200 ms) |
| `config/cluster-raft4.example.conf`, `cluster-raft5.example.conf` | 4 y 5 nodos Raft para comparaciones (heartbeat 100 ms, elección 500-1000 ms) |
| `config/cluster-multipaxos3/4/5.example.conf` | 3, 4 y 5 nodos Multi-Paxos (9301 a 9305) |
| `config/cluster-pbft4.example.conf` | 4 réplicas PBFT (9401 a 9404; f = 1) |
| `config/local.example.conf` | El nodo de esta laptop |

**Puertos:**

| Puertos | Uso |
|---|---|
| 9101-9103 | Nodos base |
| 9201-9205 | Raft: aplicación (v0.1/v0.2) |
| 10201-10205 | Raft: RPC entre nodos (puerto de aplicación + 1000) |
| 9301-9305 / 10301-10305 | Multi-Paxos: aplicación / RPC |
| 9401-9404 / 10401-10404 | PBFT: aplicación / RPC |
| 9501-9504 | Hashgraph (antes 9201-9203; solo cambiaron los comandos) |
| 9601-9603 | Workers de entrenamiento |
| 8080 | Cliente web |

Pasos en cada laptop:

1. Copia el clúster con las IPv4 reales a `config/local.conf` o `config/*.local.conf`, que están ignorados por Git. Las direcciones `192.0.2.x` de los ejemplos son de documentación.
2. En `local.bind_host`, pon la IP de la LAN, no `0.0.0.0`.
3. Arranca el nodo:
   - Python: `--config config/local.conf`.
   - Go: `-config config/local.conf`.
4. Desde otra laptop, ejecuta `interop-check` contra `IP:puerto`.

El campo `data_dir` de cada nodo es su directorio de persistencia propio.

**Firewall:** los scripts no lo modifican. Se recomienda poner el perfil de red en *Private* y abrir solo los puertos necesarios, como administrador. En Windows:

```powershell
New-NetFirewallRule -DisplayName "SENTINEL-D base" -Direction Inbound -Protocol TCP -LocalPort 9101-9103 -Profile Private -Action Allow
```

En Ubuntu: `sudo ufw allow from <subred> to any port 9101:9103 proto tcp`.

**Raft en tres laptops Windows** (un nodo por laptop; las IP son ejemplos):

1. En las tres laptops, copiar `config/cluster-raft3.example.conf` a `config/cluster-raft3.conf` (ignorado por Git) y reemplazar `192.0.2.11/12/13` por las IPv4 reales de cada laptop. El archivo debe ser idéntico en las tres.
2. Abrir los puertos como administrador (perfil *Private*):
   ```powershell
   New-NetFirewallRule -DisplayName "SENTINEL-D Raft" -Direction Inbound -Protocol TCP -LocalPort 9201-9203,10201-10203 -Profile Private -Action Allow
   ```
3. Compilar en cada laptop: `powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1`.
4. Arrancar (laptop 1 con `r1`, laptop 2 con `r2`, laptop 3 con `r3`):
   ```powershell
   powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Config config/cluster-raft3.conf -Id r1
   ```
   `-Bind <IP>` fuerza la interfaz y `-Data <dir>` cambia el directorio de datos. Ctrl+C detiene el nodo y conserva sus datos; volver a ejecutar el comando es un reinicio normal.
5. Desde cualquier laptop: `... start-raft.ps1 -Config config/cluster-raft3.conf -Cli status`, `-Cli leader`, `-Cli 'submit --count 5'`, `-Cli 'events --node r2'`.

En Ubuntu: `bash scripts/start-raft.sh node --config config/cluster-raft3.conf --id r1` y `CONFIG=config/cluster-raft3.conf bash scripts/start-raft.sh cli status`.

**Multi-Paxos en tres laptops:** igual que Raft, con `config/cluster-multipaxos3.conf`, puertos `9301-9303,10301-10303` y `scripts/start-multipaxos.ps1 -Config config/cluster-multipaxos3.conf -Id p1` (`p2` y `p3` en las otras).

**PBFT en tres laptops (propuesta):** se necesitan 4 réplicas.
- Laptop 1 ejecuta `p1`, laptop 2 `p2` y laptop 3 ejecuta `p3` y `p4` en puertos distintos.
- Eso **no** equivale a 4 máquinas: si cae la laptop 3 caen dos réplicas (más que f = 1) y el clúster deja de confirmar, aunque sigue siendo seguro.
- La tolerancia a fallos de **procesos** demostrada en las pruebas no es tolerancia a fallos de **laptops**.

Pasos:
1. En una laptop: `scripts/start-pbft.ps1 -Keygen -Config config/cluster-pbft4.conf -Keys data/pbft-keys`.
2. Copiar a cada laptop **todas** las `.pub` y **solo** las `.key` de las réplicas que ejecuta, por USB o por la LAN, nunca por Git.
3. Abrir los puertos `9401-9404,10401-10404` (perfil *Private*).
4. En cada laptop: `scripts/start-pbft.ps1 -Config config/cluster-pbft4.conf -Id p1 -Keys data/pbft-keys` (en Ubuntu, `bash scripts/start-pbft.sh node -config ... -id p1 -keys data/pbft-keys`).
5. Desde cualquier laptop: `-Cli status` y `-Cli 'submit -count 3'`. El segundo verifica f+1 respuestas firmadas.

**Dashboard desde otra laptop o un teléfono** (misma LAN o Wi-Fi, sin Internet):

1. En la laptop que muestra el dashboard: `powershell -ExecutionPolicy Bypass -File scripts/start-dashboard.ps1 -Config config/cluster-raft3.conf -BindHost <IP privada de esa laptop> [-Demo]`.
2. Abrir el puerto 8080 como administrador, solo en el perfil *Private*: `New-NetFirewallRule -DisplayName "SENTINEL-D dashboard" -Direction Inbound -Protocol TCP -LocalPort 8080 -Profile Private -Action Allow`. Los scripts no lo hacen.
3. En la otra laptop o el teléfono: `http://<IP privada de esa laptop>:8080`.

## 16. Comandos de compilación y ejecución

```powershell
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1           # sh nodes/java/build.sh en Ubuntu
.venv\Scripts\python nodes/python/node.py --host 127.0.0.1 --port 9101
java -cp build/java Node 127.0.0.1 9102
go run nodes/go/main.go -host 127.0.0.1 -port 9103
python tests/smoke.py --targets 127.0.0.1:9101 127.0.0.1:9102 127.0.0.1:9103
.venv\Scripts\python -m nodes.python.client 127.0.0.1:9102 interop-check
java -cp build/java Client 127.0.0.1:9101 interop-check
go run ./nodes/go/cmd/client -target 127.0.0.1:9101 interop-check
```

**Raft local (3 procesos en 127.0.0.1, puertos 9201-9203 y 10201-10203):**

```powershell
powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Local -NewCluster   # clúster de pruebas NUEVO (borra solo data/raft-local/r1..r3)
powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Local               # reinicio normal: conserva término, voto y WAL
powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Cli status           # también: leader, 'submit --count 5', 'events --node r3'
powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Cli 'load --events 1000 --clients 8'
powershell -ExecutionPolicy Bypass -File scripts/start-raft.ps1 -Stop                 # detiene solo los PID que registró el script
```

En Ubuntu: `bash scripts/start-raft.sh local [--new-cluster]`, `bash scripts/start-raft.sh cli status`, `bash scripts/start-raft.sh stop`.

**Multi-Paxos local (Fase IV; 3 procesos, puertos 9301-9303 y 10301-10303):**

```powershell
powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Local -NewCluster   # clúster de pruebas NUEVO (borra solo data/multipaxos-local/p1..p3)
powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Local               # reinicio normal: conserva promesas, aceptados y WAL
powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Cli status          # también: leader, 'submit --count 5', 'events --node p3'
powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Cli 'load --events 1000 --clients 8'
powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Stop
powershell -ExecutionPolicy Bypass -File scripts/start-multipaxos.ps1 -Config config/cluster-multipaxos3.conf -Id p1   # un nodo por laptop
```

En Ubuntu: `bash scripts/start-multipaxos.sh local [--new-cluster] | cli status | stop | node --config ... --id p1`.

**PBFT local (Fase V; 4 procesos Go, puertos 9401-9404 y 10401-10404; requiere Go para compilar):**

```powershell
powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Local -NewCluster   # genera claves (data/pbft-local/keys) y arranca p1..p4
powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Cli status
powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Cli 'submit -count 3'          # verifica f+1 respuestas firmadas
powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Cli 'events -node p4'
powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Cli 'load -events 1000 -clients 8'
powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Cli 'lab -id p1 byz=silent'     # solo con -lab-faults
powershell -ExecutionPolicy Bypass -File scripts/start-pbft.ps1 -Stop
```

En Ubuntu: `bash scripts/start-pbft.sh local [--new-cluster] | cli status | stop`. Réplica directa: `build/go/pbft node -config C -id p1 -keys K [-data D] [-bind IP] [-lab-faults]`. Códigos de salida: 1 puerto ocupado, 2 argumentos, 3 almacenamiento o claves.

**Smart App Control (Windows 11).** Bloqueó por heurística algunos binarios Go sin firma, entre ellos `pbft.exe` y el binario de pruebas con `-race`. Los scripts compilan con `-trimpath -ldflags=-s`, que sí se ejecutan. No se cambió ninguna configuración de seguridad.

**Dashboard (Fase IX-A)**, con el clúster local ya iniciado:

```powershell
powershell -ExecutionPolicy Bypass -File scripts/start-dashboard.ps1 -Demo              # primer plano: http://127.0.0.1:8080
powershell -ExecutionPolicy Bypass -File scripts/start-dashboard.ps1 -Background -Demo  # segundo plano (PID en data/dashboard/pid.txt)
powershell -ExecutionPolicy Bypass -File scripts/start-dashboard.ps1 -Stop              # detiene solo ese proceso
.venv\Scripts\python client/server.py --config data/raft-local/cluster.conf --host 127.0.0.1 --port 8080 --demo --refresh-ms 1500
```

Varios algoritmos: `-Config 'data/raft-local/cluster.conf,data/multipaxos-local/cluster.conf,data/pbft-local/cluster.conf'` (en Ubuntu, `--config a,b,c`).

Opciones: `-Config`, `-BindHost`, `-Port`, `-Demo`, `-RefreshMs` (500..10000), `-ConnectTimeoutMs` y `-ReadTimeoutMs`. En Ubuntu: `bash scripts/start-dashboard.sh [--config ...] [--host ...] [--port ...] [--demo] [--background|--stop]`.

`-Stop` solo detiene procesos cuyo PID y hora de inicio coinciden con los registrados en `data/raft-local/pids.txt` (en Bash, cuya línea de comandos es `RaftMain` con esa configuración). Ningún script borra datos salvo `-NewCluster`, y solo dentro de un directorio marcado como creado por el script.

Nodo directo, sin scripts: `java -cp build/java sentinel.consensus.raft.RaftMain --config <cluster.conf> --id r1 [--bind IP] [--data dir]`. Códigos de salida: 1 puerto ocupado, 2 argumentos, 3 almacenamiento inseguro (corrupción o `raft.meta` ausente).

## 17. Pruebas automatizadas

```powershell
powershell -ExecutionPolicy Bypass -File scripts/verify-phase1.ps1     # Java + oráculo + Python + Go + smoke (sh scripts/verify-phase1.sh)
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test     # suite Java completa (-Filter S- / M- / B- / SM- / I2- / RF- / fase3)
powershell -ExecutionPolicy Bypass -File scripts/verify-raft.ps1 [-Bench] # suites de la Fase III (bash scripts/verify-raft.sh [--bench])
powershell -ExecutionPolicy Bypass -File scripts/verify-multipaxos.ps1 [-Bench] # suites de la Fase IV (bash scripts/verify-multipaxos.sh [--bench])
powershell -ExecutionPolicy Bypass -File scripts/verify-pbft.ps1 [-Bench]       # Fase V: gofmt, vet, PB-01..PB-46, -race (bash scripts/verify-pbft.sh [--bench])
.venv\Scripts\python -m unittest tests.integration.test_dashboard_multi -v      # MA-01..MA-12
.venv\Scripts\python -m unittest discover -s tests -t .
go test ./... ; go test -race ./...
```

**Grupos de pruebas Java:**

| Grupo | Fase | Qué cubre |
|---|---|---|
| U, C, R, P | Anteriores | Transporte, interoperabilidad y protocolo v0.2 |
| CFG | I | Configuración |
| S-01..S-15 | II | WAL |
| M-01..M-09 | II | Metadatos y recuperación (M-07 mata un proceso Java real) |
| B-01..B-08 | II | Evidencias |
| SM-01..SM-13 | II | Máquina de estado |
| I2-01..I2-06 | II | Integración; I2-01 = sin regresión en las 100 pruebas anteriores |
| RS-01..RS-08 | III | Refuerzo de persistencia: `raft.meta`, recuperación conservadora, cuarentena por bloques, fallo pegajoso, aplicador único, conflictos de `rid` tras reiniciar |
| RF-* `[unidad]` (17) | III | Reglas de Raft sobre un `RaftNode` real con RPC inyectados a mano: votos, AE, conflictos, commit del término actual, lotes ≤ 65536 B |
| RF-* `[jvm]` (8) | III | Varios `RaftNode` en una JVM pero conectados por **TCP real** en puertos distintos: elección dividida, descenso, lotes, respuestas obsoletas, fallo de almacenamiento |
| RF-* `[procesos]` (35) | III | Clústeres de **3 procesos Java independientes** (`RaftMain`), directorios separados, TCP real; particiones con `--lab-faults` (bloqueo de RPC dentro del proceso, sin tocar la red del sistema) |
| I3-01 | III | Sin regresión en las 151 pruebas anteriores a la Fase III en la misma corrida |
| RF-61..RF-65 `[jvm]` | IX-A | Solicitudes concurrentes con el mismo `eid`: mismo `rid`, otro `rid`, otro contenido, `rid` de otro evento en curso y asociaciones de `rid` tras reiniciar |
| MP-01..04, MP-12, MP-45 `[unidad]` | IV | Orden total y unicidad de ballots, desborde, contador y promesas persistentes, journal con registro incompleto o dañado, votos duplicados o de no miembros, códec MPX/1 |
| MP-05..11, 13..16, 21..24, 29, 41, 42 `[jvm]` | IV | Nodos `MultiPaxosNode` en una JVM conectados por **TCP real**: PREPARE/ACCEPT obsoletos y válidos, persistencia antes de responder, adopción del mayor ballot, mayoría, sin decisión sin mayoría, WAL igual slot a slot tras cambios de líder con carga, slots fuera de orden, huecos y NO_OP, proponentes concurrentes, emisores ajenos, directorios incompatibles |
| MP-17..20, 25..28, 30..40, 43, 44 `[procesos]` | IV | **3 procesos `MultiPaxosMain` independientes**: líder estable, fase 1 reutilizada, slots, orden, cambio de líder, caídas reales (`halt`) después de PROMISE, después de ACCEPTED y antes de comunicar una decisión, pérdida y recuperación de quorum, reinicio completo, `eid`/`rid`, STATUS, NOT_LEADER, paginación, clientes Python/Java/Go, igualdad del historial, convergencia, laboratorio desactivado y journal dañado |
| I4-01 | IV | Sin regresión en las pruebas anteriores a la Fase IV en la misma corrida |

**Pruebas del dashboard (Python `unittest`):**

| Grupo | Archivo | Qué cubre |
|---|---|---|
| UI-01..UI-10 | `tests/python/test_dashboard.py` | Cliente de clúster con nodos falsos por TCP real: configuración, consultas en paralelo, líder, nodo caído, timeout, redirecciones autorizadas y rechazadas, reintentos acotados, mismo `eid`/`rid`, paginación |
| UI-11..UI-20 | `tests/python/test_dashboard.py` | Servidor HTTP: página, CSS/JS, API, parámetros inválidos, demo deshabilitado y habilitado, límites de cuerpo, rutas no autorizadas |
| UI-21..UI-35 | `tests/integration/test_dashboard_raft.py` | **3 procesos RaftMain reales**: líder real, 100 eventos por consenso, sin duplicados, caída de seguidor y de líder, continuidad con 2, pérdida de quorum sin falsas confirmaciones, recuperación, cambio de nodo fuente, reinicio del dashboard, nodo atrasado, sin dependencias externas |
| MA-01..MA-12 | `tests/integration/test_dashboard_multi.py` | **3 procesos Multi-Paxos (Java) y 4 réplicas PBFT (Go) reales** detrás del mismo dashboard: clústeres autorizados, quorum por algoritmo, rechazo de clústeres desconocidos, demo confirmada en cada algoritmo, historiales separados, mismo orden en las 4 réplicas, métricas, caída del primario PBFT, conservación de eventos y reincorporación |
| UI-36..UI-40 | `tests/integration/test_dashboard_raft.py` | Edge o Chrome headless ya instalados: página con datos reales, responsive en 5 anchos (iframes medidos), marcas DEMO, errores visibles y sondeo sin peticiones superpuestas. Sin navegador quedan como skip (PENDING) |

Una prueba PENDING no cuenta como aprobada.

## 18. Benchmarks

La campaña comparativa de los cuatro algoritmos está PENDIENTE (Fase XII).

**Carga inicial de Raft (Fase III)** — `RaftLoadBench`, 3 procesos `RaftMain` reales en una laptop (127.0.0.1), WAL con `force`, confirmación por mayoría, 8 clientes concurrentes con una conexión cada uno, eventos sintéticos, límite de 600 s:

```powershell
java -cp "build/java;build/java-test" sentinel.consensus.raft.RaftLoadBench 1000x3 10000x3
```

Desde la Fase IX-A el benchmark verifica cada paso:
- Que haya líder, que la carga sea completa (0 pendientes, 0 errores y sin corte por tiempo) y que los nodos converjan.
- Que cada nodo tenga **exactamente** los `eid` enviados, sin duplicados, con el mismo `commitIndex` y el mismo hash.
- Que se elija un líder nuevo distinto del anterior, que la mayoría confirme 200 eventos con un nodo caído y que el seguidor se recupere y quede operativo.

Cualquier fallo produce una fila `FALLO` y código de salida 1. La tabla siguiente es de la Fase III, antes de ese endurecimiento. La verificación nueva se ejecutó con 1 000 eventos: 1 134,7 eventos/s, p95 de 11,74 ms, elección en 598 ms, recuperación en 277 ms, resultado OK.

Cada corrida usa un clúster nuevo y, después de la carga: verifica que los tres nodos tienen los mismos eventos sin duplicados y el mismo hash; mata al líder y mide hasta que la mayoría reconoce a otro (**elección**); luego mata a un seguidor, confirma 200 eventos con los otros dos, lo reinicia y mide hasta que alcanza el `commitIndex` del líder (**recuperación**: arranque + reconstrucción + AppendEntries).

| SO | Eventos | Corrida | Confirmados | Pendientes | Errores | Segundos | Eventos/s | Latencia media (ms) | p95 (ms) | Eventos por nodo | commit r1/r2/r3 | Hash (16 hex) | Elección (ms) | Recuperación (ms) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Windows 11 (JDK 25, `--release 21`) | 1 000 | 1 | 1 000 | 0 | 0 | 1.38 | 725.3 | 10.90 | 13.59 | 1000/1000/1000 | 1001/1001/1001 | 7367b3b5516c4ff9 | 663 | 332 |
| | 1 000 | 2 | 1 000 | 0 | 0 | 1.33 | 750.4 | 10.58 | 13.20 | 1000/1000/1000 | 1001/1001/1001 | 4c069c30924de854 | 622 | 301 |
| | 1 000 | 3 | 1 000 | 0 | 0 | 1.53 | 653.5 | 12.16 | 14.76 | 1000/1000/1000 | 1001/1001/1001 | 7e7206c6d427157e | 839 | 354 |
| | 10 000 | 1 | 10 000 | 0 | 0 | 15.28 | 654.3 | 12.22 | 20.22 | 10000/10000/10000 | 10001/10001/10001 | c965832aaac07e6f | 616 | 785 |
| | 10 000 | 2 | 10 000 | 0 | 0 | 15.03 | 665.4 | 12.01 | 18.56 | 10000/10000/10000 | 10001/10001/10001 | 2f35774b8a401d94 | 836 | 690 |
| | 10 000 | 3 | 10 000 | 0 | 0 | 20.35 | 491.4 | 16.27 | 18.92 | 10000/10000/10000 | 10001/10001/10001 | 0daeff610fcd8f6d | 657 | 687 |

Cómo leer estos resultados:
- `commit = eventos + 1` por el `NO_OP` del primer líder. El hash cambia entre corridas porque cada corrida usa `eid` distintos; dentro de una corrida los tres nodos tienen el mismo hash.
- La elección tarda 0,6-0,85 s, coherente con el election timeout de 500-1000 ms.
- La recuperación crece con el tamaño del log (~0,3 s con 1 000 eventos, ~0,7 s con 10 000) porque el nodo reconstruye la máquina de estado releyendo todo el WAL (no hay snapshots).
- El cuello de botella es el `force` del WAL en cada nodo; el líder agrupa hasta 128 solicitudes por `force`.
- Son 3 procesos en **una** laptop: no incluye la latencia de la LAN ni del Wi-Fi. No es la campaña comparativa ni usa los resultados de `StorageBench`.

**Carga inicial de Multi-Paxos (Fase IV)** — `MultiPaxosLoadBench`, 3 procesos `MultiPaxosMain` reales en una laptop, journal y WAL con `force`, decisión por mayoría, 8 clientes concurrentes. Cada corrida verifica:
- el conjunto **exacto** de `eid` y el **mismo orden** en las tres réplicas, sin duplicados;
- el mismo hash en las tres réplicas;
- un líder nuevo tras matar al anterior;
- 200 eventos con 2 de 3 nodos y la recuperación del seguidor.

```powershell
java -cp "build/java;build/java-test" sentinel.consensus.multipaxos.MultiPaxosLoadBench 1000x1 10000x1
```

| SO | Eventos | Confirmados | Pendientes | Errores | Segundos | Eventos/s | Latencia media (ms) | p95 (ms) | Mensajes RPC | Bytes RPC | Almacenamiento (bytes, 3 nodos) | Decididos p1/p2/p3 | Cambio de líder (ms) | Recuperación (ms) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Windows 11 (JDK 25, `--release 21`) | 1 000 | 1 000 | 0 | 0 | 1.30 | 771.6 | 10.28 | 15.75 | 487 | 1 140 680 | 1 330 221 | 1000/1000/1000 | 507 | 323 |
| | 10 000 | 10 000 | 0 | 0 | 10.83 | 923.7 | 8.65 | 11.42 | 5 011 | 11 871 034 | 13 692 507 | 10000/10000/10000 | 789 | 869 |

Cómo leer estos resultados:
- Una sola corrida por tamaño, en una laptop.
- Los mensajes RPC son pocos porque cada ACCEPT lleva un lote de slots.
- El almacenamiento suma el WAL y el journal de los tres nodos.
- No es comparable todavía con Raft: la campaña comparativa con la misma metodología es la Fase XII.

**Carga inicial de PBFT (Fase V)** — `TestPBBench` (Go), 4 procesos `pbft` reales en una laptop, firmas Ed25519 en cada mensaje, WAL con `fsync` en cada registro, 8 clientes concurrentes. **Cada `ACK_COMMITTED` se verifica con `pbft.CheckAck`** (firma de la réplica y certificado de 2f+1 COMMIT). Cada corrida verifica además:
- que las 4 réplicas tengan el mismo orden, sin duplicados, y el mismo `x_history`;
- un cambio de vista tras matar al primario;
- la recuperación de la réplica reiniciada.

```powershell
$env:PBFT_BENCH='1000,10000'; go test -trimpath -run TestPBBench -v -timeout 900s ./nodes/go/consensus/pbft
```

| SO | Eventos | Confirmados | Pendientes | Errores | Eventos/s | Latencia media (ms) | p95 (ms) | Mensajes RPC | Bytes RPC | WAL (bytes, 4 réplicas) | Cambio de vista (ms) | Recuperación (ms) | Historial (16 hex) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Windows 11 (Go, `-trimpath`) | 1 000 | 1 000 | 0 | 0 | 772.7 | 10.31 | 14.26 | 27 003 | 6 551 253 | 5 046 356 | 727 | 309 | 6433ca94a0ec6bb5 |
| | 10 000 | 10 000 | 0 | 0 | 781.0 | 10.23 | 13.73 | 270 360 | 65 899 731 | 50 701 824 | 722 | 615 | f45d700a4bf147e0 |

Cómo leer estos resultados:
- Una corrida por tamaño, en una laptop.
- PBFT envía unas 27 veces más mensajes que Multi-Paxos para la misma carga: tres fases todos contra todos y firmas en cada voto. Aun así su rendimiento es parecido porque el costo dominante en las tres pruebas es el `fsync` y las réplicas están en la misma máquina, sin latencia de red.
- Una carga manual con `start-pbft.ps1 -Cli 'load -events 1000 -clients 8'` dio 812,4 eventos/s.

**Archivo común de resultados (fases IV y V).** `RaftLoadBench`, `MultiPaxosLoadBench` y `TestPBBench` anexan una fila por corrida, aprobada o fallida, a `data/benchmarks/results.csv` (ignorado por Git). Las columnas están en `benchmark/results-schema.csv`. Un dato que no se midió se escribe `no medida`, nunca 0. Las mediciones se hacen con **un solo algoritmo en ejecución a la vez**.

Benchmark **local de almacenamiento** (Fase II, no es de consenso):
- Comando: `java -cp "build/java;build/java-test" sentinel.storage.StorageBench e1000 e10000 e100000` (en Ubuntu, `:` como separador).
- Usa eventos sintéticos, y el 1 % son reintentos con el mismo `eid`.
- **Modo lote:** 100 eventos por `force` y una confirmación por lote.
- **Modo entrada:** un `force` por evento y una confirmación cada 100.
- En los dos modos todo pasa por `force`.

| SO | Modo | Eventos | Escritura (ms) | Eventos/s | Recuperación (ms) | Reconstrucción (ms) | WAL (bytes) | Confirmados | Duplicados | Hash (16 hex) |
|---|---|---|---|---|---|---|---|---|---|---|
| Windows 11 (NTFS, JDK 25) | lote | 1 000 | 87.8 | 11 389 | 19.5 | 71.5 | 157 566 | 990 | 10 | 82a8320c199528da |
| | entrada | 1 000 | 433.2 | 2 309 | 7.1 | 20.6 | 157 566 | 990 | 10 | 82a8320c199528da |
| | lote | 10 000 | 317.4 | 31 505 | 42.2 | 123.0 | 1 615 567 | 9 900 | 100 | fc69f7817dd78cf1 |
| | entrada | 10 000 | 8 161.1 | 1 225 | 38.1 | 80.4 | 1 615 567 | 9 900 | 100 | fc69f7817dd78cf1 |
| | lote | 100 000 | 2 506.6 | 39 895 | 404.0 | 1 019.6 | 16 555 568 | 99 000 | 1 000 | 0f2b87c67b61cc8c |
| | entrada | 100 000 | 42 648.0 | 2 345 | 467.7 | 1 117.8 | 16 555 568 | 99 000 | 1 000 | 0f2b87c67b61cc8c |
| WSL Ubuntu 26.04 (ext4, JDK 21) | lote | 1 000 | 611.6 | 1 635 | 30.9 | 192.5 | 157 566 | 990 | 10 | 82a8320c199528da |
| | entrada | 1 000 | 1 359.1 | 736 | 2.9 | 26.0 | 157 566 | 990 | 10 | 82a8320c199528da |
| | lote | 10 000 | 568.6 | 17 587 | 18.9 | 118.6 | 1 615 567 | 9 900 | 100 | fc69f7817dd78cf1 |
| | entrada | 10 000 | 10 922.8 | 916 | 8.1 | 58.9 | 1 615 567 | 9 900 | 100 | fc69f7817dd78cf1 |
| | lote | 100 000 | 6 805.4 | 14 694 | 72.5 | 835.7 | 16 555 568 | 99 000 | 1 000 | 0f2b87c67b61cc8c |
| | entrada | 100 000 | 205 648.4 | 486 | 73.4 | 716.6 | 16 555 568 | 99 000 | 1 000 | 0f2b87c67b61cc8c |

Cómo leer estos resultados:
- Escribir por lotes es entre 10 y 30 veces más rápido, porque cada `force` cuesta entre 0,4 ms (Windows) y 2 ms (WSL).
- El hash final es el mismo en los dos modos y en los dos sistemas operativos.
- Cada valor es una sola corrida en una laptop: sirve para comparar órdenes de magnitud, no es una medida estadística.

## 19. Avance por fases

| Fase | Funcionalidad | Estado | Pruebas aprobadas | Pruebas fallidas | Pendientes |
|---|---|---|---|---|---|
| 0 | Auditoría de la rama de integración | COMPLETADO | Ver el reporte de la Fase 0 (oráculo 148/148) | 0 | Go no instalado en ese momento |
| I | Correcciones e interoperabilidad v0.2 en 3 lenguajes | COMPLETADO | Java Win 97 / WSL 97; Python 69; Go: todos los paquetes con `-race`; matriz 9/9 | 0 | Java Win 3 (C-15, R-02, C-19c), WSL 3 (Go no instalado) |
| II | WAL, metadatos, recuperación, máquina de estado y evidencias (Java) | COMPLETADO | Java Win 148/151, WSL 148/151; Python 71 | 0 | Win 3 (C-15, R-02, C-19c), WSL 3 (C-22, C-23-go, P-26d por Go) |
| III | Raft distribuido con membresía fija (Java), refuerzo de persistencia, scripts y carga inicial | COMPLETADO en multiproceso (una laptop); entre laptops PENDIENTE | Java Win 217/220 (dos corridas), WSL 216/220; nuevas: RS 8 + RF 60 + I3-01; Python 71 (Win) y 71 con 26 omitidas (WSL); Go `gofmt`/`vet`/`test`/`-race` OK (Win); oráculo 148/148; smoke OK; carga 1k×3 y 10k×3 sin errores | 0 | Win 3 (C-15, R-02, C-19c); WSL 4 (C-22, C-23-go, P-26d, RF-47: Go no instalado); prueba entre laptops físicas |
| IV | Multi-Paxos distribuido (Java): ballots persistentes, fases 1 y 2, líder estable, recuperación de aceptados, NO_OP, aplicación por prefijo, scripts y carga inicial | COMPLETADO en multiproceso (una laptop, Windows); WSL y entre laptops PENDIENTE | Java Win 268/271 (nuevas MP-01..MP-45 e I4-01); carga 1k y 10k verificadas | 0 | Win 3 (C-15, R-02, C-19c); suite en WSL; prueba entre laptops |
| V | PBFT distribuido (Go): 4 procesos, Ed25519 por réplica, pre-prepare/prepare/commit, certificados, checkpoints, cambio de vista con NEW_VIEW verificable, WAL, recuperación verificada, cliente con f+1, laboratorio bizantino, scripts, carga inicial; dashboard multialgoritmo y CSV común | COMPLETADO en multiproceso (una laptop, Windows); Ubuntu y entre laptops PENDIENTE | PB-01..PB-45 45/45 (dos corridas) y con `-race` 45/45 sin carreras; PB-46 (`-race`, en proceso) 3/3; MA-01..MA-12 12/12; Go `vet`/`test` OK; carga 1k y 10k verificadas; regresión: Java Win 268/271, WSL 266/271; Python Win 123/123 (0 omitidas) | 0 | Java Win 3 (C-15, R-02, C-19c); WSL 5 (Go no instalado: C-22, C-23-go, P-26d, RF-47, MP-38 parte Go); PBFT en Ubuntu; Python en WSL no ejecutado en esta fase; prueba entre laptops |
| VI | Corrección de Hashgraph | PENDIENTE | — | — | — |
| VII | Entrenamiento distribuido | PENDIENTE | — | — | — |
| VIII | Visión y cámaras IP | PENDIENTE | — | — | — |
| IX-A | Dashboard web responsive contra Raft real, cliente de clúster, redirección autorizada en Python/Go, corrección de solicitudes concurrentes en `RaftNode`, benchmark estricto | COMPLETADO en multiproceso (una laptop); teléfono físico y entre laptops PENDIENTE | Java Win 222/225, WSL 221/225 (nuevas RF-61..RF-65); Python 111 (Win, 0 omitidas) y 111 con 31 omitidas (WSL); UI-01..UI-40 Win 40/40; WSL 35/40; Go `gofmt`/`vet`/`test`/`-race` OK (Win); oráculo 148/148; smoke OK; demostración integrada de 20 pasos OK; `RaftLoadBench 1000x1` OK | 0 | Win 3 (C-15, R-02, C-19c); WSL 4 (Go no instalado) + UI-36..UI-40 (sin navegador); teléfono físico; app móvil nativa |
| IX (resto) | Aplicación móvil, integración con visión y evidencias | PENDIENTE | — | — | — |
| X | Integración de extremo a extremo | PENDIENTE | — | — | — |
| XI | Pruebas de tolerancia a fallos | PENDIENTE | — | — | — |
| XII | Benchmarks comparativos | PENDIENTE | — | — | — |
| XIII | Despliegue en tres laptops y auditoría final | PENDIENTE | — | — | — |

### Fase 0 — Auditoría

Se confirmaron estos defectos:
- Lectura parcial de cabeceras en `sender.py`.
- Un dataset que no respetaba el consentimiento.
- Un orden de Hashgraph distinto entre nodos.
- PBFT dentro de un solo proceso.
- Go sin instalar.
- La ausencia de Raft, Multi-Paxos, persistencia, cliente y benchmarks.

### Fase I — Correcciones e interoperabilidad

- **Implementado:** codec v0.2 en Python y Go, clientes con `interop-check`, configuración común y scripts `check-env` y `verify-phase1`.
- **Corregido:** `sender.py`, consentimiento del dataset, JSON atómico, versiones de modelo, eventos UTC y un BOM en `config.go`.
- **Resultados:**
  - Matriz 3x3 con procesos reales: 9/9 en Windows.
  - Go: `vet`, `test` y `-race` OK.
  - Detalle histórico en `docs/integration/FASE-I-INTEROPERABILIDAD.md`.
- **Limitación:** las pruebas son en una sola máquina y falta Go en WSL.

### Fase II — Persistencia durable y máquina de estado

- **Implementado:**
  - WAL binario con CRC32C, `force`, índices consecutivos, lectura por índice y por rango, y truncamiento solo de lo no confirmado.
  - Bloqueo exclusivo y metadatos atómicos.
  - Estado de Raft (`raft.meta`) y contrato reservado para Multi-Paxos.
  - Recuperación segura.
  - Máquina de estado determinista con hash encadenado, deduplicación y paginación dentro de 65536 bytes.
  - Almacén de evidencias por SHA-256 con lectura por bloques (base de la futura transferencia por TCP).
  - `ConsensusService` (el nodo normal sigue en modo standalone).
  - En Python, `Event.payload` y `Envelope.fields` pasan a ser de solo lectura (`MappingProxyType`), probado en dos pruebas nuevas.
- **Corregido:** el rename de metadatos bloqueado en Windows (M-09).
- **Resultados:** 51 pruebas Java nuevas, todas PASS en Windows y WSL.
  - M-07 mató dos veces un proceso real en medio de la escritura. En la primera ronda murió tras anexar 550 entradas, de las que 525 estaban confirmadas; al reabrir no se perdió ninguna confirmada.
  - El benchmark está en la sección 18.
- **Limitaciones:**
  - Es un solo archivo de WAL, sin segmentos ni snapshots, así que la reconstrucción relee todo el log.
  - La máquina de estado está en memoria.
  - El índice de `rid` crece sin límite.
  - No hay replicación de evidencias.
  - No se probaron cortes de energía.
  - Python y Go no tienen todavía su propio WAL.
- **Siguiente fase:** III, Raft.

### Fase III — Raft distribuido (Java)

- **Refuerzo de persistencia (III-A):**
  - `RaftHardStateStore`: el término nunca baja, un voto por término que no se puede cambiar ni borrar, operaciones sincronizadas que validan contra lo persistido, formato estricto de `raft.meta` y error si falta en un nodo ya usado.
  - `RecoveryManager` con política `CONSENSUS`: solo repara colas `TORN`; una cola `CORRUPT` detiene el arranque sin tocar archivos. La cuarentena copia la cola completa por bloques de 1 MiB, sin el tope anterior de 64 MiB (RS-04 lo prueba con una cola de 3 MiB, mayor que el bloque).
  - Fallo pegajoso en `DurableLog` y `NodeStorage`: tras un error de `force`, `truncate` o metadatos no se confirma nada hasta reiniciar y recuperar.
  - Aplicador único en la máquina de estado; el conflicto de `rid` se revisa antes que el `eid`.
  - `CommitProof` con algoritmo, índice, término, votantes distintos, quorum y tamaño del clúster validados.
- **Implementado (III-B..III-I):** paquete `sentinel.consensus.raft` (sección 11.1): elección, heartbeats, AppendEntries con reparación de conflictos, commit por mayoría con la regla del término actual, `NO_OP` al ganar, `RaftService` para v0.2, `RaftMain`, `RaftCli`, `RaftClient`, configuraciones de 3, 4 y 5 nodos, scripts `start-raft` y `verify-raft`.
- **Corregido durante la fase:**
  - `NodeStorage.close()` guardaba metadatos aun después de un fallo y podía bajar `commitIndex` en disco; ahora no escribe si hay fallo.
  - `RaftCli submit` reutilizaba los mismos `eid` entre ejecuciones; ahora usa un identificador de corrida aleatorio.
  - M-09 (Fase II) esperaba que el nodo volviera a confirmar tras un fallo permanente de metadatos; con la regla A3 ahora debe seguir no operativo hasta reabrir, y se prueba así.
  - RF-26 y RF-56 fallaron una vez por una carrera de la propia prueba (leían el `commitIndex` antes de que se confirmara el `NO_OP` inicial); ahora esperan ese `NO_OP`. Repetidas 5 veces cada una sin fallos.
- **Resultados:** ver la tabla de avance y la sección 18. Evidencia de procesos: cada prueba `[procesos]` arranca `RaftMain` como procesos separados con sus propios puertos y directorios, y los detiene por PID.
- **Limitaciones:** sección 21 (membresía fija, sin snapshots ni pre-vote, lecturas locales, evidencias no replicadas, solo una laptop).
- **Siguiente fase:** IV, Multi-Paxos.

### Fase IV — Multi-Paxos distribuido (Java)

- **Implementado:** paquete `sentinel.consensus.multipaxos` (sección 11.2), journal durable del aceptador, configuraciones de 3, 4 y 5 nodos, scripts `start-multipaxos` y `verify-multipaxos`, y `MultiPaxosLoadBench`.
- **Reutilizado:** `NodeStorage` y su WAL (solo el prefijo decidido), `EventStateMachine`, `TcpServer`/`TcpClient`, `ApplicationHandler`, `ConsensusService`/`CommitProof` y `RaftCli` (cliente v0.2 genérico).
- **Defectos encontrados y corregidos durante la fase:**
  - El journal trataba un registro final con CRC incorrecto, o con el largo dañado, como "incompleto" y lo descartaba (MP-04, MP-44). Ahora el largo va con su complemento y solo se descarta un registro realmente incompleto.
  - `Procs.readLog` fallaba al leer registros con acentos escritos por el proceso hijo en la página de códigos de Windows.
- **Añadido para comparar algoritmos:** `EventStateMachine.historyHash()` (`x_history`), un hash del historial confirmado que no depende de términos, ballots ni vistas.
- **Resultados:**
  - MP-01..MP-45: 45/45 en Windows.
  - Suite Java completa: 268 PASS, 0 FAIL, 3 PENDING (los mismos de antes).
  - Carga de 1 000 y 10 000 eventos verificada.
- **Limitaciones:** sección 21.

### Fase V — PBFT distribuido (Go)

- **Implementado:** paquete `nodes/go/consensus/pbft` y ejecutable `nodes/go/cmd/pbft` (sección 11.3), scripts `start-pbft` y `verify-pbft`, `TestPBBench`.
- **Integración:**
  - El dashboard acepta varios clústeres (`--config` repetido) con quorum y etiquetas por algoritmo (MA-01..MA-12).
  - `x_history` también en Raft, para comparar los tres algoritmos con la misma regla.
  - CSV común de benchmarks.
- **Pruebas** (`[procesos]` = procesos `pbft` independientes con puertos, claves y WAL propios, detenidos por PID):
  - PB-01..PB-14 (unidades): claves por réplica, firma de todos los campos, codecs, reglas de certificados, certificado preparado, cálculo de O y detección de un NEW_VIEW alterado, WAL dañado, máquina de estado, quorum, `CheckAck` frente a respuestas falsificadas, límites de trama y validación de VIEW_CHANGE.
  - PB-15..PB-22 (caso normal): roles, confirmación verificada, reenvío al primario, f+1 respuestas, mismo orden en las 4, métricas de las 3 fases, deduplicación y checkpoint estable.
  - PB-23..PB-28 (fallos de caída): caída del primario y cambio de vista, réplica caída, sin quorum no confirma, reinicio completo, réplica atrasada y vista adoptada al reiniciar.
  - PB-29..PB-36 (bizantinos): primario silencioso, equivocación, firmas inválidas, digest erróneo, respuesta falsa, emisor suplantado, emisor o clúster ajenos y mensajes de vistas viejas.
  - PB-37..PB-45: caídas tras PRE_PREPARE, PREPARE y COMMIT; WAL dañado; laboratorio desactivado por defecto; clave privada equivocada; clientes Python y Java; primario aislado que vuelve; carga de 1 000 eventos.
  - PB-46: 4 nodos dentro de un proceso con TCP real, para `-race`.
- **Defectos encontrados y corregidos durante la fase:**
  - Solo la réplica que recibía la solicitud vigilaba al primario, así que nunca se juntaban f+1 VIEW_CHANGE. Ahora la solicitud se difunde a todas.
  - Los mensajes perdidos con una réplica caída no se reenviaban. Ahora hay retransmisión periódica y reenvío del NEW_VIEW a quien lo pide.
  - El primario podía proponer dos veces una solicitud reenviada. Ahora hay registro de solicitudes en curso y comprobación de las ya ejecutadas.
  - Carrera entre `Lookup` y el registro de espera en `Submit`.
  - Smart App Control bloqueaba los binarios. Se compila con `-trimpath`, sin tocar la configuración de seguridad.
- **Limitaciones:** sección 21.
- **Siguiente fase:** VI, Hashgraph.

### Fase IX-A — Cliente mínimo, monitorización e integración visual de Raft

- **Correcciones de Raft (IX-A.1):**
  - Los clientes Python y Go solo siguen `NOT_LEADER` hacia direcciones de la configuración, rechazan ciclos y direcciones desconocidas, limitan los saltos y conservan `eid` y `rid`.
  - Defecto real en `RaftNode`: las solicitudes con el mismo `eid` y hash pero distinto `rid` se agrupaban, lo que perdía la asociación del `rid` e ignoraba un `rid` ya usado. Corregido (RF-61..RF-65).
  - `RaftLoadBench` verifica cada espera y cada conteo; `RaftCli load` espera la convergencia antes de comparar hashes y devuelve error si difieren.
  - `GET_METRICS` añade los contadores del consenso como extensiones `x_` (por ejemplo `x_elections`).
- **Implementado:** dashboard web responsive (sección 14), cliente de clúster reutilizable, scripts `start-dashboard` y `verify-dashboard`.
- **Demostración integrada** (3 procesos RaftMain, dashboard por script, en Windows):
  - Líder visible en 0,2 s; 100 eventos demo confirmados (100/100), visibles en los 3 nodos.
  - Seguidor detenido: el dashboard lo marca caído y se confirman 10 más con 2 nodos. Al volver, se pone al día en 0,53 s.
  - Líder r1 (término 1) detenido: el dashboard detecta a r3 como líder del término 2 en 2,3 s. Se confirman 10 más y los 120 eventos se conservan.
  - Segundo nodo detenido: sin líder reconocido en 1,0 s. Un envío da `not_leader`, 0 confirmados, y el registro sigue en 120.
  - Al recuperar los nodos: líder r3 en el término 12, 3/3 nodos, el mismo hash y 120 eventos en cada uno, en 0,78 s. El salto de término se debe a que no hay pre-vote.
- **Resultados:** ver la tabla de avance.
- **Limitaciones:** sección 21.
- **Siguiente fase:** IV, Multi-Paxos.

## 20. Matriz de cumplimiento de la rúbrica

Fuente: `Final262_cc4P1-v07`, páginas 1 a 6. La rúbrica no detalla puntajes.

Las pruebas son de tres tipos:
- **Local:** dentro de un proceso.
- **Multiproceso:** procesos independientes en una laptop.
- **Laptops:** máquinas físicas. Todavía no hay ninguna prueba de este tipo.

| Requisito | Componente | Evidencia | Estado |
|---|---|---|---|
| Modelo entrenado, pesos persistentes y accesibles | `ai/training/model_store.py` | Versiones únicas y atómicas, SHA-256 al cargar; 16 escrituras concurrentes (local) | PARCIAL: falta entrenar con datos reales autorizados y replicar pesos |
| Entrenamiento secuencial y distribuido | `ai/training` | Secuencial y multiproceso local verificados | PARCIAL: sin workers remotos |
| Incorporar nuevas personas y evaluar n | `ai/training/participants.py`, `dataset.py` | Autorización y revocación respetadas (pruebas con participantes ficticios) | PARCIAL: sin evaluación de n |
| Mínimo tres cámaras IP simultáneas | `ai/vision` | Tres fuentes concurrentes simuladas | PARCIAL: sin cámaras IP reales |
| Foto, fecha, hora, cámara y registro continuo | `ai/vision/events.py`, `EvidenceStore`, `EventStateMachine` | UTC, `eid` estable y evidencia SHA-256; la máquina de estado y el almacén están probados (local) | PARCIAL: sin consenso que confirme ni cliente que muestre |
| Raft explícito (p. 2) | `sentinel.consensus.raft` | 60 pruebas RF (35 con 3 procesos Java independientes por TCP): elección, un líder por término, replicación, mayoría, caídas, particiones, reinicios, clientes Python/Java/Go; carga de 1 000 y 10 000 eventos | CUMPLIDO en multiproceso (una laptop, Windows y WSL). PENDIENTE entre laptops físicas |
| CFT + BFT + DAG (p. 1) | `sentinel.consensus.multipaxos`, `nodes/go/consensus/pbft`, `consensus/hashgraph` | CFT: Multi-Paxos con 45 pruebas MP (procesos independientes, caídas reales y recuperación). BFT: PBFT con 46 pruebas PB (4 procesos Go, firmas Ed25519, cambio de vista, 5 comportamientos bizantinos y 3 puntos de caída). DAG: Fase VI | CFT y BFT CUMPLIDOS en multiproceso (una laptop, Windows); DAG PENDIENTE |
| Consumo del modelo y eventos con consenso | `ai/vision` → nodo → `ConsensusService` | Los eventos sintéticos v0.2 se confirman por Raft (multiproceso). Los nodos base siguen respondiendo `NOT_IMPLEMENTED` | PARCIAL: falta conectar `ai/vision` al clúster Raft (Fase X) y la detección real |
| Persistencia durable y recuperación | `sentinel.storage`, `sentinel.statemachine`, Raft | 51 pruebas de la Fase II + RS-01..08; reinicio de seguidores, del líder y del clúster completo con 3 procesos (RF-51, RF-52, RF-58) | CUMPLIDO en multiproceso; las evidencias binarias no se replican |
| Tres lenguajes, tercero en otro nodo | Nodos y clientes Python, Java y Go | Matriz 3x3, 9/9 (multiproceso) | PARCIAL: falta la prueba entre laptops |
| Dos SO y lenguajes en ambos | Windows 11 + WSL Ubuntu | Java y Python en ambos; Go (incluido PBFT) solo en Windows | PARCIAL: falta Go en Ubuntu |
| Solo sockets nativos, hilos, sin frameworks | Todo el código | Revisión de código | CUMPLIDO en el código actual |
| LAN y Wi-Fi, sin Internet, sin contenedor obligatorio | `config/` | Configuración común de 3 y 4 nodos | PENDIENTE: sin prueba entre equipos |
| Iniciar servidores y workers antes que los clientes | `start-raft` y luego `start-dashboard` | El dashboard se inicia contra un clúster ya en marcha; los workers de entrenamiento siguen pendientes | PARCIAL |
| Ingreso individual de registros y monitor de workers | Dashboard (`/api/demo/events`, tarjetas de nodos) | Envío de eventos de a uno y monitor de nodos Raft en vivo (multiproceso, UI-21..UI-34) | PARCIAL: falta el monitor de workers de entrenamiento |
| Cliente vigilante web y móvil | `client/` | Dashboard contra procesos Raft, Multi-Paxos y PBFT reales (UI-21..UI-40, MA-01..MA-12); responsive verificado en navegador headless (360 a 1920 px) | PARCIAL: falta la prueba en un teléfono físico, la app móvil y la integración con visión |
| 1k, 10k, 100k y 1M transacciones; detener si > 10 min | `RaftLoadBench`, `MultiPaxosLoadBench`, `TestPBBench`, `data/benchmarks/results.csv` | Raft, Multi-Paxos y PBFT: 1k y 10k verificados con límite de 600 s, en un CSV común | PARCIAL: faltan 100k, 1M, Hashgraph y la campaña comparativa (Fase XII) |
| Continuidad ante fallo | Raft + WAL | Caída del líder con nueva elección en ~0,6-0,85 s, continuidad con 2 de 3, sin confirmaciones sin quorum, partición y reconciliación (RF-48..RF-57) | CUMPLIDO en multiproceso; PENDIENTE entre laptops |
| Arquitectura y diagramas | README §4, §10 y §11.1 | Diagramas Mermaid (arquitectura, estados de Raft, secuencia de una escritura) | PARCIAL |
| Informe PDF, presentación, código y video | — | — | PENDIENTE |

## 21. Limitaciones y funcionalidades pendientes

- **Multi-Paxos (Fase IV):**
  - Membresía fija.
  - Sin snapshots: el WAL crece siempre y un nodo atrasado recibe todo lo decidido que le falta.
  - Un líder que pierde la mayoría tarda hasta `election_max_ms` en dejar de liderar.
  - Puede haber duelos breves de proponentes: se resuelven con plazos aleatorios.
  - Lecturas locales, no linealizables.
  - Tolera caídas y reinicios, **no** fallos bizantinos.
  - Probado solo en Windows con procesos locales.
- **Raft (Fase III):**
  - Membresía fija: no hay cambios de configuración en caliente.
  - Sin snapshots, `InstallSnapshot` ni compactación: el WAL crece siempre y un nodo nuevo o atrasado se pone al día reenviando todo el log.
  - Sin pre-vote: un nodo aislado sube su término y, al volver, obliga a una elección (el clúster se recupera, pero hay una pausa breve).
  - Lecturas `GET_EVENTS` locales y no linealizables (sin ReadIndex ni lease).
  - Solo se replican los eventos, que contienen el SHA-256 de la evidencia; los bytes de las evidencias **no** se replican.
  - Las particiones de las pruebas se simulan dentro de cada proceso (`--lab-faults` bloquea RPC hacia ciertos peers); no se cortó una red real.
  - Una cola `TORN` se repara automáticamente: si un disco perdiera un registro que el nodo ya había reconocido de forma que parezca un corte a medias, ese caso no se distingue.
  - Los clientes Python y Go solo siguen `NOT_LEADER` si se les da la configuración (`--config` o `-config`); sin ella devuelven la respuesta `NOT_LEADER` tal cual.
  - El nodo Raft es solo Java; Python y Go actúan como clientes.
- **PBFT (Fase V):**
  - Membresía fija de 4 réplicas (f = 1). Con 3 laptops una ejecuta dos réplicas, y perder esa laptop detiene el clúster.
  - Las solicitudes de cliente no van firmadas. Un primario bizantino puede inventar eventos sintéticos válidos, aunque no puede hacer divergir a las réplicas correctas.
  - Sin snapshots: los lotes confirmados se guardan siempre y la recuperación por FETCH reenvía todo lo que falta desde el último checkpoint propio.
  - Una réplica sola en una vista mayor espera a que f+1 la acompañen.
  - Lecturas `GET_EVENTS` locales y no linealizables.
  - Los clientes Python y Java no verifican firmas ni f+1; solo el cliente Go (`pbft submit`) lo hace.
  - Las claves de laboratorio están sin cifrar en `data/` (ignorado por Git).
  - Los fallos bizantinos son de laboratorio, dentro del propio proceso. La tolerancia a fallos de procesos no equivale a tolerancia a fallos de laptops.
  - Probado solo en Windows; Go falta en WSL.
  - El modelo anterior `consensus/pbft` (un proceso) se conserva, pero no es el sistema distribuido. Sus archivos no pasan `gofmt -l`, igual que antes de esta fase.
- **Hashgraph:** el orden de consenso corregido es la Fase VI.
- **Almacenamiento:** el WAL es un solo archivo, sin compactación ni snapshots; la máquina de estado está en memoria; el índice de `rid` no tiene límite; y Python y Go todavía no tienen WAL.
- **Durabilidad:** probada ante la terminación abrupta del proceso, no ante cortes de energía. En Windows, Java no puede forzar el directorio después del rename.
- **Laptops:** todas las pruebas son en una sola laptop (y WSL). Faltan la LAN y el Wi-Fi reales; los procesos en 127.0.0.1 no equivalen a tres laptops.
- **WSL:** faltan Go, numpy y opencv.
- **Dashboard (Fase IX-A):**
  - Probado en navegador headless y por HTTP, no en un teléfono físico ni entre laptops.
  - No es una app móvil nativa.
  - Las lecturas son locales.
  - La conectividad del dashboard no prueba el quorum.
  - Las evidencias solo se muestran por hash.
  - Funcionar sin Internet se verificó por configuración y por ausencia de recursos externos; no se desconectó físicamente la red.
  - `client/README.md` es un archivo histórico ("Módulo pendiente"); el documento vigente es este README.
- **Pendientes del enunciado:** entrenamiento distribuido real, cámaras IP, app móvil, benchmarks de consenso y entregables (informe, presentación y video).
- **Preguntas abiertas para el profesor:**
  1. ¿Una web responsive cuenta como cliente móvil?
  2. ¿Se puede usar un celular como cámara IP?
  3. ¿Cómo se entregan los pesos del modelo si la entrega es un ZIP de código fuente?
