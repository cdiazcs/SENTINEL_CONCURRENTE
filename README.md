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
| Hashgraph Python (Fase VI) | Implementación local verificada; alcance y pendientes en el cierre VI/VII |
| Dashboard web responsive (Fase IX-A, multialgoritmo en IV/V) | Implementado: lee clústeres Raft, Multi-Paxos y PBFT reales por SENTINEL/0.2. Falta prueba en teléfono físico y entre laptops |
| Entrenamiento distribuido | PARCIAL: tres workers TCP y equivalencia de modos verificados con datos sintéticos (VII) |
| Cámaras IP, aplicación móvil nativa y campaña comparativa completa | Pendientes (VIII, IX y XII) |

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

En Ubuntu: `python3.12 -m venv .venv` y luego `.venv/bin/python -m pip install -r requirements.txt`. Los nodos base y `tests/smoke.py` solo usan la biblioteca estándar. Hashgraph usa además el ejecutable OpenSSL para Ed25519; el entrenamiento usa NumPy y, para rostros reales, OpenCV.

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
| Hashgraph | PARCIAL: consenso y orden común verificados con cuatro procesos Windows; moneda pública y forks con parada conservadora; véase continuación VI/VII |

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
- **Fase VII:** tres workers independientes por TCP, coordinador, reasignación y monitor; benchmark reproducible en una laptop. Pendiente: máquinas físicas diferentes y evaluación facial real.

## 13. Procesamiento multicámara

PARCIAL:
- Tres fuentes sintéticas concurrentes, buffer de último frame, reconexión, modelo validado, outbox durable y evidencias por SHA-256; integración probada con los cuatro consensos.
- Los eventos tienen hora UTC, `eid` estable y evidencia por SHA-256, y se pueden enviar con `python -m ai.vision.cli submit-events`.
- **VIII PARCIAL:** ruta de detección y rechazo implementada; ejecución facial real y cámaras IP físicas pendientes por OpenCV y dispositivos.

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
  - Hashgraph tiene servicio real y tarjetas sin líder; véase cierre VI/VII para el alcance.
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

### Uso rápido: cámara en la web y alta de personas

La web tiene una sección por tema (Resumen, Cámara en vivo, Historial, Nodos, Entrenamiento, Rendimiento). Con el clúster ya iniciado, un solo comando abre la cámara, que empieza apagada, y la web:

```powershell
.venv\Scripts\python scripts/start-vigilante.py --config <cluster.conf> --camera-id CAM-01
```

Cada laptop usa el mismo `cluster.conf` y un `--camera-id` distinto (CAM-01, CAM-02, CAM-03). En **Cámara en vivo** se enciende y se ve el nombre de cada rostro. Para abrirla desde otro equipo se agrega `--host <IP privada>`; el token se imprime en la consola y quien lo tenga puede encender esa cámara.

Agregar o mejorar a una persona, con la cámara apagada en la web:

```powershell
.venv\Scripts\python scripts/agregar-persona.py "Nombre Apellido" --sin-entrenar
.venv\Scripts\python scripts/agregar-persona.py --solo-entrenar
```

- Si la persona no está presente, puede enviar un video corto de su rostro y se agrega `--video ruta/video.mp4`.
- Pide el permiso de la persona, toma 20 fotos y conserva las anteriores. Repetir el mismo nombre suma fotos a la misma persona.
- Conviene registrar a todos en una sola laptop y entrenar una vez al final. Después se copian `data/models` y `data/participants.json` a las demás, por USB y nunca por Git.
- Las fotos de cada evento quedan solo en la laptop cuya cámara las tomó.
- **Límite conocido:** el modelo es sencillo. Puede confundir a personas registradas y asignar un nombre a alguien desconocido; no sirve como control de acceso.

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
| VI | Hashgraph distribuido Python | PARCIAL, ver cierre VI/VII | HG-01..HG-15, ocho semillas, TCP y clientes Python/Java/Go; cargas 100/1k/10k | 0 en la verificación final | Forks adversariales, partición selectiva, DAG visual y laptops |
| VII | Entrenamiento secuencial, concurrente y distribuido | PARCIAL, ver cierre VI/VII | TR-01..TR-14; tres workers TCP, reasignación, modelos equivalentes, descarga por fragmentos | 0 en la verificación final | Rostros reales, OpenCV operativo, laptops, recuperación durable de jobs y tiempos más desglosados |
| VIII | Visión multicámara, modelo, outbox y evidencias | PARCIAL | VS-01..VS-22, integración TCP con cuatro consensos y demostración de fallos | 0 en la verificación final | VS-23 por OpenCV; cámaras físicas, inferencia facial real y laptops |
| IX-A | Dashboard web responsive contra Raft real, cliente de clúster, redirección autorizada en Python/Go, corrección de solicitudes concurrentes en `RaftNode`, benchmark estricto | COMPLETADO en multiproceso (una laptop); teléfono físico y entre laptops PENDIENTE | Java Win 222/225, WSL 221/225 (nuevas RF-61..RF-65); Python 111 (Win, 0 omitidas) y 111 con 31 omitidas (WSL); UI-01..UI-40 Win 40/40; WSL 35/40; Go `gofmt`/`vet`/`test`/`-race` OK (Win); oráculo 148/148; smoke OK; demostración integrada de 20 pasos OK; `RaftLoadBench 1000x1` OK | 0 | Win 3 (C-15, R-02, C-19c); WSL 4 (Go no instalado) + UI-36..UI-40 (sin navegador); teléfono físico; app móvil nativa |
| IX-B | Cliente vigilante web/móvil, cámaras, evidencias, laboratorio y PWA | PARCIAL | UI2-01..UI2-10; HTTP/TCP y lógica de filtros; MA-01..12 conservadas | 0 en la verificación final | Navegador visual, instalación PWA, teléfono y Android nativo |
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
- **Estado histórico al cerrar V:** la fase siguiente era VI. La continuación VI/VII aparece al final.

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
| Entrenamiento secuencial y distribuido | `ai/training` | Secuencial, concurrente y tres workers TCP con resultados idénticos y recuperación | PARCIAL: falta evaluación facial real y laptops |
| Incorporar nuevas personas y evaluar n | `ai/training/participants.py`, `dataset.py` | Autorización y revocación respetadas (pruebas con participantes ficticios) | PARCIAL: sin evaluación de n |
| Mínimo tres cámaras IP simultáneas | `ai/vision` | Tres fuentes concurrentes simuladas | PARCIAL: sin cámaras IP reales |
| Foto, fecha, hora, cámara y registro continuo | `ai/vision/events.py`, `EvidenceStore`, `EventStateMachine` | UTC, `eid` estable y evidencia SHA-256; la máquina de estado y el almacén están probados (local) | PARCIAL: sin consenso que confirme ni cliente que muestre |
| Raft explícito (p. 2) | `sentinel.consensus.raft` | 60 pruebas RF (35 con 3 procesos Java independientes por TCP): elección, un líder por término, replicación, mayoría, caídas, particiones, reinicios, clientes Python/Java/Go; carga de 1 000 y 10 000 eventos | CUMPLIDO en multiproceso (una laptop, Windows y WSL). PENDIENTE entre laptops físicas |
| CFT + BFT + DAG (p. 1) | `sentinel.consensus.multipaxos`, `nodes/go/consensus/pbft`, `consensus/hashgraph` | CFT: Multi-Paxos con 45 pruebas MP (procesos independientes, caídas reales y recuperación). BFT: PBFT con 46 pruebas PB (4 procesos Go, firmas Ed25519, cambio de vista, 5 comportamientos bizantinos y 3 puntos de caída). DAG: Fase VI | CFT y BFT CUMPLIDOS en multiproceso; DAG PARCIAL con orden y carga verificados (VI) |
| Consumo del modelo y eventos con consenso | `ai/vision` → nodo → `ConsensusService` | Los eventos sintéticos v0.2 se confirman por Raft (multiproceso). Los nodos base siguen respondiendo `NOT_IMPLEMENTED` | PARCIAL: falta conectar `ai/vision` al clúster Raft (Fase X) y la detección real |
| Persistencia durable y recuperación | `sentinel.storage`, `sentinel.statemachine`, Raft | 51 pruebas de la Fase II + RS-01..08; reinicio de seguidores, del líder y del clúster completo con 3 procesos (RF-51, RF-52, RF-58) | CUMPLIDO en multiproceso; las evidencias binarias no se replican |
| Tres lenguajes, tercero en otro nodo | Nodos y clientes Python, Java y Go | Matriz 3x3, 9/9 (multiproceso) | PARCIAL: falta la prueba entre laptops |
| Dos SO y lenguajes en ambos | Windows 11 + WSL Ubuntu | Java y Python en ambos; Go (incluido PBFT) solo en Windows | PARCIAL: falta Go en Ubuntu |
| Solo sockets nativos, hilos, sin frameworks | Todo el código | Revisión de código | CUMPLIDO en el código actual |
| LAN y Wi-Fi, sin Internet, sin contenedor obligatorio | `config/` | Configuración común de 3 y 4 nodos | PENDIENTE: sin prueba entre equipos |
| Iniciar servidores y workers antes que los clientes | `start-raft` y luego `start-dashboard` | El dashboard se inicia contra un clúster ya en marcha; workers y coordinador TCP disponibles en VII | PARCIAL |
| Ingreso individual de registros y monitor de workers | Dashboard (`/api/demo/events`, tarjetas de nodos) | Envío de eventos de a uno y monitor de nodos Raft en vivo (multiproceso, UI-21..UI-34) | PARCIAL: monitor TCP/HTTP disponible en VII; falta validación visual y laptops |
| Cliente vigilante web y móvil | `client/` | Dashboard contra procesos Raft, Multi-Paxos y PBFT reales (UI-21..UI-40, MA-01..MA-12); responsive verificado en navegador headless (360 a 1920 px) | PARCIAL: falta la prueba en un teléfono físico, la app móvil y la integración con visión |
| 1k, 10k, 100k y 1M transacciones; detener si > 10 min | `RaftLoadBench`, `MultiPaxosLoadBench`, `TestPBBench`, `data/benchmarks/results.csv` | Raft, Multi-Paxos y PBFT: 1k y 10k verificados con límite de 600 s, en un CSV común | PARCIAL: faltan 100k, 1M y la campaña comparativa (Fase XII); Hashgraph 1k/10k verificado en VI |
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
- **Hashgraph:** orden común y recuperación verificados en VI; faltan pruebas adversariales, Ubuntu y laptops.
- **Almacenamiento:** el WAL es un solo archivo, sin compactación ni snapshots; la máquina de estado está en memoria; el índice de `rid` no tiene límite; Hashgraph tiene su SQLite WAL independiente; los nodos base Python/Go siguen sin almacenamiento.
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
- **Pendientes del enunciado:** evaluación facial real, workers en laptops, cámaras IP, app móvil, campaña comparativa completa y entregables (informe, presentación y video).
- **Preguntas abiertas para el profesor:**
  1. ¿Una web responsive cuenta como cliente móvil?
  2. ¿Se puede usar un celular como cámara IP?
  3. ¿Cómo se entregan los pesos del modelo si la entrega es un ZIP de código fuente?


## Cierre de la continuación VI y VII — 17/12/2026

El estado recibido fue `dev` limpia, HEAD `77f52d2`, con fuentes reales de Multi-Paxos, PBFT y dashboard. Las cifras anteriores se conservaron como resultados históricos; se ejecutaron regresiones nuevas. No hubo commits, cambios de rama, instalaciones ni escrituras Git. Fases VI y VII quedan **PARCIALES** por los límites indicados abajo. No se inició la fase VIII multicámara ni IX-B móvil.

### VI: Hashgraph distribuido

Se sustituyó la aproximación de orden local por rondas causales, witnesses, elecciones de fama con votación virtual, ronda recibida y finalización durable. Cuatro procesos Python intercambian eventos por TCP sin coordinador ni líder. Se reutilizan `NodeServer`, `TcpClient`, framing y SENTINEL/0.2. Membresía fija h1..h4, igual peso, quorum 3; aplicación 9501..9504 y gossip +1000. La configuración valida direcciones y los sockets detectan conflictos al reservar puertos, sin detener procesos ajenos.

**Causa de divergencia:** con 80 eventos y semilla 12, dos órdenes de llegada produjeron once rondas diferentes y órdenes totales distintos. El código admitía hijos antes de conocer sus padres, fijaba sus rondas sin recalcularlas, contaba una membresía variable y exponía todo el DAG como ordenado. Ahora la cola de padres pendientes está acotada a 2048 y no incorpora un hijo hasta validar las dependencias. `see` examina forks en el pasado causal; `strongly see` necesita evidencia de tres creadores distintos. El máximo de las rondas de ambos padres determina la ronda base. Cada witness vota virtualmente sobre witnesses anteriores; recibir muchos eventos no equivale a decidir fama.

Se finaliza por rondas con fama decidida y witnesses famosos de creadores distintos. El timestamp de consenso es la mediana del primer evento receptor en sus cadenas propias. Se usa un desempate topológico y luego hash para eventos ya finalizados. Es una variante del [algoritmo original de Swirlds](https://www.hashgraph.com/wp-content/uploads/2024/09/SWIRLDS-TR-2016-01.pdf): moneda pública SHA-256 cada tres rondas, sin prueba de vivacidad aBFT, y desempate distinto de la firma blanqueada. Un fork autenticado detiene el nodo de forma conservadora; no se afirma tolerancia bizantina completa ni recuperación automática ante forks.

OpenSSL instalado genera claves Ed25519 distintas. Las firmas vinculan el hash canónico al nombre y claves públicas del clúster. No se implementó criptografía propia. En cada laptop deben existir todas las claves públicas y solo las privadas de los nodos que ejecuta; proteger sus archivos con permisos del SO. La red no cifra el contenido. Los registros internos, transacciones y decisiones viven en SQLite independiente por réplica, WAL y `synchronous=FULL`, bajo bloqueo exclusivo del directorio. Se verifican SHA-256 de registros y el prefijo durable al recuperar. El DAG no se compacta; los conjuntos de ancestros crecen cuadráticamente. La garantía probada es reinicio de procesos, no corte eléctrico.

`ACK_PENDING` indica solicitud persistida en una cola local; el próximo ciclo la incorpora al DAG por lotes. `ACK_COMMITTED` solo se devuelve al reintentar el mismo eid/rid después de finalizar, persistir y aplicar. Los conflictos definitivos eid/rid siguen el primer contenido confirmado. `RID_PENDING_CONFLICT` distingue un conflicto todavía local. `GET_EVENTS` devuelve exclusivamente aplicación finalizada y paginada dentro de 65536 bytes. Las lecturas y ACK son locales, sin certificado verificable por el cliente: no protegen frente a una réplica que mienta. El hash de aplicación incluye también las decisiones sobre duplicados y conflictos.

Gossip incremental por cursores, lotes JSON hasta 48000 bytes, timeouts, reconexión y servidor con conexiones/colas acotadas. No se envía todo el DAG en cada sincronización. Un timeout remoto no detiene el consenso. El dashboard muestra rondas, DAG, witnesses, famosos, pendientes, hash y métricas reales; no muestra líder para Hashgraph. La coincidencia de historiales leídos se etiqueta como observación local, no como certificado de consenso.

HG-01..HG-14 verifican hashes, firmas, vínculo al clúster, padres, causalidad, forks, deduplicación, cola, supermayoría, rondas, fama, ocho semillas y estabilidad del prefijo, integridad y bloqueo durable. HG-15 incluye cuatro procesos TCP, contenido/orden/hash iguales, caída de una réplica, recuperación, pérdida y retorno de supermayoría, reinicio completo y clientes Python/Java/Go. Las primeras pruebas encontraron el desempate causal y el tratamiento fatal de timeouts; se corrigieron antes de la verificación final. Particiones selectivas de red, campaña adversarial, DAG visual y medición precisa de recuperación siguen pendientes.

| Carga local, ocho clientes | Confirmados | Pendientes / errores | Tiempo | Eventos/s | Media observada ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 100 | 100 | 0 / 0 | 3,750 s | 26,67 | 2989 | 3406 | 3469 |
| 1000 | 1000 | 0 / 0 | 20,422 s | 48,97 | 11524 | 13437 | 13781 |
| 10000 | 10000 | 0 / 0 | 232,750 s | 42,96 | 121361 | 139938 | 141015 |

Cada corrida verificó el mismo historial en las cuatro réplicas y terminó antes de 600 s. Artefactos ignorados: `build/benchmarks/hg-20261217T154513`, `hg-20261217T154608` y `hg-20261217T154723`. CSV con el esquema común, JSON con p99 y tamaño del DAG. Las latencias son observadas mediante sondeo después del envío, no el instante interno exacto de commit. `rpc_messages` cuenta intercambios de sincronización (una solicitud y su respuesta); bytes suman ambos cuerpos y cabeceras en el servidor receptor. No se midió recuperación en esos benchmarks; ese campo queda vacío.

```powershell
$env:SENTINEL_PYTHON = (Get-Command python).Source
$env:GOCACHE = Join-Path (Get-Location) 'build/go-cache'
python -m nodes.python.hashgraph_main --init-keys
powershell -File scripts/start-hashgraph.ps1
# Ctrl+C detiene únicamente los hijos del supervisor y conserva todos los datos.
python -m nodes.python.client 127.0.0.1:9501 status
python -m nodes.python.client 127.0.0.1:9501 submit-synthetic --count 10
powershell -File scripts/verify-hashgraph.ps1
python -m benchmark.hashgraph_load --events 1000
python client/server.py --config config/cluster-hashgraph4.example.conf --port 8080 --demo
```

Ubuntu: `SENTINEL_PYTHON=python3 sh scripts/start-hashgraph.sh --init-keys`, luego `sh scripts/start-hashgraph.sh`; verificar con `sh scripts/verify-hashgraph.sh`. Para un nodo independiente añadir `--id h1`. Reutilizar las mismas claves y datos al reiniciar. La entrada `python -m consensus.hashgraph.cli` delega al servicio nuevo; los antiguos parámetros de la demo parcial ya no se usan.

Tres laptops: copiar la configuración como archivo local, cambiar hosts por IP privadas y conservar idéntica membresía/nombre/claves públicas. Laptop 1 puede ejecutar h1 y h2, laptop 2 h3 y laptop 3 h4, con `--id` en terminales separadas. Directorios de almacenamiento distintos y puertos de aplicación/gossip accesibles en LAN. No se modificó el firewall. Esta distribución física todavía no se probó.

### VII: entrenamiento y consumo del modelo

Se conserva **softmax lineal sobre 1024 píxeles grises normalizados de 32×32**. No son embeddings aprendidos ni entrenamiento de una red neuronal profunda. Para datos reales el preprocesamiento detecta exactamente un rostro con Haar de OpenCV, lo recorta y redimensiona; inferencia y entrenamiento comparten esa función. La ruta real está **PENDING**: OpenCV instalado en Windows falla por Control de aplicaciones; no se deshabilitó esa protección. El virtualenv antiguo apunta a un Python eliminado. Se trabajó con Python 3.12.11 de MSYS y NumPy 2.3.2 ya instalado, sin instalar ni cambiar `requirements.txt`. No se dispone de fotos reales autorizadas para evaluar.

Los fixtures PGM sintéticos explícitos permiten verificar la infraestructura sin OpenCV y nunca se cuentan como participantes biométricos reales. El manifiesto registra pid seudónimo, sample id, ruta relativa, SHA-256 y partición train/evaluation/unknown. Se rechazan duplicados de id, ruta o imagen, rutas fuera del dataset, archivos ausentes/excesivos/corruptos y participantes no autorizados o revocados al iniciar el trabajo. Para fotografías, se rechazan cero o varios rostros. `register` y `authorize` conservan el mecanismo individual previo; `manifest` prepara nuevas imágenes autorizadas sin destruir un manifiesto existente.

Los tres modos usan igual algoritmo, parámetros, semilla, particiones y orden global por sample id. El modo concurrente usa `ThreadPoolExecutor` para E/S y operaciones NumPy/OpenCV que liberan el GIL; OpenCV se limita a un hilo y se fijan valores por defecto de un hilo BLAS/OpenMP antes de importar NumPy. El proceso coordinador es el único que construye y publica el modelo. En el modo distribuido **se paralelizan preprocesamiento y extracción; el ajuste softmax global es centralizado**. Se verifica cada vector, dimensión, rango, hash e identidad de muestra y se reúnen todas las muestras antes de entrenar. El camino histórico `train_parallel` dejó de promediar modelos finales y suma gradientes ponderados del mismo modelo en cada época.

Coordinador TCP 9600 y workers 9601..9603, configurables; cada uno es un proceso independiente y puede ejecutarse en otra laptop. Distribución de datos por método A: dataset/manifiesto/registro de autorizaciones previamente sincronizados y verificados, sin rutas arbitrarias por red. Las tareas llevan job/task/attempt, sample id y hash. Los resultados sí viajan por TCP. Protocolo `SENTINEL-TRAIN/1` autenticado con HMAC-SHA256 y token compartido, correlación de solicitud/intento e integridad; framing común de 65536 bytes. El token solo se comparte entre procesos autorizados y no cifra los datos.

Planificador con cola acotada a 100000 muestras, estados PENDING/ASSIGNED/RUNNING/COMPLETED/FAILED, heartbeat antes de asignar, timeout, intentos limitados, reasignación y aceptación única del intento vigente. Si faltan resultados, no publica. Los workers conservan una caché acotada para reintentos duplicados. El coordinador conserva progreso y jobs en memoria: **no recupera jobs activos después de reiniciar**. Los heartbeats se actualizan durante las tareas cortas; no hay heartbeats periódicos independientes durante una operación larga. Cancelación es cooperativa y no interrumpe una llamada nativa ya iniciada.

Versiones únicas en `data/models/<version>/`, NPZ sin pickle, metadatos, hash del dataset, participantes, parámetros, cantidades, dimensión, evaluación, formato, tamaño y SHA-256. Se escriben temporales con fsync, se publica la versión por rename y se cambia atómicamente `current.json` tras verificar la carga. Ante un fallo se conserva el modelo activo previo. `Recognizer()` descubre el activo; una recarga fallida conserva la instancia anterior. `download_model` obtiene manifiesto y fragmentos autenticados de NPZ/metadatos (24000 bytes), valida índices, tamaño y hashes y activa solo un modelo válido. La inferencia permanece local y no depende de Internet.

Evaluación separada de entrenamiento: aciertos/errores, matriz, resultados por pid, falsas aceptaciones/rechazos cuando hay muestras apropiadas y tiempo de inferencia. Se rechaza por distancia RMS al centroide de la clase predicha; umbral: máximo de 0,05 y 1,2×percentil 99 de distancias de entrenamiento. Es una regla de laboratorio, no probabilidad calibrada ni garantía de seguridad biométrica. Sin muestras desconocidas, la tasa de falsa aceptación es `null`; no se inventa una tasa. La evaluación facial real, su calidad y el requisito de participantes voluntarios siguen **PENDING**.

TR-01..TR-12 verifican manifiesto/particiones/consentimiento, corrupción, duplicados, rutas, características, equivalencia exacta de modos locales, publicación, rechazo, conservación ante fallos y autenticación. TR-13 ejecuta coordinador y tres workers por TCP, mata un worker durante tareas, termina con los restantes, recupera el worker, compara pesos exactos y descarga/activa el modelo por fragmentos; también consulta el monitor HTTP real. TR-14 comprueba intentos duplicados y muestras no autorizadas. Falta una campaña completa de cancelación, resultados tardíos, múltiples caídas simultáneas y errores de almacenamiento del coordinador.

El monitor `/api/training` es un adaptador HTTP de lectura del coordinador TCP configurado al arrancar. Muestra job, modo, estado, muestras procesadas, tiempo, modelo activo y tarjetas por worker con estado, tareas, errores, procesamiento y último heartbeat real. Cada consola worker imprime sus contadores cada dos segundos. La validación visual del monitor queda pendiente por el bloqueo de Edge headless; la integración HTTP/TCP sí fue verificada.

```powershell
# Datos de demostración sintéticos, fuera de Git. No sobrescribe un fixture existente.
$env:SENTINEL_DATA_DIR = Join-Path (Get-Location) 'data/training-demo'
python -m ai.training.cli init-fixture --dataset data/training-demo/dataset
python -m ai.training.cli init-token
python -m ai.training.cli train --mode sequential --dataset data/training-demo/dataset
python -m ai.training.cli train --mode concurrent --workers 4 --dataset data/training-demo/dataset
# Ejecutar cada worker en su propia terminal con las mismas variables y token.
powershell -File scripts/start-worker.ps1 --id worker-1 --port 9601 --dataset data/training-demo/dataset
powershell -File scripts/start-worker.ps1 --id worker-2 --port 9602 --dataset data/training-demo/dataset
powershell -File scripts/start-worker.ps1 --id worker-3 --port 9603 --dataset data/training-demo/dataset
powershell -File scripts/start-training.ps1 --dataset data/training-demo/dataset --workers 127.0.0.1:9601 127.0.0.1:9602 127.0.0.1:9603
python -m ai.training.cli submit-job --mode distributed
python -m ai.training.cli status
python -m ai.training.cli verify-model
python -m ai.training.cli evaluate --dataset data/training-demo/dataset
python client/server.py --config config/cluster-hashgraph4.example.conf --training 127.0.0.1:9600 --port 8080
powershell -File scripts/verify-training.ps1
python -m benchmark.training_load --repeats 3
```

También puede ejecutarse sin servicio coordinador persistente: `python -m ai.training.cli train --mode distributed --workers 3 --dataset data/training-demo/dataset --endpoints 127.0.0.1:9601 127.0.0.1:9602 127.0.0.1:9603`. Ese comando realiza la coordinación en el proceso CLI. Para datos reales: registrar y autorizar participantes con los comandos existentes, colocar sus fotos bajo `<dataset>/<pid>/`, ejecutar `python -m ai.training.cli manifest --dataset RUTA`, y entrenar con el mismo comando cuando OpenCV esté operativo.

En Ubuntu se usan los mismos módulos con `python3`, o `sh scripts/start-worker.sh ...`, `sh scripts/start-training.sh ...` y `sh scripts/verify-training.sh`. Se necesitan NumPy/OpenCV previamente instalados; no se instalaron en WSL. En tres laptops sincronizar previamente el dataset, manifiesto, `participants.json` y token por un mecanismo local autorizado; no compartir el directorio de modelos como sustituto de TCP. Ejecutar un worker por laptop, modificar endpoints a sus IP privadas y lanzar el coordinador en la laptop elegida. Los resultados regresan por TCP; los modelos permanecen independientes del algoritmo de consenso seleccionado.

**Benchmark VII:** mismo fixture de 120 imágenes sintéticas, tres clases ficticias, 90 train/30 evaluation, 30 épocas y tres repeticiones por modo. Todos produjeron el mismo hash de pesos `af6cb1fb3e0a6c4f0b0bf3612ef5c53c3f763517a1dd34ca52118c7415fe7665`. Se publicaron quince versiones válidas en `build/training-benchmark-20261217T155738/models/`; modelo final `20261217T155749085Z-f059f9`. Son modelos de prueba, no reconocimiento facial validado.

| Modo | Workers | Tiempo total medio s | Speedup | Eficiencia |
|---|---:|---:|---:|---:|
| Secuencial | 1 | 0,202532 | 1,0000 | 1,0000 |
| Concurrente local | 2 | 0,235084 | 0,8615 | 0,4308 |
| Concurrente local | 4 | 0,225906 | 0,8965 | 0,2241 |
| Distribuido TCP | 2 | 1,218611 | 0,1662 | 0,0831 |
| Distribuido TCP | 3 | 0,910951 | 0,2223 | 0,0741 |

Speedup = media secuencial / media del modo; eficiencia = speedup / workers. El coste de coordinación y TCP domina este fixture pequeño. No se ocultan los resultados más lentos. Inicio de workers/coordinador: 2,066 s, informado por separado; datasets ya sincronizados. `total_s` incluye lectura/verificación del manifiesto, preprocesamiento/extracción y TCP de las tareas, agregación, entrenamiento global y persistencia. Se informa tiempo de RPC y procesamiento remoto acumulados; su diferencia es una estimación de overhead, no una medida aislada del ancho de banda. Las fases de preprocesamiento y extracción todavía se informan juntas. CSV/JSON detallados en el directorio del benchmark; no hay medición de utilización CPU/memoria ni prueba entre laptops físicas.

### Verificación, límites y entrega

Regresión Windows final: **Python 152 ejecutadas, 144 PASS, 0 FAIL, 8 PENDING** (tres por OpenCV y cinco de navegador). Oráculo v0.2: 148/148, cero discrepancias. Java: **271 ejecutadas, 268 PASS, 0 FAIL, 3 PENDING** conocidos. Go: `go test -count=1 ./...`, `go vet ./...` y PB-46 con `-race` aprobados. La suite Python incluye smoke/interoperabilidad 3×3, dashboard Raft, las doce integraciones multialgoritmo, Hashgraph y entrenamiento. La sintaxis JavaScript pasó `node --check client/static/app.js`.

Se corrigieron dos problemas previos: selección de Python en PB-43 (virtualenv roto, ahora admite `SENTINEL_PYTHON` y fallback) y hook de laboratorio `after-promise` en Multi-Paxos (también se aplica al candidato que se promete a sí mismo). MP-26 falló en la primera regresión y en una repetición focalizada; tras la corrección pasó y la suite Java completa volvió a 268/271 sin FAIL. Los fallos originales no se cuentan como aprobados.

Edge instalado falla incluso contra `about:blank` con salida 2147483651 y errores de permisos/cifrado del entorno. El harness solo marca PENDING si esa prueba independiente también falla; si abre la página vacía pero falla el dashboard, conserva el FAIL. No se rebajaron comprobaciones de UI ni se deshabilitó la seguridad del navegador. El primer descubrimiento completo tuvo cinco FAIL de navegador y una integración omitida por caché Go; con caché de compilación en `build/go-cache` y diagnóstico del navegador, la ejecución final incluyó esa integración y dejó ocho pendientes explícitos.

Comandos de regresión:

```powershell
$env:GOCACHE = Join-Path (Get-Location) 'build/go-cache'
python -m unittest discover -s tests -t . -q
python common/test-vectors/v02-draft/oracle_v02.py
java -cp 'build/java;build/java-test' sentinel.AllTests
go test -count=1 ./...
go vet ./...
$env:CGO_ENABLED = '1'
go test -race -trimpath -ldflags=-s -run TestPB46 -count=1 ./nodes/go/consensus/pbft
node --check client/static/app.js
```

La compilación Java se repitió con `javac --release 21`, usando todos los fuentes actuales y sin eliminar datos previos. El reporte de la ejecución final es `build/test-reports/java-transport-windows-jdk25-20261217-110300-481.md`; salida adicional en `build/codex-java-regression.log`. Son resultados técnicos ignorados, no documentación nueva de fases.

| Requisito de la rúbrica | Evidencia acumulativa de esta continuación | Estado |
|---|---|---|
| DAG con consenso distribuido | Cuatro procesos, gossip, firmas, rondas, fama y orden igual; cargas 100/1k/10k | PARCIAL: variante conservadora, campaña adversarial pendiente |
| Persistencia y recuperación | SQLite independiente, hash, exclusión y reinicio completo | Verificado en procesos locales |
| Tres lenguajes | Clientes Python/Java/Go hacia Hashgraph; regresión previa preservada | Verificado localmente |
| Entrenamiento secuencial/concurrente/distribuido | Pesos idénticos; tres workers y coordinador TCP | Verificado con datos sintéticos |
| Tolerancia a fallo de worker | Terminación durante tareas, reasignación, recuperación y resultado completo | Verificado localmente |
| Modelo versionado e inferencia | Activación atómica, rechazo por distancia, carga y descarga TCP por fragmentos | Verificado con fixtures; facial real PENDING |
| Monitor individual y web | Consola de cada worker y adaptador HTTP de estados reales | Backend verificado; visual PENDING |
| Evaluación y participantes reales | Manifiestos/consentimiento; sin dataset real autorizado ni OpenCV operativo | PENDING |
| Tres laptops, LAN/Wi-Fi | Endpoints y despliegue preparados | PENDING, no confundir procesos con máquinas |
| Dos SO | Hashgraph: 15 pruebas en WSL, subcaso Go omitido por herramienta ausente; entrenamiento WSL sin NumPy/OpenCV | PARCIAL |
| Cámaras IP/móvil | Preparadas interfaces de modelo; sin cambios multicámara ni aplicación móvil | VIII/IX-B PENDING |

Archivos nuevos principales: servicio/identidad/persistencia Hashgraph, entrada Python y configuración h1..h4; manifiesto, protocolo, pipeline, planificador, coordinador y worker de entrenamiento; transferencia de modelos; scripts PowerShell/Bash, benchmarks y pruebas HG/TR. Se modificaron los motores Hashgraph existentes, almacén/CLI de entrenamiento, `Recognizer`, dashboard, hooks de regresión Java/Go y harnesses. Toda la documentación de esta continuación está en este README; fotos, modelos, claves, resultados y almacenamiento quedan ignorados.

Antes de versionar, revisar `git status --short`, `git diff --stat` y también los archivos nuevos (el diff de Git no los incluye hasta que el propietario los agregue). Mensaje de commit sugerido, solo como texto: `feat: Hashgraph distribuido y entrenamiento TCP con modelos versionados`. La integración multicámara completa y la aplicación móvil no se iniciaron.


Verificación Ubuntu adicional: WSL Ubuntu-26.04, Python 3.14.4, OpenSSL 3.5.5 y Java 21.0.12.1. El acceso inicial desde el sandbox falló; la consulta con permiso del entorno sí funcionó. Se ejecutó `wsl -d Ubuntu-26.04 -- python3 -m unittest tests.python.test_hashgraph tests.python.test_hashgraph_legacy tests.integration.test_hashgraph -v`: 15 pruebas ejecutadas, salida 0, con un subcaso Go PENDING porque Go no está instalado. Pasaron las catorce unitarias, el flujo de cuatro procesos TCP, caída/recuperación, pérdida de supermayoría, reinicio completo y el cliente Java. No se instaló Go, NumPy ni OpenCV; entrenamiento WSL permanece PENDING.

Evaluación del modelo sintético final: 10 aciertos de 30 muestras separadas (33,33%), veinte falsos rechazos, sin muestras desconocidas (tasa de falsa aceptación `null`). Esto evidencia la baja calidad del clasificador y fixture actuales y no se presenta como calidad facial real. El objetivo comprobado fue equivalencia del cálculo y funcionamiento de la infraestructura; la calidad biométrica sigue PENDING. SHA-256 del archivo NPZ final: `a1e3679093b9edabb4c8c02f735c8a55d09fc415945b13647c63345fb26c989c`.

Estado de entrega Git: rama `dev`; `git status --short` registra 23 rutas modificadas y 32 nuevas. `git diff --stat` muestra cambios de contenido en 21 archivos existentes y no incluye los 32 archivos nuevos. `dataset.py` y `participants.py` aparecen en status por normalización de fin de línea/estadísticas, sin diferencias de contenido en `git diff`. `git diff --check` terminó con código 0. El listado exacto, comandos verificados y resultados estructurados están en `build/codex-verification.json` (ignorado). No se ejecutaron add, commit, push ni otras escrituras Git.


## Continuación VIII — punto de control

La nueva captura separa cámaras, buffer de último frame, inferencia local, evidencias SHA-256 y outbox SQLite durable. Tres fuentes sintéticas se ejecutan con hilos independientes; las fuentes OpenCV se aíslan en procesos propios con plazos y terminación de sus propios handles. Se validan modelos y se conserva la instancia anterior si falla una actualización. Las capturas de prueba se etiquetan `synthetic.vision`, sin confundirlas con rostros reales.

Diagnóstico: Python MSYS 3.12.11 de 64 bits, NumPy 2.3.2 y extensión OpenCV `cv2.cp312-mingw_x86_64_ucrt_gnu.pyd` con DLL OpenCV 4.12. La importación actual falla con un procedimiento nativo no encontrado; el registro Code Integrity confirma además eventos 3033/3077 y Smart App Control 3118 que bloquearon `libopencv_optflow-412.dll` y `libopencv_mcc-412.dll`. El virtualenv histórico referencia un Python 3.12 eliminado. WSL tiene Python 3.14.4 y carece de NumPy/OpenCV. No se deshabilitó ninguna política ni se instalaron dependencias. La inferencia facial real y cámaras físicas siguen PENDING; VIII permanece PARCIAL.

Las 16 pruebas VS unitarias pasaron. Los flujos TCP contra Raft, Multi-Paxos, PBFT y Hashgraph produjeron historiales exactos; PBFT usa el verificador Go de firmas, certificado y f+1 respuestas. La primera corrida de integración encontró una conexión SQLite de lectura sin cerrar en el harness, que impedía limpiar sus temporales Windows; quedó corregida sin ocultar el error y se repitió la suite. Los resultados definitivos y el cierre de IX-B se añaden más abajo.


## Cierre VIII y IX-B — visión, vigilante web y modalidad móvil

**Estado: VIII PARCIAL e IX-B PARCIAL.** Se implementó y verificó la infraestructura multicámara con fuentes sintéticas, el flujo real por TCP hasta los cuatro consensos, el outbox persistente, consulta de evidencias y el cliente web ampliado. Las pruebas físicas, la inferencia facial real, la validación visual y la instalación móvil continúan pendientes. VI y VII conservan su clasificación PARCIAL. No se iniciaron X ni XI.

### Arquitectura y alcance ejecutado

```mermaid
flowchart LR
    SRC["Fuentes autorizadas / fixtures DEMO"] --> CAP["Captura independiente por cámara"]
    CAP --> BUF["Buffer: último frame"] --> PROC["Procesamiento e inferencia local"]
    MODEL["Modelo versionado + SHA-256"] --> PROC
    PROC --> EV["Evidencia local SHA-256"]
    PROC --> OUT["Outbox SQLite durable"] --> TCP["SENTINEL/0.2 por TCP"] --> CONS["Raft / Multi-Paxos / PBFT / Hashgraph"]
    WEB["Navegador / teléfono"] -->|"HTTP de presentación"| DASH["Dashboard existente ampliado"]
    DASH -->|"TCP autenticado: estado y fragmentos"| PROC
    DASH -->|"TCP: historial confirmado"| CONS
```

`camera.py`, `camera_manager.py` y `frame_buffer.py` separan apertura, lectura y procesamiento. Hay como máximo ocho cámaras, un hilo de captura y uno de procesamiento por cámara, y un único frame pendiente por buffer; al acumular trabajo se conserva el reciente. Las fuentes nativas OpenCV se aíslan en un proceso por fuente, con cola acotada y plazo de lectura; una operación nativa bloqueada no congela las otras cámaras. Se liberan o terminan únicamente procesos propios. Los contadores distinguen captura, procesamiento, descartes, errores, reaperturas, inferencias y eventos. Los FPS son promedios desde el arranque, no una medición instantánea de la cámara física. Después de reiniciar, esos contadores recomienzan; el outbox conserva sus totales durables.

`config/cameras-synthetic.example.json` contiene CAM-01..03 sintéticas y explícitas (32×32, 10 FPS objetivo). `config/cameras-ip.example.json` contiene RTSP de documentación deshabilitados. El esquema admite `synthetic`, `rtsp`, `mjpeg`, `usb` y `video`, nombre, fuente, FPS, resolución objetivo, timeout, reconexión y habilitación. USB usa un índice entero y video un archivo local existente. Se rechazan identificadores repetidos, límites inválidos y credenciales incrustadas en URLs; los ejemplos no contienen secretos. No se buscaron cámaras ni se accedió a dispositivos ajenos. RTSP, MJPEG, USB y video quedan implementados pero sin verificación real por el bloqueo de OpenCV. Tres fixtures o videos no equivalen a tres cámaras IP.

El modelo se descubre mediante `current.json` o `--model`, con comprobación de SHA-256, formato, dimensiones, centroides y umbral. Se comparte exactamente el preprocesamiento de entrenamiento: Haar, un único rostro, recorte gris 32×32 para modelos reales; píxeles grises 32×32 para fixtures. Se rechaza mezclar un modelo facial con fuentes sintéticas. La referencia al modelo se cambia bajo lock después de validar la nueva instancia; las inferencias en curso conservan la anterior. Un fallo de recarga conserva el modelo previo. `--model-remote` reutiliza la descarga TCP por fragmentos de VII. Se mantiene el clasificador softmax anterior; no se entrenó una red profunda ni se atribuye calidad biométrica al fixture.

Cada evento lleva eid propio, src/cámara, ts UTC, tipo, versión de modelo, resultado, distancia RMS y hash de evidencia cuando existe. El rid pertenece a la operación del outbox y permanece estable junto con el contenido canónico. Los eventos sintéticos llevan `synthetic.vision` y `demo=true`; los resultados desconocidos no reciben un participante inventado. Se comprueba autorización vigente del pid antes de generar un reconocimiento. La frecuencia se limita por cámara, resultado, participante y modelo mediante `--cooldown`; procesar un frame no equivale a generar o confirmar un evento.

### Outbox, consenso y evidencias

El outbox se escribe antes del primer envío, bajo exclusión del directorio, SQLite WAL y `synchronous=FULL`. Se vincula al clúster configurado, por lo que otro algoritmo/configuración no puede reutilizarlo en caliente. Conserva eid, rid, canonicalización y hash en estados PENDING, SENDING, ACK_PENDING, COMMITTED, REJECTED, ERROR_RETRYABLE y ERROR_TERMINAL. Al recuperar, una operación SENDING vuelve a ser reintentable. Hay espera exponencial acotada a 30 s, cien intentos automáticos por operación y revisión manual posterior; no se borran operaciones. Los límites predeterminados son 10000 registros y 64 MiB para el outbox, y 256 MiB para evidencias. No se implementó purga automática de confirmados. Los reintentos después del límite requieren la operación autenticada de laboratorio `retry`, que conserva contenido, eid y rid.

Raft es la opción predeterminada. Multi-Paxos y Hashgraph reutilizan el cliente v0.2 con deduplicación; ACK_PENDING y fallos internos/timeout no se convierten en rechazo definitivo. Hashgraph solo se considera confirmado por su ACK de aplicación, con los límites de confianza local declarados en VI. PBFT usa `pbft submit-event`: recibe el envelope canónico por stdin y reutiliza el verificador Go existente de firmas, certificado COMMIT y f+1 respuestas coincidentes. No basta un ACK aislado. También se aplicó este verificador al generador PBFT del dashboard y al laboratorio individual; sin binario/claves públicas configurados no se declara confirmación PBFT. La fixture MA configura ahora esas claves explícitamente, conservando todas sus aserciones.

`EvidenceStore` guarda PNG/JPEG en `<root>/<dos primeros hex>/<sha256>`, con temporal, fsync, rename, límites, deduplicación y lectura verificada por hash. Los fixtures usan PNG generado con biblioteca estándar, sin fingir fotografías faciales. Las imágenes no viajan dentro del evento de consenso. El servidor de visión solo entrega archivos vinculados a una operación local COMMITTED, mediante mensajes autenticados y fragmentos de 24000 bytes. El dashboard revalida tamaño, índices, hash de cada fragmento, hash final y tipo de contenido antes de servirlos. Una evidencia de otro clúster se rechaza.

`GET /api/evidence/<sha>?content=1` entrega el archivo verificado; sin `content=1` devuelve disponibilidad. Sin origen de visión remoto, la lectura local exige que el hash aparezca en un registro confirmado previamente consultado. Se distinguen ausencia, origen inaccesible y error de integridad (422). No se aceptan rutas ni nombres de archivo. La disponibilidad en visión o en el dashboard **no** significa replicación de la imagen entre las réplicas: `replicated=false`; la replicación definitiva corresponde a X.

### Cliente vigilante y móvil

Se amplió el dashboard existente, conservando Raft, Multi-Paxos, PBFT y Hashgraph, selector y separación de historiales. Hay navegación hacia Resumen, Consenso, Cámaras, Historial, Entrenamiento, Rendimiento y Laboratorio. Las tarjetas muestran datos reales de cámara y distinguen fuentes DEMO, conectadas, deshabilitadas, reconectando y dependencias pendientes. No se exponen URLs de captura ni contraseñas. El historial muestra resultados/modelo, UTC interno y presentación de fecha/hora de Perú, evidencia consultable, paginación y filtros por cámara, fecha, eid y tipo. Los filtros actúan sobre hasta 20000 registros cargados; no son una búsqueda ilimitada del almacenamiento remoto. Si una réplica queda atrasada, el historial visual no retrocede.

El formulario individual solo admite tipos `synthetic.*` y necesita modo `--demo`. Persiste la operación en su propio outbox antes de responder 202; el estado PENDING no implica confirmación. El navegador conserva eid/rid/timestamp del envío lógico mientras se consulta su estado y muestra COMMITTED únicamente cuando el dispatcher lo verifica. Se conserva el generador 1/10/100. Los pendientes se muestran separados del historial finalizado.

`/api/training` sigue leyendo al coordinador TCP autorizado. La vista `/?view=training&worker=worker-1` filtra la tarjeta individual con tareas, estado, procesamiento, errores y heartbeat real; no crea workers ficticios. El panel Rendimiento acepta únicamente CSV configurados por el operador con `--benchmark`; muestra datos originales, plataforma, nodos/workers, metodología y carácter preliminar. No se ejecutó una campaña comparativa masiva ni se consideran equivalentes experimentos con configuraciones diferentes.

La modalidad móvil implementada es **web responsive con manifiesto PWA y service worker**, no Android nativo. Solo se cachea la interfaz estática; API, imágenes, evidencias, registros y tokens quedan fuera. Se comprueban contextos seguros antes de registrar el service worker. En una dirección HTTP privada se mantiene el acceso por navegador y no se promete instalación: los service workers requieren HTTPS, con la excepción de desarrollo en localhost ([MDN](https://developer.mozilla.org/en-US/docs/Web/API/Service_Worker_API/Using_Service_Workers)). Se prepararon `--tls-cert` y `--tls-key` para certificados aprobados, sin modificar el almacén de confianza ni saltar advertencias. No se detectaron herramientas Android estándar (adb/aapt/sdkmanager/gradle), no se instaló SDK y no se generó APK.

La presentación escucha en loopback por defecto, sin CORS abierto. Para LAN requiere token de laboratorio; las API privadas y escrituras usan `X-Lab-Token`. Se valida origen de POST, límites de cuerpo, rutas/destinos autorizados, timeouts, CSP y uso de `textContent`. Hay un límite de 64 conexiones y 32 solicitudes de aplicación simultáneas. Las evidencias se sirven con `no-store` y tipos permitidos. El token no se incorpora en la URL, logs ni caché PWA. La autenticación HMAC de visión y entrenamiento no cifra la red; el laboratorio debe conservar acceso restringido y usar TLS aprobado donde corresponda.

### Diagnóstico y preparación manual del entorno

No hay una solución aprobada de OpenCV verificada en esta máquina. El registro de Windows confirma bloqueo de firmas de DLL de OpenCV y la importación actual informa `DLL load failed ... No se encontró el proceso especificado`. No se manipuló Defender, Smart App Control, WDAC, AppLocker, registro, firmas ni DLL. `build/vision-environment.json` contiene versión, arquitectura, ubicación de paquetes, error real y referencia del virtualenv roto. El diagnóstico reproducible es `python scripts/diagnose-vision.py`; un resultado no cero mantiene la visión real PENDING.

Preparación **manual, tras aprobación del administrador**, usando un CPython 3.12 autorizado y ruedas aprobadas compatibles; las rutas son ejemplos que se deben reemplazar:

```powershell
& 'C:\RUTA_APROBADA\Python312\python.exe' -m venv build/venv-vision
& build/venv-vision/Scripts/python.exe -m pip install --no-index --find-links C:\RUEDAS_APROBADAS -r requirements.txt
& build/venv-vision/Scripts/python.exe scripts/diagnose-vision.py
```

No se copian DLL de MSYS al nuevo entorno ni se reutiliza el virtualenv roto. `venv` depende de su intérprete base y debe recrearse en el entorno de destino ([documentación de Python](https://docs.python.org/3/library/venv.html)). No ejecuté esas instalaciones. Como alternativa legítima en Ubuntu, el administrador puede aprobar `sudo apt install python3-numpy python3-opencv opencv-data`, y luego ejecutar el diagnóstico; tampoco se ejecutó esa instalación. El clasificador Haar puede configurarse con `SENTINEL_FACE_CASCADE` hacia un XML local aprobado. No se descargan modelos en tiempo de ejecución.

Edge y Chrome instalados fallaron incluso en `about:blank`, con salida 2147483651 y errores de cifrado/permisos. El navegador integrado tampoco estuvo disponible: `The browser access host is unavailable`; el acceso nativo informó un pipe inexistente. Por eso no hay una validación visual nueva. Además, Windows bloqueó un script PowerShell de prueba por política de ejecución. No se cambió ni se evitó esa política: los comandos Python directos son la ruta ejecutada; los `.ps1` quedan disponibles para un entorno que autorice su ejecución. Su sintaxis se revisó, pero no se afirma ejecución completa de esos scripts bajo la política actual.

### Resultados de visión y demostraciones

Carga controlada, **solo fuentes sintéticas**, Raft de tres procesos, ventana de captura aproximada de tres segundos. El tiempo total incluye arranque y drenaje del outbox. FPS son promedios de vida del proceso; errores corresponden a captura/procesamiento, no se confunden reintentos con rechazos.

| Fuentes | Frames capturados / procesados | Descartados | FPS captura/procesamiento | Latencia media ms | Eventos generados / confirmados | Pendientes | Errores | Total s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 sintética | 30 / 30 | 0 | 8,46 / 8,46 | 2,57 | 10 / 10 | 0 | 0 | 3,844 |
| 2 sintéticas | 62 / 62 | 0 | 16,88 / 16,88 | 3,76 | 22 / 22 | 0 | 0 | 3,906 |
| 3 sintéticas | 96 / 96 | 0 | 25,49 / 25,49 | 4,72 | 33 / 33 | 0 | 0 | 3,922 |

CSV/JSON: `build/vision-benchmark-20261217T162640/results.csv` y `results.json`. No se midieron cámaras físicas ni seis fuentes. No se reutilizan estas cifras como rendimiento de reconocimiento facial real.

La demostración integrada de 24 pasos ejecutó tres procesos Raft, tres fuentes, servidor de visión y dashboard HTTP. Verificó modelo, eventos/evidencias, continuidad de dos fuentes al pausar una, recuperación, caída del líder, nueva elección, pérdida de quorum, pendientes sin falsas confirmaciones, reinicio de visión, recuperación del outbox y conjunto/orden exactos sin duplicados. Última corrida: **19 eventos confirmados, cero pendientes**, detalle en `build/vision-demo-raft.json`. El flujo mínimo de las alternativas terminó con **3/3 en Multi-Paxos, 3/3 en PBFT y 3/3 en Hashgraph**, en `build/vision-demo-algorithms.json`. Son procesos reales y sockets TCP, en una laptop.

El lanzador interactivo se verificó por separado durante cinco segundos con puertos propios: **15 eventos COMMITTED** y datos conservados. Su comprobación inicial detectó un puerto 9201 ocupado y no detuvo al proceso dueño; al elegir otro rango arrancó correctamente. El supervisor solo termina los handles que creó y no borra almacenamiento.

Regresión Windows: **185 pruebas Python ejecutadas, 176 PASS, cero FAIL y nueve PENDING**. Pendientes: tres pruebas históricas de dataset por OpenCV, VS-23 nativa por OpenCV y cinco pruebas headless de navegador. UI2-01..10 verifican HTTP, autorización/CSRF, interfaz estática, evidencias válidas/corruptas/rutas, operación individual durable, CSV, Hashgraph sin líder y lógica de filtros/paginación en Node; esa última no se presenta como prueba visual. Las doce MA pasaron de nuevo después de exigir verificador PBFT, sin debilitar aserciones. Las primeras incidencias de pruebas (SQLite abierto en el harness y mock DOM incompleto de Node) se corrigieron y repitieron.

Java: **271 ejecutadas, 268 PASS, cero FAIL y tres PENDING** conocidos; reporte `build/test-reports/java-transport-windows-jdk25-20261217-114504-494.md` y log `build/viii-ixb-java-regression.log`. Go: `go test -count=1 ./...`, `go vet ./...` y `go test -race -trimpath -ldflags=-s -run TestPB46 -count=1 ./nodes/go/consensus/pbft` aprobados. Oráculo independiente: **148/148**, cero discrepancias. Sintaxis de JS y service worker aprobada con `node --check`.

Ubuntu WSL: **59 pruebas aprobadas** de protocolo, eventos, transporte, dashboard y almacenamiento portable de outbox/evidencias; Hashgraph: quince pruebas ejecutadas correctamente con el subcaso Go PENDING por herramienta ausente. `bash -n scripts/start-dashboard.sh` aprobado y scripts nuevos normalizados a LF. La captura/inferencia y entrenamiento WSL continúan PENDING por NumPy/OpenCV ausentes. Las omisiones nunca cuentan como PASS.

### Comandos reproducibles

Demostración interactiva local, sin ejecutar `.ps1`, sin instalar y sin borrar datos:

```powershell
$env:SENTINEL_PYTHON = (Get-Command python).Source
$env:GOCACHE = Join-Path (Get-Location) 'build/go-cache'
python scripts/run-lab-demo.py --base-port 19200 --port 18080 --vision-port 19700
# Abrir http://127.0.0.1:18080 en el navegador autorizado.
# Consultar localmente data/lab-synthetic-demo/dashboard.token y escribirlo en el formulario de acceso.
# Ctrl+C detiene solo los procesos de esta ejecución y conserva modelos, outbox y evidencias.
```

El supervisor conserva la configuración de puertos si ya existe en su directorio. Para una prueba independiente usar `--data data/otro-demo` con puertos libres; no cambia el clúster guardado en caliente. `--duration 10` permite una ejecución limitada. `--training 127.0.0.1:9600` conecta un coordinador que ya esté ejecutándose; no inicia workers innecesariamente.

Componentes independientes, con el clúster y un modelo válido ya preparados:

```powershell
python -m ai.training.cli init-token --path data/vision.token
python -m ai.vision.server --cluster data/raft-local/cluster.conf --cameras config/cameras-synthetic.example.json --data data/vision-raft --token-file data/vision.token --lab
python -m ai.vision.cli status --target 127.0.0.1:9700 --token-file data/vision.token
python -m ai.vision.cli pause --camera CAM-01 --token-file data/vision.token
python -m ai.vision.cli resume --camera CAM-01 --token-file data/vision.token
python -m ai.vision.cli reload-model --token-file data/vision.token
python -m ai.vision.cli retry --eid ID_CONSERVADO --token-file data/vision.token
python client/server.py --config data/raft-local/cluster.conf --vision 127.0.0.1:9700 --vision-token data/vision.token --training 127.0.0.1:9600 --demo --port 8080
```

`init-token` se ejecuta solo una vez y no sobrescribe un secreto existente. Los procesos deben recibir el mismo `SENTINEL_DATA_DIR` del modelo/participantes. Para fuente real, copiar el ejemplo a `data/cameras.json`, reemplazar únicamente las fuentes autorizadas, habilitarlas explícitamente y arrancar con `--cameras data/cameras.json` cuando OpenCV esté aprobado. Para modelo remoto añadir `--model-remote HOST:9600 --training-token data/training.token`. Para PBFT añadir `--pbft-binary build/go/pbft-vision.exe --pbft-keys data/pbft-keys` tanto a visión como al dashboard, y usar su configuración/directorio de datos separados. El verificador se compila con `go build -trimpath -o build/go/pbft-vision.exe ./nodes/go/cmd/pbft`.

Pruebas y carga, sin benchmarks masivos:

```powershell
python -m unittest tests.python.test_vision tests.python.test_vision_storage tests.integration.test_vision -v
python -m unittest tests.python.test_dashboard_v2 -v
python -m benchmark.vision_load
python -m unittest discover -s tests -t . -q
python common/test-vectors/v02-draft/oracle_v02.py
node --check client/static/app.js
node --check client/static/service-worker.js
```

En un entorno PowerShell autorizado están `scripts/start-vision.ps1`, `verify-vision.ps1` y `start-dashboard.ps1` ampliado con `-Vision`, `-Training`, `-AccessTokenFile`, `-PbftBinary`, `-PbftKeys` y `-Benchmark`. No cambian el firewall ni políticas. Ubuntu dispone de `sh scripts/start-vision.sh ...`, `sh scripts/verify-vision.sh` y `bash scripts/start-dashboard.sh ...`; requieren los paquetes ya aprobados para visión. Los comandos de módulo usan `python3` en Ubuntu.

Para la evaluación facial futura: registrar/autorizar participantes, preparar imágenes de entrenamiento y evaluación separadas, `python -m ai.training.cli manifest --dataset RUTA_AUTORIZADA`, entrenar el modelo facial con ese manifiesto y ejecutar `python -m ai.training.cli evaluate --dataset RUTA_AUTORIZADA`. El resultado informa muestras, aciertos, errores, falsas aceptaciones/rechazos y tiempo; si no hay desconocidos autorizados, la tasa de falsa aceptación sigue `null`. No se ejecutó esa evaluación real ni se usará el fixture de 10/30 como calidad biométrica o control de acceso autónomo.

### Tres laptops, teléfono y verificación manual

`config/laboratory-three-laptops.example.json` define direcciones reservadas que deben reemplazarse por IP privadas autorizadas. `python scripts/make-lab-config.py --deployment RUTA_CONFIGURADA --output data/deployment` genera las cuatro configuraciones comunes sin sobrescribir archivos existentes. Su formato fue leído por los componentes; no se conectó a las direcciones de documentación.

| Equipo | Componentes | Puertos orientativos |
|---|---|---|
| Laptop 1 (`192.0.2.11`) | Coordinador, worker 1, nodo 1, dashboard | 9600, 9601, 9201/10201 o equivalentes, 8080 |
| Laptop 2 (`192.0.2.12`) | Worker 2, nodo 2, visión multicámara | 9602, 9202/10202 o equivalentes, 9700 |
| Laptop 3 (`192.0.2.13`) | Worker 3, nodo 3, cuarta réplica lógica cuando corresponde | 9603, 9203/10203 o equivalentes; PBFT 9404/10404, Hashgraph 9504/10504 |
| Teléfono | Navegador móvil autorizado | URL del dashboard; no escucha TCP de consenso |

Orden: iniciar los nodos del algoritmo elegido; luego coordinador/workers si se usan; después visión con modelo/participantes/token disponibles; finalmente dashboard. Las cámaras pueden estar en cualquier ubicación autorizada, no se presume conexión física a una laptop. Iniciar cada nodo Raft, por ejemplo, con `java -cp build/java sentinel.consensus.raft.RaftMain --config data/deployment/raft.conf --id r1` (r2/r3 en sus laptops). No ejecutar simultáneamente todos los algoritmos si no se necesitan. La cuarta réplica lógica no es una cuarta máquina física y perder la laptop que ejecuta dos réplicas excede f=1.

Visión en laptop 2 debe escuchar explícitamente `--host IP_LAPTOP2`; dashboard en laptop 1: `--host IP_LAPTOP1 --vision IP_LAPTOP2:9700 --vision-token RUTA_TOKEN --access-token-file RUTA_TOKEN_LECTURA`. Compartir solo los tokens necesarios por un canal local autorizado; no incluirlos en Git. Para navegador del teléfono: `http://IP_LAPTOP1:8080`, introducir su token y consultar; la instalación PWA solo se intentará con HTTPS y certificado confiable aprobado. Ninguno de estos pasos modifica el firewall. Para LAN y Wi-Fi se verifica conectividad hacia los puertos autorizados antes de la demo. No se ha probado físicamente ese despliegue.

Verificación visual manual pendiente: abrir la web en 360, 390, 768, 1280 y 1920 px; comprobar ausencia de desborde, controles de al menos 44 px, navegación, aviso DEMO, Hashgraph sin líder, cambio de nodo atrasado, filtros/páginas, cámara desconectada/recuperada, estados del laboratorio y evidencia válida/corrupta/ausente. Revisar en un teléfono real y, en contexto seguro, instalar la PWA y comprobar que la caché solo contiene interfaz estática. Esa lista no se contabilizó como ejecutada.

Fallos frecuentes: puerto ocupado (elegir rango/directorio propio sin matar al dueño), modelo no encontrado (revisar `SENTINEL_DATA_DIR`), fuente/modelo incompatibles (no mezclar fixtures y facial), 401 (token de lectura), 403 (origen, clúster o evidencia no autorizados), 422 (integridad), pendientes prolongados (quorum/conectividad/verificador PBFT) y capacidad de outbox agotada (conservar y revisar registros; no se borran automáticamente). Detención por Ctrl+C de cada componente; el supervisor interactivo gestiona solo sus procesos.

### Matriz y preparación posterior

| Requisito | Evidencia de esta continuación | Estado |
|---|---|---|
| Tres fuentes concurrentes y continuidad | VS-07/08/17, fuentes sintéticas, pausa/recuperación | Probado localmente y entre procesos |
| Cámaras IP/USB/MJPEG/video | Configuración y aislamiento nativo con timeout | Implementado; dispositivos/OpenCV PENDING |
| Modelo, actualización e inferencia | Hash/dimensiones/extractor, referencia estable y rollback | Fixtures verificados; facial real PENDING |
| Eventos y outbox durable | Persistencia previa, identidades estables, quorum/reinicio, ausencia de duplicados | Probado con TCP real |
| Cuatro consensos | Raft y alternativas; PBFT con verificación autenticada | Probado en una laptop |
| Evidencias autorizadas | Hash, límites, fragmentos, tipo, consulta y error de integridad | Probado con PNG sintético; replicación definitiva PENDING X |
| Cliente vigilante | Vistas, cámaras, historial, registro individual, workers, CSV y separación de clústeres | HTTP/TCP y lógica verificados; visual PENDING |
| Cliente móvil | Web responsive, manifiesto y SW sin caché de datos sensibles | Implementado; teléfono/instalación PWA PENDING; Android nativo PENDING |
| Dos SO | Windows y regresión portable/Hashgraph en WSL | PARCIAL; visión/entrenamiento WSL sin dependencias |
| Tres laptops y Wi-Fi/LAN | Configuraciones y comandos | PENDING físico |
| Seguridad del equipo | Diagnóstico y alternativas aprobadas, sin desactivar políticas | Bloqueos de entorno conservados explícitamente |

Archivos principales nuevos: `camera_manager`, `frame_buffer`, `config`, `evidence`, `outbox`, `protocol` y `server` de visión; `client/extensions.py` y `laboratory.py`; manifiesto, service worker e icono; ejemplos de cámaras/despliegue; lanzador/diagnóstico/scripts; benchmark de visión y pruebas VS/UI2. Se ampliaron cámara, processor, Recognizer, events, sender, CLI, cliente/dashboard y el comando Go PBFT. En entrenamiento solo se adaptó la búsqueda de Haar local para el mismo preprocesamiento compartido. No se crearon README ni informes Markdown independientes. Los resultados técnicos quedan en `build/` y los datos de ejecución en directorios ignorados.

X queda preparada para cerrar recuperación/replicación de evidencias y despliegue extremo a extremo. XI queda preparada para una campaña de fallos más amplia. No se implementaron replicación definitiva, compactación, benchmarks de 100k/1M, auditoría adversarial exhaustiva, PDF ni presentación. Mensaje de commit sugerido, únicamente como texto: `feat: visión multicámara con outbox durable y vigilante web móvil`. El registro Git y la verificación estructurada de esta entrega están en `build/viii-ixb-verification.json`.


Estado Git acumulativo de la entrega: rama `dev`, 33 rutas modificadas en status y 59 archivos nuevos conservados (32 ya existían al iniciar esta continuación y se añadieron 27). `git diff --stat` registra cambios de contenido en 31 archivos existentes y excluye los nuevos; las otras dos rutas de status no presentan diferencia de contenido. `git diff --check` terminó con código 0. El listado y stat exactos están en `build/viii-ixb-verification.json`. No se ejecutaron escrituras Git, instalaciones ni cambios de política.

## Sprint final X–XIII — 17 de diciembre de 2026

Los resultados anteriores son históricos. Los siguientes pertenecen al sprint final; ningún resultado local o WSL representa tres laptops físicas.

### Bloque 1: evidencia y fallos

`storage/blobs.py` implementa repositorios autenticados por HMAC sobre TCP nativo con framing acotado. El servicio usa un ámbito de clúster/repositorio y acepta hashes, nunca rutas remotas. BLOB_BEGIN reserva tamaño; BLOB_CHUNK valida offset, longitud y hash del fragmento (24 000 bytes); BLOB_FINISH verifica tamaño, SHA-256 y tipo PNG/JPEG antes de publicar mediante EvidenceStore. Hay fsync, publicación atómica, exclusión de propietario, registro SQLite WAL/FULL, 16 transferencias simultáneas, archivo máximo de 4 MiB, reserva de disco de 256 MiB y caducidad de temporales propios de 600 s. El servidor reutiliza los límites de conexiones e hilos de GossipServer. La reanudación consulta el offset durable; no confunde un archivo parcial con un objeto disponible. El contenido confirmado no se elimina al detener servicios.

La cola SQLite de Replicator enlaza hash, destino, transferencia y comprobante. `OutboxSender` aplica la política A cuando se configura `--blob-config`: primero verifica copias, después envía el evento con sus mismos eid/rid. Si faltan copias conserva el evento en ERROR_RETRYABLE con detalle WAITING_EVIDENCE; al llegar al límite de intentos queda ERROR_TERMINAL conservado para revisión/reintento manual. No existe transacción atómica entre archivo y consenso: puede quedar un archivo sin evento si ocurre un fallo entre ambos; también puede existir un evento confirmado cuyo comprobante local todavía no se guardó. La recuperación reusa identidades y deduplica. Un ACK_PENDING jamás se cuenta como COMMITTED.

Modo `local-demo`: exige dos repositorios lógicos, informa sus copias y mantiene `replicated=false` en un único host. Modo `physical`: además exige dos dominios y hosts distintos, direcciones no loopback y atestación operativa `physical_verified=true`, que **solo debe establecer el equipo después de verificar físicamente las laptops**. El servicio no descubre independencia física a partir de nombres/IP. El ejemplo comienza con esta atestación desactivada. HMAC autentica/integridad, no cifra contenido; usar únicamente la LAN autorizada y no publicar el token. SHA-256 de un evento no sustituye disponibilidad del archivo. El modo antiguo sin blob-config sigue indicando local-only.

El dashboard con `--blob-config` exige que el hash figure en un evento confirmado consultado para ese clúster. Descarga y verifica cada fragmento y el hash final; prueba repositorios alternativos si el primero cae o está corrupto. Su historial y descarga no dependen del proceso de visión. La réplica del dashboard se accede mediante otra URL: no se implementó balanceador ni failover HTTP automático. Una descarga íntegra no demuestra dos copias disponibles: su metadato `replicated=null` mantiene esa distinción.

Pruebas reales: `python -m unittest tests.integration.test_blobs -v`: **5 PASS**, incluyendo archivo sintético mayor de 64 KiB, deduplicación, parcial invisible, errores de orden/hash/límite/autenticación/ruta, offset después de reinicio, política física rechazada en loopback, outbox reiniciado sin cambiar identidad, Raft TCP y dashboard alternativo sin visión/primer repositorio. Log: `build/blobs-integration.log`. Recuperación del coordinador: `build/coordinator-recovery.log`, PASS; conserva el modelo activo al caer y exige un trabajo nuevo al reiniciar (los jobs no se persisten).

`python scripts/run-faults.py` registra los procesos propios, sus comandos y PID en un directorio nuevo, provoca caída de un nodo, pérdida de quorum y reincorporación, y verifica ids, contenido/hash y orden de aplicación. No usa firewall ni mata procesos ajenos. Los datos/logs quedan preservados. La primera campaña detectó un defecto real: ClusterSender volvía al primer miembro caído en cada intento. Se corrigió recorriendo los destinos autorizados conservando identidades; la campaña corregida registra Raft/Multi-Paxos/PBFT con 11/11, cero duplicados y cero confirmaciones perdidas (`build/faults-corrected/results.json`). Hashgraph requiere una comprobación adicional de reincorporación; un timeout de lectura transitorio se conserva como fallo inicial, no como éxito. Los escenarios bizantinos/Promise/Accepted/forks se contrastan con las suites específicas existentes; esta campaña no prueba todas las combinaciones adversariales ni demuestra aBFT de Hashgraph.

El ejecutable Go nuevo tuvo un rechazo inicial WinError 4551 de Control de aplicaciones (`build/comparative-pbft-smoke/.../result.json`). Una compilación/ejecución normal posterior funcionó en la campaña PBFT, sin cambiar políticas ni protecciones. OpenCV, navegador, teléfono y tres laptops mantienen sus restricciones anteriores.

```text
python scripts/run-lab-demo.py --base-port 19200 --port 18080 --vision-port 19700 --blob-base-port 19800
python scripts/run-faults.py --algorithm raft --timeout 240
python -m unittest tests.integration.test_blobs -v
```

El lanzador local ahora inicia ocho procesos propios: tres repositorios, tres nodos Raft, visión sintética y dashboard. Espera repositorios/líder, conserva directorios y tokens, y detiene solo sus hijos. Verificación acotada: `build/lab-final-check.log`, salida 0, puertos alternativos 20201–3/21201–3/29801–3, visión 29700 y web 28080. LAN y copia en laptops independientes permanecen **PENDING**.

Cierre del control de reincorporación: Hashgraph confirmó **11/11**, cero pendientes, duplicados o confirmaciones perdidas; historial idéntico y todos los hijos detenidos (`build/faults-hg-recheck/results.json`). Su recuperación observada fue 23,875 s y convergencia final 5,563 s; el intervalo desde caída hasta primera confirmación fue 5,422 s. Raft: 0,937 s de recuperación; Multi-Paxos: 0,984 s; PBFT: 0,469 s. Estas mediciones son de la campaña funcional local, con distinta víctima/semántica por algoritmo; no constituyen comparación estadística aislada de elección. `election_ms=null` evita inventar una medida que no se instrumentó por separado. Las campañas diagnósticas fallidas se conservan junto con la corrección. Regresión acotada de outbox y extensiones: **14 PASS**, `build/block1-regression.log`.

### Bloque 2: metodología común

`scripts/run-benchmarks.py` ejecuta consensos secuencialmente mediante `benchmark/experiment.py`, en directorios nuevos y sin sobrescribir datos. Quick prepara 1k/10k por algoritmo; full añade 100k/1M y repeticiones configurables. Máximo autorizado: 600 s por experimento completo; el reloj incluye preparación del clúster, envío y verificación. El watchdog cierra solo los procesos propios al vencer el plazo; limpieza y escritura del informe ocurren después. La campaña inicial usa 120 s por corrida para reservar tiempo a XIII. SUCCESS exige todas las confirmaciones, historial de aplicación idéntico entre cuatro nodos, ids/hash/contenido esperados sin duplicados y procesos detenidos; TIMEOUT/FAILED/INVALID_RESULT nunca se muestran como carga completada.

Todos los algoritmos reciben los mismos eventos sintéticos canónicos (valor de 128 bytes, timestamp fijo más índice), cuatro nodos lógicos en Windows, un host/loopback, ocho clientes, persistencia habilitada. Cada cliente mantiene una operación lógica hasta confirmar y luego toma la siguiente; latencia incluye reintentos con identidad estable. PBFT conserva Ed25519, certificado y f+1 respuestas autenticadas coincidentes mediante un verificador Go persistente por cliente (`verify-stream`, solo entrada/salida local del auxiliar; la comunicación distribuida continúa siendo TCP). Hashgraph usa Ed25519. Los algoritmos CFT no adquieren por ello una garantía bizantina. No se comparan hashes internos de motores; se compara la secuencia (eid, SHA-256 del evento). El throughput usa confirmaciones válidas sobre la ventana común, incluyendo arranque y convergencia; no equivale al throughput de estado estable histórico.

CSV exporta métricas comunes, percentiles, estado y convergencia; JSON agrega configuración, versiones, RAM/CPU, hashes y cierre de procesos. Métricas sin instrumentación quedan null/celda vacía: mensajes/bytes de consenso, elección y recovery durante carga normal. Memoria de réplicas se muestrea, con límite conservador de RSS combinado de 2 GiB; RESOURCE_LIMIT es fallo, no éxito. Los datos grandes están preparados, sin afirmar ejecución. El dashboard admite columnas nuevas y diferencia estados completos/parciales; no convierte NA en cero.

```text
python scripts/run-benchmarks.py --mode quick --timeout 120
python scripts/run-benchmarks.py --mode full --timeout 600 --repetitions 3
python scripts/run-benchmarks.py --algorithm raft --events 1000 --nodes 4 --clients 8
```

### Bloque 3: despliegue y operación autorizada

El enunciado original no se encontró entre los PDF/DOCX del repositorio. La matriz de abajo usa los 44 requisitos del encargo recibido; no atribuye ponderaciones oficiales ni una nota. Las fases X–XIII quedan implementadas para los escenarios indicados; su alcance físico y las campañas completas pendientes permanecen explícitos.

Diagnóstico reproducible: `python scripts/check-env.py --config config/cluster-raft3.example.conf` (usar el nombre real del `.conf` que se vaya a desplegar). El resultado queda en `build/environment-final.json`; el diagnóstico no instala, cambia firewall ni modifica políticas. La disponibilidad de un ejecutable de navegador no es una validación visual. Un puerto libre en loopback no acredita la interfaz LAN. OpenCV se prueba en un subproceso aislado y su error se conserva; ante el bloqueo actual, usar exclusivamente fixtures sintéticos no biométricos.

Desde la raíz del proyecto, preparar ejemplos **reemplazando** las tres IP por las del equipo; no ejecutar direcciones reservadas como si fueran reales:

```text
python scripts/make-lab-config.py --ip-laptop1 192.168.1.11 --ip-laptop2 192.168.1.12 --ip-laptop3 192.168.1.13 --output data/deployment
python scripts/run-system.py --profile laptop1 --algorithm raft --root data/deployment --action plan
python scripts/run-system.py --profile laptop2 --algorithm raft --root data/deployment --action plan
python scripts/run-system.py --profile laptop3 --algorithm raft --root data/deployment --action plan
```

No se sobrescriben configuraciones existentes. El generador crea los cuatro `.conf`, cuatro `*-blobs.json`, `deployment.json` y tokens aleatorios **en el directorio de datos ignorado**. Generar una sola vez; distribuir de forma privada las mismas configuraciones/tokens y el mismo dataset sintético a las tres laptops. No generar tokens distintos por laptop para una misma sesión. No publicar tokens ni copiar fotografías/modelos privados. `--prepare-synthetic` crea únicamente fixtures sintéticos y un modelo local si faltan. Para demostrar transferencia real del modelo, entrenar en el coordinador y usar `ai.vision.server --model-remote IP_LAPTOP_1:9600 --training-token data/deployment/training.token`; verificar la versión y hash descargados, sin confundir un modelo entrenado localmente con una descarga.

| Laptop | Consenso | Servicios | Puertos propios adicionales |
|---|---|---|---|
| 1 | r1 / p1 / b1 / h1 | coordinador, worker 1, web principal, evidencia e1 | 9600, 9601, 8080, 9801 |
| 2 | r2 / p2 / b2 / h2 | worker 2, visión sintética, evidencia e2 | 9602, 9700, 9802 |
| 3 | r3 / p3 / b3+b4 / h3+h4 | worker 3, web alternativo, evidencia e3 | 9603, 8081, 9803 |

Solo un consenso se inicia por perfil: Raft aplicación 9201–9203/RPC 10201–10203; Multi-Paxos 9301–9303/10301–10303; PBFT 9401–9404/10401–10404; Hashgraph 9501–9504/gossip 10501–10504. Modelos y entrenamiento comparten el endpoint TCP autenticado 9600 por fragmentos; no existe un puerto HTTP de modelos distribuido. Visión 9700 es TCP, web 8080/8081 es HTTP de presentación. No abrir estos servicios a Internet.

Antes de PBFT/Hashgraph, el operador genera claves en un equipo de confianza con las herramientas existentes y entrega a cada réplica **solo su privada y todas las públicas**. Laptop 3 recibe las privadas de sus dos réplicas. Nunca entregar todas las privadas a todas las laptops. Usar un directorio por algoritmo, `data/deployment/keys/pbft` o `.../hashgraph`, y no empaquetarlo. La pérdida/rotación de claves requiere preservar la identidad del almacenamiento: no improvisar una identidad nueva encima del historial existente.

```text
python scripts/run-system.py --profile laptop1 --algorithm raft --root data/deployment --action run --compile --prepare-synthetic
python scripts/run-system.py --profile laptop2 --algorithm raft --root data/deployment --action run --compile --prepare-synthetic
python scripts/run-system.py --profile laptop3 --algorithm raft --root data/deployment --action run --compile --prepare-synthetic
python scripts/run-system.py --profile mobile --root data/deployment
python scripts/run-system.py --profile local-demo --action run --duration 30
python scripts/run-system.py --profile benchmark --algorithm pbft --events 1000 --action run
```

Los tres comandos laptop se ejecutan en **sus equipos correspondientes**; la espera TCP inicial acredita escucha, no elección, quorum ni finalización del entrenamiento. Confirmar estas condiciones en el dashboard y el verificador antes de demostrar. Iniciar las tres laptops próximas en el tiempo. El perfil local completo usa Raft, tres fuentes sintéticas y ocho procesos; los cuatro consensos tienen perfiles laptop y benchmark. `ubuntu` prepara/ejecuta el mismo perfil sintético Raft si están disponibles Python, Java y NumPy; no instala dependencias. Windows usa `CREATE_NO_WINDOW` para hijos del supervisor.

Cada supervisor escribe `data/deployment/runs/<id>/supervisor.json`, con identidad, PID, comandos y estado. `status` devuelve la última observación registrada, no una prueba de vida reciente; contrastar TCP/dashboard. `stop` pide parada por identidad al supervisor vivo, no mata PID leídos de archivos. Ctrl+C conserva almacenamiento y detiene únicamente hijos de esa invocación. Si el supervisor se perdió, revisar procesos propios manualmente; no matar por coincidencia de nombre/puerto.

```text
python scripts/run-system.py --action status --run-dir data/deployment/runs/ID
python scripts/run-system.py --action stop --run-dir data/deployment/runs/ID
python scripts/verify-physical.py --deployment data/deployment/deployment.json --config data/deployment/raft.conf --blob-config data/deployment/raft-blobs.json --network LAN --output build/physical-lan-01.json
python scripts/verify-final.py --output build/regression-manual-01
```

**Procedimiento físico pendiente**: anotar hostname/IP/interfaz y ubicación de cada proceso en tres laptops realmente distintas. Windows: `ipconfig`, `Test-NetConnection IP -Port PUERTO`, `Get-NetTCPConnection -State Listen`. Ubuntu: `ip addr`, `ss -ltn`; las sondas Python funcionan sin herramientas de red adicionales. Primero probar aplicación/RPC, luego repositorios/workers/visión y web. Si falla, distinguir servicio no escuchando, IP/interfaz equivocada, aislamiento Wi-Fi y regla de entrada; solicitar al administrador autorizado únicamente los puertos de la tabla, sin desactivar firewall ni aislamiento automáticamente. Probar LAN y Wi-Fi por separado. Desconectar Internet manteniendo la LAN y volver a generar eventos nuevos. Repetir verificador durante carga y después de desconectar/recuperar una réplica. Abrir web principal y alternativo en otra laptop y teléfono, con token introducido localmente. Detener e1 y comprobar descarga íntegra desde otro host; detener visión y comprobar que el historial sigue accesible. Registrar evidencia física, hash/versión, tiempos y resultados por escenario. Solo entonces atestar `physical_verified=true` en la configuración de evidencias. Tres procesos, IP distintas o WSL **no** constituyen prueba de tres máquinas.

La sonda `verify-physical.py` realiza TCP y compara historial de aplicación (hasta 100k eventos); sus resultados no acreditan por sí solos hardware, offline, Wi-Fi, cámara ni PWA y dejan esos campos PENDING. Con cargas mayores usar el verificador del benchmark y declarar el alcance de la muestra. La descarga de una evidencia en el dashboard confirma integridad del objeto, no autenticidad de una persona.

Instalación manual autorizada: usar Python con los paquetes de `requirements.txt`, JDK 21 o superior compilando `--release 21`, Go y OpenSSL ya instalados; en equipos offline preparar previamente instaladores/ruedas aprobados para esa plataforma. No copiar una `.venv` de Windows a Ubuntu. WSL actual carece de Go/NumPy/OpenCV; ejecutar la regresión portable, Java y diagnósticos disponibles; no anunciar una validación completa allí. No ejecutar los ejemplos históricos con `ExecutionPolicy Bypass`: pertenecen al registro anterior; esta entrega usa Python/directos y no evade restricciones. Un contexto HTTP LAN permite la web móvil, pero instalar PWA requiere el contexto seguro correspondiente; navegador, teléfono, instalación y APK siguen sin verificar/no implementado según el caso.

### Matriz de rúbrica del encargo

Estados CUMPLIDO se refieren a implementación y evidencia local indicada, no a la validación física completa. Evidencias: E1 = `build/blobs-integration.log`; E2 = `build/faults-corrected` y `build/faults-hg-recheck`; E3 = `build/comparative-final`; E4 = regresión final; E5 = benchmarks históricos de entrenamiento/visión citados antes. El informe de cierre especifica los conteos definitivos.

| # / Requisito | Implementación / componente | Evidencia | Estado | Limitación / acción pendiente |
|---|---|---|---|---|
| 1 Tres lenguajes | nodes Python/Java/Go, clientes v0.2 | E4/oráculo | CUMPLIDO | Alcance local |
| 2 Dos SO | Python portable/Java Windows+WSL | E4/WSL | PARCIAL | Go/NumPy/OpenCV faltan en WSL |
| 3 TCP nativo | transport, NodeServer, GossipServer | E1/E2/E4 | CUMPLIDO | HTTP solo presentación |
| 4 Concurrencia | workers/hilos/goroutines, cámaras aisladas | E4/E5 | CUMPLIDO | No implica aceleración |
| 5 Distribución | procesos TCP, workers y réplicas | E1/E2 | PARCIAL | Tres hosts pendientes |
| 6 Raft | nodes/java/consensus/raft | E2/E3/E4 | CUMPLIDO | Prueba física pendiente |
| 7 Multi-Paxos | nodes/java/consensus/multipaxos | E2/E3/E4 | CUMPLIDO | Benchmark timeout conserva límite |
| 8 PBFT | nodes/go/consensus/pbft, f+1 cliente | E2/E3/E4 | CUMPLIDO | n=4, f=1; no más de un bizantino |
| 9 Hashgraph | DAG/gossip/virtual_vote | E2/E4 | PARCIAL | Variante conservadora, sin prueba completa aBFT |
| 10 Persistencia | journals, SQLite WAL/FULL, fsync | E1/E2/E4 | CUMPLIDO | Corte eléctrico físico no probado |
| 11 Máquina de estado | aplicación canónica/deduplicación | E2/E4 | CUMPLIDO | Comparar prefijo equivalente |
| 12 Consistencia | aplicación eid/hash/orden | E1/E2/E3 | CUMPLIDO | No igualdad transitoria ni prueba formal |
| 13 Fallos | run-faults, suites específicas | E2/E4 | PARCIAL | No campaña adversarial exhaustiva/particiones físicas |
| 14 Entrenamiento secuencial | training.pipeline | E4/E5 | CUMPLIDO | Sintético |
| 15 Extracción distribuida | worker/coordinator TCP | E4/E5 | CUMPLIDO | No entrenamiento totalmente distribuido |
| 16 Ajuste global | softmax centralizado | E4/E5 | CUMPLIDO | Cuello de botella central |
| 17 Pesos persistentes | ModelStore/versiones/hash/rollback | E4/E5 | CUMPLIDO | Modelos privados no incluidos |
| 18 Muestras autorizadas | manifest/validación/hash/particiones | E4 | PARCIAL | Sin validación facial real nueva |
| 19 Tres workers | tres procesos TCP | E4/E5 | PARCIAL | Falta distribución física |
| 20 Tres fuentes | CameraManager/buffers acotados | E4/E5 | CUMPLIDO | Fuentes sintéticas |
| 21 Tres cámaras IP | ejemplos deshabilitados | diagnóstico | PENDIENTE | Probar hardware autorizado/OpenCV |
| 22 Visión | inferencia/modelo/buffers sintéticos | E4/E5 | PARCIAL | OpenCV nativo bloqueado |
| 23 Evaluación facial real | requisito separado | sin evidencia | PENDIENTE | No añadir identificación en este sprint |
| 24 Eventos | SENTINEL/0.2 + outbox | E1/E2/E4 | CUMPLIDO | Identidades estables |
| 25 Evidencias | SHA-256/PNG/JPEG/verificación | E1 | CUMPLIDO | Datos sintéticos |
| 26 Archivos replicados | storage.blobs, política A | E1 | PARCIAL | Copias lógicas probadas; dominios físicos pendientes |
| 27 Vigilante web | server/extensions/static | E1/E4 | PARCIAL | UI visual de navegador pendiente |
| 28 Móvil | responsive/PWA preparada | E4 lógico | PENDIENTE | Teléfono/PWA no probados; sin APK |
| 29 Registro individual | Laboratory/Outbox/eid/rid | E4 | CUMPLIDO | Solo sintético explícito/lab habilitado |
| 30 Monitor workers | JOB_STATUS/HEARTBEAT | E4 | CUMPLIDO | Coordinador reiniciado exige nuevo job |
| 31 Visión caída | historial/desacople/repositorios | E1/E4 | CUMPLIDO | Web alternativo por URL manual |
| 32 LAN | configuración/verificador/perfiles | ejemplos | PENDIENTE | Ejecutar en tres laptops |
| 33 Wi-Fi | procedimiento/sondas | ejemplos | PENDIENTE | Registrar aislamiento/latencia reales |
| 34 Offline | stdlib/activos locales | E1/E2/E4 | PARCIAL | Falta prueba con Internet físicamente desconectado |
| 35 Comparación algoritmos | orquestador CSV/JSON común | E3 | PARCIAL | Una repetición, timeout/hosts locales |
| 36 Carga 1k | quick, cuatro algoritmos | E3 | PARCIAL | Diferenciar SUCCESS y TIMEOUT |
| 37 Carga 10k | quick, cuatro algoritmos | E3 | PARCIAL | Diferenciar validación completa y pendiente |
| 38 Carga 100k | full/orquestador | comando | PARCIAL | Registrar corrida grande y límite; no asumir completa |
| 39 Carga 1M | full/orquestador | comando | PENDIENTE | Preparada, ejecución no verificada |
| 40 Máximo 600 s | timeout/watchdog/cierre propio | E3/control de timeout | CUMPLIDO | Campaña inicial usa 120 s |
| 41 Fuente | árbol actual + manifiesto untracked | package-source | CUMPLIDO | Cristian realiza Git/ZIP después de revisar |
| 42 Informe | README central y resultados | este archivo | PARCIAL | Formato oficial/enunciado no disponible |
| 43 Presentación | guion aquí | este archivo | PENDIENTE | Diapositivas no solicitadas como archivo en el sprint |
| 44 Video | sin grabación nueva | sin evidencia | PENDIENTE | Grabar/editar y rotular pruebas reales |

### Guion de exposición y contingencias

1. Explicar TCP distribuido y HTTP de presentación; mostrar diagrama y responsabilidades de Python/Java/Go de las secciones iniciales.
2. Mostrar las tres laptops reales con hostnames/IP; si no están, anunciar explícitamente contingencia local.
3. Ejecutar `check-env.py` y sondas de aplicación/RPC/repositorios; conservar JSON por red.
4. Iniciar perfiles laptop1/2/3 del mismo algoritmo y configuración; revisar logs/identidades.
5. Mostrar líder/quorum en CFT/PBFT o gossip/finalización en Hashgraph; no llamar líder a una réplica HG.
6. Mostrar manifiesto sintético y entrenamiento secuencial frente a extracción distribuida con ajuste global central.
7. Mostrar heartbeat de tres workers y una reasignación controlada; explicar que un job no se reanuda tras caer el coordinador.
8. Mostrar tres fuentes sintéticas concurrentes y buffers/descarte/FPS; cámaras IP solo si se verificaron realmente.
9. Generar un evento sintético individual con identidad estable, más eventos de visión sintética.
10. Esperar COMMITTED; enseñar ACK_PENDING/reintento sin inventar confirmación.
11. Mostrar hash/archivo íntegro y copias; apagar un repositorio propio y recuperar desde otro.
12. Consultar historial y evidencia desde vigilante, incluso tras detener visión.
13. Abrir URL en teléfono si existe y registrar resultado; no afirmar instalación PWA/APK por diseño responsive.
14. Provocar una caída usando campaña propia o Ctrl+C del nodo identificado, nunca matar un PID ajeno.
15. Mostrar operaciones posteriores y ausencia de confirmación al perder quorum.
16. Reiniciar el mismo nodo con sus mismos datos y claves.
17. Verificar convergencia del historial, ids/hash/orden y ausencia de duplicados/pérdidas.
18. Abrir CSV/JSON de esta campaña y distinguir SUCCESS, TIMEOUT, FAILED y resultados históricos.
19. Exponer límites: variante HG, extracción/ajuste, evidencia física, dependencias bloqueadas, pruebas de UI y móvil.

Contingencia A: tres laptops verificadas, red real, fuentes/cliente físico disponibles y límites declarados. B: procesos locales con almacenamiento independiente, un host y fallo de proceso; **no** representa fallo físico de laptop. C: fixtures sintéticos reproducibles para consensos/entrenamiento/visión no identificativa, sin afirmar cámaras ni precisión facial. Un video histórico se presenta como grabación identificada y no sustituye una demostración en vivo.

### Entrega y preguntas técnicas

`python scripts/package-source.py --manifest build/package-manifest.json` crea solo un inventario revisable con SHA-256 y tamaño, incluyendo fuentes untracked. Excluye datos, build, venv, cachés, tokens, claves, fotos, modelos, configuración local y enlaces fuera del árbol; escanea marcadores de claves privadas sin imprimir contenido. Revisar rutas/hallazgos y verificar requisitos oficiales. Después de esa revisión, el operador puede ejecutar `python scripts/package-source.py --manifest build/package-manifest.json --write-zip build/SENTINEL-D-source.zip`. Rechaza cambios de inventario, hallazgos o ZIP existente. No se crea el ZIP definitivo automáticamente. Resultados de ejecución se entregan por separado tras revisión, no mediante copiar todo `build/`. No se usa git archive porque omitiría fuentes nuevas.

Checklist del 18/12: cargar equipos/cables; llevar herramientas/paquetes aprobados offline y fuente revisada; sustituir IP; sincronizar config/token/dataset; repartir únicamente claves propias; verificar puertos/interfaz/red; verificar políticas físicas de evidencia; confirmar quorum/modelo; ensayar fallo/reincorporación; preparar CSV/JSON; probar teléfono/navegador reales si están disponibles; grabar resultados con etiquetas; anunciar pendientes; revisar manifiesto; Cristian realiza Git personalmente.

| Pregunta | Respuesta breve |
|---|---|
| 1 ¿Qué ordena el consenso? | Eventos canónicos de aplicación; el binario se conserva en repositorios aparte. |
| 2 ¿Por qué un hash no replica el archivo? | Solo identifica contenido; se necesitan copias durables verificadas y destinos disponibles. |
| 3 ¿Qué significa COMMITTED? | Decisión del motor validada según el algoritmo, no mera recepción/ACK_PENDING. |
| 4 ¿Cómo se evitan duplicados tras timeout? | Persistir eid/rid y contenido, reintentar con la misma identidad y deduplicar en la máquina de estado. |
| 5 ¿Qué protege Raft? | Seguridad con fallos de caída y mayoría; no ofrece tolerancia bizantina. |
| 6 ¿Para qué existe el ballot de Paxos? | Ordena propuestas; fase 1 recupera valores aceptados antes de proponer en fase 2. |
| 7 ¿Cuántos fallos tolera PBFT con cuatro nodos? | f=1, con quorum de 2f+1 y cliente exigiendo f+1 respuestas autenticadas coincidentes. |
| 8 ¿Hashgraph elige líder? | Esta implementación usa gossip, DAG y votación virtual; no un líder de aplicación. |
| 9 ¿Es una prueba completa aBFT? | No; la variante y los escenarios probados están acotados. |
| 10 ¿Qué pasa sin quorum? | Se conservan operaciones pendientes; no se informa una nueva confirmación válida. |
| 11 ¿Cómo se publica evidencia? | Fragmentos acotados, tamaño/orden/hash, fsync y publicación atómica después de validar. |
| 12 ¿Evento y archivo son una transacción? | No; política A reduce la ventana, pero pueden quedar blobs huérfanos o comprobantes por recuperar. |
| 13 ¿Dos procesos son dos dominios físicos? | No; una caída del mismo host afecta ambos. |
| 14 ¿El entrenamiento es completamente distribuido? | No; se distribuye extracción, se agregan resultados y el ajuste softmax es central. |
| 15 ¿Cómo medir speedup/eficiencia? | T_secuencial/T_paralelo; dividir después por workers. Puede resultar menor que uno. |
| 16 ¿Cómo evitar fuga train/eval? | Particiones y hashes del manifiesto validados, sin reutilizar muestras entre conjuntos. |
| 17 ¿Por qué descartar frames? | Buffers acotados priorizan actualidad y evitan crecimiento de memoria cuando el procesamiento se atrasa. |
| 18 ¿Qué ocurre al caer visión? | El dashboard sigue leyendo consenso y repositorios; no genera nuevos frames hasta recuperar visión. |
| 19 ¿Qué cuenta throughput? | Confirmaciones válidas por ventana de medición, declarando arranque/verificación y timeout. |
| 20 ¿Qué falta para afirmar despliegue físico? | Evidencia observada de hosts/red/cámaras/móvil reales y recuperación, separada de multiproceso/WSL. |
