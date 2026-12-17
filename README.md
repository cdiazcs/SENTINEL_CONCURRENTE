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
        WEB["Cliente vigilante (pendiente)"]
    end
    subgraph Nodo["Nodo (uno por laptop)"]
        TCP["Servidor TCP<br/>v0.1 + v0.2"]
        APP["ApplicationHandler"]
        CS["ConsensusService<br/>(hoy: Standalone)"]
        WAL[("WAL + metadatos<br/>data_dir/")]
        SM["Máquina de estado<br/>determinista"]
        OBJ[("Evidencias<br/>SHA-256")]
    end
    CLI & VIS & WEB -->|"trama 4 B + UTF-8"| TCP --> APP --> CS
    CS -. "Fase III+: Raft, Multi-Paxos, PBFT, Hashgraph" .-> WAL
    WAL -->|"solo entradas confirmadas"| SM
    CS -.-> OBJ
```

| Bloque | Estado real |
|---|---|
| Transporte TCP y protocolo v0.2 en Python, Java y Go | Implementado y probado entre procesos reales (matriz 3x3) |
| WAL, metadatos, recuperación, máquina de estado y evidencias (Java) | Implementado y probado localmente (Fase II) |
| `ConsensusService` | Interfaz lista. El nodo normal usa `StandaloneService`, que no confirma nada |
| Raft, Multi-Paxos, PBFT distribuido y Hashgraph corregido | Pendientes (fases III a VI) |
| Entrenamiento distribuido, cámaras IP, cliente vigilante y benchmarks | Pendientes (fases VII a XII) |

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
| `nodes/java/src/sentinel/` | `transport`, `protocol/v2`, `event`, `config`, `node`, `consensus`, `storage` y `statemachine` |
| `nodes/java/test/sentinel/` | Suite Java propia (sin dependencias), con el harness y el benchmark de almacenamiento |
| `nodes/go/` | Nodo Go: `protocol`, `transport`, `app`, `client`, `config` y `cmd` |
| `ai/training/`, `ai/vision/` | Entrenamiento y visión |
| `consensus/` | `pbft/` (Go, modelo de un solo proceso) y `hashgraph/` (Python, parcial) |
| `tests/` | `smoke.py` original, pruebas Python (`tests/python`) y cruzadas (`tests/integration`) |
| `scripts/` | `check-env` y `verify-phase1` (PowerShell y Bash) |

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
5. Si hay una cola incompleta (`TORN`) o dañada (`CORRUPT`), todos sus índices son mayores que `commitIndex`, porque el paso 4 descartó el otro caso. Entonces se copia a `wal/quarantine/` y se trunca, y la recuperación verifica de nuevo el archivo.

**Deduplicación (determinista, reconstruida solo con lo confirmado):**

| Caso | Resultado |
|---|---|
| Mismo `eid` y mismo hash | `DUPLICATE`: no se repite el evento y se devuelve la referencia al original (SM-04, SM-11) |
| Mismo `eid` con otro hash | `EID_CONFLICT`: gana siempre el primero confirmado (SM-05) |
| Distinto `eid` con mismo contenido | Son operaciones distintas: la identidad es el `eid` |
| `rid` ya usado para otro `eid` | `RID_CONFLICT`: no se aplica. El alcance es todo el log confirmado del clúster (SM-13) |
| Reintento después de reiniciar | Se detecta igual, porque el índice se reconstruye del WAL confirmado |

**Concurrencia:**

| Componente | Mecanismo |
|---|---|
| `DurableLog` | `ReentrantReadWriteLock`: un escritor y lectores en paralelo |
| `NodeStorage` | Monitor para `commitIndex` y `lastApplied`, con lecturas `volatile` |
| `EventStateMachine` | `ReentrantReadWriteLock` |
| `EvidenceStore` | Temporal único por escritura más rename. Dos escrituras del mismo contenido producen un solo objeto (B-06) |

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
| Raft | PENDIENTE (Fase III). Base lista: WAL, `raft.meta` y `ConsensusService` |
| Multi-Paxos | PENDIENTE (Fase IV). Contrato `MultiPaxosAcceptorStore` reservado |
| PBFT | PARCIAL: modelo en un solo proceso (`consensus/pbft`, pruebas Go OK). Falta la versión distribuida por TCP (Fase V) |
| Hashgraph | PARCIAL: DAG y gossip TCP. El orden total no coincide entre nodos (Fase VI) |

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

PENDIENTE (Fase IX). Será HTTP sobre sockets TCP propios, sin frameworks. Usará `GET_EVENTS` con el cursor descrito en la sección 9.

## 15. Configuración de las tres laptops

Formato común (Python, Java y Go leen lo mismo):
- `clave = valor`, con `#` para comentarios.
- Una clave repetida o desconocida es un error.

| Archivo | Contenido |
|---|---|
| `config/cluster.example.conf` | 3 nodos base en 127.0.0.1 (9101 a 9103) |
| `config/cluster-raft3.example.conf` | 3 nodos Raft (9201 a 9203) |
| `config/cluster-pbft4.example.conf` | 4 nodos PBFT (9401 a 9404) |
| `config/local.example.conf` | El nodo de esta laptop |

**Puertos:**

| Puertos | Uso |
|---|---|
| 9101-9103 | Nodos base |
| 9201-9204 | Raft |
| 9301-9304 | Multi-Paxos |
| 9401-9404 | PBFT |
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

## 17. Pruebas automatizadas

```powershell
powershell -ExecutionPolicy Bypass -File scripts/verify-phase1.ps1     # Java + oráculo + Python + Go + smoke (sh scripts/verify-phase1.sh)
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test     # suite Java completa (-Filter S- / M- / B- / SM- / I2-)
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

Una prueba PENDING no cuenta como aprobada.

## 18. Benchmarks

Los benchmarks de consenso están PENDIENTES (Fase XII).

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
| III | Raft | PENDIENTE | — | — | — |
| IV | Multi-Paxos | PENDIENTE | — | — | — |
| V | PBFT distribuido por TCP | PENDIENTE | — | — | — |
| VI | Corrección de Hashgraph | PENDIENTE | — | — | — |
| VII | Entrenamiento distribuido | PENDIENTE | — | — | — |
| VIII | Visión y cámaras IP | PENDIENTE | — | — | — |
| IX | Cliente vigilante web y móvil | PENDIENTE | — | — | — |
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
| Raft explícito (p. 2) | — | Base de persistencia lista | PENDIENTE (Fase III) |
| CFT + BFT + DAG (p. 1) | `consensus/pbft`, `consensus/hashgraph` | Cuatro algoritmos decididos. PBFT en un solo proceso; Hashgraph con orden divergente | PENDIENTE / PARCIAL |
| Consumo del modelo y eventos con consenso | `ai/vision` → nodo → `ConsensusService` | La visión envía eventos (multiproceso). El nodo responde `NOT_IMPLEMENTED`, nunca `ACK_COMMITTED` | PENDIENTE: falta el consenso |
| Persistencia durable y recuperación | `sentinel.storage`, `sentinel.statemachine` | 51 pruebas; terminación abrupta de un proceso real (multiproceso) en Windows y Ubuntu | CUMPLIDO en un nodo (local y multiproceso); la replicación es PENDIENTE |
| Tres lenguajes, tercero en otro nodo | Nodos y clientes Python, Java y Go | Matriz 3x3, 9/9 (multiproceso) | PARCIAL: falta la prueba entre laptops |
| Dos SO y lenguajes en ambos | Windows 11 + WSL Ubuntu | Java y Python en ambos; Go solo en Windows | PARCIAL |
| Solo sockets nativos, hilos, sin frameworks | Todo el código | Revisión de código | CUMPLIDO en el código actual |
| LAN y Wi-Fi, sin Internet, sin contenedor obligatorio | `config/` | Configuración común de 3 y 4 nodos | PENDIENTE: sin prueba entre equipos |
| Iniciar servidores y workers antes que los clientes | — | — | PENDIENTE |
| Ingreso individual de registros y monitor de workers | — | — | PENDIENTE |
| 1k, 10k, 100k y 1M transacciones; detener si > 10 min | `StorageBench` (solo almacenamiento) | Hasta 100k en almacenamiento local | PENDIENTE para consenso (Fase XII) |
| Continuidad ante fallo | WAL y recuperación | Reinicio y terminación abrupta de un nodo | PARCIAL: sin réplicas todavía |
| Arquitectura y diagramas | README §4 y §10 | Diagramas Mermaid | PARCIAL |
| Informe PDF, presentación, código y video | — | — | PENDIENTE |

## 21. Limitaciones y funcionalidades pendientes

- **Sin consenso:** no hay replicación entre máquinas. Raft, Multi-Paxos, PBFT distribuido y el Hashgraph corregido son las fases III a VI.
- **Almacenamiento:** el WAL es un solo archivo, sin compactación ni snapshots; la máquina de estado está en memoria; el índice de `rid` no tiene límite; y Python y Go todavía no tienen WAL.
- **Durabilidad:** probada ante la terminación abrupta del proceso, no ante cortes de energía. En Windows, Java no puede forzar el directorio después del rename.
- **Laptops:** todas las pruebas son en una sola laptop (y WSL). Faltan la LAN y el Wi-Fi reales.
- **WSL:** faltan Go, numpy y opencv.
- **Pendientes del enunciado:** entrenamiento distribuido real, cámaras IP, cliente vigilante, benchmarks de consenso y entregables (informe, presentación y video).
- **Preguntas abiertas para el profesor:**
  1. ¿Una web responsive cuenta como cliente móvil?
  2. ¿Se puede usar un celular como cámara IP?
  3. ¿Cómo se entregan los pesos del modelo si la entrega es un ZIP de código fuente?
