# Fase II-A: protocolo común v0.2 (Java)

**Autor:** integrante 2 (Cristian), módulo Java · **Rama:** `feature/java-protocol` · **Curso:** CC4P1, UNI 2026-II

Esta fase define y prepara la **comunicación de aplicación** que usarán después Raft y Multi-Paxos.
**No implementa consenso, almacenamiento durable, elección de líder ni replicación.** Un envío de
evento se valida y se responde `NOT_IMPLEMENTED`: nunca hay una confirmación falsa.

- Contrato (borrador para el equipo): [common/PROTOCOL-V02-DRAFT.md](../../common/PROTOCOL-V02-DRAFT.md)
- Test vectors: [common/test-vectors/v02-draft/](../../common/test-vectors/v02-draft/README.md)
- Fases anteriores: [FASE-I-TRANSPORTE.md](FASE-I-TRANSPORTE.md) y [FASE-I-F-AUDITORIA.md](FASE-I-F-AUDITORIA.md)

## 1. Diagnóstico de los módulos existentes (solo lectura)

| Módulo | Formato en la red | Observaciones para v0.2 |
|---|---|---|
| `common/PROTOCOL.md` (v0.1) | trama de 4 bytes + UTF-8; `PING`, `ECHO`, `ERROR UNKNOWN_COMMAND` | Se conserva íntegro; v0.2 viaja dentro de la misma trama. |
| `nodes/python/node.py`, `nodes/go/main.go` | v0.1 | Responden `ERROR UNKNOWN_COMMAND` a v0.2, y el cliente Java lo detecta (P-26b). Sin cambios. |
| `ai/vision/events.py` | JSONL local: `event_id` (uuid4[:12]), `participant_id`, `camera_id`, `timestamp` (ISO **local, sin zona**), `confidence` (float con 4 decimales), `photo_path` | Concepto de evento ya existente; se propone un adaptador (§6). La hora sin zona y `photo_path` son puntos abiertos. |
| `ai/vision/sender.py` | cliente v0.1 | Hace `recv(4)` sin bucle (una cabecera fragmentada se pierde) y decodifica con `errors="replace"`, que es menos estricto que el contrato. Se informa a I1 y no se modifica. |
| `consensus/hashgraph/gossip.py` | **JSON** dentro de la misma cabecera de 4 bytes; tramas de hasta 10 MB; una petición por conexión | Protocolo **interno** de consenso en otros puertos (9201–9203 en esa fase; 9501–9504 desde la Fase I de integración). v0.2 no lo reemplaza. Un JSON enviado a un nodo v0.2 se trata como comando v0.1 desconocido (P-22). |
| `consensus/hashgraph/event.py` | id = SHA-256 del JSON con `sort_keys` | El hash incluye `timestamp` en coma flotante: puede variar entre lenguajes. Por eso v0.2 usa enteros en ms. |
| `ai/training/` | `participants.json` incluye `name` | Dato personal: **nunca** viaja en eventos v0.2. |
| PBFT, dashboard, benchmark | solo README | Sin interfaces que compatibilizar todavía. |

### 1.1 Matriz de compatibilidad

| Emisor → receptor | v0.1 | v0.2 | Resultado verificado |
|---|---|---|---|
| Cliente Java → nodo Java | ✔ | ✔ | P-19 a P-23, P-26 |
| Cliente Java → nodo Python (sin cambios) | ✔ | ✘ (el par responde `ERROR UNKNOWN_COMMAND`) | C-21 (v0.1) y P-26b (v0.2 detectado como no soportado) |
| Cliente Java → nodo Go (sin cambios) | ✔ esperado | ✘ esperado | **PENDING**: Go no está instalado |
| `tests/smoke.py` (v0.1) → nodo Java con router | ✔ | — | C-23 |
| `vision/sender.py` (v0.1 ECHO) → nodo Java | ✔ por contrato | — | No ejecutado en esta fase |
| Gossip JSON del hashgraph → nodo Java | `ERROR UNKNOWN_COMMAND` | — | P-22; no deben mezclarse puertos |
| Implementación Python v0.2 | — | oráculo de vectores | P-28c: 148/148 casos coinciden |

## 2. Arquitectura

```mermaid
flowchart LR
  subgraph Cliente
    CLI[ClientMain / Client.java] --> V2C[V2Client]
    V2C --> TC[TcpClient<br/>lock por conexión<br/>exchange / exchangeIdempotent]
  end
  TC -- "trama 4 B + UTF-8" --> TS
  subgraph Nodo Java
    TS[TcpServer<br/>pool acotado] --> CH[ConnectionHandler]
    CH --> R{ProtocolRouter<br/>¿empieza por SENTINEL/?}
    R -- no --> V1[CommandHandler v0.1<br/>PING / ECHO]
    R -- sí --> APP[ApplicationHandler v0.2]
    APP --> PC[ProtocolCodec<br/>etapas A, B, C]
    PC --> MV[MessageValidator]
    MV --> EC[EventCodec / EventValidator]
    APP -. stats .-> TS
  end
  EC --> EH[EventHasher<br/>SHA-256]
```

| Paquete y clase | Responsabilidad |
|---|---|
| `protocol.ProtocolRouter` | Decide entre v0.1 y v0.2 por el prefijo `SENTINEL/` y cuenta `v1_requests`. |
| `protocol.v2.Grammar` | Percent-encoding canónico, tokenización `clave=valor`, gramáticas de id, nombre y entero. |
| `protocol.v2.ProtocolCodec` | `encode` y `decode` del mensaje en tres etapas con orden fijo, recuperación del `rid` y construcción de `ERROR`. |
| `protocol.v2.MessageValidator` | Etapa C: campos desconocidos, obligatorios y valores. |
| `protocol.v2.MessageType`, `FieldSpec` | Esquema de los 14 tipos y respuestas permitidas. |
| `protocol.v2.Envelope` | Mensaje inmutable (type, rid, sid, campos). |
| `protocol.v2.ApplicationHandler` | Lógica de la fase: PONG, STATUS, METRICS y NOT_IMPLEMENTED. |
| `protocol.v2.V2Client` | Correlación en la sección crítica y reintentos solo de operaciones idempotentes. |
| `event.*` | Evento sintético: forma canónica, validación y hash. |
| `transport.TcpClient` | Nuevo `exchange(msg, ReplyValidator)`: escribir, leer y validar dentro del lock. |

Archivos modificados de la Fase I: `TcpClient` (generaliza la validación, con la misma sección
crítica), `Main` (instala el router) y `ClientMain` (comandos v0.2). El servidor TCP no cambia:
el router es otro `MessageHandler`.

## 3. v0.1 frente a v0.2

| Aspecto | v0.1 | v0.2 |
|---|---|---|
| Trama | 4 B big-endian + UTF-8 (1..65536) | **la misma** |
| Cuerpo | comando de texto libre | `SENTINEL/0.2 type=… rid=… sid=… k=v…` |
| Correlación | solo por orden en el socket | `rid` en la petición y en la respuesta, más el orden |
| Errores | `ERROR UNKNOWN_COMMAND` | 12 códigos con orden de validación normativo |
| Tipos | PING, ECHO | 14 tipos con esquema |
| Reintentos | PING y ECHO | lecturas con el mismo `rid`; las escrituras nunca |
| Error de mensaje | — | `ERROR` y la conexión sigue abierta (solo una trama inválida la cierra) |

## 4. Gramática (resumen; la versión normativa está en el borrador §3 y §6)

```
SENTINEL/0.2 SP type=<TIPO> [SP rid=<id>] SP sid=<id> *(SP clave=valor)
```

- Exactamente un espacio entre tokens. Después de `type`, `rid` y `sid`, el resto de claves va en
  orden ascendente ASCII.
- Los valores van en percent-encoding sobre los bytes UTF-8: los no reservados (`A-Z a-z 0-9 - . _ ~`)
  van tal cual y el resto como `%XX` con hex en mayúsculas.
- La decodificación es **estricta y canónica**: existe una sola forma válida de escribir cada
  mensaje. Por eso es posible hashear, comparar y probar con vectores byte a byte.

**¿Por qué no JSON?** Lo usa el hashgraph, pero su forma canónica depende de la biblioteca: el
escape de Unicode, `ensure_ascii` y la representación de los números de coma flotante cambian entre
Python, Java y Go. Además, Java no trae un parser JSON en la biblioteca estándar. `clave=valor`
con percent-encoding se implementa en unas 100 líneas en cada lenguaje y su forma canónica es
única. El costo es que no hay anidamiento: un evento dentro de un mensaje se codifica como un
valor.

## 5. Correlación de solicitudes

```mermaid
sequenceDiagram
  participant H as Hilo de aplicación
  participant C as V2Client / TcpClient
  participant N as Nodo Java (router v0.2)
  H->>C: call(SUBMIT_EVENT rid=R)
  Note over C: lock.lock()
  C->>N: trama("SENTINEL/0.2 type=SUBMIT_EVENT rid=R ...")
  N->>N: decode A→B→C, validar el evento
  N-->>C: trama("SENTINEL/0.2 type=ERROR rid=R ... code=NOT_IMPLEMENTED")
  C->>C: correlate(): ¿v0.2? ¿válido? ¿rid == R? ¿tipo permitido?
  alt correlación OK
    Note over C: lock.unlock()
    C-->>H: Envelope ERROR (correlacionado)
  else rid distinto, tipo no permitido o v0.1
    C->>C: cerrar el socket (todavía con el lock)
    Note over C: lock.unlock()
    C-->>H: TransportException UNEXPECTED_RESPONSE
  end
```

```mermaid
sequenceDiagram
  participant C as Cliente (timeout de lectura 300 ms)
  participant N as Par lento
  C->>N: PING rid=A (socket 1)
  Note over N: tarda 700 ms
  C--xC: READ_TIMEOUT y descarta el socket 1
  N-->>C: PONG rid=A llega al socket 1 ya cerrado y se pierde
  C->>N: PING rid=B (socket 2, nuevo)
  N-->>C: PONG rid=B ✔ (P-20)
```

**Por qué la validación está dentro del lock:** si se validara después de liberarlo, otro hilo
podría usar el socket desincronizado y leer como propia una respuesta ajena. Es el defecto H-01
corregido en I-F. La prueba R-01 sigue pasando y P-20 añade los casos con `rid`.

### 5.1 Estados de una escritura (vista del cliente)

```mermaid
stateDiagram-v2
  [*] --> Enviada
  Enviada --> Rechazada: ERROR correlacionado (II-A: NOT_IMPLEMENTED / INVALID_FIELD)
  Enviada --> Redirigir: NOT_LEADER (futuro)
  Enviada --> Reintentar: ERROR_BUSY (futuro)
  Enviada --> Pendiente: ACK_PENDING (futuro)
  Pendiente --> Confirmada: ACK_COMMITTED tras consenso (futuro)
  Enviada --> Desconocido: timeout o conexión caída
  Desconocido --> [*]: no se reintenta automáticamente (mismo eid si se reenvía a mano)
```

## 6. Formato canónico de eventos

```
eid=evt-0002 etype=synthetic.detection payload=conf%3D0.9000%20zone%3Dlab-1 schema=1 src=sim-cam-2 ts=1767225601234
SHA-256("SENTINEL-EVENT/1\n" + canónico) = 13476350440dfb582cf2caa43345a5994a0f367fee01ec63bd4872325c3e48ff
```

- `ts` está en milisegundos UTC desde epoch, como entero. Así no hay zona horaria ni coma flotante.
- La igualdad es la igualdad de la forma canónica. El hash **no** es firma ni prueba de consenso:
  solo detecta cambios y sirve para deduplicar.

**Adaptador propuesto para vision (no implementado; requiere acuerdo con I1):**

| vision (`events.jsonl`) | evento v0.2 |
|---|---|
| `event_id` | `eid` (ya cumple `ID`) |
| `camera_id` | `src` |
| `timestamp` ISO local | `ts` = epoch ms. **Requiere una zona explícita**, p. ej. `-05:00`. |
| constante | `etype=vision.recognition` |
| `participant_id` | `payload.pid` (seudónimo; por confirmar) |
| `confidence` | `payload.conf` como texto con 4 decimales |
| `photo_path` | **no se envía** (dato biométrico local) |

## 7. Ejemplos reales (de los vectores y del CLI)

```
→ SENTINEL/0.2 type=GET_STATUS rid=r-0001 sid=cli-1
← SENTINEL/0.2 type=STATUS rid=r-0001 sid=java-9102 algo=none proto=0.2 role=standalone uptime_ms=1234

→ SENTINEL/0.2 type=GET_EVENTS rid=r1 sid=c1 limit=1 from=0
← SENTINEL/0.2 type=ERROR rid=r1 sid=java-9102 code=NON_CANONICAL msg=campos%20no%20ascendentes%3A%20limit%20antes%20de%20from

→ SENTINEL/0.2 type=PING rid=-r1 sid=c1
← SENTINEL/0.2 type=ERROR sid=java-9102 code=INVALID_FIELD msg=rid%20inv%C3%A1lido     (sin rid: no correlacionable)
```

Trama completa de `SENTINEL/0.2 type=PING rid=r-0001 sid=cli-1` (43 bytes):
`0000002b53454e54494e454c2f302e3220747970653d50494e47207269643d722d30303031207369643d636c692d31`.

## 8. Concurrencia y sincronización

| Recurso compartido | Mecanismo |
|---|---|
| `Envelope`, `SyntheticEvent`, `MessageType` | inmutables (records y mapas no modificables) |
| `ProtocolCodec`, `Grammar`, `MessageValidator`, `EventCodec` | sin estado |
| Contadores `v1_requests`, `v2_requests` y `v2_errors` | `AtomicLong` |
| Socket de un `TcpClient` | `ReentrantLock` por conexión: escribir, leer, validar y descartar |
| Estadísticas del servidor en `METRICS` | `TcpServer.stats()` (instantánea ya sincronizada en la Fase I) |

No se añadió ningún bloqueo global. El `ApplicationHandler` corre en los hilos del pool, uno por
conexión, y es seguro entre hilos porque solo usa estado inmutable o atómico.

## 9. Pruebas

Las nuevas pruebas están en `nodes/java/test/sentinel/protocol/v2/`, usan el mismo `TestRunner` y
sus casos se cuentan aparte de los 63 anteriores.

| Id | Escenario | Tipo |
|---|---|---|
| P-01..P-18 | serialización, parseo, round-trip, orden, Unicode, reservados, percent inválido, duplicados, faltantes, desconocidos, versión, tipo, rid, sid, 65536, >65536, eventos, hash | unidad |
| P-19 | correlación (17 vectores) y rid devuelto por un servidor real | TCP |
| P-20 | rid ajeno, respuesta tardía y respuesta doble: rechazo y socket descartado | TCP con un par programado |
| P-21 | v0.2 fragmentado byte a byte y dos mensajes en un solo write | TCP |
| P-22 | v0.1 y v0.2 alternados en un socket; un error v0.2 no cierra la conexión; métricas | TCP |
| P-23 | 16 clientes × 100 peticiones mixtas y 1 cliente compartido por 8 hilos | concurrencia |
| P-24 / P-24b | SUBMIT_EVENT → NOT_IMPLEMENTED; nunca se reintenta; las lecturas reintentan con el mismo rid | unidad y TCP |
| P-25 | más de 100 peticiones (válidas, inválidas y reenvíos) sin ningún ACK_* | unidad |
| P-26 / P-26b | procesos Java reales (Node y Client); cliente v0.2 contra el nodo Python v0.1 | procesos |
| P-27 | los 63 casos de la Fase I e I-F en la misma corrida, sin FAIL | regresión |
| P-28a/b/c | vectores: Java, reproducibilidad, oráculo Python con control negativo | conformidad |

### 9.1 Resultados reales

Ejecutadas el 2026-12-16. La suite completa tiene **95 casos**: los 63 anteriores y 32 nuevos.

| Entorno | Corridas | Ejecutadas | PASS | FAIL | PENDING |
|---|---|---|---|---|---|
| Windows 11, Temurin JDK 25.0.4, `javac --release 21` | 3 completas | 95 | 90 | 0 | 5 |
| Ubuntu 26.04 (WSL2), OpenJDK 21.0.12.1 | 3 completas | 95 | 93 | 0 | 2 |

- **PENDING en Windows:** C-15 y R-02, porque el SO rechaza en vez de dejar el connect pendiente;
  C-19c, porque no hay SIGTERM en Windows; C-22 y C-23-go, porque Go no está instalado. En Ubuntu
  solo quedan los dos de Go. Son los mismos PENDING de la Fase I-F; **ninguno es de la Fase II-A**.
- **Los 32 casos nuevos pasan** en los dos sistemas y en las 6 corridas. P-27 confirma que los 63
  casos anteriores no tienen FAIL en la misma corrida.
- **Repeticiones de los casos sensibles a la concurrencia**, 10 corridas aisladas de cada uno por
  sistema: P-23, P-20, P-24b, P-19, R-01, R-03 y R-05 dieron **0 FAIL** en Windows y en Ubuntu.
- **Oráculo Python:** 148 casos con 0 discrepancias, en Windows (Python 3.14.7) y en Ubuntu
  (Python 3.14.4). En el control negativo, una copia con 6 expectativas alteradas produce 6
  discrepancias y código de salida 1.
- **`sha256sum`** de `"SENTINEL-EVENT/1\n" + canónico(ev-min)` = `34ab3db6…4d25`, igual que Java y Python.
- **Smoke manual** (`tests/smoke.py` sin cambios contra el nodo Python 9101 y el nodo Java 9102 con
  router): `PASS: 16 conexiones` en Windows y en Ubuntu.
- **CLI v0.2** contra un proceso `Node` real: `v2-ping`, `status` y `metrics` con código 0, y
  `submit-synthetic` con código 3 (`ERROR code=NOT_IMPLEMENTED`). Contra el nodo Python: código 1,
  «el par no implementa v0.2».
- **SIGTERM en Ubuntu:** el nodo con router registra
  `servidor detenido Stats[accepted=13, …, completed=13, …]`.

> Toda la comunicación medida es por loopback (127.0.0.1) dentro de una misma máquina; WSL2
> comparte el hardware con Windows. **No** demuestra comunicación entre máquinas físicas
> independientes. La prueba en LAN sigue pendiente.

## 10. Guía para implementar el contrato en Python y Go

1. Implementar `pct_encode` y `pct_decode` **a mano**. No usar `urllib.parse.quote` ni
   `url.QueryEscape`, porque tienen otro conjunto de caracteres seguros.
2. Tokenizar con `split(" ")`. Un token vacío es MALFORMED. Separar la clave del valor en el
   **primer** `=`.
3. Aplicar las etapas A, B y C **en el orden del borrador §6.1**. El oráculo
   `common/test-vectors/v02-draft/oracle_v02.py` es una implementación de referencia en Python de
   unas 300 líneas.
4. Verificar con los `.tsv`: la meta es «148 casos, 0 discrepancias».
5. Si el nodo no implementa v0.2, debe seguir respondiendo `ERROR UNKNOWN_COMMAND`, como hoy.

## 11. Limitaciones y riesgos

- **Borrador:** los integrantes 1 y 3 aún no han revisado el contrato. Un cambio en él obliga a
  regenerar los vectores.
- **Sin autenticación:** `sid` es declarativo y no hay TLS. Es suficiente en un laboratorio
  offline, pero no en una red abierta.
- **Sin multiplexación:** una petición en curso por conexión. Para paralelismo se usan varios
  clientes (P-23).
- **Un hilo por conexión** en el servidor: las conexiones persistentes ocupan un worker. Hay que
  dimensionar `--workers` según el número de clientes.
- **ERROR_BUSY** existe en el contrato, pero el transporte actual cierra la conexión al saturarse.
- **Escrituras:** sin deduplicación todavía, la semántica tras un timeout es «desconocida». Llegará
  con el log y la máquina de estados (II-B en adelante).
- **Go:** no se ha probado (no está instalado). El oráculo Python verifica los vectores, pero no los
  nodos de los compañeros.
- **El oráculo y Java tienen el mismo autor:** detecta errores de implementación, pero no una
  interpretación equivocada compartida del borrador. Eso lo cubre la revisión del equipo.

## 12. Relación con el curso (CC4P1)

| Tema del curso | Dónde aparece |
|---|---|
| Sockets TCP y framing | v0.2 reutiliza la trama v0.1: TCP es un flujo, la longitud delimita mensajes (P-21) |
| Middleware y protocolos de aplicación | `ProtocolRouter` como capa entre el transporte y la aplicación; versionado y coexistencia |
| Comunicación distribuida: petición-respuesta | `rid`, correlación, timeouts, respuestas tardías, at-most-once e idempotencia |
| Concurrencia | inmutabilidad, atómicos, lock por conexión, validación en la sección crítica (P-20, P-23) |
| Replicación (preparación) | `SUBMIT_EVENT`, `ACK_COMMITTED` solo tras consenso, `NOT_LEADER` y `index` del log replicado, que se implementarán con Raft y Multi-Paxos |
| Heterogeneidad | contrato verificable en Java y en Python mediante test vectors |

## 13. Comandos

```powershell
# Windows (JDK 25 compilando con --release 21)
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test                 # suite completa
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test -Filter protocolo-v2
java -cp build/java Node 127.0.0.1 9102 --id java-n1
java -cp build/java Client 127.0.0.1:9102 status
java -cp build/java Client 127.0.0.1:9102 metrics
java -cp build/java Client 127.0.0.1:9102 submit-synthetic      # código 3: ERROR NOT_IMPLEMENTED
python common/test-vectors/v02-draft/oracle_v02.py
```

```bash
# Ubuntu (JDK 21)
sh nodes/java/build.sh --test
sh nodes/java/build.sh --test protocolo-v2
java -cp build/java Node 127.0.0.1 9102 --id java-n1 &
java -cp build/java Client 127.0.0.1:9102 v2-ping
python3 common/test-vectors/v02-draft/oracle_v02.py
```

Códigos de salida de `Client`: 0 éxito, 1 fallo de transporte o par sin v0.2, 2 uso incorrecto,
3 se recibió un `ERROR` v0.2 correlacionado.
