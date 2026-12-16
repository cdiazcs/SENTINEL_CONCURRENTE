# Fase I — Transporte TCP concurrente e interoperable en Java

**Proyecto:** SENTINEL-D · Examen Final CC4P1 2026-II · UNI
**Responsable:** Integrante 2 (Java, transporte, consenso CFT)
**Rama:** `feature/java-transport`
**Revisión:** incluye las correcciones de la auditoría I-F ([FASE-I-F-AUDITORIA.md](FASE-I-F-AUDITORIA.md)).
**Alcance:** transporte TCP del protocolo v0.1. **Esta fase no implementa consenso**: un PONG o un ECHO es un acuse de transporte y no representa ningún acuerdo entre réplicas. Persistencia, Raft, Multi-Paxos y el protocolo v0.2 corresponden a fases posteriores.

---

## 1. Resumen

El nodo Java pasó de un único archivo `Node.java` (≈40 líneas) a una infraestructura modular, solo con la biblioteca estándar de Java 21:

- **Servidor** con hilo aceptador, pool de hilos acotado, cola acotada, límite explícito de conexiones, rechazo controlado y cierre ordenado.
- **Cliente** reutilizable que serializa petición y respuesta por conexión, clasifica errores, reconecta y reintenta solo operaciones idempotentes.
- **Códec de tramas** estricto: cabecera uint32 big-endian, cuerpo de 1 a 65 536 bytes en UTF-8 válido.
- **CLI** de cliente para enviar PING y ECHO a nodos Python, Java y Go.
- **63 pruebas automatizadas** sin JUnit (53 de la Fase I y 10 de regresión de la auditoría I-F), que incluyen pruebas con procesos reales de Python y Java y el `tests/smoke.py` original sin modificar.

El contrato `common/PROTOCOL.md` **no se modificó**, y tampoco los archivos de Python ni de Go.

---

## 2. Arquitectura implementada

```
nodes/java/
├── Node.java                 entrada compatible v0.1  → sentinel.node.Main
├── Client.java               atajo del CLI            → sentinel.node.ClientMain
├── build.ps1 / build.sh      javac --release 21 (+ pruebas con -Test / --test)
├── src/sentinel/
│   ├── config/NodeConfig.java          configuración inmutable (record) y análisis de argumentos
│   ├── node/Main.java                  arranque del servidor + shutdown hook
│   ├── node/ClientMain.java            CLI de cliente (ping/echo)
│   ├── protocol/MessageHandler.java    interfaz: petición → respuesta (punto de extensión)
│   ├── protocol/CommandHandler.java    PING / ECHO / ERROR UNKNOWN_COMMAND
│   ├── transport/FrameCodec.java       framing y UTF-8 estricto
│   ├── transport/FrameException.java   violación del contrato de tramas
│   ├── transport/TcpServer.java        aceptador + pool acotado + ciclo de vida
│   ├── transport/ConnectionHandler.java  bucle por conexión
│   ├── transport/ConnectionLimiter.java  semáforo de conexiones
│   ├── transport/TcpClient.java        cliente reutilizable
│   ├── transport/TransportException.java errores clasificados
│   └── util/Log.java                   log mínimo en stderr (hora, hilo, componente)
└── test/sentinel/
    ├── AllTests.java                   punto de entrada de las pruebas
    ├── testkit/                        runner propio (PASS/FAIL/PENDING), aserciones, utilidades de red
    ├── transport/                      FrameCodecTest, TcpServerTest, TcpClientTest
    ├── protocol/CommandAndConfigTest.java
    └── interop/InteropTest.java        procesos reales Python / Java / Go + smoke.py
```

**Desviaciones justificadas respecto a la estructura sugerida:**

- Se agregó `protocol/MessageHandler`. Es la interfaz que separa el transporte de la lógica, de modo que Raft y Multi-Paxos aportarán su propio manejador sin tocar `TcpServer`.
- Se agregaron `FrameException`, `TransportException` y `util/Log`, para tener errores tipados y registros con el nombre del hilo.
- Se agregaron `ClientMain` y `Client.java` (el CLI pedido).

### 2.1 Diagrama de componentes

```mermaid
flowchart LR
    subgraph JVM["Proceso Java (nodo)"]
        N[Node.java] --> M[node.Main]
        M --> CFG[config.NodeConfig]
        M --> S[transport.TcpServer]
        S --> L[ConnectionLimiter<br/>Semaphore]
        S --> P[ThreadPoolExecutor<br/>N hilos + cola acotada]
        P --> H1[ConnectionHandler #1]
        P --> H2[ConnectionHandler #k]
        H1 --> FC[FrameCodec]
        H1 --> MH[[MessageHandler]]
        MH -.implementa.-> CH[CommandHandler v0.1]
        MH -.fase futura.-> RAFT[Raft / Multi-Paxos]
    end
    subgraph CLI["Proceso Java (cliente)"]
        CM[Client / ClientMain] --> TC[transport.TcpClient]
        TC --> FC2[FrameCodec]
    end
    TC -- "TCP v0.1" --> S
    TC -- "TCP v0.1" --> PY[(Nodo Python :9101)]
    TC -- "TCP v0.1" --> GO[(Nodo Go :9103)]
    SM[tests/smoke.py] -- "TCP v0.1" --> S
```

### 2.2 Diagrama de secuencia de una petición

```mermaid
sequenceDiagram
    autonumber
    participant C as TcpClient (hilo llamador)
    participant A as Aceptador (TcpServer)
    participant Lim as ConnectionLimiter
    participant W as Hilo del pool (ConnectionHandler)
    participant H as CommandHandler

    C->>A: connect() (handshake TCP, connectTimeout)
    A->>Lim: tryAcquire()
    alt sin permisos
        A-->>C: close() — rechazo controlado (FIN/RST)
    else permiso concedido
        A->>W: pool.execute(handler) (hilo libre o cola acotada)
        Note over C: lock.lock() — una petición en curso por conexión
        C->>W: [00 00 00 04] "PING"
        W->>W: readFrame(): leer 4 bytes, validar 1..65536, leer cuerpo completo
        W->>H: handle("PING")
        H-->>W: "PONG"
        W-->>C: [00 00 00 04] "PONG"
        Note over C: readFrame() con SO_TIMEOUT; lock.unlock()
        C->>W: (más tramas sobre la misma conexión...)
        C->>W: FIN (cierre limpio)
        W->>Lim: release() (exactamente una vez)
    end
```

### 2.3 Flujo de admisión de conexiones

```mermaid
flowchart TD
    A[accept] --> B{¿permiso del semáforo?<br/>maxConnections}
    B -- no --> R1[cerrar socket<br/>rejectedByLimit++]
    B -- sí --> C[configurar socket:<br/>SO_TIMEOUT, TCP_NODELAY, KEEPALIVE]
    C --> D{pool.execute}
    D -- hilo libre --> E[atender]
    D -- todos ocupados --> F{¿espacio en la cola acotada?}
    F -- sí --> Q[esperar en cola] --> E
    F -- no --> G{¿se libera un hilo<br/>en ≤100 ms?}
    G -- sí --> E
    G -- no --> R2[cerrar socket, devolver permiso<br/>rejectedByQueue++]
```

---

## 3. Framing (protocolo v0.1)

| Campo | Tamaño | Codificación |
|---|---|---|
| Longitud del cuerpo | 4 bytes | entero **sin signo**, big-endian |
| Cuerpo | 1 a 65 536 bytes | texto UTF-8 válido |

Ejemplo: `PING` = `00 00 00 04 50 49 4e 47`.

**Por qué hace falta un framing:** TCP entrega un *flujo* de bytes, no mensajes. Un `read()` puede devolver media cabecera, o dos tramas pegadas. `FrameCodec.readFrame` siempre lee **exactamente** 4 bytes y después **exactamente** la cantidad de bytes indicada, repitiendo `read()` en un bucle. Esto se prueba en U-03, C-05, C-06 y C-07.

**Decisiones de robustez:**

1. **Cabecera sin signo.** La longitud se arma en un `long` con máscaras `& 0xFF`. Así, `0xFFFFFFFF` vale 4 294 967 295 y no −1 (prueba U-07). Las longitudes `0x80000000` y `0xFFFFFFFF` se rechazan (prueba C-11).
2. **Validar antes de reservar memoria.** Solo después de comprobar `1 ≤ n ≤ 65536` se crea el `byte[n]`. Una cabecera maliciosa no puede provocar una reserva de 4 GiB.
3. **UTF-8 estricto.** Se usa `CharsetDecoder` con `CodingErrorAction.REPORT`. Una secuencia inválida (`C3 28`, surrogates `ED A0 80`, `FF`) se rechaza en lugar de reemplazarse por `�`. El codificador también es estricto: `String.getBytes` cambiaría en silencio un surrogate suelto por `?`.
4. **Cierre limpio y cierre sucio.** Si llega un EOF antes del primer byte de cabecera, `readFrame` devuelve `null` (cierre limpio). Si llega en mitad de la trama, lanza `EOFException`.
5. **Escritura atómica a nivel de aplicación.** La cabecera y el cuerpo se arman en un solo arreglo y se escriben con un solo `write` + `flush`.
6. **Errores de trama.** Toda trama inválida **cierra la conexión**, como exige el contrato. v0.1 no define una respuesta de error a nivel de trama.

---

## 4. Pool de hilos y control de conexiones

Modelo: **un hilo por conexión** (E/S bloqueante con `java.net.Socket`), tomado de un pool **acotado**.

| Recurso | Mecanismo | Valor por defecto | Opción |
|---|---|---|---|
| Hilos trabajadores | `ThreadPoolExecutor(core = max = N)` | 32 | `--workers` |
| Conexiones en espera | `ArrayBlockingQueue(capacidad)`; con 0, `SynchronousQueue` | 32 | `--queue` |
| Conexiones simultáneas (activas + en cola) | `Semaphore` (`ConnectionLimiter`) | 64 | `--max-connections` |
| Backlog del SO | `ServerSocket.bind(addr, backlog)` | 128 | `--backlog` |
| Timeout de lectura | `Socket.setSoTimeout` | 10 000 ms | `--read-timeout-ms` |
| Espera al cerrar | `awaitTermination` | 5 000 ms | `--shutdown-timeout-ms` |

**Por qué hay dos límites:**

- El **semáforo** limita los recursos del sistema operativo: sockets abiertos y descriptores.
- El **pool con cola acotada** limita los hilos y la memoria.

La versión v0.1 usaba `Executors.newFixedThreadPool(32)`, que tiene una **cola ilimitada**: la conexión número 33 se aceptaba y quedaba esperando sin respuesta, y la cola podía crecer sin límite. Ahora una conexión que excede la capacidad **se cierra de inmediato**. El cliente lo ve como un FIN o un RST y puede reintentar o probar otro nodo.

**Rechazo controlado:**

- El socket rechazado se cierra en el mismo hilo aceptador.
- No se registra como conexión.
- Si el permiso ya se había adquirido, se devuelve.

Las pruebas C-17a, C-17b y C-18 verifican los contadores `rejectedByLimit` y `rejectedByQueue`, que el número de conexiones abiertas vuelva al valor correcto y que se recupere la capacidad completa.

**Carrera de entrega (`HandoffOrReject`):** cuando un hilo termina una conexión, devuelve su permiso un instante *antes* de volver a pedir trabajo a la cola. Si en ese instante llega una conexión nueva, `execute` la rechazaría aunque la capacidad ya esté libre. El manejador de rechazo hace un `queue.offer(tarea, 100 ms)` antes de rechazar definitivamente. Solo bloquea al aceptador en estado de saturación, y como máximo 100 ms.

**Conexiones en cola:** una conexión encolada ya completó el handshake TCP, pero ningún hilo la lee todavía. Su petición se atiende cuando se libera un hilo (prueba C-17b). Si el cliente usa un timeout de lectura menor que la espera, verá `READ_TIMEOUT`.

---

## 5. Estrategia de sincronización

| Recurso compartido | Hilos que acceden | Mecanismo | Justificación |
|---|---|---|---|
| Ciclo de vida (NEW→RUNNING→STOPPING→STOPPED) | main, shutdown hook, cualquier hilo que llame a `start()`/`close()` | `ReentrantLock` de ciclo de vida + estado `volatile` | `start()` y `close()` no se intercalan; el aceptador y los trabajadores **nunca** toman este lock, solo leen el estado |
| Registro de conexiones abiertas | aceptador, trabajadores, cierre | `ConcurrentHashMap.newKeySet()` | iteración segura mientras otros hilos insertan o eliminan |
| Permisos de conexión | aceptador, trabajadores | `Semaphore.tryAcquire()` (no bloquea) | límite estricto sin bloquear el aceptador |
| Contadores (aceptadas, rechazadas, descartadas, completadas) | varios | `AtomicLong` | sin bloqueos; en reposo `accepted = rejectedByLimit + discarded + completed + open` |
| Fase de una conexión (QUEUED→RUNNING→CLOSED) | su trabajador y el hilo de cierre | `AtomicInteger` con CAS / `getAndSet` en `ConnectionHandler` | el permiso se devuelve **exactamente una vez**; una conexión cerrada en cola nunca llega a atenderse; se sabe si fue atendida (contabilidad) |
| Socket del cliente (escribir→leer) | hilos que comparten un `TcpClient` | `ReentrantLock` **por conexión** | v0.1 no tiene ID de petición: la respuesta se asocia por orden |
| Socket actual del cliente | llamador y `close()` | campo `volatile`, publicado **antes** de `connect()` | `close()` cierra sin tomar el lock y desbloquea un `connect()`, `write()` o `read()` en curso |
| Fin del servidor | `awaitStopped()` | `CountDownLatch` | se libera **solo** cuando `isTerminated()` es verdadero |

**No hay ningún bloqueo global.** El único bloqueo que abarca E/S de red es el `ReentrantLock` de cada `TcpClient`. Ese bloqueo es intrínseco al protocolo: con una sola conexión y sin identificadores de petición, dos peticiones en paralelo mezclarían sus respuestas. Afecta a una sola conexión: clientes hacia nodos distintos, o varias instancias hacia el mismo nodo, avanzan en paralelo. Toda la secuencia escribir → leer → **validar** → (descartar si la respuesta es incoherente) ocurre dentro del mismo lock (corrección I-F). Los reintentos esperan (backoff) **sin** mantener el lock. La prueba CL-02 hace 1 600 ECHO desde 16 hilos sobre un mismo cliente y cada hilo recibe exactamente su respuesta.

**Cierre ordenado (`TcpServer.close()`):** se ejecuta con el lock de ciclo de vida, así que llamadas concurrentes se serializan.

1. RUNNING→STOPPING. Desde ese momento `dispatch()` ya no entrega conexiones al pool.
2. Se cierra el `ServerSocket`, lo que desbloquea `accept()`.
3. `join()` **acotado** del aceptador (nunca `join(0)`, que en Java significa esperar sin límite). A partir de aquí ningún hilo registra conexiones nuevas.
4. `pool.shutdown()`: el pool no acepta tareas nuevas.
5. Se cierran primero las conexiones **en cola** (CAS QUEUED→CLOSED) y después las **activas**. El orden importa: `shutdown()` todavía permite que un hilo libre tome una tarea de la cola. Cerrar el socket desbloquea el `read()` del hilo trabajador; `Thread.interrupt()` no basta porque la E/S de `java.net` no es interrumpible.
6. `awaitTermination(shutdownTimeoutMs)`. Si se vence, o si `shutdownTimeoutMs = 0`, se llama a `shutdownNow()`, se cierran las tareas que nunca empezaron y se hace una espera final acotada de 1 s.
7. **Solo si `isTerminated()`** (ServerSocket cerrado, aceptador muerto, pool terminado y registro vacío) se pasa a STOPPED y se libera el latch. Si no, el estado queda en STOPPING, se registra un WARN de "cierre INCOMPLETO" y un nuevo `close()` reintenta (prueba R-06).

`Main` registra un *shutdown hook* que llama a `close()`. Se ejecuta con Ctrl+C (en Windows y Linux) y con SIGTERM (Linux). **No** se ejecuta con `kill -9` ni con `TerminateProcess` de Windows (ver C-19c).

---

## 6. Cliente TCP y manejo de errores

### 6.1 Clasificación de errores (`TransportException.Kind`)

| Tipo | Causa | ¿Se envió la petición? | ¿Reintentable para operaciones idempotentes? |
|---|---|---|---|
| `CONNECT_REFUSED` | no hay nadie escuchando (RST) | no | sí |
| `CONNECT_TIMEOUT` | el handshake no termina dentro de `connectTimeoutMs` | no | sí |
| `CONNECT_FAILED` | host desconocido o red inalcanzable | no | sí |
| `READ_TIMEOUT` | la respuesta no llega dentro de `readTimeoutMs` | **sí** | sí |
| `CONNECTION_CLOSED` | FIN o RST antes de la respuesta | **posiblemente** | sí |
| `PROTOCOL` | trama inválida, en la petición o en la respuesta | — | no |
| `UNEXPECTED_RESPONSE` | por ejemplo, un PING que no devuelve PONG | sí | no |
| `CLIENT_CLOSED` | se llamó a `close()` localmente | — | no |
| `IO` | otro error de E/S | — | sí |

### 6.2 Reutilización, reconexión y reintentos

- **Reutilización:** la conexión se abre de forma perezosa y se reutiliza. En CL-01, 200 peticiones usaron un solo socket.
- **Reconexión:** ante **cualquier** error de E/S, el socket se descarta. Nunca se reutiliza un socket en estado incierto, porque una respuesta atrasada podría leerse como respuesta de la petición siguiente. La siguiente llamada abre un socket nuevo (CL-03, CL-04, CL-05).
- **Reintentos:** solo `ping()` y `echo()` reintentan, porque son **idempotentes**. Por defecto hacen 3 intentos con espera lineal de 100, 200 y 300 ms. `request()` hace **un único intento**: una operación futura no idempotente, como registrar un evento, podría haberse ejecutado aunque se perdiera la respuesta (`READ_TIMEOUT` o `CONNECTION_CLOSED` después de enviar). Repetirla a ciegas la duplicaría. Los reintentos seguros de operaciones no idempotentes requieren IDs de petición y deduplicación, previstos para el protocolo v0.2.

### 6.3 Timeouts: qué cubre cada uno

| Timeout | Implementación | Cubre |
|---|---|---|
| Conexión (cliente) | `Socket.connect(addr, connectTimeoutMs)` | el handshake TCP |
| Lectura (cliente) | `Socket.setSoTimeout(readTimeoutMs)` | cada `read()` que espera la respuesta |
| Lectura (servidor) | `Socket.setSoTimeout(readTimeoutMs)` | conexiones inactivas y tramas incompletas (*slowloris*) |
| **Escritura** | **no implementado** | — |

`Socket.setSoTimeout` controla **solo las lecturas**. Java no ofrece timeout de escritura en sockets bloqueantes y esta fase no lo implementa. Una escritura se bloquearía solo si el búfer de envío del SO se llenara porque el otro extremo dejó de leer. Con una petición en curso de 64 KiB como máximo, esto no ocurrió en las pruebas, pero **no está garantizado**. `common/PROTOCOL.md` ya lo anticipa ("Java: lectura").

---

## 7. Compilación y ejecución

> El directorio `build/` está en `.gitignore`: no se versionan clases compiladas ni reportes.

### 7.1 Windows (PowerShell)

```powershell
# Compilar (javac --release 21; sirve con JDK 21 o superior)
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1

# Nodo Java (mismo comando que en v0.1)
java -cp build/java Node 127.0.0.1 9102
java -cp build/java Node 0.0.0.0 9102 --id java-1 --workers 32 --queue 32 --max-connections 64
java -cp build/java Node --help

# Cliente CLI hacia los tres nodos
java -cp build/java Client 127.0.0.1:9101 127.0.0.1:9102 127.0.0.1:9103 ping
java -cp build/java Client --count 3 127.0.0.1:9102 echo Hola UNI
java -cp build/java Client --attempts 1 --connect-timeout-ms 1000 --read-timeout-ms 2000 192.168.1.11:9102 ping

# Todas las pruebas / solo un grupo (filtro por id, suite o nombre)
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test -Filter interop

# Smoke test original (con los nodos levantados)
python tests/smoke.py
```

Para ver tildes y `ñ` correctamente en la consola de Windows, ejecute `chcp 65001` antes. Sin esto, el texto se ve mal solo en pantalla: los bytes que viajan por la red son correctos, como verifican C-03 y C-21.

### 7.2 Ubuntu (bash)

```bash
sh nodes/java/build.sh
java -cp build/java Node 127.0.0.1 9102
java -cp build/java Client 127.0.0.1:9101 127.0.0.1:9102 127.0.0.1:9103 ping
sh nodes/java/build.sh --test
sh nodes/java/build.sh --test interop
python3 tests/smoke.py
```

### 7.3 Compilación manual equivalente (sin scripts)

```bash
javac --release 21 -encoding UTF-8 -d build/java -sourcepath nodes/java/src nodes/java/Node.java nodes/java/Client.java
```

**Cambio respecto a v0.1:** el comando anterior `javac -d build/java nodes/java/Node.java` ya **no compila**, porque `Node` ahora depende del paquete `sentinel`. Hay que usar el script o agregar `-sourcepath nodes/java/src`. El comando de **ejecución** no cambió.

### 7.4 Prueba entre laptops (LAN o Wi-Fi, sin Internet)

```powershell
java -cp build/java Node 0.0.0.0 9102 --id java-1
# desde otra laptop:
java -cp build/java Client 192.168.1.11:9102 ping
python tests/smoke.py --targets 192.168.1.10:9101 192.168.1.11:9102 192.168.1.12:9103
```

Abra el puerto solo para redes **privadas**. No desactive el firewall ni exponga los puertos a Internet. El protocolo v0.1 no tiene autenticación.

```powershell
New-NetFirewallRule -DisplayName "SENTINEL-D Java 9102" -Direction Inbound -Protocol TCP -LocalPort 9102 -Profile Private -Action Allow
```

---

## 8. Pruebas automatizadas

El runner es propio, sin JUnit (`test/sentinel/testkit`):

- Cada prueba corre en un hilo propio con timeout.
- Hay tres estados: PASS, FAIL y **PENDING**. PENDING se usa cuando el entorno no permite la prueba y **nunca** cuenta como PASS.
- Cada corrida escribe `build/test-reports/java-transport-<plataforma>-jdk<N>-<fecha>.md`, de modo que los reportes de Windows y Ubuntu no se sobrescriben. Las trazas de cada FAIL van a un `.failures.log` con el mismo nombre.
- Los procesos externos se lanzan con `testkit/Procs`. La salida va a un archivo (nunca a un pipe), las esperas son acotadas y, tras **cada** prueba, el runner termina los procesos que esa prueba dejó vivos, incluso si venció su timeout (R-09). Solo se terminan procesos registrados por las pruebas y sus descendientes.
- Ninguna prueba depende del resultado de otra: cualquier filtro da el mismo resultado que la suite completa. Un filtro sin coincidencias termina con código 2, no con 0.
- Las pruebas de servidor usan sockets reales sobre `127.0.0.1` con puertos efímeros, así que no chocan con nodos levantados en 9101-9103.
- Las pruebas de interoperabilidad lanzan **procesos reales** de Python, Java y Go sin modificar sus archivos.

### 8.1 Correspondencia con los casos exigidos

| # | Caso | Pruebas | Windows 11 | Ubuntu (WSL2) |
|---|---|---|---|---|
| 1 | PING/PONG | C-01, U-01 | PASS | PASS |
| 2 | ECHO ASCII | C-02 | PASS | PASS |
| 3 | ECHO Unicode | C-03, U-02 | PASS | PASS |
| 4 | Comando desconocido | C-04, U-11 | PASS | PASS |
| 5 | Cabecera fragmentada | C-05, U-03 | PASS | PASS |
| 6 | Cuerpo fragmentado (corte dentro de `ñ`) | C-06, U-03 | PASS | PASS |
| 7 | Múltiples tramas por conexión (3 en un write + 200) | C-07, U-04 | PASS | PASS |
| 8 | Trama de exactamente 65 536 bytes | C-08, U-05 | PASS | PASS |
| 9 | Longitud cero | C-09, U-06 | PASS | PASS |
| 10 | Longitud > 65 536 | C-10, U-06 | PASS | PASS |
| 11 | Cabecera unsigned fuera de rango | C-11, U-07 | PASS | PASS |
| 12 | UTF-8 inválido | C-12, U-08 | PASS | PASS |
| 13 | Desconexión durante la trama | C-13, U-09 | PASS | PASS |
| 14 | Timeout de lectura (servidor y cliente) | C-14, C-14b | PASS | PASS |
| 15 | Timeout de conexión contra una escucha **local** saturada (sin red externa) | C-15, C-15b | **PENDING**¹, PASS | PASS, PASS |
| 16 | Conexiones simultáneas (32×50; 16 hilos × 100 sobre un cliente) | C-16, CL-02 | PASS | PASS |
| 17 | Saturación controlada (por límite y por cola) | C-17a, C-17b | PASS | PASS |
| 18 | Recuperación de capacidad | C-18 (+C-17a/b) | PASS | PASS |
| 19 | Cierre ordenado | C-19, C-19b, C-19c | PASS, PASS, **PENDING** | PASS, PASS, PASS |
| 20 | Java cliente → Java servidor | C-20 (en proceso), C-20b (proceso `Node`) | PASS | PASS |
| 21 | Java cliente → Python servidor | C-21 | PASS | PASS |
| 22 | Java cliente → Go servidor | C-22 | **PENDING** (Go no instalado) | **PENDING** (Go no instalado) |
| 23 | `smoke.py` original | C-23 (Java + Python), C-23-go (Java + Go, independiente) | PASS, **PENDING** | PASS, **PENDING** |

¹ En Windows, con la cola de conexiones llena, el SO responde con RST (rechazo) en lugar de dejar el handshake pendiente. No existe una forma controlada y local de provocar el timeout, y por decisión de la auditoría ya no se usan direcciones externas (antes se usaba 10.255.255.1). En Linux sí es reproducible.

Pruebas adicionales del cliente:

- CL-01: reutilización de la conexión.
- CL-03, CL-04: reconexión tras un cierre remoto.
- CL-05: caída y reinicio del servidor.
- CL-06: `close()` concurrente.
- CL-07: validación local de la petición.
- CL-08: respuesta inesperada.
- CL-09: CLI.

Pruebas adicionales de configuración: U-12 a U-14.

Regresiones de la auditoría I-F: R-01 a R-10 (ver [FASE-I-F-AUDITORIA.md](FASE-I-F-AUDITORIA.md)).

### 8.2 Resultados reales (2026-12-16, después de la auditoría I-F)

| Entorno | JDK | Ejecutadas | PASS | FAIL | PENDING |
|---|---|---|---|---|---|
| Windows 11 Pro 10.0.26300 | Temurin 25.0.4, compilado con `--release 21` | 63 | 58 | 0 | 5 (C-15, R-02, C-19c, C-22, C-23-go) |
| Ubuntu 26.04 en WSL2 (kernel 6.18) | OpenJDK **21.0.12.1** | 63 | 61 | 0 | 2 (C-22, C-23-go) |

La suite completa se ejecutó 3 veces en cada plataforma con el código final y obtuvo los mismos totales. R-05 y C-19 se repitieron además 25 veces en cada plataforma, sin fallos. El historial de la auditoría, con el fallo intermitente que se encontró y corrigió, está en FASE-I-F-AUDITORIA.md.

Salida real de `tests/smoke.py` (sin modificar) dentro de C-23, contra el `Node` Java lanzado como proceso y el nodo Python:

```
127.0.0.1:62206 OK (8 conexiones, 24 solicitudes)
127.0.0.1:62209 OK (8 conexiones, 24 solicitudes)
PASS: 16 conexiones
```

Demo manual del CLI. Ese día no había nodo Go en 9103, y el fallo se reporta de forma controlada con código de salida 1:

```
127.0.0.1:9101 PING -> PONG (16.58 ms, conexiones abiertas=1)
127.0.0.1:9102 PING -> PONG (4.75 ms, conexiones abiertas=1)
127.0.0.1:9103 FALLO CONNECT_REFUSED 127.0.0.1:9103: Connection refused: getsockopt (tras 2 intentos)
```

Las latencias anteriores corresponden a **una** ejecución en localhost. Se miden desde la llamada a `ping()`/`echo()`, por lo que la primera incluye el handshake TCP y el calentamiento de la JVM (JIT). **No son un benchmark.** Las mediciones de rendimiento corresponden a la fase de benchmarks (I3) con la metodología de `docs/ARQUITECTURA.md`.

---

## 9. Relación con los requisitos del examen CC4P1

| Requisito (docs/RUBRICA.md) | Aporte de esta fase | Estado |
|---|---|---|
| Solo sockets nativos, hilos, sin frameworks de comunicación | `java.net.ServerSocket`/`Socket`, `ThreadPoolExecutor`, `Semaphore`, atómicos; cero dependencias | cumplido en Java |
| Tres lenguajes interoperables | cliente Java verificado contra el nodo Python y el nodo Java; `smoke.py` (Python) contra el nodo Java | Go **pendiente** de verificar |
| Dos SO y lenguajes en ambos | suite completa en Windows 11 y Ubuntu (WSL2) | cumplido para Java; falta la prueba en VM o equipo físico Ubuntu |
| LAN y Wi-Fi, sin Internet, sin contenedor obligatorio | sin dependencias externas, `--host 0.0.0.0`, guía de firewall en red privada | prueba entre laptops **pendiente** |
| Continuidad ante fallo | reconexión del cliente, rechazo controlado, recuperación de capacidad, cierre ordenado | base de transporte; la continuidad del **servicio replicado** llega con Raft y Multi-Paxos |
| Iniciar servidores antes que clientes | `waitReady` en las pruebas; el cliente informa `CONNECT_REFUSED` si el servidor no está | cumplido |
| Arquitectura y diagramas de protocolo | diagramas de componentes, secuencia y admisión (Mermaid) | cumplido para el transporte |
| Raft explícito; CFT (Multi-Paxos) | `MessageHandler` como punto de extensión; cliente y servidor reutilizables para RPC entre réplicas | **no iniciado** (Fases siguientes) |

---

## 10. Limitaciones conocidas

1. **Sin timeout de escritura** (ver §6.3).
2. **Un hilo de plataforma por conexión.** Escala bien hasta cientos de conexiones. No se usaron hilos virtuales para mantener el modelo explícito de pool acotado exigido en esta fase.
3. **Una petición en curso por `TcpClient`.** Para hacer peticiones en paralelo hacia un mismo nodo hay que usar varias instancias, porque v0.1 no tiene IDs de petición para multiplexar.
4. **El rechazo es un cierre sin mensaje.** v0.1 no define `ERROR BUSY`. El cliente lo ve como `CONNECTION_CLOSED` y no puede distinguirlo de un fallo. Se propone `ERROR BUSY` para v0.2, en coordinación con I1 e I3.
5. **Conexiones en cola.** Se aceptan a nivel TCP pero no se atienden hasta que se libera un hilo. Con los valores por defecto, como mucho 32 conexiones esperan.
6. **C-19c en Windows** queda PENDING: `Process.destroy()` en Windows no envía señal. El cierre con Ctrl+C se verifica manualmente. **C-15 y R-02 en Windows** quedan PENDING (ver nota ¹ de §8.1).
11. **Timeouts por operación, no por respuesta.** `SO_TIMEOUT` limita cada `read()`. Un par que envíe un byte justo antes de cada vencimiento puede alargar una trama (en el servidor, una conexión lenta de ese tipo ocupa un hilo). El timeout de conexión no cubre la resolución DNS (en el laboratorio se usan IPs).
12. **`close()` del servidor no debe llamarse desde un hilo trabajador del propio servidor**: esperaría su propia terminación y quedaría como cierre incompleto (está documentado; ninguna ruta actual lo hace).
7. **WSL2 no es una máquina independiente.** Comparte el hardware y la pila de red de Windows. Las pruebas de fallo físico y de LAN requieren equipos o VMs aparte.
8. **Consola de Windows.** Sin `chcp 65001`, los caracteres no ASCII se ven mal en pantalla (solo en pantalla).
9. **Sin autenticación ni cifrado**, según el contrato v0.1: solo para un laboratorio aislado.
10. **IDE.** VS Code puede marcar `sentinel.* cannot be resolved` en `Node.java` porque no conoce `nodes/java/src` como raíz de fuentes. `javac` compila sin errores.

## 11. Funcionalidades pendientes (fases siguientes)

- Ejecutar C-22 y C-23-go con Go instalado, y la prueba entre laptops (LAN y Wi-Fi) con capturas como evidencia.
- ~~Actualizar el comando de compilación en `README.md` §6–7~~: hecho en I-F, con autorización.
- Protocolo v0.2, coordinado con I1 e I3: IDs de petición, esquema de eventos sintéticos, ACK solo tras commit, deduplicación, `ERROR BUSY`, versionado.
- Persistencia (log con CRC y fsync, recuperación) y máquina de estados.
- Raft (3 nodos para desarrollo, 4 para benchmarks) y Multi-Paxos, sobre `TcpServer`/`TcpClient` y `MessageHandler`.
