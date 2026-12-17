# Fase I de integración: correcciones e interoperabilidad (Python, Java, Go)

Estado al 17-12-2026, rama `dev` (base `f77f2b2`, cambios sin commit). Este documento recoge solo
resultados que se ejecutaron. Lo que no se pudo ejecutar se marca **PENDING** y no cuenta como aprobado.

## 1. Qué se implementó

| Bloque | Python | Java | Go |
|---|---|---|---|
| Framing (4 bytes big-endian, UTF-8 estricto, 1..65536) | `nodes/python/transport.py` | `sentinel.transport` (Fase I del transporte, sin cambios) | `nodes/go/transport/frame.go` |
| Codec v0.2 (sobre, percent-encoding, validación A/B/C, correlación) | `nodes/python/protocol_v02.py` | `sentinel.protocol.v2` (sin cambios) | `nodes/go/protocol/` |
| Eventos sintéticos y SHA-256 (`SENTINEL-EVENT/1`) | `protocol_v02.Event` | `sentinel.event` | `protocol.Event` |
| Adaptador de aplicación (PING, GET_STATUS, GET_METRICS, SUBMIT_EVENT, GET_EVENTS) | `nodes/python/app.py` | `ApplicationHandler` | `nodes/go/app/handler.go` |
| Servidor TCP concurrente | `nodes/python/node.py` (pool de hilos acotado) | `TcpServer` | `nodes/go/transport/server.go` (goroutines + semáforo) |
| Cliente TCP reutilizable y cliente v0.2 | `transport.TcpClient`, `client.V2Client` | `TcpClient`, `V2Client` | `transport.Client`, `client.V2Client` |
| CLI con `interop-check` | `python -m nodes.python.client` | `java -cp build/java Client` | `go run ./nodes/go/cmd/client` |
| Configuración de despliegue | `nodes/python/config.py` | `sentinel.config.ClusterConfig` | `nodes/go/config/`, `cmd/configdump` |

Reglas comunes a los tres nodos mientras no exista consenso:

- `SUBMIT_EVENT` valida el evento. Si es inválido responde `ERROR code=INVALID_FIELD` y, si es válido, `ERROR code=NOT_IMPLEMENTED`.
- `GET_EVENTS` responde `ERROR code=NOT_IMPLEMENTED`; no devuelve una lista vacía, que haría creer que el registro existe.
- Ningún nodo emite `ACK_PENDING` ni `ACK_COMMITTED`. No hay quórum simulado ni servidor central.
- Los clientes no reintentan automáticamente una escritura. Si la conexión falla después de enviar `SUBMIT_EVENT`, el resultado es «desconocido» (`UnknownOutcome` / `ErrUnknownOutcome`), y el reenvío explícito conserva el `eid`.
- Los clientes reintentan las peticiones idempotentes (`PING`, `GET_STATUS`, `GET_METRICS`, `GET_EVENTS`) con el **mismo** `rid`.
- Ante `NOT_LEADER` con `leader_addr`, `submit_event` se redirige al líder con el mismo `eid` y un `rid` nuevo. Queda preparado para Raft y Multi-Paxos.
- `--v1-only` (Python) y `-v1-only` (Go) hacen que el nodo responda como un par v0.1. Se usa en la prueba P-26b.

```mermaid
flowchart LR
    subgraph Clientes
        CP[CLI Python]
        CJ[CLI Java]
        CG[CLI Go]
        VS[ai/vision sender]
    end
    subgraph Nodos["Nodos (TCP nativo, sin frameworks)"]
        NP["Python :9101<br/>ThreadPoolExecutor"]
        NJ["Java :9102<br/>pool + CAS"]
        NG["Go :9103<br/>goroutines + semáforo"]
    end
    CP & CJ & CG & VS -->|"trama 4B + UTF-8<br/>v0.1 o SENTINEL/0.2"| NP & NJ & NG
    NP & NJ & NG -.->|"SUBMIT_EVENT -> ERROR NOT_IMPLEMENTED<br/>(nunca ACK sin consenso)"| CP
```

```mermaid
sequenceDiagram
    participant C as Cliente v0.2
    participant N as Nodo (cualquier lenguaje)
    C->>N: SENTINEL/0.2 type=GET_STATUS rid=r1 sid=c
    N-->>C: SENTINEL/0.2 type=STATUS rid=r1 sid=n algo=none proto=0.2 role=standalone
    C->>N: SENTINEL/0.2 type=SUBMIT_EVENT rid=r2 sid=c event=<canónico>
    Note over N: valida el evento; no hay consenso
    N-->>C: SENTINEL/0.2 type=ERROR rid=r2 code=NOT_IMPLEMENTED
    Note over C: si la conexión cae tras enviar: resultado DESCONOCIDO, sin reintento automático
```

## 2. Protocolo común

El contrato es `common/PROTOCOL-V02-DRAFT.md`, que **sigue siendo un borrador** hasta que el equipo lo acepte. La gramática no cambió.

- Python se verificó contra los 148 vectores de `common/test-vectors/v02-draft/` (percent 8+16, sobre 24+59, evento 6+18, correlación 17): 148/148.
- El oráculo independiente sigue en 148 casos y 0 discrepancias.
- Go: `nodes/go/protocol/vectors_test.go` exige un total de 148 y pasa 148/148 con Go 1.27.5.

## 3. Matriz de interoperabilidad 3x3 (procesos reales, loopback)

En cada celda, el CLI del cliente ejecuta `interop-check` contra el servidor. Son 10 comprobaciones:

- **v0.1:** PING, ECHO ASCII y ECHO Unicode.
- **v0.2:** PING, GET_STATUS y correlación de `rid`.
- **Escrituras:** SUBMIT_EVENT válido → NOT_IMPLEMENTED; evento inválido → INVALID_FIELD con el mismo `rid`.
- **Lecturas:** GET_EVENTS → NOT_IMPLEMENTED.
- **Ausencia de ACK:** 5 escrituras, ninguna confirmada.

| Cliente \ Servidor | Python | Java | Go |
|---|---|---|---|
| Python | PASS 10/10 | PASS 10/10 | PASS 10/10 |
| Java | PASS 10/10 | PASS 10/10 | PASS 10/10 |
| Go | PASS 10/10 | PASS 10/10 | PASS 10/10 |

Matriz completa en Windows 11 (Python 3.12.10, JDK 25 con `--release 21` y Go 1.27.5). En WSL Ubuntu 26.04 (Python 3.14 y OpenJDK 21) pasan las 4 celdas Python/Java; las 5 con Go quedan PENDING hasta instalar Go allí.

Pruebas de tramas contra cada servidor (`tests/integration/test_cross_language.py`): Python, Java y Go PASS. El volcado de `config/*.example.conf` coincide en los tres lenguajes. Cubren:

- Cabecera y cuerpo enviados byte a byte.
- Cuatro tramas en una sola escritura.
- Cuerpo máximo de 65536 bytes.
- Longitudes 0, 65537 y 0xFFFFFFFF, y UTF-8 inválido: el servidor cierra la conexión.
- Clave duplicada, percent-encoding mal formado, hexadecimal en minúsculas, byte no reservado codificado, tipo desconocido y tipo de respuesta. En todos el error lleva el `rid` de la petición y la conexión sigue abierta.
- Evento canónico con Unicode.
- 16 clientes concurrentes con 20 ECHO cada uno.
- Desconexiones a mitad de trama.
- Proceso detenido: el cliente falla de forma acotada.

## 4. Pruebas ejecutadas

| Prueba | Windows | WSL Ubuntu |
|---|---|---|
| Suite Java completa (`build.ps1 -Test` / `build.sh --test`) | 100 casos: 97 PASS, 0 FAIL, 3 PENDING | 100 casos: 97 PASS, 0 FAIL, 3 PENDING |
| Oráculo v0.2 | 148, 0 discrepancias | 148, 0 discrepancias |
| `python -m unittest discover -s tests -t .` | 69 OK, sin skips | 69 OK (26 skip = Go + numpy/opencv ausentes) |
| `tests/smoke.py` original (sin modificar) | PASS contra Python, Java y Go | PASS contra Python y Java |
| `gofmt -l nodes/go`, `go vet`, `go build`, `go test`, `go test -race` (Go 1.27.5, CGO con gcc de MSYS2) | PASS | PENDING (Go no instalado en WSL) |

Detalle de las PENDING de Java:

- **Windows:** C-15 y R-02 (el sistema rechaza la conexión en vez de dejarla en cola) y C-19c (Windows no envía SIGTERM). C-22, C-23-go y P-26d pasan con Go instalado.
- **WSL:** C-22, C-23-go y P-26d.

Casos Java nuevos:

- **P-26b:** ahora arranca el nodo Python con `--v1-only`. Conserva su propósito: un cliente v0.2 detecta a un par v0.1.
- **P-26c, P-26d:** nodo Python o Go v0.2 en otro proceso, más el CLI `interop-check`.
- **CFG-01..03:** la configuración, con el volcado comparado entre Java y Python.

La regresión P-27 sigue cubriendo los 63 casos anteriores.

Pruebas Python nuevas (`tests/python/`):

- `test_protocol_v02`: los 148 vectores y su comportamiento.
- `test_sender`: lecturas parciales, EOF, tiempos de espera, tamaños inválidos y UTF-8.
- `test_training_store`: consentimiento, revocación, JSON atómico y versiones concurrentes.
- `test_events`: UTC, `eid` estable, evidencia SHA-256 y escrituras fallidas.

Todas usan datos sintéticos: ni fotografías ni biometría reales.

## 5. Comandos

Windows (PowerShell, desde la raíz del repositorio):

```powershell
powershell -ExecutionPolicy Bypass -File scripts/check-env.ps1 -Config config/local.example.conf
powershell -ExecutionPolicy Bypass -File scripts/verify-phase1.ps1
# por partes
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test
.venv\Scripts\python common/test-vectors/v02-draft/oracle_v02.py
.venv\Scripts\python -m unittest discover -s tests -t . -v
.venv\Scripts\python -m unittest tests.integration.test_cross_language -v
# nodos y clientes a mano
.venv\Scripts\python nodes/python/node.py --config config/local.example.conf
java -cp build/java Node 127.0.0.1 9102 --id java1
go run nodes/go/main.go -host 127.0.0.1 -port 9103 -id go1
.venv\Scripts\python -m nodes.python.client 127.0.0.1:9103 interop-check
java -cp build/java Client 127.0.0.1:9101 interop-check
go run ./nodes/go/cmd/client -target 127.0.0.1:9102 interop-check
```

Ubuntu: `sh scripts/check-env.sh config/local.example.conf`, `sh scripts/verify-phase1.sh` y los mismos comandos con `.venv/bin/python` o `python3`.

Go (≥ 1.23, solo biblioteca estándar; `go.mod` en la raíz):

```
gofmt -l nodes/go                       # debe imprimir nada
go vet ./...
go test ./...
go test -race ./...                      # Windows: requiere CGO_ENABLED=1 y gcc; en Ubuntu basta gcc
go run ./nodes/go/cmd/configdump dump config/cluster.example.conf
```

`consensus/pbft` (código del integrante 3, sin cambios en esta fase) aparece en `gofmt -l` solo porque Git lo deja con CRLF en la copia de trabajo de Windows (`core.autocrlf`); su contenido no cambia.

## 6. Configuración para tres laptops

Formato común de los tres lenguajes: `clave = valor`, `#` para comentarios. Una clave repetida o desconocida, o un valor vacío, es un error. El volcado canónico (`dump`) es idéntico en Python y Java, y el caso CFG-03 lo comprueba.

| Archivo | Uso |
|---|---|
| `config/cluster.example.conf` | 3 nodos base (`py1` 9101, `java1` 9102, `go1` 9103) en 127.0.0.1 |
| `config/cluster-raft3.example.conf` | 3 nodos Raft, 9201-9203 (Fase III) |
| `config/cluster-pbft4.example.conf` | 4 nodos PBFT (3f+1, f=1), 9401-9404; con 3 laptops, una ejecuta 2 réplicas (Fase V) |
| `config/local.example.conf` | qué nodo ejecuta esta laptop y en qué interfaz escucha |

Rangos de puertos:

| Puertos | Uso |
|---|---|
| 9101-9103 | Nodos base |
| 9201-9204 | Raft |
| 9301-9304 | Multi-Paxos |
| 9401-9404 | PBFT |
| 9501-9504 | Hashgraph (antes 9201-9203: solo cambiaron los comandos documentados, no el código) |
| 9601-9603 | Workers de entrenamiento |
| 8080 | Cliente web |

Los ejemplos usan direcciones `192.0.2.x` (RFC 5737, reservadas para documentación). Pasos en cada laptop:

1. Copiar el clúster a un archivo no versionado y poner las IPv4 reales. `config/local.conf` y `config/*.local.conf` están en `.gitignore`.
2. Crear `config/local.conf` con `local.node_id` del nodo propio y `local.bind_host`, que debe ser la IPv4 de la LAN, no `0.0.0.0`.
3. Ejecutar `check-env` con `-Config config/local.conf`.
4. Arrancar el nodo. Python: `--config config/local.conf`. Go: `-config config/local.conf`.
5. Desde otra laptop, ejecutar `interop-check` contra `IP:puerto`.

Firewall: los scripts **no** lo modifican. En la auditoría, el perfil Wi-Fi de la laptop coordinadora estaba en *Public*. Se recomienda cambiarlo a *Private* y abrir solo los puertos necesarios, de forma manual y como administrador. Por ejemplo:

```powershell
New-NetFirewallRule -DisplayName "SENTINEL-D base" -Direction Inbound -Protocol TCP -LocalPort 9101-9103 -Profile Private -Action Allow
```

En Ubuntu: `sudo ufw allow from 192.168.1.0/24 to any port 9101:9103 proto tcp`, ajustando la subred.

## 7. Limitaciones y pendientes

- **WSL:** falta Go, y Python 3.14 no tiene numpy ni opencv, así que las pruebas de IA quedan en skip. Hace falta Go ≥ 1.23 y `python3.12` con un `.venv` para la matriz completa en Ubuntu.
- **Sin prueba entre máquinas físicas.** Todo se ejecutó en loopback de una sola laptop; las pruebas LAN y Wi-Fi corresponden a la Fase XIII.
- **C-15 y R-02** no se pueden reproducir en Windows (el sistema rechaza en vez de encolar), y **C-19c** necesita SIGTERM. En WSL los tres pasan.
- **Sin persistencia ni consenso:** WAL, máquina de estado, Raft, Multi-Paxos, PBFT distribuido, la corrección de Hashgraph, el entrenamiento remoto, el reconocimiento facial operativo, el cliente vigilante y los benchmarks quedan para las fases II a XII.
- **Hashgraph:** el gossip sigue usando JSON propio. El punto 3 del borrador (`timestamp` en coma flotante en el hash) queda para la Fase VI.
- **Evidencias:** se guardan localmente y se identifican por SHA-256. Su replicación verificable es trabajo de fases posteriores.
