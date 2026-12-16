# Fase I-F — Auditoría técnica y cierre del transporte Java

**Proyecto:** SENTINEL-D · CC4P1 2026-II · Integrante 2
**Rama:** `feature/java-transport`. No se hizo commit, add, push ni merge: las operaciones de Git las realiza el responsable.
**Fecha:** 2026-12-16
**Alcance:** revisión de concurrencia de `TcpServer`, `ConnectionHandler` y `TcpClient`, y de la infraestructura de pruebas (`TestRunner`, `InteropTest`). No incluye funcionalidades nuevas ni el protocolo v0.2.

---

## 1. Hallazgos

Severidades:
- **Crítico:** corrupción de datos entre peticiones.
- **Alto:** fuga de recursos o un estado falso.
- **Medio:** espera indefinida, contabilidad incorrecta o evidencia poco fiable.
- **Bajo:** robustez o claridad.

| # | Sev. | Componente | Hallazgo | Corrección | Prueba |
|---|---|---|---|---|---|
| H-01 | **Crítico** | TcpClient | La respuesta se validaba **después** de liberar el lock. Si un servidor dejaba el socket desincronizado (una trama de más), otro hilo podía usar ese socket en la ventana entre `unlock` y el descarte, y **recibir como suya una respuesta ajena**. | La validación y el descarte del socket incoherente se hacen dentro de la **misma sección crítica** que escribir y leer. | R-01 |
| H-02 | Alto | TcpServer | Carrera `start()`/`close()`: `start()` hacía el CAS a RUNNING **antes** del `bind`. Un `close()` concurrente encontraba `serverSocket == null`, cerraba el pool y marcaba STOPPED. Después `start()` publicaba un `ServerSocket` **que nadie cerraba**: el puerto quedaba ocupado. | Lock de **ciclo de vida** que serializa `start()` y `close()`. El aceptador y los trabajadores nunca lo toman. `start()` limpia todo si algo falla después del `bind` (también ante `RuntimeException` o `Error`). | R-03, R-08 |
| H-03 | Alto | TcpServer | Se declaraba STOPPED, y se liberaba `awaitStopped()`, aunque `awaitTermination` hubiera vencido y quedaran hilos vivos. | Nuevo `isTerminated()`: ServerSocket cerrado, aceptador muerto, pool terminado y registro vacío. Solo entonces se pasa a STOPPED. Si no, queda en STOPPING con un WARN de "cierre INCOMPLETO", y un nuevo `close()` reintenta. | R-06 |
| H-04 | Medio | TcpServer | Con `shutdownTimeoutMs = 0` se llamaba a `acceptor.join(0)`, que en Java significa **esperar sin límite**. | `join` acotado (`max(grace, 1 s)`). Con 0 se fuerza `shutdownNow()` de inmediato, seguido de una espera final acotada de 1 s. | R-05 |
| H-05 | Medio | TcpServer | Contabilidad: un rechazo por cola sumaba **también** en `completed`. | `ConnectionHandler` registra si la conexión fue atendida. Nuevo contador `discarded`. Invariante en reposo: `accepted = rejectedByLimit + discarded + completed + open`. | R-07, R-04, R-05, C-19 |
| H-06 | Medio | TcpServer | **Encontrado al repetir las pruebas** (R-05 falló 1 de 3 veces en Ubuntu). Durante el cierre, si una conexión activa se cerraba antes que las encoladas, su hilo quedaba libre y `shutdown()` le permitía **tomar y atender** una conexión de la cola. | Fases atómicas QUEUED→RUNNING→CLOSED. `run()` solo avanza con CAS. El cierre recorre primero las conexiones en cola (`closeIfQueued`) y después las activas. | R-05 y C-19, 25 repeticiones en cada SO |
| H-07 | Medio | TcpClient | `close()` no podía abortar un `connect()` en curso: el socket todavía no estaba publicado, así que el llamador esperaba hasta `connectTimeoutMs`. | El socket se publica en el campo `volatile` **antes** de `connect()` y se relee `closed` después (escritura y lectura volatile cruzadas). | R-02 (Linux) |
| H-08 | Medio | Pruebas | `findExecutable` llamaba a `readAllBytes()` **antes** de comprobar si `waitFor` había terminado: si el ejecutable se colgaba, la lectura bloqueaba sin límite. | `Procs.run`: la salida va a un archivo y solo se lee cuando el proceso ya terminó; si vence el plazo, se destruye. | revisión de código + C-21/C-23 |
| H-09 | Medio | Pruebas | Si `smoke.py` o `git diff` vencían su espera, **no se terminaban**. Además, la salida en un pipe podía bloquear al hijo. | Ambos se ejecutan con `Procs.run` (timeout, destrucción del proceso y sus descendientes, salida a archivo). | C-23 |
| H-10 | Medio | Pruebas | Si una prueba vencía su timeout, sus `finally` nunca se ejecutaban y los nodos lanzados quedaban **huérfanos**. | Registro de procesos (`Procs`). Tras **cada** prueba, el runner termina los procesos que siguen vivos y lo anota en el resultado. También hay un shutdown hook de la JVM. La prueba vencida se cancela con interrupción. | R-09 |
| H-11 | Medio | Pruebas | C-23-go dependía de una variable que fijaba C-23. Con un filtro que no incluía C-23 daba un **falso FAIL**, y su resultado no se verificaba de forma independiente. | C-23-go levanta sus propios nodos (Java + Go) y ejecuta `smoke.py` por su cuenta. | estructural |
| H-12 | Medio | Pruebas | Los reportes de Windows y Ubuntu se escribían en el mismo archivo y se sobrescribían. | Nombre por plataforma, JDK y fecha con milisegundos (`java-transport-linux-wsl-jdk21-…md`). Los logs de procesos van separados por plataforma. | verificado en las corridas |
| H-13 | Bajo | Pruebas | Un filtro sin coincidencias terminaba con código 0, como si todo hubiera aprobado. | Ahora devuelve código **2** con un mensaje explícito. El resumen aclara que PENDING no cuenta como aprobado. | R-10 |
| H-14 | Bajo | Pruebas | C-15 usaba una dirección externa (10.255.255.1). | Se reemplazó por una escucha **local** que nunca acepta, con su cola saturada (`Net.Blackhole`). En Windows el SO responde con RST y la prueba queda **PENDING**; en Linux pasa. | C-15, R-02 |
| H-15 | Bajo | TcpServer | Si `execute` se rechazaba por estar en cierre, se contaba como "saturación". | Solo se cuenta `rejectedByQueue` si el servidor sigue RUNNING. Si `dispatch` detecta que empezó el cierre después de registrar la conexión, la cierra sin entregarla al pool. | R-04 |
| H-16 | Bajo | Docs | Los límites reales de los timeouts no estaban detallados. | Documentado: `SO_TIMEOUT` actúa por cada `read()`, el DNS no queda cubierto y se indica el peor caso de `ping()`. Sigue sin haber timeout de escritura. | — |

### Puntos revisados sin defectos

- **Publicación segura:** `serverSocket` y `acceptor` se asignan antes de `Thread.start()`, que establece la relación *happens-before* con el nuevo hilo, y además son `volatile`.
- **Fugas de permisos:** cada `tryAcquire` exitoso tiene exactamente un `release`. Los caminos posibles son: fallo de configuración del socket, o el único `close()` de la conexión (por CAS), que puede deberse a un rechazo, al cierre del servidor o al fin normal.
- **`RejectedExecutionHandler` durante el cierre:** si `isShutdown()`, rechaza de inmediato sin la espera de 100 ms. El aceptador termina (`join`) antes de `shutdown()`, así que no puede quedar un `offer` en curso.
- **Respuestas tardías en el cliente:** cualquier error de E/S descarta el socket, así que una respuesta atrasada nunca se lee como respuesta de otra petición (CL-03, CL-04).
- **Reintentos:** solo en `ping()` y `echo()`. `request()` hace un único intento (C-14b, CL-04).

---

## 2. Evidencia de que R-01 detecta el defecto H-01

Se compiló en un directorio temporal, fuera del repositorio, una copia de `TcpClient` con la validación fuera del lock, como estaba antes de la auditoría. Se ejecutó R-01 con esa clase al frente del classpath:

| Versión del cliente | Corrida 1 | Corrida 2 | Corrida 3 |
|---|---|---|---|
| Anterior (validación fuera del lock) | **FAIL**: 31 respuestas ajenas (p. ej. `ECHO e3-171 => ECHO e2-143`) | **FAIL**: 8 (p. ej. `ECHO e2-117 => STALE`) | **FAIL**: 4 |
| Corregida | PASS | PASS | PASS |

Esto demuestra que, con el defecto, una petición podía devolver al llamador la respuesta de **otra** petición. Para una operación futura como "registrar evento", eso significaría confirmar el evento equivocado.

---

## 3. Resultados reales

Todas las corridas son con el código final, la suite completa de 63 pruebas y sin filtros.

| Entorno | JDK | Corridas | PASS | FAIL | PENDING (por corrida) |
|---|---|---|---|---|---|
| Windows 11 Pro 10.0.26300 | Temurin 25.0.4, `--release 21` | 3 | 58 | 0 | 5: C-15¹, R-02¹, C-19c², C-22³, C-23-go³ |
| Ubuntu 26.04 en WSL2 | OpenJDK 21.0.12.1 | 3 | 61 | 0 | 2: C-22³, C-23-go³ |

Notas:
1. Windows responde con RST cuando la cola de conexiones está llena: no hay forma local y controlada de provocar un timeout de conexión.
2. En Windows, `Process.destroy()` no envía señal. En Ubuntu, C-19c pasa: SIGTERM → shutdown hook → "servidor detenido".
3. Go no está instalado en ninguno de los dos entornos.

Repeticiones adicionales de concurrencia:
- **R-05 y C-19:** 25 + 25 corridas en Windows y 25 + 25 en Ubuntu, con **0 fallos**.
- **R-03:** 200 carreras `start()`/`close()` en cada corrida completa. Se registró cuántas veces `start()` ganó la carrera (entre 0 y 16 de 200 según la corrida); en ninguna quedaron puertos ni hilos vivos.

Historial honesto: la **primera** tanda de corridas en Ubuntu dio 61/0/2, 60/**1**/2 y 61/0/2. El FAIL (R-05) reveló el defecto H-06, que se corrigió. Las tres corridas posteriores de cada plataforma, ya con la corrección, no tuvieron fallos.

`tests/smoke.py` original, ejecutado manualmente contra los nodos en 9101 (Python) y 9102 (Java), fuera del runner:

```
127.0.0.1:9101 OK (8 conexiones, 24 solicitudes)
127.0.0.1:9102 OK (8 conexiones, 24 solicitudes)
PASS: 16 conexiones
```

Resultado: PASS en Windows y PASS en Ubuntu. En Windows hubo que repetir la prueba porque, en el primer intento, el puerto 9102 seguía ocupado por un nodo que yo había dejado abierto en la demo de la fase anterior (el `kill` de Git Bash no termina procesos nativos de Windows). Ese nodo se terminó por su PID y la prueba se repitió con el nodo recién compilado.

Log real del nodo Java en Ubuntu tras SIGTERM:

```
INFO [sentinel-shutdown] server/java-9102: cerrando servidor...
INFO [sentinel-shutdown] server/java-9102: servidor detenido Stats[accepted=8, open=0, rejectedByLimit=0, rejectedByQueue=0, discarded=0, completed=8, queued=0, busyWorkers=0]
```

**WSL2 no demuestra comunicación entre máquinas físicas independientes.** Comparte el hardware y la pila de red con Windows, y todas las pruebas usan `127.0.0.1`. La prueba entre laptops (LAN o Wi-Fi) sigue pendiente.

---

## 4. Interoperabilidad con Go

Go **no está disponible**: no está en el PATH de Windows, ni en `C:\Program Files\Go`, ni en WSL. No se instaló nada. C-22 y C-23-go quedan **PENDING**. Para ejecutarlas en una máquina con Go 1.23 o superior:

```powershell
go version
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test -Filter C-22
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test -Filter C-23-go
# o todo el grupo de interoperabilidad:
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test -Filter interop
```

```bash
sh nodes/java/build.sh --test C-22
sh nodes/java/build.sh --test C-23-go
```

Verificación manual equivalente, con los tres nodos levantados:

```powershell
go run nodes/go/main.go -host 127.0.0.1 -port 9103
java -cp build/java Client 127.0.0.1:9101 127.0.0.1:9102 127.0.0.1:9103 ping
python tests/smoke.py
```

---

## 5. Cambios en archivos compartidos (autorizados)

- `README.md` §6 y §7: solo se reemplazó el comando de compilación Java por `build.ps1`, con la alternativa `build.sh` para Ubuntu. El resto del archivo, incluidas las responsabilidades de los compañeros, quedó intacto.
- `.gitattributes` (nuevo): `*.sh text eol=lf`. No se renormalizó nada. El único `.sh` versionado, `scripts/check-env.sh`, ya estaba en LF en el índice y en la copia de trabajo, así que no aparece como modificado.
