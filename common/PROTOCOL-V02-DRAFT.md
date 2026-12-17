# SENTINEL-D: protocolo común v0.2 (BORRADOR)

> **Estado: borrador para revisión del equipo.** No reemplaza a [PROTOCOL.md](PROTOCOL.md) (v0.1),
> que sigue vigente. Implementaciones (Fase I de integración): Java (`nodes/java/src/sentinel/protocol/v2/`),
> Python (`nodes/python/protocol_v02.py`, verificado con los 148 vectores) y Go (`nodes/go/protocol/`,
> verificado con los 148 vectores en Go 1.27.5). El oráculo
> `common/test-vectors/v02-draft/oracle_v02.py` sigue siendo una verificación independiente.
> La gramática no cambió; el documento sigue siendo un **borrador** hasta que el equipo lo acepte.
>
> Propuesto por: integrante 2 (Java), Fase II-A. Pendiente de revisión: integrantes 1 y 3.

En este documento, **DEBE**, **NO DEBE** y **PUEDE** indican obligación, prohibición y opción.

## 1. Alcance y coexistencia

- v0.2 define mensajes **de aplicación** entre clientes y nodos (estado, métricas, envío de
  eventos). No define ni reemplaza los mensajes internos de un algoritmo de consenso. Por ejemplo,
  el gossip JSON de `consensus/hashgraph/` sigue igual, en sus propios puertos.
- v0.2 viaja dentro de la **misma trama** que v0.1: 4 bytes de longitud big-endian sin signo,
  seguidos del cuerpo UTF-8 estricto de 1 a 65536 bytes. Una trama inválida cierra la conexión,
  igual que en v0.1.
- Un nodo v0.2 **DEBE** seguir atendiendo v0.1 en el mismo puerto: `PING`→`PONG`, `ECHO <texto>`
  devuelve el mismo mensaje y cualquier otra cosa recibe `ERROR UNKNOWN_COMMAND`.
- Se puede alternar v0.1 y v0.2 petición a petición en una misma conexión.
- Hay exactamente una petición en curso por conexión, sin multiplexación: la respuesta a una
  petición es la siguiente trama que llega. El `rid` se comprueba igualmente como defensa.

## 2. Distinción entre v0.1 y v0.2

| El cuerpo empieza por… | Se procesa como |
|---|---|
| `SENTINEL/` (exactamente esos 9 bytes ASCII, en mayúsculas) | v0.2 (aunque luego sea inválido) |
| cualquier otra cosa | v0.1 |

La regla no es ambigua porque ningún comando v0.1 válido empieza por `SENTINEL/`: en v0.1 ese
cuerpo ya era un comando desconocido. `ECHO SENTINEL/0.2 ...` sigue siendo un ECHO v0.1, y
`sentinel/0.2 ...` (en minúsculas) también es v0.1.

**Par v0.1 (nodo anterior, o nodo Python/Go arrancado con `--v1-only` / `-v1-only`).** Ante un cuerpo v0.2 responde `ERROR UNKNOWN_COMMAND`. El
cliente v0.2 **DEBE** interpretarlo como «el par no implementa v0.2», no como un error de la
operación.

## 3. Gramática exacta del cuerpo

ABNF (RFC 5234). Toda la línea es ASCII, porque los bytes fuera de ASCII van en percent-encoding:

```abnf
message    = version 1*( SP field )          ; mínimo 1 campo (type)
version    = "SENTINEL/0.2"
field      = key "=" value
key        = LCALPHA *31( LCALPHA / DIGIT / "_" )   ; 1..32 caracteres
value      = 1*( unreserved / pct-encoded )
unreserved = ALPHA / DIGIT / "-" / "." / "_" / "~"
pct-encoded= "%" UPHEXDIG UPHEXDIG
UPHEXDIG   = DIGIT / "A" / "B" / "C" / "D" / "E" / "F"
LCALPHA    = %x61-7A
SP         = %x20
```

Reglas adicionales, todas obligatorias:

1. **Separador:** exactamente un espacio (0x20) entre tokens. No se admite espacio inicial, final
   ni doble, ni TAB, CR o LF fuera de un valor codificado.
2. **Orden canónico:** `type` primero, luego `rid` (si existe), luego `sid`, y después el resto de
   claves en orden **ascendente por bytes ASCII**, sin repetición.
3. **Percent-encoding canónico** sobre los **bytes UTF-8** del valor:
   - los bytes `unreserved` se escriben tal cual, y **NO DEBEN** codificarse (`%41` es NON_CANONICAL);
   - cualquier otro byte **DEBE** codificarse como `%XX` con hex **en mayúsculas** (`%c3` es NON_CANONICAL);
   - en particular, el espacio es `%20` y nunca `+`; `=` es `%3D` y `%` es `%25`.
4. **UTF-8 estricto:** los bytes decodificados de cada valor **DEBEN** ser UTF-8 válido. Se rechazan
   secuencias sobrelargas, surrogates (U+D800..U+DFFF), valores mayores que U+10FFFF y secuencias
   truncadas.
5. **Valores no vacíos.** Un campo opcional ausente se omite; no se envía con valor vacío.
6. **Tamaño:** se mide en **bytes** UTF-8 del cuerpo completo; máximo 65536.

Ejemplo (los bytes de la trama están en `common/test-vectors/v02-draft/envelope-valid.tsv`):

```
SENTINEL/0.2 type=ERROR rid=r-0001 sid=n1 code=NOT_IMPLEMENTED msg=evento%20v%C3%A1lido%20%E2%80%93%20%C3%B1%20%F0%9F%98%80%20a%3Db%26c%25d%2Be%2Ff
```

### 3.1 Cabeceras

| Clave | Obligatoria | Formato | Significado |
|---|---|---|---|
| `type` | sí | nombre de tipo (§5), sensible a mayúsculas | tipo de mensaje |
| `rid` | sí, salvo en `ERROR` | `ID` (§4) | **request_id**: identifica una *solicitud lógica*. La respuesta repite el mismo `rid`. Un reintento de la misma operación reutiliza el mismo `rid`. Se recomienda un UUID v4 en minúsculas. |
| `sid` | sí | `ID` | **sender_id**: emisor *declarado*. **No está autenticado**: cualquiera puede escribir cualquier `sid`. Solo sirve para trazabilidad. |

No hay campo `version` separado: la versión es el prefijo `SENTINEL/0.2`.

`event_id` (`eid`) es otro concepto: identifica un **evento** (§7). Un mismo evento puede
enviarse en varias solicitudes con `rid` distintos.

### 3.2 Campos desconocidos y extensiones

- Una clave que no pertenece al esquema del tipo → `UNKNOWN_FIELD`.
- Las claves que empiezan por `x_` son **extensiones**. Se aceptan y conservan, pero el receptor no
  las interpreta. Sirven para depuración, como `x_trace`, sin romper la validación estricta.

## 4. Formatos de valor (ya decodificados)

| Formato | Regla exacta |
|---|---|
| `ID` | `[A-Za-z0-9][A-Za-z0-9._-]{0,63}`, de 1 a 64 caracteres ASCII. Admite UUID, ids de vision (12 caracteres) y SHA-256 hex del hashgraph (64 caracteres). |
| `NAME` | `[a-z][a-z0-9._-]{0,31}` |
| `UINT` | decimal ASCII `0` o `[1-9][0-9]*`, rango 0..9223372036854775807 (2^63−1). Sin signo, sin `+`, sin ceros a la izquierda, sin exponentes ni dígitos no ASCII. |
| `INDEX` | `UINT` ≥ 1 |
| `LIMIT` | `UINT` en 1..100 |
| `COUNT` | `UINT` en 0..100 |
| `RETRY_AFTER` | `UINT` en 0..600000 (ms) |
| `SHA256` | exactamente 64 caracteres `[0-9a-f]` (minúsculas) |
| `EVENT` | un evento canónico (§7) |
| `EVENT_LIST` | eventos canónicos separados por LF (0x0A), de 1 a 100 |
| `ERROR_CODE` | uno de los códigos de §6.2 |
| `TEXT512` | texto UTF-8 de 1 a 512 bytes |
| `ADDR` | `host:puerto`, de 3 a 255 caracteres ASCII imprimibles sin espacio (0x21..0x7E). El puerto va tras el **último** `:` y es un `UINT` en 1..65535. |
| `ALGO` | `none` \| `raft` \| `multipaxos` \| `pbft` \| `hashgraph` |
| `ROLE` | `standalone` \| `follower` \| `candidate` \| `leader` \| `replica` |
| `PROTO` | exactamente `0.2` |

## 5. Tipos de mensaje

Campos adicionales a las cabeceras. Obl. = obligatorio y Opc. = opcional.

### 5.1 Peticiones

| Tipo | Emisor → receptor | Campos | Respuestas permitidas | Reintento automático |
|---|---|---|---|---|
| `PING` | cliente/nodo → nodo | ninguno | `PONG`, `ERROR`, `ERROR_BUSY` | sí, con el mismo `rid` (idempotente) |
| `GET_STATUS` | cliente → nodo | ninguno | `STATUS`, `ERROR`, `ERROR_BUSY` | sí, con el mismo `rid` |
| `GET_METRICS` | cliente/benchmark → nodo | ninguno | `METRICS`, `ERROR`, `ERROR_BUSY` | sí, con el mismo `rid` |
| `SUBMIT_EVENT` | cliente/vision → nodo | `event` Obl. (`EVENT`) | `ACK_PENDING`, `ACK_COMMITTED`, `NOT_LEADER`, `ERROR`, `ERROR_BUSY` | **no** (escritura; ver §8.3) |
| `GET_EVENTS` | cliente/dashboard → nodo | `from` Obl. (`UINT`), `limit` Obl. (`LIMIT`) | `EVENTS`, `ERROR`, `ERROR_BUSY` | sí, con el mismo `rid` |

### 5.2 Respuestas

| Tipo | Emisor → receptor | Campos | Significado |
|---|---|---|---|
| `PONG` | nodo → cliente | ninguno | el nodo está vivo y habla v0.2 |
| `STATUS` | nodo → cliente | `algo` Obl. (`ALGO`), `leader` Opc. (`ID`), `proto` Obl. (`PROTO`), `role` Obl. (`ROLE`), `term` Opc. (`UINT`), `uptime_ms` Obl. (`UINT`) | estado del nodo. `leader` y `term` solo con consenso. |
| `METRICS` | nodo → cliente | `accepted`, `busy`, `completed`, `discarded`, `open`, `queued`, `rejected_limit`, `rejected_queue`, `v1_requests`, `v2_errors`, `v2_requests`, todos Obl. (`UINT`) | contadores reales del transporte y del protocolo |
| `ACK_PENDING` | nodo → cliente | `eid` Obl. (`ID`), `hash` Obl. (`SHA256`) | el evento fue **aceptado para ordenarse** pero **aún no está confirmado**. No garantiza durabilidad. |
| `ACK_COMMITTED` | nodo → cliente | `eid`, `hash`, `index` Obl. (`INDEX`) | el evento quedó **confirmado por consenso** en la posición `index` del log replicado. **Solo PUEDE emitirse tras una confirmación válida del algoritmo de consenso** (p. ej., una mayoría en Raft). |
| `EVENTS` | nodo → cliente | `count` Obl. (`COUNT`), `events` Opc. (`EVENT_LIST`), `next` Obl. (`UINT`) | página de eventos confirmados. `count` **DEBE** ser igual al número de eventos (0 si falta `events`). `next` es el `from` de la página siguiente. |
| `NOT_LEADER` | nodo → cliente | `leader` Opc. (`ID`), `leader_addr` Opc. (`ADDR`) | este nodo no acepta escrituras y el cliente debe ir al líder. Sin campos significa líder desconocido. |
| `ERROR` | nodo → cliente | `code` Obl. (`ERROR_CODE`), `msg` Opc. (`TEXT512`); `rid` opcional | la petición no se ejecutó con éxito (§6.2) |
| `ERROR_BUSY` | nodo → cliente | `retry_after_ms` Opc. (`RETRY_AFTER`) | rechazo **de aplicación** por sobrecarga. El cliente puede reintentar después. |

Sobre `ERROR_BUSY`: es un rechazo de **la capa de aplicación**. El `TcpServer` Java actual,
cuando se satura su pool o se alcanza el límite de conexiones, **cierra la conexión sin
responder**. No envía `ERROR_BUSY`, porque en ese punto no ha leído ninguna petición a la que
responder.

### 5.3 Comportamiento sin consenso ni almacenamiento (Java, Python y Go)

| Petición | Respuesta actual |
|---|---|
| `PING` | `PONG` |
| `GET_STATUS` | `STATUS algo=none proto=0.2 role=standalone uptime_ms=…` |
| `GET_METRICS` | `METRICS` con los contadores reales |
| `SUBMIT_EVENT` | valida el evento (si es inválido, `ERROR code=INVALID_FIELD`) y luego responde **`ERROR code=NOT_IMPLEMENTED`** |
| `GET_EVENTS` | `ERROR code=NOT_IMPLEMENTED` (no hay registro; una lista vacía sería engañosa) |
| un tipo de respuesta (p. ej. `PONG`) | `ERROR code=UNEXPECTED_TYPE` |

En esta fase **nunca** se emiten `ACK_PENDING` ni `ACK_COMMITTED`.

## 6. Validación y errores

### 6.1 Orden de validación (normativo)

Para que Java, Python y Go devuelvan **el mismo código** ante la misma entrada inválida, las
comprobaciones se aplican en este orden. **Gana el primer error encontrado.**

**Etapa A: sintaxis**, de izquierda a derecha:
1. El cuerpo ocupa más de 65536 bytes → `TOO_LARGE`.
2. Primer token (hasta el primer espacio o el final):
   - `SENTINEL/0.2` → continuar;
   - `SENTINEL/<dígitos>.<dígitos>` (como mucho 16 caracteres tras `/`) → `UNSUPPORTED_VERSION`;
   - otro → `MALFORMED`.
3. No hay nada después de la versión, o solo un espacio final → `MALFORMED`.
4. Para cada token, de izquierda a derecha:
   - un token vacío (espacio doble o final) → `MALFORMED`;
   - si no tiene `=` → `MALFORMED`;
   - si la clave (lo que hay antes del **primer** `=`) no cumple `key` → `MALFORMED`;
   - en el valor: está vacío, contiene un carácter no permitido sin codificar, un `%` incompleto o
     seguido de algo que no es hex, o los bytes no son UTF-8 válido → `MALFORMED`; hex en
     minúsculas o un byte `unreserved` codificado → `NON_CANONICAL`. Dentro de un valor gana el
     primer defecto de izquierda a derecha.

**Etapa B: estructura**
5. La primera clave repetida, de izquierda a derecha → `DUPLICATE_FIELD`.
6. La primera clave no es `type` → `MALFORMED`.
7. El orden no es el canónico (§3, regla 2): `rid` o `sid` fuera de su posición, o claves no
   ascendentes → `NON_CANONICAL`.

**Etapa C: semántica**
8. `type` desconocido → `UNKNOWN_TYPE`.
9. Falta `rid` (salvo en `ERROR`) → `MISSING_FIELD`; falta `sid` → `MISSING_FIELD`.
10. `rid` no cumple `ID` → `INVALID_FIELD`; luego `sid` no cumple `ID` → `INVALID_FIELD`.
11. La primera clave, en orden ascendente, que no está en el esquema ni empieza por `x_` →
    `UNKNOWN_FIELD`.
12. El primer campo obligatorio ausente, en orden ascendente → `MISSING_FIELD`.
13. El primer valor inválido, en orden ascendente de clave → `INVALID_FIELD`. Un evento inválido
    dentro de `event` o `events` también da `INVALID_FIELD`.
14. Reglas entre campos (`EVENTS`: `count` igual al número de eventos) → `INVALID_FIELD`.

**Recuperación del `rid` para el ERROR.** Si el mensaje se rechaza, el `ERROR` lleva el `rid` de
la petición cuando:
- tras la etapa C se conoce un `rid` válido, o
- el cuerpo empieza por `SENTINEL/` y contiene **exactamente un** token que empieza por `rid=`
  cuyo resto cumple `ID`.

En cualquier otro caso, el `ERROR` sale **sin `rid`**.

Un mensaje v0.2 inválido **no cierra la conexión**: se responde `ERROR` y se sigue atendiendo.
Solo las tramas inválidas (longitud o UTF-8) cierran la conexión, igual que en v0.1.

### 6.2 Códigos de error

| Código | Cuándo |
|---|---|
| `MALFORMED` | sintaxis inválida (etapa A, o `type` no es la primera clave) |
| `NON_CANONICAL` | válido pero no en forma canónica: percent-encoding u orden |
| `UNSUPPORTED_VERSION` | `SENTINEL/x.y` con una versión distinta de 0.2 |
| `DUPLICATE_FIELD` | clave repetida |
| `UNKNOWN_TYPE` | `type` desconocido |
| `UNKNOWN_FIELD` | campo no permitido para el tipo (y sin prefijo `x_`) |
| `MISSING_FIELD` | falta un campo obligatorio |
| `INVALID_FIELD` | valor con formato o rango inválido |
| `UNEXPECTED_TYPE` | se recibió un tipo de respuesta como petición |
| `NOT_IMPLEMENTED` | la operación es válida pero el nodo aún no puede ejecutarla |
| `TOO_LARGE` | el mensaje supera 65536 bytes |
| `INTERNAL` | fallo interno del nodo |

## 7. Modelo de evento (esquema 1)

Un evento es genérico y en las pruebas de esta fase es **100 % sintético**: no lleva biometría,
fotos, nombres ni datos personales.

| Concepto | Clave | Formato | Obligatorio |
|---|---|---|---|
| event_id | `eid` | `ID`, estable entre reintentos y entre nodos | sí |
| event_type | `etype` | `NAME`, p. ej. `synthetic.detection` | sí |
| payload | `payload` | mapa clave→texto (§7.2) | no (se omite si está vacío) |
| schema_version | `schema` | `UINT` en 1..1000; solo se admite `1` | sí |
| source_id | `src` | `ID`, p. ej. una cámara o generador | sí |
| timestamp | `ts` | `UINT` en 0..253402300799999: **milisegundos desde 1970-01-01T00:00:00Z (UTC)** | sí |

El timestamp es un entero en UTC. Se evita la hora local sin zona y los números de coma
flotante, porque producen representaciones distintas en cada lenguaje.

### 7.1 Forma canónica

Igual que los campos de un mensaje: `clave=valor` separados por un espacio, claves en orden
ascendente (`eid etype payload schema src ts`) y valores en percent-encoding canónico:

```
eid=evt-0002 etype=synthetic.detection payload=conf%3D0.9000%20zone%3Dlab-1 schema=1 src=sim-cam-2 ts=1767225601234
```

La forma canónica ocupa como máximo **8192 bytes**.

### 7.2 Payload

- Es un mapa `clave=valor` con la misma gramática de §3: claves `key` ascendentes y sin repetir,
  y valores no vacíos en percent-encoding canónico. Las entradas se unen con un espacio.
- Esa línea es, a su vez, el valor del campo `payload`, así que se codifica **otra vez**. Por eso
  `=` aparece como `%3D`, el espacio como `%20` y un `%` interno como `%25`.
- Límites: hasta 32 entradas, cada valor de 1 a 1024 bytes, y la línea del payload hasta 4096 bytes.
- Los números del payload se escriben como **texto**, por ejemplo `conf=0.9000`. El emisor fija
  los decimales; no hay coma flotante en el formato.

### 7.3 Decodificación estricta de un evento

Gana el primer error:
1. Supera 8192 bytes → `INVALID_FIELD`.
2. Sintaxis (tokens, claves y percent-encoding, como en la etapa A) → `MALFORMED` o `NON_CANONICAL`.
3. Clave repetida → `DUPLICATE_FIELD`; claves no ascendentes → `NON_CANONICAL`.
4. Clave fuera de `{eid, etype, payload, schema, src, ts}` → `UNKNOWN_FIELD`.
5. Falta `eid`, `etype`, `schema`, `src` o `ts` → `MISSING_FIELD`.
6. Valores en orden de clave: `eid`, `etype`, `payload` (cualquier defecto interno), `schema`
   (distinto de 1), `src`, `ts` → `INVALID_FIELD`.

Cuando el evento va dentro de un mensaje, cualquiera de estos errores se informa como
`INVALID_FIELD` del campo `event` o `events`.

### 7.4 Igualdad y hash

- Dos eventos son **iguales** si y solo si sus formas canónicas son idénticas byte a byte.
- **Hash:** `SHA-256( UTF-8( "SENTINEL-EVENT/1\n" + canónico ) )` en 64 caracteres hex en
  minúsculas. El prefijo separa dominios: el mismo texto hasheado en otro contexto no coincide.
- El hash **no** es autenticación, firma digital ni prueba de consenso. Cualquiera puede
  calcularlo. Sirve para detectar alteraciones accidentales y para deduplicar.

## 8. Correlación y reintentos

### 8.1 Regla de aceptación de una respuesta

Para una petición con `rid = R` y tipo `T`, el cliente **DEBE** comprobar, en la **misma sección
crítica** en la que escribe la petición y lee la respuesta:

| Comprobación | Si falla |
|---|---|
| el cuerpo empieza por `SENTINEL/` | `PEER_V1_ONLY` si es exactamente `ERROR UNKNOWN_COMMAND`; si no, `NOT_V2` |
| el cuerpo es un mensaje v0.2 válido (§6) | `INVALID` |
| el `rid` de la respuesta existe y es igual a `R` (comparación exacta) | `RID_MISMATCH` |
| el tipo de respuesta está permitido para `T` (§5.1) | `TYPE_NOT_ALLOWED` |

Si cualquiera falla, el cliente **DEBE descartar la conexión** antes de permitir que otra petición
la use. Ese socket puede estar desincronizado, por ejemplo con una respuesta tardía pendiente.
Un `ERROR` **correlacionado** (mismo `rid`) es una respuesta válida y se entrega a la aplicación.

### 8.2 Respuestas tardías

Si vence el timeout de lectura, la respuesta puede llegar después. El cliente **DEBE** cerrar ese
socket y usar uno nuevo, para no leer nunca una respuesta vieja como si fuera la de otra petición.

### 8.3 Reintentos

- Las peticiones idempotentes (`PING`, `GET_STATUS`, `GET_METRICS`, `GET_EVENTS`) **PUEDEN**
  reintentarse automáticamente, un número limitado de veces, con el **mismo** `rid`.
- `SUBMIT_EVENT` **NO DEBE** reintentarse automáticamente. Tras un timeout, la escritura pudo
  haberse ejecutado. Un reintento manual **DEBE** conservar el mismo `eid`, para que una futura
  capa de deduplicación (Fase II-B o posterior) reconozca el evento repetido. Mientras esa capa no
  exista, la semántica es *at-most-once* por intento.

### 8.4 Estados de una operación de escritura (vista del cliente)

```
ENVIADA ──► ERROR (correlacionado)   → no ejecutada; según code, corregir o abandonar
        ├─► NOT_LEADER                → no ejecutada; reenviar al líder (mismo eid)
        ├─► ERROR_BUSY                → no ejecutada; reintentar después (mismo eid)
        ├─► ACK_PENDING               → aceptada, sin confirmar (futuro)
        ├─► ACK_COMMITTED             → confirmada por consenso (futuro)
        └─► timeout / conexión caída  → DESCONOCIDO: pudo ejecutarse o no
```

## 9. Límites

| Elemento | Límite |
|---|---|
| Cuerpo de un mensaje | 1..65536 bytes |
| Clave | 1..32 caracteres |
| `ID` | 1..64 caracteres |
| Evento canónico | 8192 bytes |
| Payload | 32 entradas; valor de 1024 bytes; línea de 4096 bytes |
| `EVENTS` | 100 eventos por respuesta |
| `msg` de `ERROR` | 512 bytes (el emisor trunca sin partir un carácter) |

## 10. Guía de implementación en Python y Go (solo biblioteca estándar)

| Operación | Python | Go |
|---|---|---|
| UTF-8 estricto | `bytes.decode("utf-8")` (por defecto lanza error) | `utf8.Valid(b)` |
| percent-encoding | **a mano** (ver `oracle_v02.py`) | **a mano** |
| SHA-256 | `hashlib.sha256(...).hexdigest()` | `crypto/sha256` y `hex.EncodeToString` |
| enteros | validar `[0-9]`, sin ceros iniciales y la longitud; luego `int()` | lo mismo, y `strconv.ParseInt` |
| trama | `struct.pack(">I", n)` / `int.from_bytes(h, "big")` | `binary.BigEndian` |

No conviene usar `urllib.parse.quote` en Python ni `url.QueryEscape` en Go para codificar: tienen
otro conjunto de caracteres seguros, usan `+` para el espacio o aceptan hex en minúsculas, y
producirían bytes distintos. Hay que verificar cualquier implementación contra
`common/test-vectors/v02-draft/` (ver su README).

## 11. Cuestiones abiertas para el equipo

1. **Vision (I1):** `ai/vision/events.py` usa una marca de tiempo local sin zona
   (`isoformat(timespec="seconds")`). Se propone emitir un offset explícito, o directamente epoch
   en ms en UTC, para poder convertirla a `ts` sin ambigüedad.
2. **Vision (I1):** no enviar `photo_path` ni imágenes por la red, porque son datos biométricos.
   Se propone `payload`: `pid` (id seudónimo del participante) y `conf` (texto con 4 decimales).
   ¿Se acepta incluir `pid`?
3. **Hashgraph (I1/I3):** puede transportar el evento canónico dentro de su payload JSON sin
   cambiar su gossip. Su hash de evento usa `timestamp` en coma flotante, lo que conviene revisar
   si se compara entre lenguajes.
4. **Go (I3):** resuelto en la Fase I de integración: `nodes/go/` implementa v0.2 (verificado con Go 1.27.5). Con `-v1-only` responde como un par v0.1.

Resueltos en la Fase I de integración: el punto 1 (`ai/vision/events.py` guarda `ts_ms` en UTC y
`ts_utc` con sufijo `Z`) y el punto 2 (`to_protocol_event` envía solo `pid`, `conf` y el SHA-256
de la evidencia, nunca la imagen ni su ruta). El punto 3 sigue abierto (Fase VI).
