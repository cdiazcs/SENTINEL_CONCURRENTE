# Test vectors: protocolo SENTINEL-D v0.2 (borrador)

Casos de prueba que no dependen del lenguaje, para [../../PROTOCOL-V02-DRAFT.md](../../PROTOCOL-V02-DRAFT.md).
Cualquier implementación (Java, Python o Go) **debe** reproducir exactamente estos resultados.
Todos los datos son sintéticos: no hay biometría, fotos, nombres ni datos personales.

> Que existan estos vectores **no** significa que los nodos Python o Go del equipo implementen
> v0.2. Hoy los cumplen la implementación Java y el oráculo de verificación `oracle_v02.py`.

## Formato de los archivos

- Texto UTF-8 con fin de línea LF (`.gitattributes` lo fuerza). Los lectores deben, de todas formas,
  quitar un `\r` final.
- Columnas separadas por **TAB**. Las líneas vacías y las que empiezan por `#` se ignoran.
- `*_hex` contiene los bytes UTF-8 en hexadecimal (minúsculas) y `-` significa vacío o ausente.
  Se usa hex cuando el texto tiene espacios, TAB, Unicode o bytes que no deben normalizarse.
- `campos` y `payload` siguen la forma `clave:valor_utf8_hex,clave:valor_utf8_hex` o `-`.

| Archivo | Columnas | Qué verifica |
|---|---|---|
| `percent-valid.tsv` | id, texto_utf8_hex, codificado | `encode(texto) == codificado` y `decode(codificado) == texto` |
| `percent-invalid.tsv` | id, valor_hex, código | decodificar un valor de la línea falla con ese código |
| `envelope-valid.tsv` | id, cuerpo, trama_hex, type, rid, sid, campos | decodificar da esos campos; codificarlos da el cuerpo exacto; la trama es la cabecera de 4 bytes más el cuerpo. Incluye un cuerpo de **65536 bytes** exactos. |
| `envelope-invalid.tsv` | id, cuerpo_hex, código, rid_recuperable | decodificar falla con ese código (orden de §6.1); el ERROR lleva ese `rid` o ninguno (`-`). Incluye 65537 bytes → `TOO_LARGE`. |
| `event-valid.tsv` | id, canónico, sha256, eid, src, ts, etype, schema, payload | forma canónica, campos y `SHA-256("SENTINEL-EVENT/1\n" + canónico)` |
| `event-invalid.tsv` | id, canónico_hex, código | decodificar el evento falla con ese código (§7.3) |
| `correlation.tsv` | id, petición, respuesta, veredicto | `OK`, `PEER_V1_ONLY`, `NOT_V2`, `INVALID`, `RID_MISMATCH` o `TYPE_NOT_ALLOWED` (§8.1) |

## Origen de las expectativas

- **Casos inválidos:** el código esperado está escrito a mano en el generador
  (`nodes/java/test/sentinel/protocol/v2/Vectors.java`), a partir del borrador. No lo calcula la
  implementación.
- **Casos válidos:** la forma canónica, las tramas y los hashes los produce la implementación Java.
  Por eso los **recalcula de forma independiente** `oracle_v02.py`, con su propio codificador y
  `hashlib`. El hash de `ev-min` se comprobó además con `sha256sum`.
- El oráculo lo escribió el mismo integrante que la implementación Java. Detecta diferencias
  entre lenguajes y errores de codificación, pero **no** sustituye la revisión del borrador por el
  equipo.

## Cómo verificar

### Python (oráculo incluido; solo biblioteca estándar)

```bash
python3 common/test-vectors/v02-draft/oracle_v02.py          # Ubuntu
python  common/test-vectors/v02-draft/oracle_v02.py          # Windows
# Esperado: "ORACULO v0.2: 148 casos, 0 discrepancias -> OK" y código de salida 0
```

### Java (prueba P-28)

```powershell
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test -Filter P-28   # Windows
```
```bash
sh nodes/java/build.sh --test P-28                                                 # Ubuntu
```

- **P-28a** comprueba la implementación Java contra los archivos.
- **P-28b** comprueba que los archivos coinciden con el generador.
- **P-28c** ejecuta el oráculo Python, y además un control negativo: una copia alterada debe fallar.

### Go (pendiente: lo implementaría el integrante 3)

Una implementación en Go debería leer los mismos `.tsv` (`bufio.Scanner`, `strings.Split(line, "\t")`,
`hex.DecodeString`) y comparar con sus funciones de codificación y decodificación, de la misma forma
que `oracle_v02.py`. Hoy no existe y no se ha ejecutado.

## Regenerar (solo si cambia el borrador)

```powershell
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1 -Test -Filter P-28
java -cp "build/java;build/java-test" sentinel.protocol.v2.Vectors        # Windows
```
```bash
sh nodes/java/build.sh --test P-28
java -cp build/java:build/java-test sentinel.protocol.v2.Vectors          # Ubuntu
```

Después hay que revisar el `git diff` de esta carpeta: cualquier cambio en un vector es un cambio
del contrato y debe acordarse con el equipo.
