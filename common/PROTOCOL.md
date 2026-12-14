# TCP v0.1
Cada conexión admite múltiples mensajes. Cabecera de 4 bytes unsigned big-endian: longitud del cuerpo UTF-8 (1 a 65536 bytes). Leer exactamente la longitud; TCP no conserva fronteras de mensajes. Cerrar al recibir cabecera inválida, UTF-8 inválido o error de lectura. Timeout 10 s para operaciones de lectura/escritura (Java: lectura). Sin autenticación: solo laboratorio aislado.

| Petición | Respuesta |
|---|---|
| PING | PONG |
| ECHO seguido de espacio y texto | mismo mensaje ECHO |
| otro | ERROR UNKNOWN_COMMAND |

Ejemplo PING: `00 00 00 04 50 49 4e 47`.

Próxima versión: acordar esquema de eventos sintéticos (event_id, camera_id, timestamp, model_version, referencia de evidencia), IDs de petición, ACK solo tras commit, deduplicación, mensajes específicos por algoritmo, versionado y límites. No llamar consenso a un ACK de transporte. No usar JSON en Java mediante dependencias externas sin autorización; acordar codec propio o formato binario documentado.
