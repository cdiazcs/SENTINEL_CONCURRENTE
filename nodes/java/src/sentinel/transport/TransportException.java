package sentinel.transport;

import java.io.IOException;

/**
 * Error de transporte clasificado, para que el llamador pueda decidir qué hacer
 * (reintentar, cambiar de nodo, informar) sin analizar mensajes de texto.
 */
public final class TransportException extends IOException {
    public enum Kind {
        /** El host respondió que no hay nadie escuchando en el puerto (RST). Nada se envió. */
        CONNECT_REFUSED,
        /** No se completó el handshake TCP dentro del timeout de conexión. Nada se envió. */
        CONNECT_TIMEOUT,
        /** Otro fallo al conectar (host desconocido, red inalcanzable). Nada se envió. */
        CONNECT_FAILED,
        /** Se envió la petición pero la respuesta no llegó dentro del timeout de lectura. */
        READ_TIMEOUT,
        /** El otro extremo cerró o reinició la conexión (FIN/RST) antes de responder. */
        CONNECTION_CLOSED,
        /** Trama inválida (longitud fuera de rango, UTF-8 inválido) en la petición o la respuesta. */
        PROTOCOL,
        /** Respuesta bien formada pero distinta de la esperada (p. ej. PING sin PONG). */
        UNEXPECTED_RESPONSE,
        /** El cliente fue cerrado localmente con {@link TcpClient#close()}. */
        CLIENT_CLOSED,
        /** Otro error de E/S. */
        IO
    }

    private final Kind kind;
    private final String endpoint;
    private final String detail;
    private final int attempts;

    public TransportException(Kind kind, String endpoint, String detail, Throwable cause) {
        this(kind, endpoint, detail, cause, 1);
    }

    private TransportException(Kind kind, String endpoint, String detail, Throwable cause, int attempts) {
        super(kind + " " + endpoint + ": " + detail + (attempts > 1 ? " (tras " + attempts + " intentos)" : ""), cause);
        this.kind = kind;
        this.endpoint = endpoint;
        this.detail = detail;
        this.attempts = attempts;
    }

    public Kind kind() {
        return kind;
    }

    public String endpoint() {
        return endpoint;
    }

    public int attempts() {
        return attempts;
    }

    /**
     * ¿Tiene sentido repetir una operación <b>idempotente</b> tras este error?
     * Errores de protocolo, respuestas inesperadas o un cliente cerrado no mejoran reintentando.
     */
    public boolean retryable() {
        return switch (kind) {
            case CONNECT_REFUSED, CONNECT_TIMEOUT, CONNECT_FAILED, READ_TIMEOUT, CONNECTION_CLOSED, IO -> true;
            case PROTOCOL, UNEXPECTED_RESPONSE, CLIENT_CLOSED -> false;
        };
    }

    /** Copia con el número de intentos realizados (para el mensaje final al usuario). */
    TransportException withAttempts(int n) {
        return n == attempts ? this : new TransportException(kind, endpoint, detail, getCause(), n);
    }
}
