package sentinel.protocol.v2;

/**
 * Mensaje v0.2 rechazado. Lleva el {@link ErrorCode} que el contrato exige reportar y,
 * si pudo extraerse de forma fiable, el {@code rid} de la petición para correlacionar
 * la respuesta ERROR.
 */
public final class ProtocolException extends Exception {
    private final ErrorCode code;
    private final String requestId;

    public ProtocolException(ErrorCode code, String message) {
        this(code, message, null);
    }

    public ProtocolException(ErrorCode code, String message, String requestId) {
        super(code + ": " + message);
        this.code = code;
        this.requestId = requestId;
    }

    public ErrorCode code() {
        return code;
    }

    /** rid de la petición, o {@code null} si no pudo determinarse. */
    public String requestId() {
        return requestId;
    }

    /** Detalle sin el prefijo del código. */
    public String detail() {
        String m = getMessage();
        String prefix = code + ": ";
        return m.startsWith(prefix) ? m.substring(prefix.length()) : m;
    }

    ProtocolException withRequestId(String rid) {
        return rid == null || requestId != null ? this : new ProtocolException(code, detail(), rid);
    }
}
