package sentinel.protocol.v2;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * Tipos de mensaje v0.2 y su esquema de campos (common/PROTOCOL-V02-DRAFT.md §5).
 *
 * <p>Todos los mensajes llevan las cabeceras {@code type}, {@code rid} y {@code sid}
 * (excepto ERROR, donde {@code rid} es opcional porque puede responder a una petición
 * cuyo rid no fue legible). Los campos de esta tabla son los <i>adicionales</i>.
 */
public enum MessageType {
    // ------------------------------------------------------------ peticiones
    PING(true, false, List.of()),
    GET_STATUS(true, false, List.of()),
    GET_METRICS(true, false, List.of()),
    SUBMIT_EVENT(true, true, List.of(
            FieldSpec.required("event", FieldSpec.Kind.EVENT))),
    GET_EVENTS(true, false, List.of(
            FieldSpec.required("from", FieldSpec.Kind.UINT),
            FieldSpec.required("limit", FieldSpec.Kind.LIMIT))),

    // ------------------------------------------------------------ respuestas
    PONG(false, false, List.of()),
    STATUS(false, false, List.of(
            FieldSpec.required("algo", FieldSpec.Kind.ALGO),
            FieldSpec.optional("leader", FieldSpec.Kind.ID),
            FieldSpec.required("proto", FieldSpec.Kind.PROTO),
            FieldSpec.required("role", FieldSpec.Kind.ROLE),
            FieldSpec.optional("term", FieldSpec.Kind.UINT),
            FieldSpec.required("uptime_ms", FieldSpec.Kind.UINT))),
    METRICS(false, false, List.of(
            FieldSpec.required("accepted", FieldSpec.Kind.UINT),
            FieldSpec.required("busy", FieldSpec.Kind.UINT),
            FieldSpec.required("completed", FieldSpec.Kind.UINT),
            FieldSpec.required("discarded", FieldSpec.Kind.UINT),
            FieldSpec.required("open", FieldSpec.Kind.UINT),
            FieldSpec.required("queued", FieldSpec.Kind.UINT),
            FieldSpec.required("rejected_limit", FieldSpec.Kind.UINT),
            FieldSpec.required("rejected_queue", FieldSpec.Kind.UINT),
            FieldSpec.required("v1_requests", FieldSpec.Kind.UINT),
            FieldSpec.required("v2_errors", FieldSpec.Kind.UINT),
            FieldSpec.required("v2_requests", FieldSpec.Kind.UINT))),
    ACK_PENDING(false, false, List.of(
            FieldSpec.required("eid", FieldSpec.Kind.ID),
            FieldSpec.required("hash", FieldSpec.Kind.SHA256))),
    ACK_COMMITTED(false, false, List.of(
            FieldSpec.required("eid", FieldSpec.Kind.ID),
            FieldSpec.required("hash", FieldSpec.Kind.SHA256),
            FieldSpec.required("index", FieldSpec.Kind.INDEX))),
    EVENTS(false, false, List.of(
            FieldSpec.required("count", FieldSpec.Kind.COUNT),
            FieldSpec.optional("events", FieldSpec.Kind.EVENT_LIST),
            FieldSpec.required("next", FieldSpec.Kind.UINT))),
    NOT_LEADER(false, false, List.of(
            FieldSpec.optional("leader", FieldSpec.Kind.ID),
            FieldSpec.optional("leader_addr", FieldSpec.Kind.ADDR))),
    ERROR(false, false, List.of(
            FieldSpec.required("code", FieldSpec.Kind.ERROR_CODE),
            FieldSpec.optional("msg", FieldSpec.Kind.TEXT512))),
    ERROR_BUSY(false, false, List.of(
            FieldSpec.optional("retry_after_ms", FieldSpec.Kind.RETRY_AFTER)));

    private final boolean request;
    private final boolean write;
    private final List<FieldSpec> fields;

    MessageType(boolean request, boolean write, List<FieldSpec> fields) {
        this.request = request;
        this.write = write;
        this.fields = fields; // definidas en orden ascendente de clave (orden canónico)
    }

    /** ¿Lo envía un cliente (o nodo) como petición? */
    public boolean isRequest() {
        return request;
    }

    /** ¿Operación de escritura? (no idempotente sin deduplicación: nunca se reintenta automáticamente). */
    public boolean isWrite() {
        return write;
    }

    /** Lectura sin efectos: puede reintentarse con el MISMO rid. */
    public boolean isIdempotent() {
        return request && !write;
    }

    public List<FieldSpec> fields() {
        return fields;
    }

    public FieldSpec field(String key) {
        for (FieldSpec f : fields) {
            if (f.key().equals(key)) {
                return f;
            }
        }
        return null;
    }

    /**
     * Respuestas válidas para esta petición. ERROR y ERROR_BUSY son válidas para toda
     * petición; NOT_LEADER solo para escrituras.
     */
    public Set<MessageType> allowedResponses() {
        if (!request) {
            return EnumSet.noneOf(MessageType.class);
        }
        EnumSet<MessageType> s = EnumSet.of(ERROR, ERROR_BUSY);
        switch (this) {
            case PING -> s.add(PONG);
            case GET_STATUS -> s.add(STATUS);
            case GET_METRICS -> s.add(METRICS);
            case SUBMIT_EVENT -> s.addAll(EnumSet.of(ACK_PENDING, ACK_COMMITTED, NOT_LEADER));
            case GET_EVENTS -> s.add(EVENTS);
            default -> { }
        }
        return s;
    }

    /** Nombre en la línea: el mismo identificador del enum (MAYÚSCULAS y '_'). */
    public String wireName() {
        return name();
    }

    public static MessageType parse(String s) {
        for (MessageType t : values()) {
            if (t.name().equals(s)) {
                return t;
            }
        }
        return null;
    }
}
