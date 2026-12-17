package sentinel.event;

import java.util.Map;
import java.util.SortedMap;

import sentinel.protocol.v2.ErrorCode;
import sentinel.protocol.v2.Grammar;
import sentinel.protocol.v2.ProtocolException;

/**
 * Reglas de validez de un evento (esquema 1). Ver common/PROTOCOL-V02-DRAFT.md §7.
 * Todas las violaciones de valor se reportan como INVALID_FIELD, en el orden de clave
 * canónico: eid, etype, payload, schema, src, ts.
 */
public final class EventValidator {
    public static final int SUPPORTED_SCHEMA = 1;
    /** 9999-12-31T23:59:59.999Z en milisegundos desde 1970-01-01T00:00:00Z. */
    public static final long MAX_TIMESTAMP_MS = 253_402_300_799_999L;
    public static final int MAX_EVENT_BYTES = 8192;
    public static final int MAX_PAYLOAD_BYTES = 4096;
    public static final int MAX_PAYLOAD_ENTRIES = 32;
    public static final int MAX_PAYLOAD_VALUE_BYTES = 1024;

    private EventValidator() {
    }

    public static void validate(String eventId, String sourceId, long timestampMs, String eventType,
                                int schemaVersion, SortedMap<String, String> payload) throws ProtocolException {
        if (!Grammar.isId(eventId)) {
            throw invalid("eid inválido (se espera [A-Za-z0-9][A-Za-z0-9._-]{0,63})");
        }
        if (!Grammar.isName(eventType)) {
            throw invalid("etype inválido (se espera [a-z][a-z0-9._-]{0,31})");
        }
        validatePayload(payload);
        if (schemaVersion != SUPPORTED_SCHEMA) {
            throw invalid("schema no soportado: " + schemaVersion + " (solo " + SUPPORTED_SCHEMA + ")");
        }
        if (!Grammar.isId(sourceId)) {
            throw invalid("src inválido (se espera [A-Za-z0-9][A-Za-z0-9._-]{0,63})");
        }
        if (timestampMs < 0 || timestampMs > MAX_TIMESTAMP_MS) {
            throw invalid("ts fuera de rango [0, " + MAX_TIMESTAMP_MS + "]");
        }
    }

    static void validatePayload(SortedMap<String, String> payload) throws ProtocolException {
        if (payload.size() > MAX_PAYLOAD_ENTRIES) {
            throw invalid("payload con más de " + MAX_PAYLOAD_ENTRIES + " entradas");
        }
        for (Map.Entry<String, String> e : payload.entrySet()) {
            if (!Grammar.isKey(e.getKey())) {
                throw invalid("clave de payload inválida: " + e.getKey());
            }
            String v = e.getValue();
            if (v == null || v.isEmpty()) {
                throw invalid("valor de payload vacío: " + e.getKey());
            }
            byte[] bytes;
            try {
                bytes = Grammar.utf8Strict(v);
            } catch (ProtocolException ex) {
                throw invalid("valor de payload no es UTF-8 válido: " + e.getKey());
            }
            if (bytes.length > MAX_PAYLOAD_VALUE_BYTES) {
                throw invalid("valor de payload '" + e.getKey() + "' supera " + MAX_PAYLOAD_VALUE_BYTES + " bytes");
            }
        }
        if (!payload.isEmpty() && Grammar.utf8Length(Grammar.joinCanonical(payload)) > MAX_PAYLOAD_BYTES) {
            throw invalid("payload canónico supera " + MAX_PAYLOAD_BYTES + " bytes");
        }
    }

    static ProtocolException invalid(String detail) {
        return new ProtocolException(ErrorCode.INVALID_FIELD, detail);
    }
}
