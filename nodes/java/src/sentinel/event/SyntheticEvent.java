package sentinel.event;

import java.util.Collections;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

import sentinel.protocol.v2.ProtocolException;

/**
 * Evento genérico del contrato común (esquema 1), usado en esta fase SOLO con datos
 * sintéticos (sin biometría, fotos, nombres ni datos personales).
 *
 * <table>
 *   <tr><th>Campo</th><th>Clave</th><th>Formato</th></tr>
 *   <tr><td>event_id</td><td>eid</td><td>identificador 1..64 (estable entre reintentos)</td></tr>
 *   <tr><td>source_id</td><td>src</td><td>identificador del origen (p. ej. cámara o generador)</td></tr>
 *   <tr><td>timestamp</td><td>ts</td><td>milisegundos desde 1970-01-01T00:00:00Z (UTC, sin zona ambigua)</td></tr>
 *   <tr><td>event_type</td><td>etype</td><td>nombre [a-z][a-z0-9._-]{0,31}</td></tr>
 *   <tr><td>schema_version</td><td>schema</td><td>1</td></tr>
 *   <tr><td>payload</td><td>payload</td><td>mapa clave→texto (opcional)</td></tr>
 * </table>
 *
 * <p><b>Igualdad:</b> dos eventos son iguales si y solo si su forma canónica es idéntica
 * byte a byte; el {@code equals} del record (con un {@link TreeMap} inmutable) equivale a eso.
 */
public record SyntheticEvent(String eventId, String sourceId, long timestampMs, String eventType,
                             int schemaVersion, SortedMap<String, String> payload) {

    public SyntheticEvent {
        payload = Collections.unmodifiableSortedMap(new TreeMap<>(payload == null ? Map.of() : payload));
        try {
            EventValidator.validate(eventId, sourceId, timestampMs, eventType, schemaVersion, payload);
        } catch (ProtocolException e) {
            throw new IllegalArgumentException(e.getMessage(), e);
        }
    }

    public static SyntheticEvent of(String eventId, String sourceId, long timestampMs, String eventType,
                                    Map<String, String> payload) {
        return new SyntheticEvent(eventId, sourceId, timestampMs, eventType, EventValidator.SUPPORTED_SCHEMA,
                payload == null ? null : new TreeMap<>(payload));
    }

    /** Forma canónica (ver {@link EventCodec#canonical(SyntheticEvent)}). */
    public String canonical() {
        return EventCodec.canonical(this);
    }

    /** SHA-256 en hex de la forma canónica con separación de dominio (ver {@link EventHasher}). */
    public String sha256() {
        return EventHasher.sha256Hex(this);
    }
}
