package sentinel.event;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;

import sentinel.protocol.v2.ErrorCode;
import sentinel.protocol.v2.Grammar;
import sentinel.protocol.v2.ProtocolException;

/**
 * Forma canónica de un evento: los campos presentes en orden ascendente de clave,
 * separados por un espacio, con valores en percent-encoding canónico:
 *
 * <pre>eid=… etype=… [payload=…] schema=1 src=… ts=…</pre>
 *
 * El payload es a su vez una línea canónica {@code k=v k=v} (claves ascendentes) que se
 * codifica como UN valor (por eso sus '=', espacios y '%' aparecen como %3D, %20, %25).
 *
 * <p>Decodificación estricta (§7.3), primer defecto gana:
 * tamaño &gt; 8192 → INVALID_FIELD; etapa A (MALFORMED / NON_CANONICAL); clave repetida →
 * DUPLICATE_FIELD; orden no ascendente → NON_CANONICAL; clave desconocida → UNKNOWN_FIELD;
 * obligatoria ausente → MISSING_FIELD; valor inválido → INVALID_FIELD.
 */
public final class EventCodec {
    private static final Set<String> KEYS = Set.of("eid", "etype", "payload", "schema", "src", "ts");
    private static final List<String> REQUIRED = List.of("eid", "etype", "schema", "src", "ts");

    private EventCodec() {
    }

    public static String canonical(SyntheticEvent e) {
        try {
            TreeMap<String, String> m = new TreeMap<>();
            m.put("eid", e.eventId());
            m.put("etype", e.eventType());
            if (!e.payload().isEmpty()) {
                m.put("payload", Grammar.joinCanonical(e.payload()));
            }
            m.put("schema", Integer.toString(e.schemaVersion()));
            m.put("src", e.sourceId());
            m.put("ts", Long.toString(e.timestampMs()));
            String s = Grammar.joinCanonical(m);
            if (Grammar.utf8Length(s) > EventValidator.MAX_EVENT_BYTES) {
                throw new IllegalArgumentException("evento canónico supera " + EventValidator.MAX_EVENT_BYTES + " bytes");
            }
            return s;
        } catch (ProtocolException ex) {
            throw new IllegalStateException("evento validado no codificable", ex); // imposible: valores ya validados
        }
    }

    public static SyntheticEvent decode(String canonical) throws ProtocolException {
        if (Grammar.utf8Length(canonical) > EventValidator.MAX_EVENT_BYTES) {
            throw new ProtocolException(ErrorCode.INVALID_FIELD, "evento supera " + EventValidator.MAX_EVENT_BYTES + " bytes");
        }
        List<String[]> pairs = Grammar.tokenize(canonical);
        String dup = Grammar.firstDuplicate(pairs);
        if (dup != null) {
            throw new ProtocolException(ErrorCode.DUPLICATE_FIELD, "clave repetida en el evento: " + dup);
        }
        for (int i = 1; i < pairs.size(); i++) {
            if (pairs.get(i - 1)[0].compareTo(pairs.get(i)[0]) >= 0) {
                throw new ProtocolException(ErrorCode.NON_CANONICAL, "claves del evento no ascendentes: "
                        + pairs.get(i - 1)[0] + " antes de " + pairs.get(i)[0]);
            }
        }
        TreeMap<String, String> m = new TreeMap<>();
        for (String[] p : pairs) {
            if (!KEYS.contains(p[0])) {
                throw new ProtocolException(ErrorCode.UNKNOWN_FIELD, "campo desconocido en el evento: " + p[0]);
            }
            m.put(p[0], p[1]);
        }
        for (String k : REQUIRED) {
            if (!m.containsKey(k)) {
                throw new ProtocolException(ErrorCode.MISSING_FIELD, "falta el campo del evento: " + k);
            }
        }
        // Valores en orden canónico: eid, etype, payload, schema, src, ts.
        String eid = m.get("eid");
        if (!Grammar.isId(eid)) {
            throw EventValidator.invalid("eid inválido");
        }
        String etype = m.get("etype");
        if (!Grammar.isName(etype)) {
            throw EventValidator.invalid("etype inválido");
        }
        SortedMap<String, String> payload = m.containsKey("payload") ? decodePayload(m.get("payload")) : new TreeMap<>();
        long schema = Grammar.parseUnsigned(m.get("schema"), 1, 1000);
        if (schema < 0) {
            throw EventValidator.invalid("schema no es un entero 1..1000 canónico");
        }
        if (schema != EventValidator.SUPPORTED_SCHEMA) {
            throw EventValidator.invalid("schema no soportado: " + schema);
        }
        if (!Grammar.isId(m.get("src"))) {
            throw EventValidator.invalid("src inválido");
        }
        long ts = Grammar.parseUnsigned(m.get("ts"), 0, EventValidator.MAX_TIMESTAMP_MS);
        if (ts < 0) {
            throw EventValidator.invalid("ts no es un entero canónico en [0, " + EventValidator.MAX_TIMESTAMP_MS + "]");
        }
        SyntheticEvent e = new SyntheticEvent(eid, m.get("src"), ts, etype, (int) schema, payload);
        if (!e.canonical().equals(canonical)) {
            // Defensa en profundidad: la entrada pasó todas las reglas pero no es la forma canónica.
            throw new ProtocolException(ErrorCode.NON_CANONICAL, "el evento no está en forma canónica");
        }
        return e;
    }

    /** Payload: línea canónica k=v; cualquier defecto se reporta como INVALID_FIELD del evento. */
    static SortedMap<String, String> decodePayload(String line) throws ProtocolException {
        if (Grammar.utf8Length(line) > EventValidator.MAX_PAYLOAD_BYTES) {
            throw EventValidator.invalid("payload supera " + EventValidator.MAX_PAYLOAD_BYTES + " bytes");
        }
        List<String[]> pairs;
        try {
            pairs = Grammar.tokenize(line);
        } catch (ProtocolException e) {
            throw EventValidator.invalid("payload: " + e.getMessage());
        }
        if (pairs.isEmpty()) {
            throw EventValidator.invalid("payload vacío (omita el campo)");
        }
        TreeMap<String, String> m = new TreeMap<>();
        String prev = null;
        for (String[] p : pairs) {
            if (prev != null && prev.compareTo(p[0]) >= 0) {
                throw EventValidator.invalid("payload: claves repetidas o no ascendentes (" + p[0] + ")");
            }
            prev = p[0];
            m.put(p[0], p[1]);
        }
        EventValidator.validatePayload(m);
        return m;
    }

    /** Valor del campo EVENTS.events: eventos canónicos separados por LF. */
    public static String joinList(List<SyntheticEvent> events) {
        StringBuilder sb = new StringBuilder();
        for (SyntheticEvent e : events) {
            if (sb.length() > 0) {
                sb.append('\n');
            }
            sb.append(e.canonical());
        }
        return sb.toString();
    }

    public static List<SyntheticEvent> decodeList(String value) throws ProtocolException {
        List<SyntheticEvent> out = new ArrayList<>();
        for (String part : value.split("\n", -1)) {
            out.add(decode(part));
        }
        return out;
    }
}
