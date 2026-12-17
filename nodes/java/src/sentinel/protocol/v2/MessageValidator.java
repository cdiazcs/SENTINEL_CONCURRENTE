package sentinel.protocol.v2;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;

import sentinel.event.EventCodec;
import sentinel.event.SyntheticEvent;

/**
 * Etapa C (semántica) de common/PROTOCOL-V02-DRAFT.md §6, a partir de los campos
 * adicionales ya decodificados. El orden de comprobación es parte del contrato para
 * que Java, Python y Go reporten el MISMO código ante la misma entrada:
 *
 * <ol>
 *   <li>UNKNOWN_FIELD: primera clave (en orden ascendente) que no está en el esquema
 *       del tipo y no empieza por {@code x_} (las extensiones {@code x_} se conservan
 *       pero no se interpretan).</li>
 *   <li>MISSING_FIELD: primer campo obligatorio ausente, en orden ascendente.</li>
 *   <li>INVALID_FIELD: primer valor inválido, en orden ascendente de clave.</li>
 *   <li>INVALID_FIELD: reglas entre campos (EVENTS: {@code count} = nº de eventos).</li>
 * </ol>
 */
public final class MessageValidator {
    public static final int MAX_LIST_EVENTS = 100;
    public static final String EXTENSION_PREFIX = "x_";
    private static final Set<String> ALGOS = Set.of("none", "raft", "multipaxos", "pbft", "hashgraph");
    private static final Set<String> ROLES = Set.of("standalone", "follower", "candidate", "leader", "replica");

    private MessageValidator() {
    }

    public static void validateFields(MessageType type, SortedMap<String, String> fields) throws ProtocolException {
        for (String key : fields.keySet()) {
            if (type.field(key) == null && !key.startsWith(EXTENSION_PREFIX)) {
                throw new ProtocolException(ErrorCode.UNKNOWN_FIELD, "campo desconocido para " + type + ": " + key);
            }
        }
        for (FieldSpec f : type.fields()) {
            if (f.required() && !fields.containsKey(f.key())) {
                throw new ProtocolException(ErrorCode.MISSING_FIELD, "falta el campo obligatorio de " + type + ": " + f.key());
            }
        }
        for (Map.Entry<String, String> e : fields.entrySet()) {
            FieldSpec f = type.field(e.getKey());
            if (f != null) {
                checkValue(f, e.getValue());
            }
        }
        if (type == MessageType.EVENTS) {
            long count = Long.parseLong(fields.get("count"));
            String list = fields.get("events");
            int actual = list == null ? 0 : list.split("\n", -1).length;
            if (count != actual) {
                throw invalid("count=" + count + " no coincide con el número de eventos (" + actual + ")");
            }
        }
    }

    /** Valida un mensaje completo antes de codificarlo. */
    public static void validate(Envelope env) throws ProtocolException {
        validateFields(env.type(), env.fields());
    }

    static void checkValue(FieldSpec f, String v) throws ProtocolException {
        String k = f.key();
        boolean ok = switch (f.kind()) {
            case ID -> Grammar.isId(v);
            case UINT -> Grammar.parseUnsigned(v, 0, Long.MAX_VALUE) >= 0;
            case INDEX -> Grammar.parseUnsigned(v, 1, Long.MAX_VALUE) >= 0;
            case LIMIT -> Grammar.parseUnsigned(v, 1, 100) >= 0;
            case COUNT -> Grammar.parseUnsigned(v, 0, MAX_LIST_EVENTS) >= 0;
            case RETRY_AFTER -> Grammar.parseUnsigned(v, 0, 600_000) >= 0;
            case SHA256 -> isLowerHex64(v);
            case ERROR_CODE -> ErrorCode.parse(v) != null;
            case TEXT512 -> Grammar.utf8Length(v) >= 1 && Grammar.utf8Length(v) <= 512;
            case ADDR -> isAddr(v);
            case ALGO -> ALGOS.contains(v);
            case ROLE -> ROLES.contains(v);
            case PROTO -> Envelope.VERSION.equals(v);
            case EVENT -> {
                try {
                    EventCodec.decode(v);
                } catch (ProtocolException e) {
                    throw invalid("campo '" + k + "': evento inválido (" + e.code() + ": " + e.detail() + ")");
                }
                yield true;
            }
            case EVENT_LIST -> {
                List<SyntheticEvent> events;
                try {
                    events = EventCodec.decodeList(v);
                } catch (ProtocolException e) {
                    throw invalid("campo '" + k + "': lista de eventos inválida (" + e.code() + ": " + e.detail() + ")");
                }
                yield events.size() <= MAX_LIST_EVENTS;
            }
        };
        if (!ok) {
            throw invalid("valor inválido para '" + k + "' (" + f.kind() + ")");
        }
    }

    private static boolean isLowerHex64(String v) {
        if (v.length() != 64) {
            return false;
        }
        for (int i = 0; i < 64; i++) {
            char c = v.charAt(i);
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
                return false;
            }
        }
        return true;
    }

    /** host:puerto, 3..255 caracteres ASCII imprimibles sin espacio; puerto 1..65535 canónico. */
    private static boolean isAddr(String v) {
        if (v.length() < 3 || v.length() > 255) {
            return false;
        }
        for (int i = 0; i < v.length(); i++) {
            char c = v.charAt(i);
            if (c < 0x21 || c > 0x7E) {
                return false;
            }
        }
        int idx = v.lastIndexOf(':');
        return idx > 0 && Grammar.parseUnsigned(v.substring(idx + 1), 1, 65535) >= 0;
    }

    private static ProtocolException invalid(String detail) {
        return new ProtocolException(ErrorCode.INVALID_FIELD, detail);
    }
}
