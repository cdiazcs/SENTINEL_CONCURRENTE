package sentinel.protocol.v2;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Codificación y decodificación del cuerpo de un mensaje v0.2 (el cuerpo va dentro de
 * la MISMA trama v0.1: 4 bytes de longitud big-endian + UTF-8, 1..65536 bytes).
 *
 * <pre>SENTINEL/0.2 type=&lt;TIPO&gt; rid=&lt;id&gt; sid=&lt;id&gt; [k=v ...]</pre>
 *
 * <p>Decodificación en tres etapas con orden fijo (el primer error gana):
 * <ul>
 *   <li><b>A, sintaxis</b>: tamaño, versión, tokens separados por exactamente un espacio,
 *       {@code clave=valor}, gramática de clave, percent-encoding y UTF-8 de cada valor
 *       (izquierda a derecha).</li>
 *   <li><b>B, estructura</b>: claves duplicadas, primera clave {@code type}, orden
 *       canónico (type, rid, sid, resto ascendente).</li>
 *   <li><b>C, semántica</b>: tipo conocido, rid/sid presentes y válidos, y
 *       {@link MessageValidator}.</li>
 * </ul>
 * Sin estado: segura entre hilos.
 */
public final class ProtocolCodec {
    public static final String MAGIC = "SENTINEL/";
    public static final String VERSION_TOKEN = MAGIC + Envelope.VERSION;
    public static final int MAX_BODY_BYTES = 65_536;
    private static final Set<String> HEADER_KEYS = Set.of("type", "rid", "sid");

    private ProtocolCodec() {
    }

    /** ¿Es un cuerpo v0.2 (o un intento de serlo)? Todo lo demás se trata como v0.1. */
    public static boolean isV2(String body) {
        return body.startsWith(MAGIC);
    }

    // ------------------------------------------------------------------ encode

    public static String encode(Envelope env) throws ProtocolException {
        MessageValidator.validate(env);
        StringBuilder sb = new StringBuilder(VERSION_TOKEN);
        sb.append(" type=").append(env.type().wireName());
        if (env.requestId() != null) {
            sb.append(" rid=").append(env.requestId()); // los ids solo usan caracteres no reservados
        }
        sb.append(" sid=").append(env.senderId());
        for (Map.Entry<String, String> e : env.fields().entrySet()) {
            sb.append(' ').append(e.getKey()).append('=').append(Grammar.percentEncode(e.getValue()));
        }
        String body = sb.toString();
        int bytes = Grammar.utf8Length(body);
        if (bytes > MAX_BODY_BYTES) {
            throw new ProtocolException(ErrorCode.TOO_LARGE,
                    "el mensaje ocupa " + bytes + " bytes (máximo " + MAX_BODY_BYTES + ")", env.requestId());
        }
        return body;
    }

    // ------------------------------------------------------------------ decode

    public static Envelope decode(String body) throws ProtocolException {
        try {
            return decodeStages(body);
        } catch (ProtocolException e) {
            return rethrowWithRid(e, body);
        }
    }

    private static Envelope rethrowWithRid(ProtocolException e, String body) throws ProtocolException {
        throw e.withRequestId(bestEffortRequestId(body));
    }

    private static Envelope decodeStages(String body) throws ProtocolException {
        // ----- Etapa A: sintaxis
        if (Grammar.utf8Length(body) > MAX_BODY_BYTES) {
            throw new ProtocolException(ErrorCode.TOO_LARGE, "cuerpo mayor que " + MAX_BODY_BYTES + " bytes");
        }
        int sp = body.indexOf(' ');
        String version = sp < 0 ? body : body.substring(0, sp);
        if (!version.equals(VERSION_TOKEN)) {
            if (isVersionToken(version)) {
                throw new ProtocolException(ErrorCode.UNSUPPORTED_VERSION,
                        "versión no soportada: " + Grammar.abbreviate(version) + " (se admite " + VERSION_TOKEN + ")");
            }
            throw new ProtocolException(ErrorCode.MALFORMED, "prefijo de versión inválido: " + Grammar.abbreviate(version));
        }
        if (sp < 0) {
            throw new ProtocolException(ErrorCode.MALFORMED, "mensaje sin campos");
        }
        String rest = body.substring(sp + 1);
        if (rest.isEmpty()) {
            throw new ProtocolException(ErrorCode.MALFORMED, "token vacío (espacio final) tras la versión");
        }
        List<String[]> pairs = Grammar.tokenize(rest);

        // ----- Etapa B: estructura
        String dup = Grammar.firstDuplicate(pairs);
        if (dup != null) {
            throw new ProtocolException(ErrorCode.DUPLICATE_FIELD, "clave repetida: " + dup);
        }
        if (!pairs.get(0)[0].equals("type")) {
            throw new ProtocolException(ErrorCode.MALFORMED, "el primer campo debe ser 'type'");
        }
        int i = 1;
        if (i < pairs.size() && pairs.get(i)[0].equals("rid")) {
            i++;
        }
        if (i < pairs.size() && pairs.get(i)[0].equals("sid")) {
            i++;
        }
        String prev = null;
        for (; i < pairs.size(); i++) {
            String k = pairs.get(i)[0];
            if (HEADER_KEYS.contains(k)) {
                throw new ProtocolException(ErrorCode.NON_CANONICAL, "cabecera '" + k + "' fuera de su posición");
            }
            if (prev != null && prev.compareTo(k) > 0) {
                throw new ProtocolException(ErrorCode.NON_CANONICAL, "campos no ascendentes: " + prev + " antes de " + k);
            }
            prev = k;
        }

        // ----- Etapa C: semántica
        TreeMap<String, String> all = new TreeMap<>();
        for (String[] p : pairs) {
            all.put(p[0], p[1]);
        }
        MessageType type = MessageType.parse(all.remove("type"));
        if (type == null) {
            throw new ProtocolException(ErrorCode.UNKNOWN_TYPE, "tipo desconocido: " + Grammar.abbreviate(pairs.get(0)[1]));
        }
        String rid = all.remove("rid");
        String sid = all.remove("sid");
        if (rid == null && type != MessageType.ERROR) {
            throw new ProtocolException(ErrorCode.MISSING_FIELD, "falta rid");
        }
        if (sid == null) {
            throw new ProtocolException(ErrorCode.MISSING_FIELD, "falta sid");
        }
        if (rid != null && !Grammar.isId(rid)) {
            throw new ProtocolException(ErrorCode.INVALID_FIELD, "rid inválido");
        }
        if (!Grammar.isId(sid)) {
            throw new ProtocolException(ErrorCode.INVALID_FIELD, "sid inválido");
        }
        try {
            MessageValidator.validateFields(type, all);
        } catch (ProtocolException e) {
            throw e.withRequestId(rid);
        }
        return new Envelope(type, rid, sid, all);
    }

    /** {@code SENTINEL/<dígitos>.<dígitos>}: versión bien formada pero quizá no soportada. */
    private static boolean isVersionToken(String token) {
        String v = token.substring(MAGIC.length());
        int dot = v.indexOf('.');
        return dot > 0 && dot < v.length() - 1 && v.length() <= 16
                && v.substring(0, dot).chars().allMatch(Character::isDigit)
                && v.substring(dot + 1).chars().allMatch(Character::isDigit)
                && v.chars().allMatch(c -> c < 0x80);
    }

    /**
     * rid para correlacionar un ERROR cuando el mensaje no pudo decodificarse: solo si
     * existe EXACTAMENTE un token {@code rid=<id válido>} (un id válido no contiene
     * caracteres reservados, así que su forma en la línea es la decodificada). Si no,
     * null: el ERROR saldrá sin rid y el cliente lo tratará como no correlacionado.
     */
    public static String bestEffortRequestId(String body) {
        if (!isV2(body)) {
            return null;
        }
        String found = null;
        for (String token : body.split(" ", -1)) {
            if (token.startsWith("rid=")) {
                if (found != null) {
                    return null;
                }
                found = token.substring(4);
            }
        }
        return found != null && Grammar.isId(found) ? found : null;
    }

    /** Respuesta ERROR para una petición rechazada (msg truncado a 512 bytes UTF-8). */
    public static Envelope errorFor(ProtocolException e, String responderId) {
        return error(e.requestId(), responderId, e.code(), e.detail());
    }

    public static Envelope error(String rid, String responderId, ErrorCode code, String msg) {
        TreeMap<String, String> f = new TreeMap<>();
        f.put("code", code.name());
        String m = truncateUtf8(msg == null ? "" : msg, 512);
        if (!m.isEmpty()) {
            f.put("msg", m);
        }
        return new Envelope(MessageType.ERROR, rid, responderId, f);
    }

    static String truncateUtf8(String s, int maxBytes) {
        if (Grammar.utf8Length(s) <= maxBytes) {
            return s;
        }
        StringBuilder sb = new StringBuilder();
        int bytes = 0;
        for (int i = 0; i < s.length(); ) {
            int cp = s.codePointAt(i);
            int n = cp < 0x80 ? 1 : cp < 0x800 ? 2 : cp < 0x10000 ? 3 : 4;
            if (Character.isSurrogate((char) cp) || bytes + n > maxBytes) {
                break;
            }
            sb.appendCodePoint(cp);
            bytes += n;
            i += Character.charCount(cp);
        }
        return sb.toString();
    }
}
