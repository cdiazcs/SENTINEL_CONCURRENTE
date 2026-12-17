package sentinel.protocol.v2;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/**
 * Reglas léxicas del protocolo v0.2 (common/PROTOCOL-V02-DRAFT.md §3), implementadas
 * sin expresiones regulares para que el comportamiento sea idéntico byte a byte en
 * Python y Go.
 *
 * <ul>
 *   <li><b>No reservados</b> (se escriben tal cual): {@code A-Z a-z 0-9 - . _ ~}.</li>
 *   <li>Cualquier otro byte del UTF-8 del valor se escribe como {@code %XX} con hex en
 *       <b>MAYÚSCULAS</b>. Codificar un no reservado o usar minúsculas NO es canónico.</li>
 *   <li>Clave: {@code [a-z][a-z0-9_]{0,31}}.</li>
 *   <li>Identificador (rid, sid, eid, src): {@code [A-Za-z0-9][A-Za-z0-9._-]{0,63}}.</li>
 *   <li>Entero: decimal ASCII sin signo, sin ceros a la izquierda, dentro de un rango.</li>
 * </ul>
 *
 * <p>Clase sin estado: segura entre hilos.
 */
public final class Grammar {
    public static final int MAX_KEY_LENGTH = 32;
    public static final int MAX_ID_LENGTH = 64;
    private static final char[] HEX = "0123456789ABCDEF".toCharArray();

    private Grammar() {
    }

    static boolean isUnreserved(int b) {
        return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
                || b == '-' || b == '.' || b == '_' || b == '~';
    }

    /** Percent-encoding canónico de los bytes UTF-8 del texto. Falla con surrogates sueltos. */
    public static String percentEncode(String text) throws ProtocolException {
        byte[] bytes = utf8Strict(text);
        StringBuilder sb = new StringBuilder(bytes.length * 3);
        for (byte raw : bytes) {
            int b = raw & 0xFF;
            if (isUnreserved(b)) {
                sb.append((char) b);
            } else {
                sb.append('%').append(HEX[b >>> 4]).append(HEX[b & 0x0F]);
            }
        }
        return sb.toString();
    }

    /**
     * Decodificación estricta y canónica de un valor tal como aparece en la línea.
     * MALFORMED: vacío, carácter no permitido, '%' incompleto o con no-hex, UTF-8 inválido.
     * NON_CANONICAL: hex en minúscula o codificación de un byte no reservado.
     * Se reporta el primer defecto de izquierda a derecha.
     */
    public static String percentDecode(String value) throws ProtocolException {
        if (value.isEmpty()) {
            throw new ProtocolException(ErrorCode.MALFORMED, "valor vacío");
        }
        byte[] out = new byte[value.length()];
        int n = 0;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '%') {
                if (i + 2 >= value.length()) {
                    throw new ProtocolException(ErrorCode.MALFORMED, "'%' incompleto en la posición " + i);
                }
                int hi = hexValue(value.charAt(i + 1));
                int lo = hexValue(value.charAt(i + 2));
                if (hi < 0 || lo < 0) {
                    throw new ProtocolException(ErrorCode.MALFORMED, "'%' seguido de no-hexadecimal en la posición " + i);
                }
                if (!isUpperHex(value.charAt(i + 1)) || !isUpperHex(value.charAt(i + 2))) {
                    throw new ProtocolException(ErrorCode.NON_CANONICAL, "hex en minúscula en la posición " + i);
                }
                int b = (hi << 4) | lo;
                if (isUnreserved(b)) {
                    throw new ProtocolException(ErrorCode.NON_CANONICAL,
                            "carácter no reservado codificado (%" + value.substring(i + 1, i + 3) + ") en la posición " + i);
                }
                out[n++] = (byte) b;
                i += 2;
            } else if (c < 0x80 && isUnreserved(c)) {
                out[n++] = (byte) c;
            } else {
                throw new ProtocolException(ErrorCode.MALFORMED,
                        "carácter no permitido sin codificar (U+" + String.format("%04X", (int) c) + ") en la posición " + i);
            }
        }
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(out, 0, n)).toString();
        } catch (CharacterCodingException e) {
            throw new ProtocolException(ErrorCode.MALFORMED, "los bytes decodificados no son UTF-8 válido");
        }
    }

    private static int hexValue(char c) {
        if (c >= '0' && c <= '9') {
            return c - '0';
        }
        if (c >= 'A' && c <= 'F') {
            return c - 'A' + 10;
        }
        if (c >= 'a' && c <= 'f') {
            return c - 'a' + 10;
        }
        return -1;
    }

    private static boolean isUpperHex(char c) {
        return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'F');
    }

    /** Clave: {@code [a-z][a-z0-9_]{0,31}}. */
    public static boolean isKey(String k) {
        if (k.isEmpty() || k.length() > MAX_KEY_LENGTH) {
            return false;
        }
        char first = k.charAt(0);
        if (first < 'a' || first > 'z') {
            return false;
        }
        for (int i = 1; i < k.length(); i++) {
            char c = k.charAt(i);
            if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_')) {
                return false;
            }
        }
        return true;
    }

    /** Identificador: {@code [A-Za-z0-9][A-Za-z0-9._-]{0,63}} (1 a 64 bytes ASCII). */
    public static boolean isId(String s) {
        if (s == null || s.isEmpty() || s.length() > MAX_ID_LENGTH) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            boolean alnum = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
            if (i == 0 ? !alnum : !(alnum || c == '.' || c == '_' || c == '-')) {
                return false;
            }
        }
        return true;
    }

    /** Nombre simbólico en minúsculas: {@code [a-z][a-z0-9._-]{0,31}} (p. ej. event_type, role). */
    public static boolean isName(String s) {
        if (s == null || s.isEmpty() || s.length() > 32) {
            return false;
        }
        char first = s.charAt(0);
        if (first < 'a' || first > 'z') {
            return false;
        }
        for (int i = 1; i < s.length(); i++) {
            char c = s.charAt(i);
            if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-')) {
                return false;
            }
        }
        return true;
    }

    /**
     * Entero decimal sin signo, sin ceros a la izquierda ("0" es válido), en [min, max].
     * Devuelve -1 si no cumple (min ≥ 0 en todos los campos del contrato).
     */
    public static long parseUnsigned(String s, long min, long max) {
        if (s == null || s.isEmpty() || s.length() > 19) {
            return -1;
        }
        if (s.length() > 1 && s.charAt(0) == '0') {
            return -1;
        }
        long v = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return -1;
            }
            int d = c - '0';
            if (v > (Long.MAX_VALUE - d) / 10) {
                return -1; // desbordamiento
            }
            v = v * 10 + d;
        }
        return v < min || v > max ? -1 : v;
    }

    /**
     * Etapa A de la validación (§6): separa {@code line} en tokens por un único espacio
     * (0x20) y cada token en {@code clave=valor}; decodifica los valores. Devuelve pares
     * {clave, valorDecodificado} en el orden de la línea. Primer defecto de izquierda a
     * derecha: MALFORMED o NON_CANONICAL. No comprueba duplicados ni orden (etapa B).
     */
    public static java.util.List<String[]> tokenize(String line) throws ProtocolException {
        java.util.List<String[]> out = new java.util.ArrayList<>();
        if (line.isEmpty()) {
            return out;
        }
        int start = 0;
        while (true) {
            int sp = line.indexOf(' ', start);
            String token = sp < 0 ? line.substring(start) : line.substring(start, sp);
            if (token.isEmpty()) {
                throw new ProtocolException(ErrorCode.MALFORMED, "token vacío (espacio inicial, final o doble) en la posición " + start);
            }
            int eq = token.indexOf('=');
            if (eq < 0) {
                throw new ProtocolException(ErrorCode.MALFORMED, "token sin '=': " + abbreviate(token));
            }
            String key = token.substring(0, eq);
            if (!isKey(key)) {
                throw new ProtocolException(ErrorCode.MALFORMED, "clave inválida: " + abbreviate(key));
            }
            String value;
            try {
                value = percentDecode(token.substring(eq + 1));
            } catch (ProtocolException e) {
                throw new ProtocolException(e.code(), "campo '" + key + "': " + e.detail());
            }
            out.add(new String[] {key, value});
            if (sp < 0) {
                return out;
            }
            start = sp + 1;
        }
    }

    /** Etapa B: primera clave repetida (de izquierda a derecha), o null. */
    public static String firstDuplicate(java.util.List<String[]> pairs) {
        java.util.Set<String> seen = new java.util.HashSet<>();
        for (String[] p : pairs) {
            if (!seen.add(p[0])) {
                return p[0];
            }
        }
        return null;
    }

    /** Une pares ya ordenados como {@code k=v k=v} con valores en percent-encoding canónico. */
    public static String joinCanonical(java.util.SortedMap<String, String> fields) throws ProtocolException {
        StringBuilder sb = new StringBuilder();
        for (java.util.Map.Entry<String, String> e : fields.entrySet()) {
            if (sb.length() > 0) {
                sb.append(' ');
            }
            sb.append(e.getKey()).append('=').append(percentEncode(e.getValue()));
        }
        return sb.toString();
    }

    static String abbreviate(String s) {
        return s.length() > 40 ? s.substring(0, 40) + "..." : s;
    }

    public static byte[] utf8Strict(String text) throws ProtocolException {
        try {
            ByteBuffer bb = StandardCharsets.UTF_8.newEncoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .encode(java.nio.CharBuffer.wrap(text));
            byte[] b = new byte[bb.remaining()];
            bb.get(b);
            return b;
        } catch (CharacterCodingException e) {
            throw new ProtocolException(ErrorCode.INVALID_FIELD, "texto no representable en UTF-8 (surrogate suelto)");
        }
    }

    public static int utf8Length(String text) {
        return text.getBytes(StandardCharsets.UTF_8).length;
    }
}
