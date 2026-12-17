package sentinel.protocol.v2;

import java.util.Collections;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.UUID;

/**
 * Mensaje v0.2 inmutable: {@code version} (implícita: 0.2), {@code type}, {@code rid},
 * {@code sid} y campos adicionales (valores YA decodificados).
 *
 * <ul>
 *   <li><b>rid</b> ({@code requestId}): identifica una <i>solicitud lógica</i>. La respuesta
 *       lleva el mismo rid. Al reintentar la misma operación se reutiliza el mismo rid.</li>
 *   <li><b>sid</b> ({@code senderId}): emisor <i>declarado</i>. No está autenticado: cualquiera
 *       puede escribir cualquier sid. Solo sirve para trazabilidad.</li>
 *   <li><b>eid</b> (dentro de un evento): identifica el <i>evento</i>, no la solicitud. Un mismo
 *       evento puede reenviarse con rids distintos (reintento tras reconexión, otro nodo).</li>
 * </ul>
 *
 * <p>La validez semántica completa (campos obligatorios, formatos) la comprueba
 * {@link MessageValidator}; aquí solo se garantizan invariantes estructurales.
 * Inmutable y por lo tanto seguro entre hilos.
 */
public record Envelope(MessageType type, String requestId, String senderId, SortedMap<String, String> fields) {
    public static final String VERSION = "0.2";

    public Envelope {
        if (type == null) {
            throw new IllegalArgumentException("type es obligatorio");
        }
        if (requestId == null ? type != MessageType.ERROR : !Grammar.isId(requestId)) {
            throw new IllegalArgumentException("rid inválido: " + requestId);
        }
        if (!Grammar.isId(senderId)) {
            throw new IllegalArgumentException("sid inválido: " + senderId);
        }
        TreeMap<String, String> copy = new TreeMap<>();
        for (Map.Entry<String, String> e : fields.entrySet()) {
            String k = e.getKey();
            if (!Grammar.isKey(k) || k.equals("type") || k.equals("rid") || k.equals("sid")) {
                throw new IllegalArgumentException("clave inválida: " + k);
            }
            if (e.getValue() == null || e.getValue().isEmpty()) {
                throw new IllegalArgumentException("valor vacío para " + k);
            }
            copy.put(k, e.getValue());
        }
        fields = Collections.unmodifiableSortedMap(copy);
    }

    /** Crea un mensaje a partir de pares clave, valor. */
    public static Envelope of(MessageType type, String rid, String sid, String... kv) {
        if (kv.length % 2 != 0) {
            throw new IllegalArgumentException("pares clave/valor incompletos");
        }
        TreeMap<String, String> m = new TreeMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            if (m.put(kv[i], kv[i + 1]) != null) {
                throw new IllegalArgumentException("clave duplicada: " + kv[i]);
            }
        }
        return new Envelope(type, rid, sid, m);
    }

    /** rid nuevo para una solicitud lógica nueva (UUID v4 en minúsculas, 36 caracteres). */
    public static String newRequestId() {
        return UUID.randomUUID().toString();
    }

    public String get(String key) {
        return fields.get(key);
    }

    public long getLong(String key) {
        return Long.parseLong(fields.get(key));
    }

    /** Respuesta correlacionada: mismo rid que esta petición. */
    public Envelope reply(MessageType responseType, String responderId, String... kv) {
        return of(responseType, requestId, responderId, kv);
    }
}
