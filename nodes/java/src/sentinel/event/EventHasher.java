package sentinel.event;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Huella del contenido de un evento:
 * {@code SHA-256(UTF-8("SENTINEL-EVENT/1\n" + canonical))} en hexadecimal minúscula.
 *
 * <p>El prefijo separa dominios: la misma cadena hasheada en otro contexto del sistema
 * no produce la misma huella. El hash detecta cambios accidentales y sirve para
 * deduplicar; NO es autenticación, firma digital ni prueba de consenso (cualquiera
 * puede calcularlo para cualquier contenido).
 */
public final class EventHasher {
    public static final String DOMAIN_PREFIX = "SENTINEL-EVENT/1\n";

    private EventHasher() {
    }

    public static String sha256Hex(SyntheticEvent event) {
        return sha256HexOfCanonical(event.canonical());
    }

    public static String sha256HexOfCanonical(String canonical) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest((DOMAIN_PREFIX + canonical).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 es obligatorio en toda JVM", e);
        }
    }
}
