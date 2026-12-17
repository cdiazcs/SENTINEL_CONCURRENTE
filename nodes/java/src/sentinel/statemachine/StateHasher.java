package sentinel.statemachine;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Hash encadenado del estado: h0 = SHA-256("SENTINEL-STATE/1"), h(i) = SHA-256(h(i-1) || línea(i)).
 * Cada línea describe el resultado de aplicar la entrada i. Dos réplicas con el mismo prefijo confirmado
 * obtienen el mismo hash; basta comparar un valor para saber si divergieron.
 */
// Alcance exacto: por cada entrada aplicada cubre índice, resultado, opId, SHA-256 del evento y seq.
// No cubre el rid, el término, los mapas internos de deduplicación ni la evidencia binaria.
public final class StateHasher {
    private byte[] current;

    public StateHasher() {
        this("SENTINEL-STATE/1");
    }

    private StateHasher(String domain) {
        current = digest().digest(domain.getBytes(StandardCharsets.UTF_8));
    }

    // Cadena del historial: SHA-256(anterior || "seq eid hash\n"), empezando por SHA-256("SENTINEL-HISTORY/1").
    public static StateHasher history() {
        return new StateHasher("SENTINEL-HISTORY/1");
    }

    public void addLine(String line) {
        MessageDigest md = digest();
        md.update(current);
        md.update(line.getBytes(StandardCharsets.UTF_8));
        current = md.digest();
    }

    /** Agrega una entrada aplicada al hash. */
    public void add(ApplyResult r, String eventHash) {
        String line = r.logIndex() + " " + r.outcome() + " " + r.opId() + " " + (eventHash == null ? "-" : eventHash)
                + " " + r.eventSeq() + "\n";
        MessageDigest md = digest();
        md.update(current);
        md.update(line.getBytes(StandardCharsets.UTF_8));
        current = md.digest();
    }

    public String hex() {
        return HexFormat.of().formatHex(current);
    }

    private static MessageDigest digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
