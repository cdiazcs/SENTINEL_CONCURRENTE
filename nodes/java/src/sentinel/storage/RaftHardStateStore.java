package sentinel.storage;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;

import sentinel.protocol.v2.Grammar;

// Estado de Raft que se guarda antes de responder un voto: currentTerm y votedFor (metadata/raft.meta).
// Se valida contra lo ya persistido: el término no baja y el voto de un término no cambia ni se borra.
// Los métodos son synchronized: leer, validar y escribir ocurre sin interferencia de otros hilos.
public final class RaftHardStateStore {
    // votedFor es null si no votó en este término.
    public record HardState(long currentTerm, String votedFor) {
        public HardState {
            if (currentTerm < 0 || (votedFor != null && !Grammar.isId(votedFor))) {
                throw new IllegalArgumentException("estado de Raft inválido");
            }
        }
    }

    private final Path file;
    // Último estado persistido; null hasta la primera lectura.
    private HardState persisted;

    public RaftHardStateStore(Path metadataDir) {
        this.file = metadataDir.resolve("raft.meta");
    }

    public Path file() {
        return file;
    }

    public synchronized boolean exists() {
        return Files.exists(file);
    }

    // Lee raft.meta; si no existe devuelve (0, null) sin crearlo.
    public synchronized HardState load() throws StorageException {
        var raw = AtomicFile.read(file);
        if (raw.isEmpty()) {
            persisted = new HardState(0, null);
            return persisted;
        }
        persisted = parse(new String(raw.get(), StandardCharsets.UTF_8));
        return persisted;
    }

    // Si falta raft.meta solo se crea en un directorio nuevo; en un nodo usado no asumimos término 0.
    public synchronized HardState openForRaft(boolean freshDirectory) throws StorageException {
        if (!Files.exists(file)) {
            if (!freshDirectory) {
                throw new StorageException(StorageException.Kind.MISSING_METADATA,
                        "falta " + file + " en un nodo que ya tenía datos; no se puede saber el término ni el voto"
                                + " (no se modificó nada; usar un directorio nuevo o restaurar el archivo)");
            }
            persisted = new HardState(0, null);
            write(persisted);
            return persisted;
        }
        return load();
    }

    // Último estado persistido.
    public synchronized HardState current() throws StorageException {
        return persisted != null ? persisted : load();
    }

    // Compatibilidad con la Fase II: valida contra lo persistido y guarda. previous ya no se usa como verdad.
    public synchronized void save(HardState previous, HardState next) throws StorageException {
        persist(next.currentTerm(), next.votedFor());
    }

    // Persiste (término, voto) si respeta las reglas; vuelve cuando ya está en disco.
    public synchronized HardState persist(long term, String votedFor) throws StorageException {
        HardState cur = current();
        HardState next = new HardState(term, votedFor);
        if (term < cur.currentTerm()) {
            throw new StorageException(StorageException.Kind.COMMITTED_VIOLATION,
                    "el término de Raft no puede disminuir: " + cur.currentTerm() + " -> " + term);
        }
        if (term == cur.currentTerm() && cur.votedFor() != null && !Objects.equals(cur.votedFor(), votedFor)) {
            throw new StorageException(StorageException.Kind.COMMITTED_VIOLATION,
                    "en el término " + term + " ya se votó por " + cur.votedFor() + "; no se puede cambiar ni borrar");
        }
        if (next.equals(cur) && Files.exists(file)) {
            return cur;
        }
        // Guardamos el término y el voto antes de que el llamador responda.
        write(next);
        persisted = next;
        return next;
    }

    private void write(HardState s) throws StorageException {
        String text = "term=" + s.currentTerm() + "\nvoted_for=" + (s.votedFor() == null ? "-" : s.votedFor()) + "\n";
        AtomicFile.write(file, text.getBytes(StandardCharsets.UTF_8));
    }

    private HardState parse(String text) throws StorageException {
        String[] parts = text.split("\n", -1);
        try {
            if (parts.length != 3 || !parts[2].isEmpty() || !parts[0].startsWith("term=") || !parts[1].startsWith("voted_for=")) {
                throw new IllegalArgumentException("formato");
            }
            String termText = parts[0].substring(5);
            long term = Grammar.parseUnsigned(termText, 0, Long.MAX_VALUE);
            if (term < 0) {
                throw new IllegalArgumentException("término inválido: " + termText);
            }
            String voted = parts[1].substring("voted_for=".length());
            return new HardState(term, voted.equals("-") ? null : voted);
        } catch (IllegalArgumentException e) {
            throw new StorageException(StorageException.Kind.CORRUPTED, "raft.meta inválido: " + e.getMessage(), e);
        }
    }
}
