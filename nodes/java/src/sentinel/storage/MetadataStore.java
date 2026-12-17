package sentinel.storage;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

import sentinel.protocol.v2.Grammar;

/**
 * Metadatos comunes del nodo en metadata/state.meta (texto clave=valor dentro de un {@link AtomicFile}).
 *
 * <p>Se guardan: versión del almacenamiento, id del nodo, commitIndex y lastApplied. El lastLogIndex no se
 * guarda aquí: siempre se calcula del WAL al abrir, que es la fuente de verdad.
 */
public final class MetadataStore {
    public static final int STORAGE_VERSION = 1;

    /** Valores persistidos. commitIndex: último índice decidido. lastApplied: último aplicado (informativo). */
    public record Metadata(int storageVersion, String nodeId, long commitIndex, long lastApplied) {
        public Metadata {
            if (commitIndex < 0 || lastApplied < 0 || lastApplied > commitIndex) {
                throw new IllegalArgumentException("se requiere 0 <= lastApplied <= commitIndex");
            }
        }

        byte[] encode() {
            String text = "format=" + storageVersion + "\nnode=" + nodeId + "\ncommit_index=" + commitIndex
                    + "\nlast_applied=" + lastApplied + "\n";
            return text.getBytes(StandardCharsets.UTF_8);
        }
    }

    private final Path file;

    public MetadataStore(Path metadataDir) {
        this.file = metadataDir.resolve("state.meta");
    }

    public Path file() {
        return file;
    }

    /** Lee y valida los metadatos; vacío si el archivo no existe. */
    public Optional<Metadata> load() throws StorageException {
        Optional<byte[]> raw = AtomicFile.read(file);
        if (raw.isEmpty()) {
            return Optional.empty();
        }
        Map<String, String> kv = new LinkedHashMap<>();
        for (String line : new String(raw.get(), StandardCharsets.UTF_8).split("\n")) {
            int eq = line.indexOf('=');
            if (eq <= 0 || kv.put(line.substring(0, eq), line.substring(eq + 1)) != null) {
                throw new StorageException(StorageException.Kind.CORRUPTED, "línea inválida en " + file + ": " + line);
            }
        }
        try {
            int version = Integer.parseInt(kv.get("format"));
            if (version != STORAGE_VERSION) {
                throw new StorageException(StorageException.Kind.CORRUPTED, "versión de almacenamiento no soportada: " + version);
            }
            String node = kv.get("node");
            if (!Grammar.isId(node) || kv.size() != 4) {
                throw new StorageException(StorageException.Kind.CORRUPTED, "metadatos incompletos en " + file);
            }
            return Optional.of(new Metadata(version, node, Long.parseLong(kv.get("commit_index")),
                    Long.parseLong(kv.get("last_applied"))));
        } catch (NumberFormatException | NullPointerException e) {
            throw new StorageException(StorageException.Kind.CORRUPTED, "valor numérico inválido en " + file, e);
        } catch (IllegalArgumentException e) {
            throw new StorageException(StorageException.Kind.CORRUPTED, "índices incoherentes en " + file + ": " + e.getMessage(), e);
        }
    }

    /** Publica los metadatos de forma atómica. */
    public void save(Metadata m) throws StorageException {
        AtomicFile.write(file, m.encode());
    }
}
