package sentinel.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Optional;

/**
 * Decide si un directorio de nodo se puede abrir y, si hace falta, repara solo lo que es seguro reparar.
 *
 * <p>Reglas:
 * <ol>
 *   <li>Sin metadatos y con WAL vacío: nodo nuevo; se crean metadatos con commitIndex = 0.</li>
 *   <li>Sin metadatos y con WAL con datos: falla (no se sabe qué estaba confirmado).</li>
 *   <li>Metadatos dañados o de otro nodo: falla y no se toca nada.</li>
 *   <li>commitIndex mayor que las entradas válidas del WAL: falla (faltaría algo confirmado).</li>
 *   <li>Cola dañada o incompleta cuyos índices son todos mayores que commitIndex: se copia a
 *       wal/quarantine y se trunca. Nunca fue confirmada, así que no se pierde nada decidido.</li>
 * </ol>
 */
// Con RecoveryPolicy.CONSENSUS la regla 5 se limita a un registro incompleto al final; otro daño falla.
public final class RecoveryManager {
    private RecoveryManager() {
    }

    /** Qué encontró y qué hizo la recuperación. */
    public record Report(boolean freshNode, long validEntries, long commitIndex, long lastApplied,
                         long discardedBytes, String problem, Path quarantineFile) {
        public boolean repaired() {
            return discardedBytes > 0;
        }
    }

    record Result(Report report, MetadataStore.Metadata metadata, DurableLog.Scan scan) {
    }

    static Result recover(Path dataDir, String nodeId, Path walFile, MetadataStore metaStore) throws StorageException {
        return recover(dataDir, nodeId, walFile, metaStore, RecoveryPolicy.STANDALONE);
    }

    static Result recover(Path dataDir, String nodeId, Path walFile, MetadataStore metaStore, RecoveryPolicy policy)
            throws StorageException {
        Optional<MetadataStore.Metadata> meta = metaStore.load();
        DurableLog.Scan scan = DurableLog.scan(walFile);
        boolean fresh = false;
        if (meta.isEmpty()) {
            if (scan.fileSize() > 0) {
                throw new StorageException(StorageException.Kind.MISSING_METADATA,
                        "el WAL tiene " + scan.fileSize() + " bytes pero falta " + metaStore.file()
                                + "; no se puede saber qué estaba confirmado (no se modificó nada)");
            }
            // Nodo nuevo: los metadatos se escriben antes que cualquier entrada del WAL.
            MetadataStore.Metadata init = new MetadataStore.Metadata(MetadataStore.STORAGE_VERSION, nodeId, 0, 0);
            metaStore.save(init);
            meta = Optional.of(init);
            fresh = true;
        }
        MetadataStore.Metadata m = meta.get();
        if (!m.nodeId().equals(nodeId)) {
            throw new StorageException(StorageException.Kind.NODE_MISMATCH,
                    "el directorio " + dataDir + " pertenece al nodo " + m.nodeId() + ", no a " + nodeId);
        }
        if (m.commitIndex() > scan.validEntries()) {
            throw new StorageException(StorageException.Kind.CORRUPTED_COMMITTED,
                    "commitIndex=" + m.commitIndex() + " pero el WAL solo tiene " + scan.validEntries()
                            + " entradas válidas" + (scan.clean() ? "" : " (" + scan.problem() + ": " + scan.detail() + ")")
                            + "; se conservan los archivos sin cambios");
        }
        if (scan.clean()) {
            return new Result(new Report(fresh, scan.validEntries(), m.commitIndex(), m.lastApplied(), 0, null, null), m, scan);
        }
        if (policy == RecoveryPolicy.CONSENSUS && scan.problem() != LogCodec.Problem.TORN) {
            // En consenso una entrada completa pero dañada pudo ser reconocida al líder: no la borramos.
            throw new StorageException(StorageException.Kind.CORRUPTED,
                    "WAL dañado en la entrada " + (scan.validEntries() + 1) + " (" + scan.problem() + ": " + scan.detail()
                            + "); en modo consenso no se descarta porque el clúster pudo contarla; se conservan los archivos");
        }
        // Aquí todo lo dañado está después de commitIndex: es un sufijo no confirmado y se puede descartar.
        Path quarantine = quarantineTail(walFile, scan);
        truncate(walFile, scan.validBytes());
        DurableLog.Scan after = DurableLog.scan(walFile);
        if (!after.clean() || after.validEntries() != scan.validEntries()) {
            throw new StorageException(StorageException.Kind.CORRUPTED, "la reparación del WAL no dejó un archivo limpio");
        }
        String problem = scan.problem() + ": " + scan.detail();
        return new Result(new Report(fresh, after.validEntries(), m.commitIndex(), m.lastApplied(),
                scan.fileSize() - scan.validBytes(), problem, quarantine), m, after);
    }

    // Guardamos una copia de los bytes descartados para poder revisarlos después.
    private static Path quarantineTail(Path walFile, DurableLog.Scan scan) throws StorageException {
        Path dir = walFile.resolveSibling("quarantine");
        Path out = dir.resolve("tail-at-" + scan.validBytes() + "-size-" + scan.fileSize() + ".bin");
        long total = scan.fileSize() - scan.validBytes();
        try (FileChannel in = FileChannel.open(walFile, StandardOpenOption.READ)) {
            Files.createDirectories(dir);
            try (FileChannel o = FileChannel.open(out, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                // Copiamos la cola completa por bloques de 1 MiB, sin importar su tamaño.
                ByteBuffer b = ByteBuffer.allocate(1 << 20);
                long copied = 0;
                while (copied < total) {
                    b.clear().limit((int) Math.min(b.capacity(), total - copied));
                    LogCodec.readFully(in, b, scan.validBytes() + copied);
                    b.flip();
                    LogCodec.writeFully(o, b, copied);
                    copied += b.limit();
                }
                o.force(true);
                if (o.size() != total) {
                    throw new IOException("la copia tiene " + o.size() + " bytes y se esperaban " + total);
                }
            }
            return out;
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo copiar la cola dañada: " + e, e);
        }
    }

    private static void truncate(Path walFile, long size) throws StorageException {
        try (FileChannel ch = FileChannel.open(walFile, StandardOpenOption.WRITE)) {
            ch.truncate(size);
            ch.force(true);
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo truncar el WAL: " + e, e);
        }
    }
}
