package sentinel.storage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import sentinel.protocol.v2.Grammar;

/**
 * Almacenamiento completo de UN nodo dentro de su propio directorio:
 *
 * <pre>
 *   data_dir/LOCK                bloqueo exclusivo
 *   data_dir/wal/wal.log         WAL binario
 *   data_dir/wal/quarantine/     colas no confirmadas descartadas en una recuperación
 *   data_dir/metadata/state.meta commitIndex, lastApplied, versión, id del nodo
 *   data_dir/metadata/raft.meta  currentTerm y votedFor (solo Raft)
 *   data_dir/objects/            evidencias por SHA-256
 * </pre>
 *
 * <p>Orden de una confirmación: 1) entradas en el WAL con force, 2) metadatos nuevos con rename atómico,
 * 3) recién entonces se aplica a la máquina de estado y se responde al cliente.
 */
public final class NodeStorage implements AutoCloseable {
    private final Path dir;
    private final String nodeId;
    private final StorageLock lock;
    private final DurableLog log;
    private final MetadataStore metaStore;
    private final RaftHardStateStore raftState;
    private final EvidenceStore evidence;
    private final RecoveryManager.Report report;
    // commitIndex y lastApplied cambian bajo este monitor; las lecturas son volatile.
    private final Object metaMonitor = new Object();
    private volatile long commitIndex;
    private volatile long lastApplied;
    private boolean closed;
    private final StorageFaults faults;
    // Fallo al publicar metadatos: no sabemos si el rename ocurrió, así que no se confirma nada más.
    private volatile String metaFailure;

    private NodeStorage(Path dir, String nodeId, StorageLock lock, DurableLog log, MetadataStore metaStore,
                        RecoveryManager.Report report, EvidenceStore evidence, StorageFaults faults) {
        this.faults = faults;
        this.dir = dir;
        this.nodeId = nodeId;
        this.lock = lock;
        this.log = log;
        this.metaStore = metaStore;
        this.raftState = new RaftHardStateStore(dir.resolve("metadata"));
        this.evidence = evidence;
        this.report = report;
        this.commitIndex = report.commitIndex();
        // La máquina de estado vive en memoria: tras abrir está vacía y se vuelve a aplicar desde la entrada 1.
        this.lastApplied = 0;
    }

    /** Abre (o crea) el directorio del nodo, toma el bloqueo y ejecuta la recuperación. */
    public static NodeStorage open(Path dataDir, String nodeId) throws StorageException {
        return open(dataDir, nodeId, RecoveryPolicy.STANDALONE, StorageFaults.NONE);
    }

    // Variante para consenso: política de recuperación conservadora y, en pruebas, fallos simulados.
    public static NodeStorage open(Path dataDir, String nodeId, RecoveryPolicy policy, StorageFaults faults)
            throws StorageException {
        if (!Grammar.isId(nodeId)) {
            throw new StorageException(StorageException.Kind.INVALID, "id de nodo inválido: " + nodeId);
        }
        Path dir = dataDir.toAbsolutePath().normalize();
        try {
            Files.createDirectories(dir.resolve("wal"));
            Files.createDirectories(dir.resolve("metadata"));
            Files.createDirectories(dir.resolve("objects"));
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo crear " + dir + ": " + e, e);
        }
        StorageLock lock = StorageLock.acquire(dir);
        try {
            Path wal = dir.resolve("wal").resolve("wal.log");
            if (!Files.exists(wal)) {
                Files.createFile(wal);
            }
            MetadataStore meta = new MetadataStore(dir.resolve("metadata"));
            RecoveryManager.Result r = RecoveryManager.recover(dir, nodeId, wal, meta, policy);
            DurableLog log = DurableLog.open(wal, r.scan(), faults);
            EvidenceStore ev = EvidenceStore.open(dir.resolve("objects"), EvidenceStore.DEFAULT_MAX_BYTES);
            return new NodeStorage(dir, nodeId, lock, log, meta, r.report(), ev, faults);
        } catch (StorageException e) {
            lock.close();
            throw e;
        } catch (IOException | RuntimeException e) {
            lock.close();
            throw new StorageException(StorageException.Kind.IO, "no se pudo abrir " + dir + ": " + e, e);
        }
    }

    public Path dir() {
        return dir;
    }

    public String nodeId() {
        return nodeId;
    }

    public DurableLog log() {
        return log;
    }

    public EvidenceStore evidence() {
        return evidence;
    }

    public RaftHardStateStore raftState() {
        return raftState;
    }

    public RecoveryManager.Report recoveryReport() {
        return report;
    }

    public long lastLogIndex() {
        return log.lastIndex();
    }

    public long commitIndex() {
        return commitIndex;
    }

    public long lastApplied() {
        return lastApplied;
    }

    // Motivo por el que el almacenamiento dejó de ser operativo, o null si está sano.
    public String failure() {
        String f = metaFailure;
        return f != null ? f : log.failure();
    }

    /** Anexa entradas todavía NO confirmadas. */
    public List<LogEntry> append(List<LogEntry> entries) throws StorageException {
        return log.appendAll(entries);
    }

    /**
     * Publica que las entradas hasta index están decididas. Solo debe llamarlo un algoritmo de consenso
     * (o el harness de pruebas). No puede bajar ni pasar del final del WAL.
     */
    public void markCommitted(long index) throws StorageException {
        synchronized (metaMonitor) {
            ensureOpen();
            if (index < commitIndex) {
                throw new StorageException(StorageException.Kind.COMMITTED_VIOLATION,
                        "commitIndex no puede bajar de " + commitIndex + " a " + index);
            }
            if (index > log.lastIndex()) {
                throw new StorageException(StorageException.Kind.INVALID,
                        "commitIndex " + index + " mayor que lastLogIndex " + log.lastIndex());
            }
            if (index == commitIndex) {
                return;
            }
            if (failure() != null) {
                throw new StorageException(StorageException.Kind.FAILED, "no se confirma nada tras un fallo: " + failure());
            }
            // Primero persistimos los metadatos; solo después el valor nuevo queda visible en memoria.
            try {
                faults.beforeSync("metadata");
                metaStore.save(new MetadataStore.Metadata(MetadataStore.STORAGE_VERSION, nodeId, index, lastApplied));
            } catch (java.io.IOException e) {
                metaFailure = "falló la publicación de metadatos: " + e;
                throw new StorageException(StorageException.Kind.IO, metaFailure, e);
            } catch (StorageException e) {
                metaFailure = "falló la publicación de metadatos: " + e.getMessage();
                throw e;
            }
            commitIndex = index;
        }
    }

    /** La máquina de estado informa hasta dónde aplicó (se guarda junto con la próxima confirmación). */
    public void markApplied(long index) throws StorageException {
        synchronized (metaMonitor) {
            if (index < lastApplied || index > commitIndex) {
                throw new StorageException(StorageException.Kind.INVALID,
                        "lastApplied debe crecer y no pasar de commitIndex: " + index);
            }
            lastApplied = index;
        }
    }

    /** Borra un sufijo NO confirmado (por ejemplo, cuando Raft encuentra un conflicto con el líder). */
    public void truncateSuffix(long fromIndex) throws StorageException {
        synchronized (metaMonitor) {
            ensureOpen();
            if (fromIndex <= commitIndex) {
                throw new StorageException(StorageException.Kind.COMMITTED_VIOLATION,
                        "no se puede truncar desde " + fromIndex + ": la entrada " + commitIndex + " ya está confirmada");
            }
            log.truncateFrom(fromIndex);
        }
    }

    private void ensureOpen() throws StorageException {
        if (closed) {
            throw new StorageException(StorageException.Kind.CLOSED, "almacenamiento cerrado: " + dir);
        }
    }

    /** Cierre ordenado: guarda lastApplied, cierra el WAL y libera el bloqueo. */
    @Override
    public void close() throws StorageException {
        synchronized (metaMonitor) {
            if (closed) {
                return;
            }
            closed = true;
            try {
                // Tras un fallo no reescribimos metadatos: en disco podría haber un commitIndex mayor que en memoria.
                if (failure() == null) {
                    metaStore.save(new MetadataStore.Metadata(MetadataStore.STORAGE_VERSION, nodeId, commitIndex, lastApplied));
                }
            } finally {
                log.close();
                lock.close();
            }
        }
    }
}
