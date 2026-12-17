package sentinel.storage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import sentinel.event.SyntheticEvent;
import sentinel.statemachine.ApplyResult;
import sentinel.statemachine.EventStateMachine;
import sentinel.testkit.Procs;

/**
 * SOLO PARA PRUEBAS. Confirma entradas a mano para probar el WAL y la máquina de estado.
 * No es consenso: no hay votos ni réplicas. El servidor normal nunca lo usa.
 */
public final class PersistenceHarness implements AutoCloseable {
    public final NodeStorage storage;
    public final EventStateMachine sm = new EventStateMachine();

    private PersistenceHarness(NodeStorage storage) {
        this.storage = storage;
    }

    /** Abre el directorio y reconstruye la máquina de estado con lo confirmado. */
    public static PersistenceHarness open(Path dir, String nodeId) throws StorageException {
        PersistenceHarness h = new PersistenceHarness(NodeStorage.open(dir, nodeId));
        h.sm.applyCommitted(h.storage);
        return h;
    }

    public LogEntry append(SyntheticEvent ev, String rid) throws StorageException {
        return storage.append(List.of(LogEntry.event(0, 1, ev, rid, null))).get(0);
    }

    /** "Confirma" hasta index (solo en pruebas) y aplica lo confirmado. */
    public List<ApplyResult> commit(long index) throws StorageException {
        storage.markCommitted(index);
        return sm.applyCommitted(storage);
    }

    public List<ApplyResult> commitAll() throws StorageException {
        return commit(storage.lastLogIndex());
    }

    @Override
    public void close() throws StorageException {
        storage.close();
    }

    /** Evento sintético determinista (sin datos personales). */
    public static SyntheticEvent event(String eid, int seq) {
        return SyntheticEvent.of(eid, "sim-1", 1_700_000_000_000L + seq, "synthetic.detection",
                Map.of("seq", Integer.toString(seq), "zone", "lab-1"));
    }

    public static List<SyntheticEvent> events(String prefix, int n) {
        List<SyntheticEvent> out = new ArrayList<>(n);
        for (int i = 1; i <= n; i++) {
            out.add(event(prefix + "-" + i, i));
        }
        return out;
    }

    /** Directorio nuevo y vacío bajo build/test-data/&lt;plataforma&gt;/. */
    public static Path freshDir(String name) throws IOException {
        Path base = Path.of("build", "test-data", Procs.platformTag());
        Files.createDirectories(base);
        return Files.createTempDirectory(base, name + "-");
    }
}
