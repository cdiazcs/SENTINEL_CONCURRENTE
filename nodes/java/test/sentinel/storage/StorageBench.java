package sentinel.storage;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import sentinel.event.SyntheticEvent;
import sentinel.statemachine.EventStateMachine;

/**
 * Benchmark LOCAL de almacenamiento (no es un benchmark de consenso). Para cada cantidad de eventos mide:
 * escritura + confirmación con el harness, recuperación (abrir y verificar el WAL), reconstrucción de la
 * máquina de estado, tamaño del WAL, duplicados y hash final. Nunca desactiva force.
 *
 * <p>Modos: "lote" = 100 eventos por append con un solo force y una confirmación por lote;
 * "entrada" = un force por evento y una confirmación cada 100 eventos.
 *
 * <pre>java -cp build/java;build/java-test sentinel.storage.StorageBench 1000 10000 100000</pre>
 */
public final class StorageBench {
    private StorageBench() {
    }

    public static void main(String[] args) throws Exception {
        System.out.println("modo     eventos  escritura_ms  eventos/s  forces  wal_bytes  recuperacion_ms  reconstruccion_ms  confirmados  duplicados  hash");
        for (String a : args) {
            boolean perEntry = a.startsWith("e");
            int n = Integer.parseInt(perEntry ? a.substring(1) : a);
            run(n, false);
            if (perEntry) {
                run(n, true);
            }
        }
    }

    static void run(int n, boolean perEntry) throws Exception {
        Path dir = PersistenceHarness.freshDir("bench-" + (perEntry ? "entrada" : "lote") + "-" + n);
        long t0 = System.nanoTime();
        long forces;
        long walBytes;
        try (NodeStorage st = NodeStorage.open(dir, "bench")) {
            List<LogEntry> batch = new ArrayList<>(100);
            for (int i = 1; i <= n; i++) {
                // El 1 % de los eventos son reintentos (mismo eid y contenido) para medir la deduplicación.
                int id = (i % 100 == 0) ? i - 50 : i;
                SyntheticEvent ev = PersistenceHarness.event("b-" + id, id);
                LogEntry e = LogEntry.event(0, 1, ev, "r-" + i, null);
                if (perEntry) {
                    st.append(List.of(e));
                    if (i % 100 == 0 || i == n) {
                        st.markCommitted(st.lastLogIndex());
                    }
                } else {
                    batch.add(e);
                    if (batch.size() == 100 || i == n) {
                        st.append(batch);
                        st.markCommitted(st.lastLogIndex());
                        batch.clear();
                    }
                }
            }
            forces = st.log().forces();
            walBytes = st.log().sizeBytes();
        }
        long writeNs = System.nanoTime() - t0;

        long t1 = System.nanoTime();
        NodeStorage st = NodeStorage.open(dir, "bench");
        long recoverNs = System.nanoTime() - t1;
        EventStateMachine sm = new EventStateMachine();
        long t2 = System.nanoTime();
        sm.applyCommitted(st);
        long rebuildNs = System.nanoTime() - t2;
        EventStateMachine.Stats s = sm.stats();
        st.close();
        System.out.printf(Locale.ROOT, "%-8s %7d  %12.1f  %9.0f  %6d  %9d  %15.1f  %17.1f  %11d  %10d  %s%n",
                perEntry ? "entrada" : "lote", n, writeNs / 1e6, n / (writeNs / 1e9), forces, walBytes,
                recoverNs / 1e6, rebuildNs / 1e6, s.events(), s.duplicates(), s.stateHash().substring(0, 16));
    }
}
