package sentinel.storage;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Proceso hijo de las pruebas M-07 y S-13. Modos:
 * <ul>
 *   <li>write dir nodo lote: escribe lotes de eventos para siempre; imprime APPENDED n cuando el lote ya
 *       está en disco y COMMITTED n cuando los metadatos ya se publicaron. La prueba lo mata en cualquier punto.</li>
 *   <li>hold dir nodo: abre el almacenamiento, imprime READY y espera (prueba de bloqueo entre procesos).</li>
 * </ul>
 */
public final class CrashWorker {
    private CrashWorker() {
    }

    public static void main(String[] args) throws Exception {
        Path dir = Path.of(args[1]);
        String node = args[2];
        NodeStorage st = NodeStorage.open(dir, node);
        if (args[0].equals("hold")) {
            say("READY " + st.lastLogIndex());
            Thread.sleep(Long.MAX_VALUE);
            return;
        }
        int batch = Integer.parseInt(args[3]);
        long n = st.lastLogIndex();
        int round = 0;
        while (true) {
            List<LogEntry> entries = new ArrayList<>(batch);
            for (int i = 0; i < batch; i++) {
                n++;
                entries.add(LogEntry.event(0, 1, PersistenceHarness.event("crash-" + n, (int) n), "rid-" + n, null));
            }
            st.append(entries);
            say("APPENDED " + n);
            // Una de cada tres rondas deja el lote sin confirmar para que el corte caiga en ambos casos.
            if (round++ % 3 != 2) {
                st.markCommitted(n);
                say("COMMITTED " + n);
            }
        }
    }

    private static void say(String line) {
        System.out.println(line);
        System.out.flush();
    }
}
