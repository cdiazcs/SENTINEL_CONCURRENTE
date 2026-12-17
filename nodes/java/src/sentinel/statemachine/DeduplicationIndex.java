package sentinel.statemachine;

import java.util.HashMap;
import java.util.Map;

/**
 * Índices para deduplicar, construidos SOLO con entradas confirmadas (por eso se reconstruyen igual al
 * reiniciar). Alcance del rid: todo el log confirmado del clúster. No es seguro entre hilos: lo protege
 * el candado de {@link EventStateMachine}.
 */
final class DeduplicationIndex {
    private final Map<String, CommittedEvent> byEid = new HashMap<>();
    private final Map<String, String> eidByRid = new HashMap<>();

    CommittedEvent byEid(String eid) {
        return byEid.get(eid);
    }

    String eidForRid(String rid) {
        return rid == null ? null : eidByRid.get(rid);
    }

    void record(CommittedEvent e) {
        byEid.put(e.eid(), e);
        if (e.rid() != null) {
            eidByRid.putIfAbsent(e.rid(), e.eid());
        }
    }

    // Un reintento (mismo eid y hash) puede llegar con otro rid; lo asociamos al mismo eid.
    void rememberRid(String rid, String eid) {
        if (rid != null) {
            eidByRid.putIfAbsent(rid, eid);
        }
    }

    int size() {
        return byEid.size();
    }
}
