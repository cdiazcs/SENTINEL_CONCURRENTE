package sentinel.consensus.raft;

import java.util.LinkedHashMap;
import java.util.Map;

import sentinel.consensus.ConsensusService;
import sentinel.event.SyntheticEvent;
import sentinel.protocol.v2.Envelope;
import sentinel.protocol.v2.ProtocolException;

// Adaptador entre el servidor v0.2 (ApplicationHandler) y el nodo Raft.
public final class RaftService implements ConsensusService {
    private final RaftNode node;

    public RaftService(RaftNode node) {
        this.node = node;
    }

    @Override
    public String algorithm() {
        return "raft";
    }

    @Override
    public String role() {
        return node.status().role().wire();
    }

    @Override
    public String leaderId() {
        return node.status().leaderId();
    }

    @Override
    public long term() {
        return node.status().term();
    }

    // Una sola foto del nodo; los índices y la salud viajan como extensiones x_ de STATUS.
    @Override
    public Status status() {
        RaftStatus s = node.status();
        Map<String, String> ext = new LinkedHashMap<>();
        ext.put("x_commit", Long.toString(s.commitIndex()));
        ext.put("x_last", Long.toString(s.lastIndex()));
        ext.put("x_applied", Long.toString(s.lastApplied()));
        ext.put("x_events", Long.toString(s.events()));
        ext.put("x_hash", s.stateHash());
        // Hash del historial comparable entre algoritmos (misma regla en Multi-Paxos y PBFT).
        ext.put("x_history", node.stateMachine().historyHash());
        ext.put("x_health", s.healthy() ? "ok" : "failed");
        return new Status("raft", s.role().wire(), s.leaderId(), s.term(), ext);
    }

    @Override
    public SubmitResult submit(SyntheticEvent event, String rid) {
        SubmitResult r = node.submit(event, rid, node.config().submitWaitMs());
        // Defensa extra: una confirmación debe venir con votantes que sean miembros configurados.
        if (r instanceof Committed c) {
            for (String v : c.proof().voters()) {
                if (node.config().member(v) == null) {
                    return new Rejected("INTERNAL", "prueba de confirmación con un votante desconocido: " + v);
                }
            }
            if (c.proof().clusterSize() != node.config().members().size()) {
                return new Rejected("INTERNAL", "prueba de confirmación con una membresía distinta");
            }
        }
        return r;
    }

    // Lectura del estado confirmado y aplicado en ESTE nodo: en un seguidor atrasado puede faltar lo último.
    @Override
    public Envelope events(Envelope request, String nodeId, long from, int limit) throws ProtocolException {
        RaftStatus s = node.status();
        return node.stateMachine().eventsReply(request, nodeId, from, limit, "x_applied", Long.toString(s.lastApplied()),
                "x_scope", "local-committed");
    }

    @Override
    public Map<String, Long> metrics() {
        return node.metrics();
    }
}
