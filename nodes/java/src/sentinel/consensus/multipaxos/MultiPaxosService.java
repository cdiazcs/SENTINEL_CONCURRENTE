package sentinel.consensus.multipaxos;

import java.util.LinkedHashMap;
import java.util.Map;

import sentinel.consensus.ConsensusService;
import sentinel.event.SyntheticEvent;
import sentinel.protocol.v2.Envelope;
import sentinel.protocol.v2.ProtocolException;

// Adaptador entre el servidor v0.2 (ApplicationHandler) y el nodo Multi-Paxos.
// STATUS.term lleva el contador del ballot prometido; el ballot completo va en x_ballot.
public final class MultiPaxosService implements ConsensusService {
    private final MultiPaxosNode node;

    public MultiPaxosService(MultiPaxosNode node) {
        this.node = node;
    }

    @Override
    public String algorithm() {
        return "multipaxos";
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
        return node.status().promised().counter();
    }

    @Override
    public Status status() {
        MultiPaxosNode.Status s = node.status();
        Map<String, String> ext = new LinkedHashMap<>();
        ext.put("x_ballot", s.promised().wire());
        ext.put("x_commit", Long.toString(s.decided()));
        ext.put("x_decided", Long.toString(s.decided()));
        ext.put("x_last", Long.toString(s.lastSlot()));
        ext.put("x_applied", Long.toString(s.applied()));
        ext.put("x_events", Long.toString(s.events()));
        ext.put("x_hash", s.stateHash());
        ext.put("x_history", s.historyHash());
        ext.put("x_quorum", Integer.toString(node.config().quorum()));
        ext.put("x_members", Integer.toString(node.config().members().size()));
        ext.put("x_pending", Integer.toString(s.pending()));
        ext.put("x_health", s.healthy() ? "ok" : "failed");
        String leader = s.leaderId();
        return new Status("multipaxos", s.role().wire(), leader, s.promised().counter(), ext);
    }

    @Override
    public SubmitResult submit(SyntheticEvent event, String rid) {
        SubmitResult r = node.submit(event, rid, node.config().submitWaitMs());
        // Defensa extra: los votantes de la prueba deben ser miembros configurados.
        if (r instanceof Committed c) {
            for (String v : c.proof().voters()) {
                if (node.config().member(v) == null) {
                    return new Rejected("INTERNAL", "prueba de confirmación con un aceptador desconocido: " + v);
                }
            }
            if (!c.proof().algorithm().equals("multipaxos") || c.proof().clusterSize() != node.config().members().size()) {
                return new Rejected("INTERNAL", "prueba de confirmación con otra membresía o algoritmo");
            }
        }
        return r;
    }

    // Lectura local del prefijo decidido y aplicado en ESTE nodo (no linealizable).
    @Override
    public Envelope events(Envelope request, String nodeId, long from, int limit) throws ProtocolException {
        MultiPaxosNode.Status s = node.status();
        return node.stateMachine().eventsReply(request, nodeId, from, limit, "x_applied", Long.toString(s.applied()),
                "x_scope", "local-committed");
    }

    @Override
    public Map<String, Long> metrics() {
        return node.metrics();
    }
}
