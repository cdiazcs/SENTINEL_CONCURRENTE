package sentinel.consensus.raft;

// Foto del nodo tomada bajo el lock: rol, término y líder siempre son del mismo instante.
public record RaftStatus(String nodeId, RaftRole role, long term, String leaderId, String votedFor, long lastIndex,
                         long lastTerm, long commitIndex, long lastApplied, String failure, String stateHash,
                         long events) {
    public boolean healthy() {
        return failure == null;
    }
}
