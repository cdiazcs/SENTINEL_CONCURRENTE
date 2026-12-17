package sentinel.consensus.raft;

// Progreso de un seguidor visto por el líder. Solo se modifica bajo el lock de RaftNode.
final class PeerProgress {
    final String peerId;
    long nextIndex;
    long matchIndex;
    long lastAckNanos;
    long nextHeartbeatNanos;
    long lastSentCommit = -1;
    boolean backoff;

    PeerProgress(String peerId) {
        this.peerId = peerId;
    }

    // Al asumir el liderazgo: suponemos que el seguidor tiene todo y retrocedemos ante conflictos.
    void reset(long lastIndex, long now) {
        nextIndex = lastIndex + 1;
        matchIndex = 0;
        lastAckNanos = now;
        nextHeartbeatNanos = now;
        lastSentCommit = -1;
        backoff = false;
    }
}
