package sentinel.consensus.raft.messages;

// Respuesta a un voto; from identifica a quién responde para no contar votos ajenos.
public record RequestVoteResponse(long term, boolean voteGranted, String from) {
}
