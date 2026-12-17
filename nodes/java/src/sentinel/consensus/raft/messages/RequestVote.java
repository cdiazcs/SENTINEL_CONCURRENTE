package sentinel.consensus.raft.messages;

// Petición de voto de un candidato con la posición de su último registro.
public record RequestVote(long term, String candidateId, long lastLogIndex, long lastLogTerm) {
}
