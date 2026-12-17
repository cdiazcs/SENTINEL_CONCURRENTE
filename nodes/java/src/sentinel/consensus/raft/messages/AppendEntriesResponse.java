package sentinel.consensus.raft.messages;

// matchIndex es el último índice que coincide con el líder; conflictIndex sugiere desde dónde reintentar.
public record AppendEntriesResponse(long term, boolean success, long matchIndex, long conflictIndex, String from) {
}
