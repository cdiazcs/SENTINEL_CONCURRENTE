package sentinel.consensus.raft.messages;

import java.util.List;

import sentinel.storage.LogEntry;

// Replicación y heartbeat del líder; entries vacío es un heartbeat.
public record AppendEntries(long term, String leaderId, long prevLogIndex, long prevLogTerm, List<LogEntry> entries,
                            long leaderCommit) {
    public AppendEntries {
        entries = List.copyOf(entries);
    }
}
