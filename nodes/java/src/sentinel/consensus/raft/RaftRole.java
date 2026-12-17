package sentinel.consensus.raft;

// Roles de Raft; el nombre en minúsculas es el que viaja en STATUS.role.
public enum RaftRole {
    FOLLOWER, CANDIDATE, LEADER;

    public String wire() {
        return name().toLowerCase(java.util.Locale.ROOT);
    }
}
