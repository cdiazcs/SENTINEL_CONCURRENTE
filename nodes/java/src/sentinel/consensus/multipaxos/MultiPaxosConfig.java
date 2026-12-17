package sentinel.consensus.multipaxos;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import sentinel.config.ClusterConfig;

// Configuración validada de un nodo Multi-Paxos con membresía fija (cluster.algo = multipaxos).
// Cada nodo es proponente, aceptador y aprendiz. Puerto RPC = puerto de aplicación + 1000.
public record MultiPaxosConfig(String cluster, String selfId, List<Peer> members, long heartbeatMs, long leaseMinMs,
                               long leaseMaxMs, long rpcTimeoutMs, long connectTimeoutMs, long submitWaitMs) {
    public static final int RPC_OFFSET = 1000;

    public record Peer(String id, String host, int appPort, int rpcPort, String dataDir) {
        public String appAddr() {
            return host + ":" + appPort;
        }
    }

    public MultiPaxosConfig {
        members = List.copyOf(members);
        if (members.isEmpty()) {
            throw new IllegalArgumentException("el clúster Multi-Paxos necesita al menos un miembro");
        }
        Set<String> ids = new HashSet<>();
        Set<String> addrs = new HashSet<>();
        Set<Path> dirs = new HashSet<>();
        for (Peer p : members) {
            if (!ids.add(p.id()) || !addrs.add(p.appAddr()) || !addrs.add(p.host() + ":" + p.rpcPort())) {
                throw new IllegalArgumentException("id o dirección repetida en el nodo " + p.id());
            }
            if (p.rpcPort() > 65535) {
                throw new IllegalArgumentException("puerto RPC inválido en el nodo " + p.id());
            }
            if (!dirs.add(Path.of(p.dataDir()).toAbsolutePath().normalize())) {
                throw new IllegalArgumentException("directorio de datos repetido: " + p.dataDir());
            }
        }
        if (!ids.contains(selfId)) {
            throw new IllegalArgumentException("el nodo " + selfId + " no pertenece al clúster");
        }
        if (heartbeatMs < 1 || leaseMinMs <= heartbeatMs || leaseMaxMs <= leaseMinMs) {
            throw new IllegalArgumentException("se requiere 0 < heartbeat < election_min < election_max");
        }
    }

    public static MultiPaxosConfig from(ClusterConfig.Cluster c, String selfId) {
        if (!c.algo().equals("multipaxos")) {
            throw new IllegalArgumentException("el clúster " + c.name() + " usa algo=" + c.algo() + ", no multipaxos");
        }
        List<Peer> peers = new ArrayList<>();
        for (ClusterConfig.Member m : c.members()) {
            peers.add(new Peer(m.id(), m.host(), m.port(), m.port() + RPC_OFFSET, m.dataDir()));
        }
        var t = c.timeouts();
        long min = t.get("election_min");
        long rpc = Math.max(50, Math.min(t.get("read"), min));
        long connect = Math.max(50, Math.min(t.get("connect"), min / 2));
        return new MultiPaxosConfig(c.name(), selfId, peers, t.get("heartbeat"), min, t.get("election_max"), rpc,
                connect, t.get("request"));
    }

    // Mayoría de la membresía configurada (no de los nodos conectados).
    public int quorum() {
        return members.size() / 2 + 1;
    }

    public Peer self() {
        return member(selfId);
    }

    public Peer member(String id) {
        for (Peer p : members) {
            if (p.id().equals(id)) {
                return p;
            }
        }
        return null;
    }

    public List<Peer> others() {
        return members.stream().filter(p -> !p.id().equals(selfId)).toList();
    }
}
