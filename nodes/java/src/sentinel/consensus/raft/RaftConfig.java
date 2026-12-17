package sentinel.consensus.raft;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import sentinel.config.ClusterConfig;

// Configuración validada de un nodo Raft con membresía fija.
// El puerto RPC entre nodos es el puerto de aplicación + RPC_OFFSET (por ejemplo 9201 -> 10201).
public record RaftConfig(String selfId, List<Peer> members, long heartbeatMs, long electionMinMs, long electionMaxMs,
                         long rpcTimeoutMs, long connectTimeoutMs, long submitWaitMs) {
    public static final int RPC_OFFSET = 1000;

    // Miembro del clúster: dirección de aplicación (clientes) y de RPC (otros nodos).
    public record Peer(String id, String host, int appPort, int rpcPort, String dataDir) {
        public String appAddr() {
            return host + ":" + appPort;
        }

        public String rpcAddr() {
            return host + ":" + rpcPort;
        }
    }

    public RaftConfig {
        members = List.copyOf(members);
        if (members.isEmpty()) {
            throw new IllegalArgumentException("el clúster Raft necesita al menos un miembro");
        }
        Set<String> ids = new HashSet<>();
        Set<String> addrs = new HashSet<>();
        Set<Path> dirs = new HashSet<>();
        for (Peer p : members) {
            if (!ids.add(p.id())) {
                throw new IllegalArgumentException("id de nodo repetido: " + p.id());
            }
            // Cada nodo necesita sus propios puertos y su propio directorio de datos.
            if (!addrs.add(p.appAddr()) || !addrs.add(p.rpcAddr())) {
                throw new IllegalArgumentException("dirección repetida en el nodo " + p.id());
            }
            if (p.appPort() < 1 || p.appPort() > 65535 || p.rpcPort() < 1 || p.rpcPort() > 65535) {
                throw new IllegalArgumentException("puerto inválido en el nodo " + p.id());
            }
            if (!dirs.add(Path.of(p.dataDir()).toAbsolutePath().normalize())) {
                throw new IllegalArgumentException("directorio de datos repetido: " + p.dataDir());
            }
        }
        if (!ids.contains(selfId)) {
            throw new IllegalArgumentException("el nodo " + selfId + " no pertenece al clúster");
        }
        if (heartbeatMs < 1 || electionMinMs <= heartbeatMs || electionMaxMs <= electionMinMs) {
            throw new IllegalArgumentException("se requiere 0 < heartbeat < election_min < election_max");
        }
        if (rpcTimeoutMs < 1 || connectTimeoutMs < 1 || submitWaitMs < 1) {
            throw new IllegalArgumentException("timeouts de RPC y de espera deben ser positivos");
        }
    }

    // Construye la configuración a partir del archivo común del clúster.
    public static RaftConfig from(ClusterConfig.Cluster cluster, String selfId) {
        if (!cluster.algo().equals("raft")) {
            throw new IllegalArgumentException("el clúster " + cluster.name() + " usa algo=" + cluster.algo() + ", no raft");
        }
        List<Peer> peers = new ArrayList<>();
        for (ClusterConfig.Member m : cluster.members()) {
            peers.add(new Peer(m.id(), m.host(), m.port(), m.port() + RPC_OFFSET, m.dataDir()));
        }
        var t = cluster.timeouts();
        long electionMin = t.get("election_min");
        // El RPC no debe esperar más que una elección: así un peer caído no frena al resto.
        long rpc = Math.max(50, Math.min(t.get("read"), electionMin));
        long connect = Math.max(50, Math.min(t.get("connect"), electionMin / 2));
        return new RaftConfig(selfId, peers, t.get("heartbeat"), electionMin, t.get("election_max"), rpc, connect,
                t.get("request"));
    }

    // Mayoría calculada con la membresía configurada, no con los nodos conectados.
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
