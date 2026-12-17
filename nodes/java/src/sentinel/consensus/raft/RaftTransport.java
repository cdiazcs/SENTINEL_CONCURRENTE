package sentinel.consensus.raft;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import sentinel.config.NodeConfig;
import sentinel.consensus.raft.messages.AppendEntries;
import sentinel.consensus.raft.messages.AppendEntriesResponse;
import sentinel.consensus.raft.messages.RequestVote;
import sentinel.consensus.raft.messages.RequestVoteResponse;
import sentinel.protocol.MessageHandler;
import sentinel.transport.TcpClient;
import sentinel.transport.TcpServer;
import sentinel.transport.TransportException;

// RPC de Raft sobre los sockets TCP del proyecto (TcpServer y TcpClient, tramas de 4 bytes + UTF-8).
// Cada peer tiene dos conexiones propias: una para replicación y otra para votos, así un AppendEntries
// lento no retrasa una elección. Ninguna llamada se hace con el lock del nodo tomado.
final class RaftTransport implements AutoCloseable {
    private final RaftConfig cfg;
    private final Map<String, TcpClient> replication = new HashMap<>();
    private final Map<String, TcpClient> votes = new HashMap<>();
    // Peers bloqueados por la inyección de fallos del laboratorio (vacío en uso normal).
    private volatile Set<String> blocked = Set.of();
    private TcpServer server;
    final AtomicLong sent = new AtomicLong();
    final AtomicLong failed = new AtomicLong();

    RaftTransport(RaftConfig cfg) {
        this.cfg = cfg;
        TcpClient.Options opts = new TcpClient.Options((int) cfg.connectTimeoutMs(), (int) cfg.rpcTimeoutMs(), 1, 0);
        for (RaftConfig.Peer p : cfg.others()) {
            replication.put(p.id(), new TcpClient(p.host(), p.rpcPort(), opts));
            votes.put(p.id(), new TcpClient(p.host(), p.rpcPort(), opts));
        }
    }

    // Iniciamos el servidor TCP que recibe los RPC de los demás nodos.
    void start(String bindHost, MessageHandler handler) throws IOException {
        int peers = cfg.others().size();
        NodeConfig nc = NodeConfig.builder().nodeId(cfg.selfId()).host(bindHost).port(cfg.self().rpcPort())
                .workerThreads(4 * peers + 4).queueCapacity(16).maxConnections(8 * peers + 16)
                .readTimeoutMs(60_000).build();
        server = new TcpServer(nc, handler);
        server.start();
    }

    int port() {
        return server == null ? -1 : server.port();
    }

    void block(Set<String> peers) {
        blocked = Set.copyOf(peers);
    }

    boolean isBlocked(String peer) {
        return blocked.contains(peer);
    }

    Set<String> blocked() {
        return blocked;
    }

    RequestVoteResponse requestVote(String peer, RequestVote rv) {
        String reply = call(votes.get(peer), peer, RaftRpcCodec.encode(rv));
        if (reply == null) {
            return null;
        }
        try {
            RaftRpcCodec.Parsed p = RaftRpcCodec.parse(reply);
            return p.type().equals("RVR") ? RaftRpcCodec.voteResponse(p) : null;
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    AppendEntriesResponse appendEntries(String peer, AppendEntries ae) {
        String reply = call(replication.get(peer), peer, RaftRpcCodec.encode(ae));
        if (reply == null) {
            return null;
        }
        try {
            RaftRpcCodec.Parsed p = RaftRpcCodec.parse(reply);
            return p.type().equals("AER") ? RaftRpcCodec.appendResponse(p) : null;
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    // Un solo intento por llamada: si falla, Raft reintenta en el siguiente heartbeat o elección.
    private String call(TcpClient client, String peer, String body) {
        if (client == null || isBlocked(peer)) {
            failed.incrementAndGet();
            return null;
        }
        try {
            sent.incrementAndGet();
            return client.request(body);
        } catch (TransportException e) {
            failed.incrementAndGet();
            return null;
        }
    }

    @Override
    public void close() {
        if (server != null) {
            server.close();
        }
        replication.values().forEach(TcpClient::close);
        votes.values().forEach(TcpClient::close);
    }
}
