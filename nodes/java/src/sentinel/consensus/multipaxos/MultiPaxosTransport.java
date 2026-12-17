package sentinel.consensus.multipaxos;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import sentinel.config.NodeConfig;
import sentinel.protocol.MessageHandler;
import sentinel.transport.TcpClient;
import sentinel.transport.TcpServer;
import sentinel.transport.TransportException;

// Transporte MPX/1 sobre los sockets TCP del proyecto. Cada peer tiene una conexión para la fase 2
// (ACCEPT y aprendizaje) y otra para la fase 1 (PREPARE), así una no frena a la otra.
// Ninguna llamada se hace con el lock del nodo tomado.
final class MultiPaxosTransport implements AutoCloseable {
    private final MultiPaxosConfig cfg;
    private final Map<String, TcpClient> phase2 = new HashMap<>();
    private final Map<String, TcpClient> phase1 = new HashMap<>();
    private volatile Set<String> blocked = Set.of();
    private TcpServer server;
    final AtomicLong sent = new AtomicLong();
    final AtomicLong failed = new AtomicLong();
    final AtomicLong bytesSent = new AtomicLong();

    MultiPaxosTransport(MultiPaxosConfig cfg) {
        this.cfg = cfg;
        TcpClient.Options opts = new TcpClient.Options((int) cfg.connectTimeoutMs(), (int) cfg.rpcTimeoutMs(), 1, 0);
        for (MultiPaxosConfig.Peer p : cfg.others()) {
            phase2.put(p.id(), new TcpClient(p.host(), p.rpcPort(), opts));
            phase1.put(p.id(), new TcpClient(p.host(), p.rpcPort(), opts));
        }
    }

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

    String prepare(String peer, String body) {
        return call(phase1.get(peer), peer, body);
    }

    String accept(String peer, String body) {
        return call(phase2.get(peer), peer, body);
    }

    // Un solo intento: Paxos reintenta en la siguiente vuelta del emisor.
    private String call(TcpClient client, String peer, String body) {
        if (client == null || isBlocked(peer)) {
            failed.incrementAndGet();
            return null;
        }
        try {
            sent.incrementAndGet();
            bytesSent.addAndGet(body.length());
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
        phase1.values().forEach(TcpClient::close);
        phase2.values().forEach(TcpClient::close);
    }
}
