package sentinel.consensus.multipaxos;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

import sentinel.config.ClusterConfig;
import sentinel.consensus.raft.RaftClient;
import sentinel.event.SyntheticEvent;
import sentinel.protocol.v2.Envelope;
import sentinel.storage.PersistenceHarness;
import sentinel.storage.StorageFaults;
import sentinel.testkit.Procs;
import sentinel.transport.TcpClient;
import sentinel.transport.TransportException;

// SOLO PRUEBAS. Clústeres Multi-Paxos en localhost: dentro de la JVM (TCP real) o como procesos
// Java independientes (MultiPaxosMain), cada nodo con puertos y directorio propios.
final class MultiPaxosHarness {
    static final String HOST = "127.0.0.1";

    private MultiPaxosHarness() {
    }

    static int[] ports(int n) {
        int[] out = new int[n];
        Set<Integer> used = new HashSet<>();
        for (int i = 0; i < n; i++) {
            while (true) {
                int p = ThreadLocalRandom.current().nextInt(20000, 40000);
                if (!used.contains(p) && free(p) && free(p + MultiPaxosConfig.RPC_OFFSET)) {
                    used.add(p);
                    out[i] = p;
                    break;
                }
            }
        }
        return out;
    }

    private static boolean free(int port) {
        try (ServerSocket s = new ServerSocket()) {
            s.setReuseAddress(false);
            s.bind(new java.net.InetSocketAddress(HOST, port));
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    static Path writeConfig(Path dir, int[] ports, long hb, long emin, long emax, long requestMs) throws IOException {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < ports.length; i++) {
            ids.add("p" + (i + 1));
        }
        StringBuilder sb = new StringBuilder("cluster.name = mptest\ncluster.algo = multipaxos\ncluster.members = ");
        sb.append(String.join(", ", ids)).append('\n');
        sb.append("timeout.connect_ms = 500\ntimeout.read_ms = 2000\ntimeout.request_ms = ").append(requestMs).append('\n');
        sb.append("timeout.heartbeat_ms = ").append(hb).append("\ntimeout.election_min_ms = ").append(emin)
                .append("\ntimeout.election_max_ms = ").append(emax).append('\n');
        for (int i = 0; i < ports.length; i++) {
            String id = ids.get(i);
            sb.append("node.").append(id).append(".host = ").append(HOST).append('\n');
            sb.append("node.").append(id).append(".port = ").append(ports[i]).append('\n');
            sb.append("node.").append(id).append(".lang = java\n");
            sb.append("node.").append(id).append(".data_dir = ")
                    .append(dir.resolve(id).toAbsolutePath().toString().replace('\\', '/')).append('\n');
        }
        Path conf = dir.resolve("cluster.conf");
        Files.writeString(conf, sb.toString(), StandardCharsets.UTF_8);
        return conf;
    }

    static MultiPaxosConfig config(Path conf, String id) throws IOException {
        return MultiPaxosConfig.from(ClusterConfig.loadCluster(conf), id);
    }

    static boolean waitFor(java.util.function.BooleanSupplier cond, long ms) throws InterruptedException {
        long end = System.nanoTime() + ms * 1_000_000L;
        while (System.nanoTime() < end) {
            if (cond.getAsBoolean()) {
                return true;
            }
            Thread.sleep(20);
        }
        return cond.getAsBoolean();
    }

    // Fuerza la fase 1 en el nodo hasta que se cumpla la condición (un rechazo por un ballot mayor no se reintenta solo).
    static boolean elect(MultiPaxosNode n, java.util.function.BooleanSupplier cond, long ms) throws InterruptedException {
        long end = System.nanoTime() + ms * 1_000_000L;
        while (System.nanoTime() < end) {
            if (cond.getAsBoolean()) {
                return true;
            }
            if (n.status().role() != MultiPaxosNode.Role.LEADER) {
                n.forceElection();
            }
            Thread.sleep(150);
        }
        return cond.getAsBoolean();
    }

    static SyntheticEvent ev(String eid) {
        return SyntheticEvent.of(eid, "sim-mpx", 1_700_000_000_000L, "synthetic.detection", Map.of("zone", "lab-2"));
    }

    // ------------------------------------------------------------------ dentro de la JVM

    static final class JvmCluster implements AutoCloseable {
        final Path dir;
        final Path conf;
        final int[] ports;
        final MultiPaxosNode[] nodes;

        JvmCluster(String name, int n, long hb, long emin, long emax) throws IOException {
            dir = PersistenceHarness.freshDir(name);
            ports = ports(n);
            conf = writeConfig(dir, ports, hb, emin, emax, 1500);
            nodes = new MultiPaxosNode[n];
        }

        MultiPaxosConfig cfg(int i) throws IOException {
            return config(conf, "p" + (i + 1));
        }

        void start(int i) throws Exception {
            MultiPaxosConfig cfg = cfg(i);
            nodes[i] = MultiPaxosNode.open(cfg, Path.of(cfg.self().dataDir()), StorageFaults.NONE, true);
            // Dentro de la JVM una caída simulada nunca termina el proceso de pruebas.
            nodes[i].setCrashHook((point, detail) -> {
                throw new IllegalStateException("punto de caída no permitido en la JVM: " + point);
            });
            nodes[i].start(HOST);
        }

        void startAll() throws Exception {
            for (int i = 0; i < nodes.length; i++) {
                start(i);
            }
        }

        void stop(int i) {
            if (nodes[i] != null) {
                nodes[i].close();
                nodes[i] = null;
            }
        }

        int leader() {
            int best = -1;
            Ballot top = Ballot.ZERO;
            for (int i = 0; i < nodes.length; i++) {
                if (nodes[i] != null) {
                    MultiPaxosNode.Status s = nodes[i].status();
                    if (s.role() == MultiPaxosNode.Role.LEADER && s.ballot().atLeast(top)) {
                        top = s.ballot();
                        best = i;
                    }
                }
            }
            return best;
        }

        int waitLeader(long ms) throws InterruptedException {
            waitFor(() -> leader() >= 0, ms);
            return leader();
        }

        void cut(int a, int b) {
            addBlock(a, "p" + (b + 1));
            addBlock(b, "p" + (a + 1));
        }

        private final Map<Integer, Set<String>> blocked = new HashMap<>();

        private void addBlock(int i, String peer) {
            Set<String> s = new HashSet<>(blocked.getOrDefault(i, Set.of()));
            s.add(peer);
            blocked.put(i, s);
            nodes[i].block(s);
        }

        void healAll() {
            blocked.clear();
            for (MultiPaxosNode n : nodes) {
                if (n != null) {
                    n.block(Set.of());
                }
            }
        }

        @Override
        public void close() {
            for (int i = 0; i < nodes.length; i++) {
                stop(i);
            }
        }
    }

    // ------------------------------------------------------------------ procesos independientes

    static final class ProcCluster implements AutoCloseable {
        final String name;
        final Path dir;
        final Path conf;
        final int[] ports;
        final Process[] procs;
        final int[] starts;
        final List<String> addrs = new ArrayList<>();

        ProcCluster(String name, int n) throws IOException {
            this(name, n, 100, 500, 1000, 1500);
        }

        ProcCluster(String name, int n, long hb, long emin, long emax, long requestMs) throws IOException {
            this.name = name;
            dir = PersistenceHarness.freshDir(name);
            ports = ports(n);
            conf = writeConfig(dir, ports, hb, emin, emax, requestMs);
            procs = new Process[n];
            starts = new int[n];
            for (int p : ports) {
                addrs.add(HOST + ":" + p);
            }
        }

        String id(int i) {
            return "p" + (i + 1);
        }

        String logName(int i) {
            return name + "-" + id(i) + "-" + starts[i];
        }

        Process spawn(int i) throws IOException {
            starts[i]++;
            procs[i] = Procs.spawn(logName(i), List.of(sentinel.interop.InteropTest.java(), "-cp", "build/java",
                    "sentinel.consensus.multipaxos.MultiPaxosMain", "--config", conf.toString(), "--id", id(i), "--lab-faults"));
            return procs[i];
        }

        void start(int i) throws Exception {
            Process p = spawn(i);
            long end = System.nanoTime() + 20_000_000_000L;
            while (System.nanoTime() < end) {
                if (Procs.readLog(logName(i)).contains("MULTIPAXOS " + id(i) + " listo")) {
                    return;
                }
                if (!p.isAlive()) {
                    throw new AssertionError(id(i) + " terminó con código " + p.exitValue() + ": " + Procs.readLog(logName(i)));
                }
                Thread.sleep(50);
            }
            throw new AssertionError(id(i) + " no arrancó: " + Procs.readLog(logName(i)));
        }

        void startAll() throws Exception {
            for (int i = 0; i < procs.length; i++) {
                spawn(i);
            }
            for (int i = 0; i < procs.length; i++) {
                long end = System.nanoTime() + 20_000_000_000L;
                while (!Procs.readLog(logName(i)).contains("MULTIPAXOS " + id(i) + " listo")) {
                    if (!procs[i].isAlive() || System.nanoTime() > end) {
                        throw new AssertionError(id(i) + " no arrancó: " + Procs.readLog(logName(i)));
                    }
                    Thread.sleep(50);
                }
            }
        }

        void kill(int i) {
            Procs.kill(procs[i]);
            procs[i] = null;
        }

        boolean alive(int i) {
            return procs[i] != null && procs[i].isAlive();
        }

        RaftClient client(String sid) {
            return new RaftClient(addrs, sid, new TcpClient.Options(500, 3000, 1, 0));
        }

        Envelope status(int i) {
            try (RaftClient c = client("probe")) {
                return c.status(addrs.get(i));
            }
        }

        // Líder reconocido por una mayoría de la membresía (mismo líder y mismo ballot).
        int agreedLeader() {
            Map<String, Integer> votes = new HashMap<>();
            String leaderAt = null;
            for (int i = 0; i < procs.length; i++) {
                if (!alive(i)) {
                    continue;
                }
                Envelope s = status(i);
                if (s != null && s.get("leader") != null) {
                    String key = s.get("leader") + "@" + s.get("x_ballot");
                    votes.merge(key, 1, Integer::sum);
                    if ("leader".equals(s.get("role"))) {
                        leaderAt = key;
                    }
                }
            }
            if (leaderAt != null && votes.getOrDefault(leaderAt, 0) >= procs.length / 2 + 1) {
                return Integer.parseInt(leaderAt.substring(1, leaderAt.indexOf('@'))) - 1;
            }
            return -1;
        }

        int waitLeader(long ms) throws InterruptedException {
            int[] found = {-1};
            waitFor(() -> {
                found[0] = agreedLeader();
                return found[0] >= 0;
            }, ms);
            return found[0];
        }

        // Laboratorio: bloqueos de red y punto de caída del nodo i.
        void lab(int i, String crash, String... peers) throws TransportException {
            try (TcpClient c = new TcpClient(HOST, ports[i] + MultiPaxosConfig.RPC_OFFSET, new TcpClient.Options(500, 2000, 1, 0))) {
                String r = c.request(MultiPaxosRpcCodec.lab(Set.of(peers), crash));
                if (!r.equals(MultiPaxosRpcCodec.ok())) {
                    throw new AssertionError("LAB rechazado: " + r);
                }
            }
        }

        void isolate(int i) throws TransportException {
            List<String> others = new ArrayList<>();
            for (int j = 0; j < procs.length; j++) {
                if (j != i) {
                    others.add(id(j));
                    if (alive(j)) {
                        lab(j, "-", id(i));
                    }
                }
            }
            lab(i, "-", others.toArray(String[]::new));
        }

        void healAll() throws TransportException {
            for (int i = 0; i < procs.length; i++) {
                if (alive(i)) {
                    lab(i, "-");
                }
            }
        }

        String field(int i, String k) {
            Envelope s = status(i);
            return s == null ? null : s.get(k);
        }

        boolean converged() {
            Set<String> seen = new HashSet<>();
            for (int i = 0; i < procs.length; i++) {
                if (alive(i)) {
                    Envelope s = status(i);
                    if (s == null) {
                        return false;
                    }
                    seen.add(s.get("x_commit") + "/" + s.get("x_applied") + "/" + s.get("x_hash") + "/" + s.get("x_history"));
                }
            }
            return seen.size() == 1;
        }

        String allLogs() {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < procs.length; i++) {
                for (int k = 1; k <= starts[i]; k++) {
                    sb.append(Procs.readLog(name + "-" + id(i) + "-" + k)).append('\n');
                }
            }
            return sb.toString();
        }

        @Override
        public void close() {
            for (int i = 0; i < procs.length; i++) {
                if (procs[i] != null) {
                    kill(i);
                }
            }
        }
    }
}
