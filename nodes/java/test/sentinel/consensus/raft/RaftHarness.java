package sentinel.consensus.raft;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

import sentinel.config.ClusterConfig;
import sentinel.protocol.v2.Envelope;
import sentinel.storage.PersistenceHarness;
import sentinel.storage.StorageFaults;
import sentinel.testkit.Procs;
import sentinel.transport.TcpClient;
import sentinel.transport.TransportException;

// SOLO PRUEBAS. Arma clústeres Raft en localhost: dentro de la JVM (pruebas unitarias con TCP real)
// o como procesos Java independientes (pruebas distribuidas). Cada nodo tiene puertos y directorio propios.
final class RaftHarness {
    static final String HOST = "127.0.0.1";

    private RaftHarness() {
    }

    // Reserva n puertos de aplicación cuyo puerto RPC (+1000) también está libre.
    static int[] ports(int n) throws IOException {
        int[] out = new int[n];
        Set<Integer> used = new java.util.HashSet<>();
        for (int i = 0; i < n; i++) {
            while (true) {
                int p = ThreadLocalRandom.current().nextInt(20000, 40000);
                if (!used.contains(p) && free(p) && free(p + RaftConfig.RPC_OFFSET)) {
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

    // Escribe el archivo de clúster en el mismo formato común que leen Python, Java y Go.
    static Path writeConfig(Path dir, int[] ports, long heartbeat, long emin, long emax, long requestMs) throws IOException {
        StringBuilder sb = new StringBuilder("cluster.name = test\ncluster.algo = raft\ncluster.members = ");
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < ports.length; i++) {
            ids.add("r" + (i + 1));
        }
        sb.append(String.join(", ", ids)).append('\n');
        sb.append("timeout.connect_ms = 500\ntimeout.read_ms = 2000\ntimeout.request_ms = ").append(requestMs).append('\n');
        sb.append("timeout.heartbeat_ms = ").append(heartbeat).append("\ntimeout.election_min_ms = ").append(emin)
                .append("\ntimeout.election_max_ms = ").append(emax).append('\n');
        for (int i = 0; i < ports.length; i++) {
            String id = ids.get(i);
            sb.append("node.").append(id).append(".host = ").append(HOST).append('\n');
            sb.append("node.").append(id).append(".port = ").append(ports[i]).append('\n');
            sb.append("node.").append(id).append(".lang = java\n");
            sb.append("node.").append(id).append(".data_dir = ").append(dir.resolve(id).toAbsolutePath().toString().replace('\\', '/')).append('\n');
        }
        Path conf = dir.resolve("cluster.conf");
        Files.writeString(conf, sb.toString(), StandardCharsets.UTF_8);
        return conf;
    }

    static RaftConfig config(Path conf, String id) throws IOException {
        return RaftConfig.from(ClusterConfig.loadCluster(conf), id);
    }

    // Espera activa con límite.
    static boolean waitFor(java.util.function.BooleanSupplier cond, long timeoutMs) throws InterruptedException {
        long end = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < end) {
            if (cond.getAsBoolean()) {
                return true;
            }
            Thread.sleep(20);
        }
        return cond.getAsBoolean();
    }

    // ------------------------------------------------------------------ clúster dentro de la JVM

    // Nodos RaftNode reales comunicándose por TCP en localhost, dentro de este mismo proceso.
    static final class JvmCluster implements AutoCloseable {
        final Path dir;
        final Path conf;
        final int[] ports;
        final RaftNode[] nodes;
        final Map<Integer, StorageFaults> faults = new HashMap<>();

        JvmCluster(String name, int n, long hb, long emin, long emax) throws IOException {
            dir = PersistenceHarness.freshDir(name);
            ports = ports(n);
            conf = writeConfig(dir, ports, hb, emin, emax, 1500);
            nodes = new RaftNode[n];
        }

        void start(int i) throws Exception {
            RaftConfig cfg = config(conf, "r" + (i + 1));
            nodes[i] = RaftNode.open(cfg, Path.of(cfg.self().dataDir()), faults.getOrDefault(i, StorageFaults.NONE), true);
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

        // Índice del líder con mayor término entre los nodos vivos, o -1.
        int leader() {
            int best = -1;
            long term = -1;
            for (int i = 0; i < nodes.length; i++) {
                if (nodes[i] != null) {
                    RaftStatus s = nodes[i].status();
                    if (s.role() == RaftRole.LEADER && s.term() > term) {
                        term = s.term();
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

        // Bloqueo simétrico entre dos nodos (inyección de fallos del laboratorio).
        void cut(int a, int b) {
            addBlock(a, "r" + (b + 1));
            addBlock(b, "r" + (a + 1));
        }

        void healAll() {
            for (RaftNode n : nodes) {
                if (n != null) {
                    n.block(Set.of());
                }
            }
        }

        private void addBlock(int i, String peer) {
            Set<String> s = new java.util.HashSet<>(blocked.getOrDefault(i, Set.of()));
            s.add(peer);
            blocked.put(i, s);
            nodes[i].block(s);
        }

        private final Map<Integer, Set<String>> blocked = new HashMap<>();

        @Override
        public void close() {
            for (int i = 0; i < nodes.length; i++) {
                stop(i);
            }
        }
    }

    // ------------------------------------------------------------------ clúster de procesos

    // Procesos Java independientes (RaftMain) con puertos, directorios y logs propios.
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
            return "r" + (i + 1);
        }

        String logName(int i) {
            return name + "-" + id(i) + "-" + starts[i];
        }

        Process spawn(int i) throws IOException {
            starts[i]++;
            procs[i] = Procs.spawn(logName(i), List.of(sentinel.interop.InteropTest.java(), "-cp", "build/java",
                    "sentinel.consensus.raft.RaftMain", "--config", conf.toString(), "--id", id(i), "--lab-faults"));
            return procs[i];
        }

        // Arranca el nodo i y espera su línea "listo" (o falla con el log si el proceso termina).
        void start(int i) throws Exception {
            Process p = spawn(i);
            long end = System.nanoTime() + 20_000_000_000L;
            while (System.nanoTime() < end) {
                if (Procs.readLog(logName(i)).contains("RAFT " + id(i) + " listo")) {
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
                while (!Procs.readLog(logName(i)).contains("RAFT " + id(i) + " listo")) {
                    if (!procs[i].isAlive() || System.nanoTime() > end) {
                        throw new AssertionError(id(i) + " no arrancó: " + Procs.readLog(logName(i)));
                    }
                    Thread.sleep(50);
                }
            }
        }

        // Terminación abrupta del proceso (TerminateProcess en Windows, SIGKILL en Linux).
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

        // Espera un líder reconocido por una mayoría de los nodos vivos; devuelve su índice.
        int waitLeader(long ms) throws InterruptedException {
            int[] found = {-1};
            waitFor(() -> {
                found[0] = agreedLeader();
                return found[0] >= 0;
            }, ms);
            return found[0];
        }

        int agreedLeader() {
            Map<String, Integer> votes = new HashMap<>();
            String leaderAt = null;
            for (int i = 0; i < procs.length; i++) {
                if (!alive(i)) {
                    continue;
                }
                Envelope s = status(i);
                if (s != null && s.get("leader") != null) {
                    String key = s.get("leader") + "@" + s.get("term");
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

        // Partición del laboratorio: el nodo i deja de hablar con los peers indicados.
        void block(int i, String... peers) throws TransportException {
            try (TcpClient c = new TcpClient(HOST, ports[i] + RaftConfig.RPC_OFFSET, new TcpClient.Options(500, 2000, 1, 0))) {
                String r = c.request(RaftRpcCodec.lab(Set.of(peers)));
                if (!r.equals(RaftRpcCodec.ok())) {
                    throw new AssertionError("LAB rechazado: " + r);
                }
            }
        }

        // Aísla el nodo i del resto (en ambos sentidos).
        void isolate(int i) throws TransportException {
            List<String> others = new ArrayList<>();
            for (int j = 0; j < procs.length; j++) {
                if (j != i) {
                    others.add(id(j));
                    if (alive(j)) {
                        block(j, id(i));
                    }
                }
            }
            block(i, others.toArray(String[]::new));
        }

        void healAll() throws TransportException {
            for (int i = 0; i < procs.length; i++) {
                if (alive(i)) {
                    block(i);
                }
            }
        }

        long commit(int i) {
            Envelope s = status(i);
            return s == null ? -1 : Long.parseLong(s.get("x_commit"));
        }

        String hash(int i) {
            Envelope s = status(i);
            return s == null ? null : s.get("x_hash");
        }

        // Todos los nodos vivos con el mismo commit y el mismo hash de estado.
        boolean converged() {
            Set<String> seen = new java.util.HashSet<>();
            for (int i = 0; i < procs.length; i++) {
                if (alive(i)) {
                    Envelope s = status(i);
                    if (s == null) {
                        return false;
                    }
                    seen.add(s.get("x_commit") + "/" + s.get("x_applied") + "/" + s.get("x_hash"));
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
