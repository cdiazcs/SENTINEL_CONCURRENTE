package sentinel.config;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import sentinel.protocol.v2.Grammar;

/**
 * Lector de la configuración de despliegue común (config/*.conf), con las mismas reglas que
 * nodes/python/config.py y nodes/go/config: {@code clave = valor}, '#' comenta, clave repetida o
 * desconocida es error. {@link Cluster#dump()} produce la forma canónica que se compara entre lenguajes.
 *
 * <pre>java -cp build/java sentinel.config.ClusterConfig dump config/cluster.example.conf</pre>
 */
public final class ClusterConfig {
    public static final List<String> ALGOS = List.of("none", "raft", "multipaxos", "pbft", "hashgraph");
    public static final List<String> LANGS = List.of("python", "java", "go");
    public static final Map<String, Long> TIMEOUT_DEFAULTS = Map.of("connect", 3000L, "read", 10000L,
            "request", 5000L, "heartbeat", 150L, "election_min", 600L, "election_max", 1200L);
    private static final List<String> NODE_FIELDS = List.of("host", "port", "lang", "data_dir");

    private ClusterConfig() {
    }

    /** Nodo del clúster. */
    public record Member(String id, String host, int port, String lang, String dataDir) {
        public String addr() {
            return host + ":" + port;
        }
    }

    /** Clúster validado. */
    public record Cluster(String name, String algo, List<Member> members, Map<String, Long> timeouts) {
        public Member member(String id) {
            for (Member m : members) {
                if (m.id().equals(id)) {
                    return m;
                }
            }
            throw new IllegalArgumentException("nodo no definido en el clúster: " + id);
        }

        public String dump() {
            List<String> lines = new ArrayList<>(List.of("cluster.name=" + name, "cluster.algo=" + algo));
            for (Member m : members) {
                lines.add("member=" + m.id() + " host=" + m.host() + " port=" + m.port() + " lang=" + m.lang()
                        + " data_dir=" + m.dataDir());
            }
            new TreeMap<>(timeouts).forEach((k, v) -> lines.add("timeout." + k + "_ms=" + v));
            return String.join("\n", lines);
        }
    }

    /** Configuración de una laptop: qué nodo ejecuta. */
    public record Local(String nodeId, String bindHost, Path clusterFile, Cluster cluster) {
        public Member node() {
            return cluster.member(nodeId);
        }

        public String effectiveHost() {
            return bindHost != null ? bindHost : node().host();
        }

        public String dump() {
            return "local.node_id=" + nodeId + "\nlocal.bind_host=" + effectiveHost() + "\nlocal.listen="
                    + effectiveHost() + ":" + node().port() + "\n" + cluster.dump();
        }
    }

    private static boolean validKey(String k) {
        if (k.isEmpty()) {
            return false;
        }
        for (int i = 0; i < k.length(); i++) {
            char c = k.charAt(i);
            if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-')) {
                return false;
            }
        }
        return true;
    }

    /** Pares clave/valor en el orden del archivo. */
    public static Map<String, String> parseLines(String text, String origin) {
        if (text.startsWith("﻿")) {
            text = text.substring(1);
        }
        Map<String, String> out = new LinkedHashMap<>();
        String[] lines = text.split("\n", -1);
        for (int n = 0; n < lines.length; n++) {
            String line = lines[n].strip();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            int eq = line.indexOf('=');
            if (eq <= 0) {
                throw new IllegalArgumentException(origin + ":" + (n + 1) + ": se esperaba 'clave = valor'");
            }
            String key = line.substring(0, eq).strip();
            String value = line.substring(eq + 1).strip();
            if (!validKey(key)) {
                throw new IllegalArgumentException(origin + ":" + (n + 1) + ": clave inválida: " + key);
            }
            if (value.isEmpty()) {
                throw new IllegalArgumentException(origin + ":" + (n + 1) + ": valor vacío para " + key);
            }
            if (out.put(key, value) != null) {
                throw new IllegalArgumentException(origin + ":" + (n + 1) + ": clave repetida: " + key);
            }
        }
        return out;
    }

    public static Cluster parseCluster(String text, String origin) {
        Map<String, String> kv = parseLines(text, origin);
        String name = kv.remove("cluster.name");
        String algo = kv.remove("cluster.algo");
        String membersRaw = kv.remove("cluster.members");
        if (name == null || algo == null || membersRaw == null) {
            throw new IllegalArgumentException(origin + ": faltan cluster.name, cluster.algo o cluster.members");
        }
        if (!Grammar.isId(name)) {
            throw new IllegalArgumentException(origin + ": cluster.name inválido: " + name);
        }
        if (!ALGOS.contains(algo)) {
            throw new IllegalArgumentException(origin + ": cluster.algo debe ser uno de " + String.join(", ", ALGOS));
        }
        List<String> ids = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (String s : membersRaw.split(",", -1)) {
            String id = s.strip();
            if (!Grammar.isId(id) || !seen.add(id)) {
                throw new IllegalArgumentException(origin + ": cluster.members debe ser una lista de ids distintos");
            }
            ids.add(id);
        }
        Map<String, Long> timeouts = new TreeMap<>(TIMEOUT_DEFAULTS);
        for (String t : TIMEOUT_DEFAULTS.keySet()) {
            String raw = kv.remove("timeout." + t + "_ms");
            if (raw != null) {
                long v = Grammar.parseUnsigned(raw, 1, 600_000);
                if (v < 0) {
                    throw new IllegalArgumentException(origin + ": timeout." + t + "_ms debe ser un entero 1..600000");
                }
                timeouts.put(t, v);
            }
        }
        if (timeouts.get("election_min") > timeouts.get("election_max")) {
            throw new IllegalArgumentException(origin + ": timeout.election_min_ms > timeout.election_max_ms");
        }
        List<Member> members = new ArrayList<>();
        Set<String> addrs = new HashSet<>();
        for (String id : ids) {
            Map<String, String> vals = new TreeMap<>();
            for (String f : NODE_FIELDS) {
                String v = kv.remove("node." + id + "." + f);
                if (v == null) {
                    throw new IllegalArgumentException(origin + ": falta node." + id + "." + f);
                }
                vals.put(f, v);
            }
            if (!LANGS.contains(vals.get("lang"))) {
                throw new IllegalArgumentException(origin + ": node." + id + ".lang debe ser uno de " + String.join(", ", LANGS));
            }
            long port = Grammar.parseUnsigned(vals.get("port"), 1, 65535);
            if (port < 0) {
                throw new IllegalArgumentException(origin + ": node." + id + ".port: puerto inválido: " + vals.get("port"));
            }
            if (!addrs.add(vals.get("host") + ":" + port)) {
                throw new IllegalArgumentException(origin + ": dirección repetida " + vals.get("host") + ":" + port);
            }
            members.add(new Member(id, vals.get("host"), (int) port, vals.get("lang"), vals.get("data_dir")));
        }
        if (!kv.isEmpty()) {
            throw new IllegalArgumentException(origin + ": claves desconocidas: " + String.join(", ", new TreeMap<>(kv).keySet()));
        }
        return new Cluster(name, algo, List.copyOf(members), Map.copyOf(timeouts));
    }

    public static Cluster loadCluster(Path path) throws IOException {
        return parseCluster(Files.readString(path, StandardCharsets.UTF_8), path.toString());
    }

    public static Local loadLocal(Path path) throws IOException {
        Map<String, String> kv = parseLines(Files.readString(path, StandardCharsets.UTF_8), path.toString());
        String nodeId = kv.remove("local.node_id");
        String clusterFile = kv.remove("local.cluster_file");
        String bind = kv.remove("local.bind_host");
        if (nodeId == null || clusterFile == null) {
            throw new IllegalArgumentException(path + ": faltan local.node_id o local.cluster_file");
        }
        if (!kv.isEmpty()) {
            throw new IllegalArgumentException(path + ": claves desconocidas: " + String.join(", ", new TreeMap<>(kv).keySet()));
        }
        Path resolved = Path.of(clusterFile);
        if (!resolved.isAbsolute()) {
            Path parent = path.toAbsolutePath().getParent();
            resolved = parent.resolve(clusterFile);
        }
        Cluster cluster = loadCluster(resolved);
        cluster.member(nodeId);
        return new Local(nodeId, bind, resolved, cluster);
    }

    public static void main(String[] args) {
        if (args.length != 2 || !(args[0].equals("dump") || args[0].equals("dump-local"))) {
            System.err.println("Uso: java -cp build/java sentinel.config.ClusterConfig dump|dump-local <archivo>");
            System.exit(2);
        }
        try {
            Path p = Path.of(args[1]);
            System.out.println(args[0].equals("dump") ? loadCluster(p).dump() : loadLocal(p).dump());
        } catch (IOException | IllegalArgumentException e) {
            System.err.println("ERROR " + e.getMessage());
            System.exit(1);
        }
    }
}
