package sentinel.testkit;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

// Fila común de benchmarks (benchmark/results-schema.csv); lo que no se mide queda como "no medida", nunca 0.
public final class BenchCsv {
    public static final List<String> COLUMNS = List.of("run_id", "timestamp_utc", "algorithm", "language", "os", "nodes", "f",
            "events", "clients", "committed", "pending", "errors", "seconds", "throughput_eps", "latency_mean_ms",
            "latency_p95_ms", "rpc_messages", "rpc_bytes", "storage_bytes", "leader_change_ms", "recovery_ms",
            "history_hash", "status");

    private BenchCsv() {
    }

    public static Map<String, Object> row(String algorithm, int nodes, int f, int events, int clients) {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("run_id", UUID.randomUUID().toString());
        r.put("timestamp_utc", Instant.now().toString());
        r.put("algorithm", algorithm);
        r.put("language", "java");
        r.put("os", System.getProperty("os.name").replace(',', ' '));
        r.put("nodes", nodes);
        r.put("f", f);
        r.put("events", events);
        r.put("clients", clients);
        return r;
    }

    // Agregamos la fila al CSV local (data/ no se versiona).
    public static void append(Map<String, Object> r) {
        Path p = Path.of(System.getProperty("bench.csv", "data/benchmarks/results.csv"));
        StringBuilder sb = new StringBuilder();
        for (String c : COLUMNS) {
            Object v = r.get(c);
            String s = v == null ? "no medida" : String.valueOf(v).replace(',', ';').replace('\n', ' ');
            sb.append(sb.isEmpty() ? "" : ",").append(s);
        }
        try {
            Files.createDirectories(p.toAbsolutePath().getParent());
            if (!Files.exists(p)) {
                Files.writeString(p, String.join(",", COLUMNS) + "\n", StandardCharsets.UTF_8);
            }
            Files.writeString(p, sb + "\n", StandardCharsets.UTF_8, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("no se pudo escribir " + p + ": " + e.getMessage());
        }
    }
}
