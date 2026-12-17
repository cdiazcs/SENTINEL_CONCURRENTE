package sentinel.consensus.raft;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import sentinel.config.ClusterConfig;
import sentinel.event.SyntheticEvent;
import sentinel.protocol.v2.Envelope;
import sentinel.protocol.v2.ProtocolCodec;
import sentinel.transport.TcpClient;

// Cliente de línea de comandos para un clúster Raft (usa solo el protocolo v0.2).
//   java -cp build/java sentinel.consensus.raft.RaftCli --config config/cluster-raft3.example.conf status
//   ... submit --count 5 | events [--node r2] | load --events 1000 --clients 8
// Códigos de salida: 0 bien, 1 algún error o evento sin confirmar, 2 uso incorrecto.
public final class RaftCli {
    private RaftCli() {
    }

    static String usage() {
        return """
                Uso: java -cp build/java sentinel.consensus.raft.RaftCli (--config <cluster.conf> | --nodes h:p,h:p,...) <comando>
                Comandos: status | leader | submit [--count n] | events [--node id] | load --events n --clients c [--timeout-s s]
                """;
    }

    public static void main(String[] args) {
        try {
            System.exit(run(args));
        } catch (IllegalArgumentException | IOException e) {
            System.err.println("Error: " + e.getMessage());
            System.err.print(usage());
            System.exit(2);
        }
    }

    public static int run(String[] args) throws IOException {
        List<String> addrs = new ArrayList<>();
        Map<String, String> byId = new java.util.LinkedHashMap<>();
        String command = null;
        int count = 1;
        int events = 1000;
        int clients = 8;
        long timeoutS = 600;
        String node = null;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--config" -> {
                    ClusterConfig.Cluster c = ClusterConfig.loadCluster(Path.of(arg(args, ++i)));
                    for (ClusterConfig.Member m : c.members()) {
                        addrs.add(m.addr());
                        byId.put(m.id(), m.addr());
                    }
                }
                case "--nodes" -> addrs.addAll(Arrays.asList(arg(args, ++i).split(",")));
                case "--count" -> count = Integer.parseInt(arg(args, ++i));
                case "--events" -> events = Integer.parseInt(arg(args, ++i));
                case "--clients" -> clients = Integer.parseInt(arg(args, ++i));
                case "--timeout-s" -> timeoutS = Long.parseLong(arg(args, ++i));
                case "--node" -> node = arg(args, ++i);
                default -> {
                    if (command != null || args[i].startsWith("--")) {
                        throw new IllegalArgumentException("argumento inesperado: " + args[i]);
                    }
                    command = args[i];
                }
            }
        }
        if (addrs.isEmpty() || command == null) {
            throw new IllegalArgumentException("indique el clúster y un comando");
        }
        TcpClient.Options opts = new TcpClient.Options(1000, 5000, 2, 50);
        try (RaftClient client = new RaftClient(addrs, "raft-cli", opts)) {
            switch (command) {
                case "status" -> {
                    for (String a : addrs) {
                        Envelope s = client.status(a);
                        System.out.println(a + " " + (s == null ? "SIN RESPUESTA" : encode(s)));
                    }
                    return 0;
                }
                case "leader" -> {
                    String l = client.findLeader();
                    System.out.println(l == null ? "SIN LIDER" : "LIDER " + l);
                    return l == null ? 1 : 0;
                }
                case "submit" -> {
                    int bad = 0;
                    String run = UUID.randomUUID().toString().substring(0, 8);
                    for (int i = 0; i < count; i++) {
                        RaftClient.SubmitOutcome o = client.submit(event(run, i), 20, 200);
                        System.out.println((o.reply() == null ? "SIN RESPUESTA " + o.error() : encode(o.reply()))
                                + " intentos=" + o.attempts() + " redirecciones=" + o.redirects());
                        bad += o.committed() ? 0 : 1;
                    }
                    return bad == 0 ? 0 : 1;
                }
                case "events" -> {
                    String target = node == null ? addrs.get(0) : byId.getOrDefault(node, node);
                    try {
                        List<SyntheticEvent> evs = client.allEvents(target);
                        for (SyntheticEvent e : evs) {
                            System.out.println(e.canonical());
                        }
                        System.out.println("total=" + evs.size() + " nodo=" + target);
                        return 0;
                    } catch (Exception e) {
                        System.out.println("FALLO " + e.getMessage());
                        return 1;
                    }
                }
                case "load" -> {
                    return load(addrs, opts, events, clients, timeoutS);
                }
                default -> throw new IllegalArgumentException("comando desconocido: " + command);
            }
        }
    }

    // Resultado de una carga concurrente.
    // run identifica la corrida: los eid son ev-<run>-<i>.
    public record LoadResult(int sent, int committed, int pending, int errors, double seconds, double throughput,
                             double avgMs, double p95Ms, boolean timedOut, String run) {
    }

    // Carga concurrente: cada cliente usa su propia conexión y envía eventos sintéticos distintos.
    public static LoadResult runLoad(List<String> addrs, TcpClient.Options opts, int events, int clients, long timeoutS) {
        String run = UUID.randomUUID().toString().substring(0, 8);
        AtomicInteger next = new AtomicInteger();
        AtomicInteger committed = new AtomicInteger();
        AtomicInteger pending = new AtomicInteger();
        AtomicInteger errors = new AtomicInteger();
        long[] lat = new long[events];
        long deadline = System.nanoTime() + timeoutS * 1_000_000_000L;
        ExecutorService pool = Executors.newFixedThreadPool(clients);
        long start = System.nanoTime();
        List<Future<?>> fs = new ArrayList<>();
        for (int c = 0; c < clients; c++) {
            final int cid = c;
            fs.add(pool.submit(() -> {
                try (RaftClient rc = new RaftClient(addrs, "load-" + cid, opts)) {
                    rc.findLeader();
                    int i;
                    while ((i = next.getAndIncrement()) < events && System.nanoTime() < deadline) {
                        long t0 = System.nanoTime();
                        RaftClient.SubmitOutcome o = rc.submit(event(run, i), 30, 100);
                        lat[i] = System.nanoTime() - t0;
                        if (o.committed()) {
                            committed.incrementAndGet();
                        } else if (o.reply() != null && o.reply().type() == sentinel.protocol.v2.MessageType.ACK_PENDING) {
                            pending.incrementAndGet();
                        } else {
                            errors.incrementAndGet();
                        }
                    }
                }
            }));
        }
        pool.shutdown();
        try {
            pool.awaitTermination(timeoutS + 30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        pool.shutdownNow();
        double secs = (System.nanoTime() - start) / 1e9;
        int sent = Math.min(next.get(), events);
        long[] done = Arrays.stream(lat, 0, sent).filter(x -> x > 0).sorted().toArray();
        double avg = done.length == 0 ? 0 : Arrays.stream(done).average().orElse(0) / 1e6;
        double p95 = done.length == 0 ? 0 : done[Math.min(done.length - 1, (int) Math.ceil(done.length * 0.95) - 1)] / 1e6;
        return new LoadResult(sent, committed.get(), pending.get(), errors.get(), secs, committed.get() / secs, avg, p95,
                sent < events || System.nanoTime() >= deadline, run);
    }

    private static int load(List<String> addrs, TcpClient.Options opts, int events, int clients, long timeoutS) {
        LoadResult r = runLoad(addrs, opts, events, clients, timeoutS);
        System.out.printf(Locale.ROOT, "enviados=%d confirmados=%d pendientes=%d errores=%d segundos=%.2f eventos/s=%.1f"
                        + " latencia_media_ms=%.2f latencia_p95_ms=%.2f corte_por_tiempo=%s%n", r.sent(), r.committed(),
                r.pending(), r.errors(), r.seconds(), r.throughput(), r.avgMs(), r.p95Ms(), r.timedOut());
        Set<String> hashes = new HashSet<>();
        try (RaftClient rc = new RaftClient(addrs, "load-check", opts)) {
            // Damos hasta 5 s para que los seguidores apliquen lo confirmado antes de comparar hashes.
            long until = System.nanoTime() + 5_000_000_000L;
            List<String> lines = new ArrayList<>();
            do {
                hashes.clear();
                lines.clear();
                for (String a : addrs) {
                    Envelope s = rc.status(a);
                    lines.add(a + " " + (s == null ? "SIN RESPUESTA" : "role=" + s.get("role") + " term=" + s.get("term")
                            + " commit=" + s.get("x_commit") + " eventos=" + s.get("x_events") + " hash=" + s.get("x_hash")));
                    hashes.add(s == null ? "sin-respuesta" : s.get("x_hash"));
                }
                if (hashes.size() == 1) {
                    break;
                }
                try {
                    Thread.sleep(200);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            } while (System.nanoTime() < until);
            lines.forEach(System.out::println);
            System.out.println("hashes_distintos=" + hashes.size());
        }
        return r.committed() == events && hashes.size() == 1 ? 0 : 1;
    }

    // Evento 100 % sintético y determinista por (run, i): sin biometría ni datos personales.
    public static SyntheticEvent event(String run, int i) {
        return SyntheticEvent.of("ev-" + run + "-" + i, "sim-raft", 1_700_000_000_000L + i, "synthetic.detection",
                Map.of("seq", Integer.toString(i), "zone", "lab-" + (i % 3)));
    }

    private static String encode(Envelope e) {
        try {
            return ProtocolCodec.encode(e);
        } catch (Exception ex) {
            return e.toString();
        }
    }

    private static String arg(String[] args, int i) {
        if (i >= args.length) {
            throw new IllegalArgumentException("falta el valor de " + args[i - 1]);
        }
        return args[i];
    }
}
