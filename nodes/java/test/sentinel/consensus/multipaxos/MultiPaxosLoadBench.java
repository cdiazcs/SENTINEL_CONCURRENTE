package sentinel.consensus.multipaxos;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import sentinel.consensus.multipaxos.MultiPaxosHarness.ProcCluster;
import sentinel.consensus.raft.RaftCli;
import sentinel.protocol.v2.Envelope;
import sentinel.protocol.v2.MessageType;
import sentinel.protocol.v2.V2Client;
import sentinel.transport.TcpClient;

// Carga inicial de Multi-Paxos con 3 procesos reales en localhost (no es el benchmark comparativo final).
//   java -cp "build/java;build/java-test" sentinel.consensus.multipaxos.MultiPaxosLoadBench 1000x1 10000x1
// Cada corrida: clúster nuevo, carga concurrente, verificación exacta de eventos y orden, caída del líder
// y recuperación de un seguidor. Cualquier verificación fallida produce una fila FALLO y código de salida 1.
public final class MultiPaxosLoadBench {
    private MultiPaxosLoadBench() {
    }

    static final class BenchFailure extends Exception {
        BenchFailure(String msg) {
            super(msg);
        }
    }

    public static void main(String[] args) throws Exception {
        int clients = Integer.parseInt(System.getProperty("clients", "8"));
        System.out.println("| eventos | corrida | clientes | enviados | confirmados | pendientes | errores | segundos | eventos/s"
                + " | latencia media ms | p95 ms | mensajes RPC | bytes RPC | almacenamiento bytes | decididos p1/p2/p3 | hash | cambio de líder ms | recuperación ms | resultado |");
        System.out.println("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|");
        int failed = 0;
        for (String spec : args.length == 0 ? new String[] {"1000x1"} : args) {
            String[] p = spec.split("x");
            int events = Integer.parseInt(p[0]);
            int runs = p.length > 1 ? Integer.parseInt(p[1]) : 1;
            for (int run = 1; run <= runs; run++) {
                try {
                    runOnce(events, run, clients);
                } catch (BenchFailure e) {
                    failed++;
                    System.out.printf(Locale.ROOT, "| %d | %d | %d | FALLO: %s |%n", events, run, clients, e.getMessage());
                    java.util.Map<String, Object> row = sentinel.testkit.BenchCsv.row("multipaxos", 3, 1, events, clients);
                    row.put("status", "FALLO: " + e.getMessage());
                    sentinel.testkit.BenchCsv.append(row);
                }
            }
        }
        System.out.println(failed == 0 ? "RESULTADO: todas las corridas verificadas" : "RESULTADO: " + failed + " corrida(s) con FALLO");
        System.exit(failed == 0 ? 0 : 1);
    }

    static void require(boolean ok, String msg) throws BenchFailure {
        if (!ok) {
            throw new BenchFailure(msg);
        }
    }

    static long metric(ProcCluster c, int i, String k) throws Exception {
        try (V2Client v = new V2Client(TcpClient.forTarget(c.addrs.get(i), new TcpClient.Options(1000, 5000, 1, 0)), "bench")) {
            Envelope m = v.call(Envelope.of(MessageType.GET_METRICS, "r-" + k, "bench"));
            return Long.parseLong(m.get("x_" + k));
        }
    }

    // Exactamente los eventos esperados, sin duplicados y en el mismo orden en todas las réplicas.
    static void checkEvents(ProcCluster c, List<String> expected) throws Exception {
        List<String> first = null;
        for (int i = 0; i < 3; i++) {
            List<String> ids = MultiPaxosTest.eids(c, i);
            require(new HashSet<>(ids).size() == ids.size(), "eventos duplicados en " + c.id(i));
            require(ids.size() == expected.size(), c.id(i) + " tiene " + ids.size() + " eventos, se esperaban " + expected.size());
            require(new HashSet<>(ids).equals(new HashSet<>(expected)), c.id(i) + " no tiene exactamente los eventos enviados");
            if (first == null) {
                first = ids;
            } else {
                require(first.equals(ids), "orden distinto en " + c.id(i));
            }
        }
    }

    static void runOnce(int events, int run, int clients) throws Exception {
        try (ProcCluster c = new ProcCluster("mpbench-" + events + "-" + run, 3, 100, 500, 1000, 5000)) {
            c.startAll();
            require(c.waitLeader(15_000) >= 0, "no se eligió líder en 15 s");
            TcpClient.Options opts = new TcpClient.Options(1000, 10_000, 1, 0);
            RaftCli.LoadResult r = RaftCli.runLoad(c.addrs, opts, events, clients, 600);
            require(!r.timedOut(), "se superó el límite de 600 s (enviados " + r.sent() + ")");
            require(r.sent() == events && r.committed() == events && r.pending() == 0 && r.errors() == 0,
                    "carga incompleta: enviados=" + r.sent() + " confirmados=" + r.committed() + " pendientes=" + r.pending()
                            + " errores=" + r.errors());
            require(MultiPaxosHarness.waitFor(c::converged, 30_000), "los nodos no convergieron en 30 s");
            List<String> expected = new ArrayList<>();
            for (int i = 0; i < events; i++) {
                expected.add(RaftCli.event(r.run(), i).eventId());
            }
            checkEvents(c, expected);
            long msgs = 0;
            long bytes = 0;
            long storageBytes = 0;
            StringBuilder decided = new StringBuilder();
            Set<String> hashes = new HashSet<>();
            for (int i = 0; i < 3; i++) {
                msgs += metric(c, i, "rpc_sent");
                bytes += metric(c, i, "bytes_sent");
                storageBytes += metric(c, i, "wal_bytes") + metric(c, i, "journal_bytes");
                decided.append(i == 0 ? "" : "/").append(c.field(i, "x_decided"));
                hashes.add(c.field(i, "x_hash"));
            }
            require(hashes.size() == 1, "hash distinto entre réplicas");

            int l = c.agreedLeader();
            require(l >= 0, "sin líder acordado antes de la caída");
            long t0 = System.nanoTime();
            c.kill(l);
            int l2 = c.waitLeader(15_000);
            long changeMs = (System.nanoTime() - t0) / 1_000_000;
            require(l2 >= 0 && l2 != l, "no hubo un líder nuevo en 15 s");
            c.start(l);
            require(MultiPaxosHarness.waitFor(c::converged, 15_000), "el líder anterior no se reincorporó");

            int leaderNow = c.waitLeader(10_000);
            require(leaderNow >= 0, "sin líder antes de la recuperación");
            int f = leaderNow == 0 ? 1 : 0;
            int other = 3 - leaderNow - f;
            c.kill(f);
            RaftCli.LoadResult r2 = RaftCli.runLoad(List.of(c.addrs.get(leaderNow), c.addrs.get(other)), opts, 200, 4, 120);
            require(r2.committed() == 200 && r2.errors() == 0 && r2.pending() == 0, "con 2 de 3 no se confirmaron los 200 eventos");
            long t1 = System.nanoTime();
            c.start(f);
            boolean ok = MultiPaxosHarness.waitFor(c::converged, 60_000);
            long recoveryMs = (System.nanoTime() - t1) / 1_000_000;
            require(ok, "el seguidor no se recuperó en 60 s");
            for (int i = 0; i < 200; i++) {
                expected.add(RaftCli.event(r2.run(), i).eventId());
            }
            checkEvents(c, expected);
            require("ok".equals(c.field(f, "x_health")), "el seguidor recuperado no está operativo");
            System.out.printf(Locale.ROOT, "| %d | %d | %d | %d | %d | %d | %d | %.2f | %.1f | %.2f | %.2f | %d | %d | %d | %s | %s | %d | %d | OK |%n",
                    events, run, clients, r.sent(), r.committed(), r.pending(), r.errors(), r.seconds(), r.throughput(),
                    r.avgMs(), r.p95Ms(), msgs, bytes, storageBytes, decided, hashes.iterator().next().substring(0, 16),
                    changeMs, recoveryMs);
            java.util.Map<String, Object> row = sentinel.testkit.BenchCsv.row("multipaxos", 3, 1, events, clients);
            row.put("committed", r.committed());
            row.put("pending", r.pending());
            row.put("errors", r.errors());
            row.put("seconds", String.format(Locale.ROOT, "%.2f", r.seconds()));
            row.put("throughput_eps", String.format(Locale.ROOT, "%.1f", r.throughput()));
            row.put("latency_mean_ms", String.format(Locale.ROOT, "%.2f", r.avgMs()));
            row.put("latency_p95_ms", String.format(Locale.ROOT, "%.2f", r.p95Ms()));
            row.put("rpc_messages", msgs);
            row.put("rpc_bytes", bytes);
            row.put("storage_bytes", storageBytes);
            row.put("leader_change_ms", changeMs);
            row.put("recovery_ms", recoveryMs);
            row.put("history_hash", c.field(0, "x_history"));
            row.put("status", "OK");
            sentinel.testkit.BenchCsv.append(row);
        }
    }
}
