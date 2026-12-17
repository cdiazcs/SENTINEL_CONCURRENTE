package sentinel.consensus.raft;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import sentinel.consensus.raft.RaftHarness.ProcCluster;
import sentinel.protocol.v2.Envelope;
import sentinel.transport.TcpClient;

// Prueba de carga inicial de Raft con 3 procesos reales en localhost (no es el benchmark comparativo final).
//   java -cp "build/java;build/java-test" sentinel.consensus.raft.RaftLoadBench 1000x3 10000x1
// Cada corrida: clúster nuevo, carga concurrente, verificación de eventos, caída del líder y recuperación de un seguidor.
// Cualquier espera vencida, divergencia o conteo incorrecto produce una fila FALLO y código de salida 1.
public final class RaftLoadBench {
    private RaftLoadBench() {
    }

    // Error de verificación: la corrida no es válida.
    static final class BenchFailure extends Exception {
        BenchFailure(String msg) {
            super(msg);
        }
    }

    public static void main(String[] args) throws Exception {
        int clients = Integer.parseInt(System.getProperty("clients", "8"));
        System.out.println("| eventos | corrida | clientes | enviados | confirmados | pendientes | errores | segundos | eventos/s"
                + " | latencia media ms | p95 ms | eventos en cada nodo | commit r1/r2/r3 | hash | elección ms | recuperación ms | resultado |");
        System.out.println("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|");
        int failed = 0;
        for (String spec : args.length == 0 ? new String[] {"1000x3"} : args) {
            String[] p = spec.split("x");
            int events = Integer.parseInt(p[0]);
            int runs = p.length > 1 ? Integer.parseInt(p[1]) : 1;
            for (int run = 1; run <= runs; run++) {
                try {
                    runOnce(events, run, clients);
                } catch (BenchFailure e) {
                    failed++;
                    System.out.printf(Locale.ROOT, "| %d | %d | %d | FALLO: %s |%n", events, run, clients, e.getMessage());
                    java.util.Map<String, Object> row = sentinel.testkit.BenchCsv.row("raft", 3, 1, events, clients);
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

    // Verifica que el nodo i tenga exactamente los eventos esperados y sin duplicados.
    static void checkEvents(ProcCluster c, int i, List<String> expected) throws Exception {
        List<String> ids = RaftTest.eids(c, i);
        require(new HashSet<>(ids).size() == ids.size(), "eventos duplicados en " + c.id(i));
        require(ids.size() == expected.size(), c.id(i) + " tiene " + ids.size() + " eventos, se esperaban " + expected.size());
        require(new HashSet<>(ids).equals(new HashSet<>(expected)), c.id(i) + " no tiene exactamente los eventos enviados");
    }

    static void runOnce(int events, int run, int clients) throws Exception {
        try (ProcCluster c = new ProcCluster("bench-" + events + "-" + run, 3, 100, 500, 1000, 5000)) {
            c.startAll();
            require(c.waitLeader(15_000) >= 0, "no se eligió líder en 15 s");
            TcpClient.Options opts = new TcpClient.Options(1000, 10_000, 1, 0);
            // Límite de 600 s por experimento.
            RaftCli.LoadResult r = RaftCli.runLoad(c.addrs, opts, events, clients, 600);
            require(!r.timedOut(), "se superó el límite de 600 s (enviados " + r.sent() + ")");
            require(r.sent() == events && r.committed() == events && r.pending() == 0 && r.errors() == 0,
                    "carga incompleta: enviados=" + r.sent() + " confirmados=" + r.committed() + " pendientes=" + r.pending()
                            + " errores=" + r.errors());
            require(RaftHarness.waitFor(c::converged, 30_000), "los nodos no convergieron en 30 s");

            List<String> expected = new ArrayList<>();
            for (int i = 0; i < events; i++) {
                expected.add(RaftCli.event(r.run(), i).eventId());
            }
            StringBuilder counts = new StringBuilder();
            StringBuilder commits = new StringBuilder();
            Set<String> hashes = new HashSet<>();
            Set<Long> commitSet = new HashSet<>();
            for (int i = 0; i < 3; i++) {
                checkEvents(c, i, expected);
                long commit = c.commit(i);
                // commit = eventos + NO_OP de cada término con líder (al menos uno).
                require(commit >= events + 1L, c.id(i) + " commit=" + commit + " menor que eventos + 1");
                counts.append(i == 0 ? "" : "/").append(events);
                commits.append(i == 0 ? "" : "/").append(commit);
                commitSet.add(commit);
                hashes.add(c.hash(i));
            }
            require(commitSet.size() == 1, "commitIndex distinto entre nodos: " + commits);
            require(hashes.size() == 1, "hash distinto para el mismo prefijo confirmado");
            String hash = hashes.iterator().next().substring(0, 16);

            // Tiempo de nueva elección: desde matar al líder hasta que la mayoría reconoce a otro.
            int l = c.agreedLeader();
            require(l >= 0, "no hay líder acordado antes de la caída");
            long t0 = System.nanoTime();
            c.kill(l);
            int l2 = c.waitLeader(15_000);
            long electionMs = (System.nanoTime() - t0) / 1_000_000;
            require(l2 >= 0 && l2 != l, "no se eligió un líder nuevo en 15 s");
            c.start(l);
            require(RaftHarness.waitFor(c::converged, 15_000), "el líder anterior no se reincorporó en 15 s");

            // Recuperación de un seguidor: se cae, la mayoría confirma 200 eventos y vuelve a ponerse al día.
            int leaderNow = c.waitLeader(10_000);
            require(leaderNow >= 0, "sin líder antes de la prueba de recuperación");
            int f = leaderNow == 0 ? 1 : 0;
            int other = 3 - leaderNow - f;
            c.kill(f);
            RaftCli.LoadResult r2 = RaftCli.runLoad(List.of(c.addrs.get(leaderNow), c.addrs.get(other)), opts, 200, 4, 120);
            require(r2.committed() == 200 && r2.errors() == 0 && r2.pending() == 0, "con 2 de 3 nodos no se confirmaron los 200 eventos");
            long t1 = System.nanoTime();
            c.start(f);
            boolean recovered = RaftHarness.waitFor(() -> c.commit(f) >= 0 && c.commit(f) == c.commit(leaderNow) && c.converged(), 60_000);
            long recoveryMs = (System.nanoTime() - t1) / 1_000_000;
            require(recovered, "el seguidor " + c.id(f) + " no se recuperó en 60 s");
            for (int i = 0; i < 200; i++) {
                expected.add(RaftCli.event(r2.run(), i).eventId());
            }
            for (int i = 0; i < 3; i++) {
                checkEvents(c, i, expected);
            }
            Envelope s = c.status(f);
            require(s != null && "ok".equals(s.get("x_health")), "el seguidor recuperado no está operativo");

            System.out.printf(Locale.ROOT, "| %d | %d | %d | %d | %d | %d | %d | %.2f | %.1f | %.2f | %.2f | %s | %s | %s | %d | %d | OK |%n",
                    events, run, clients, r.sent(), r.committed(), r.pending(), r.errors(), r.seconds(), r.throughput(),
                    r.avgMs(), r.p95Ms(), counts, commits, hash, electionMs, recoveryMs);
            java.util.Map<String, Object> row = sentinel.testkit.BenchCsv.row("raft", 3, 1, events, clients);
            row.put("committed", r.committed());
            row.put("pending", r.pending());
            row.put("errors", r.errors());
            row.put("seconds", String.format(Locale.ROOT, "%.2f", r.seconds()));
            row.put("throughput_eps", String.format(Locale.ROOT, "%.1f", r.throughput()));
            row.put("latency_mean_ms", String.format(Locale.ROOT, "%.2f", r.avgMs()));
            row.put("latency_p95_ms", String.format(Locale.ROOT, "%.2f", r.p95Ms()));
            row.put("leader_change_ms", electionMs);
            row.put("recovery_ms", recoveryMs);
            row.put("history_hash", c.status(0) == null ? null : c.status(0).get("x_history"));
            row.put("status", "OK");
            sentinel.testkit.BenchCsv.append(row);
        }
    }
}
