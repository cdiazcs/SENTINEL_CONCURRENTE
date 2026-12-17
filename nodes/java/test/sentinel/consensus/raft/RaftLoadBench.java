package sentinel.consensus.raft;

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
public final class RaftLoadBench {
    private RaftLoadBench() {
    }

    public static void main(String[] args) throws Exception {
        int clients = Integer.parseInt(System.getProperty("clients", "8"));
        System.out.println("| eventos | corrida | clientes | enviados | confirmados | pendientes | errores | segundos | eventos/s"
                + " | latencia media ms | p95 ms | eventos en cada nodo | commit r1/r2/r3 | hash | elección ms | recuperación ms |");
        System.out.println("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|");
        for (String spec : args.length == 0 ? new String[] {"1000x3"} : args) {
            String[] p = spec.split("x");
            int events = Integer.parseInt(p[0]);
            int runs = p.length > 1 ? Integer.parseInt(p[1]) : 1;
            for (int run = 1; run <= runs; run++) {
                runOnce(events, run, clients);
            }
        }
    }

    static void runOnce(int events, int run, int clients) throws Exception {
        try (ProcCluster c = new ProcCluster("bench-" + events + "-" + run, 3, 100, 500, 1000, 5000)) {
            c.startAll();
            if (c.waitLeader(15_000) < 0) {
                throw new IllegalStateException("sin líder");
            }
            TcpClient.Options opts = new TcpClient.Options(1000, 10_000, 1, 0);
            // Límite de 600 s por experimento.
            RaftCli.LoadResult r = RaftCli.runLoad(c.addrs, opts, events, clients, 600);
            RaftHarness.waitFor(c::converged, 30_000);
            StringBuilder counts = new StringBuilder();
            StringBuilder commits = new StringBuilder();
            Set<String> hashes = new HashSet<>();
            for (int i = 0; i < 3; i++) {
                List<String> ids = RaftTest.eids(c, i);
                if (new HashSet<>(ids).size() != ids.size()) {
                    throw new IllegalStateException("eventos duplicados en " + c.id(i));
                }
                counts.append(i == 0 ? "" : "/").append(ids.size());
                commits.append(i == 0 ? "" : "/").append(c.commit(i));
                hashes.add(c.hash(i));
            }
            String hash = hashes.size() == 1 ? hashes.iterator().next().substring(0, 16) : "DIVERGE " + hashes.size();

            // Tiempo de nueva elección: desde matar al líder hasta que la mayoría reconoce a otro.
            int l = c.agreedLeader();
            long t0 = System.nanoTime();
            c.kill(l);
            int l2 = c.waitLeader(15_000);
            long electionMs = (System.nanoTime() - t0) / 1_000_000;
            c.start(l);

            // Recuperación de un seguidor: se cae, la mayoría confirma 200 eventos y vuelve a ponerse al día.
            RaftHarness.waitFor(c::converged, 15_000);
            int f = l2 == 0 ? 1 : 0;
            c.kill(f);
            RaftCli.runLoad(List.of(c.addrs.get(l2), c.addrs.get(3 - l2 - f)), opts, 200, 4, 120);
            long t1 = System.nanoTime();
            c.start(f);
            RaftHarness.waitFor(() -> c.commit(f) == c.commit(l2) && c.converged(), 60_000);
            long recoveryMs = (System.nanoTime() - t1) / 1_000_000;
            Envelope s = c.status(f);
            System.out.printf(Locale.ROOT, "| %d | %d | %d | %d | %d | %d | %d | %.2f | %.1f | %.2f | %.2f | %s | %s | %s | %d | %d |%n",
                    events, run, clients, r.sent(), r.committed(), r.pending(), r.errors(), r.seconds(), r.throughput(),
                    r.avgMs(), r.p95Ms(), counts, commits, hash, electionMs, recoveryMs);
            if (s == null) {
                System.out.println("  aviso: el seguidor no respondió tras la recuperación");
            }
        }
    }
}
