package sentinel.consensus.raft;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import sentinel.consensus.ConsensusService;
import sentinel.consensus.raft.RaftHarness.JvmCluster;
import sentinel.event.SyntheticEvent;
import sentinel.storage.LogEntry;
import sentinel.testkit.Check;
import sentinel.testkit.TestRunner;

// Fase IX-A.1: solicitudes concurrentes con el mismo eid mientras otra está en curso (RF-61..RF-65).
// [jvm] tres RaftNode reales por TCP. Para tener operaciones "en curso" se corta el líder unos instantes
// (inyección de laboratorio) con timeouts de elección largos, así sigue siendo líder pero sin mayoría.
public final class RaftInFlightTest {
    private RaftInFlightTest() {
    }

    static SyntheticEvent ev(String eid, String zone) {
        return SyntheticEvent.of(eid, "sim-raft", 1_700_000_000_000L, "synthetic.detection", Map.of("zone", zone));
    }

    // Cluster con elecciones lentas: el líder aguanta un corte breve sin perder el liderazgo.
    static JvmCluster cluster(String name) throws Exception {
        JvmCluster c = new JvmCluster(name, 3, 50, 3000, 6000);
        c.startAll();
        return c;
    }

    // Corta al líder de los dos seguidores: lo anexado queda pendiente hasta reparar.
    static void isolateLeader(JvmCluster c, int l) {
        for (int i = 0; i < 3; i++) {
            if (i != l) {
                c.cut(l, i);
            }
        }
    }

    // Cuántas entradas del log del nodo tienen este opId.
    static int entriesFor(RaftNode n, String eid) throws Exception {
        int count = 0;
        long last = n.storage().lastLogIndex();
        for (LogEntry e : n.storage().log().readRange(1, last)) {
            count += eid.equals(e.opId()) ? 1 : 0;
        }
        return count;
    }

    static long committedIndex(ConsensusService.SubmitResult r) {
        Check.isTrue(r instanceof ConsensusService.Committed, "se esperaba Committed: " + r);
        return ((ConsensusService.Committed) r).proof().logIndex();
    }

    static void rejected(ConsensusService.SubmitResult r, String what) {
        Check.isTrue(r instanceof ConsensusService.Rejected, what + ": se esperaba Rejected: " + r);
    }

    public static void register(TestRunner t) {
        t.suite("fase9a-raft-concurrencia");

        t.add("RF-61", "[jvm] Mismo eid, hash y rid en 8 hilos a la vez: una sola entrada y el mismo índice", 60_000, () -> {
            try (JvmCluster c = cluster("rf61")) {
                int l = c.waitLeader(15_000);
                RaftNode leader = c.nodes[l];
                ExecutorService pool = Executors.newFixedThreadPool(8);
                try {
                    isolateLeader(c, l);
                    List<Future<ConsensusService.SubmitResult>> fs = new ArrayList<>();
                    for (int i = 0; i < 8; i++) {
                        fs.add(pool.submit(() -> leader.submit(ev("e61", "a"), "rid-61", 10_000)));
                    }
                    Thread.sleep(300);
                    c.healAll();
                    long idx = -1;
                    for (Future<ConsensusService.SubmitResult> f : fs) {
                        long i = committedIndex(f.get());
                        Check.isTrue(idx < 0 || idx == i, "mismo índice");
                        idx = i;
                    }
                    Check.equal(1, entriesFor(leader, "e61"), "una sola entrada en el log");
                } finally {
                    pool.shutdownNow();
                }
            }
        });

        t.add("RF-62", "[jvm] Mismo eid y hash con rid distintos en curso: ambos confirman el original y los dos rid quedan registrados", 60_000, () -> {
            try (JvmCluster c = cluster("rf62")) {
                int l = c.waitLeader(15_000);
                RaftNode leader = c.nodes[l];
                ExecutorService pool = Executors.newFixedThreadPool(2);
                try {
                    isolateLeader(c, l);
                    Future<ConsensusService.SubmitResult> a = pool.submit(() -> leader.submit(ev("e62", "a"), "rid-62a", 10_000));
                    Thread.sleep(100);
                    Future<ConsensusService.SubmitResult> b = pool.submit(() -> leader.submit(ev("e62", "a"), "rid-62b", 10_000));
                    Thread.sleep(200);
                    c.healAll();
                    long ia = committedIndex(a.get());
                    long ib = committedIndex(b.get());
                    Check.equal(ia, ib, "el duplicado devuelve el índice original");
                    // El segundo rid quedó asociado a e62: no se puede reutilizar para otro evento.
                    rejected(leader.submit(ev("otro-62", "a"), "rid-62b", 5000), "rid-62b reutilizado");
                    rejected(leader.submit(ev("otro-62", "a"), "rid-62a", 5000), "rid-62a reutilizado");
                    Check.equal(1L, leader.stateMachine().stats().events(), "un solo evento de usuario");
                } finally {
                    pool.shutdownNow();
                }
            }
        });

        t.add("RF-63", "[jvm] Mismo eid con distinto contenido en curso: gana el primero y el segundo es rechazado", 60_000, () -> {
            try (JvmCluster c = cluster("rf63")) {
                int l = c.waitLeader(15_000);
                RaftNode leader = c.nodes[l];
                ExecutorService pool = Executors.newFixedThreadPool(2);
                try {
                    isolateLeader(c, l);
                    Future<ConsensusService.SubmitResult> a = pool.submit(() -> leader.submit(ev("e63", "a"), "rid-63a", 10_000));
                    Thread.sleep(100);
                    Future<ConsensusService.SubmitResult> b = pool.submit(() -> leader.submit(ev("e63", "b"), "rid-63b", 10_000));
                    Thread.sleep(200);
                    c.healAll();
                    committedIndex(a.get());
                    rejected(b.get(), "contenido distinto");
                    Check.equal(ev("e63", "a").sha256(), leader.stateMachine().byEid("e63").hash(), "se conserva el primero");
                } finally {
                    pool.shutdownNow();
                }
            }
        });

        t.add("RF-64", "[jvm] rid de otro evento mientras hay una operación en curso: RID_CONFLICT, nunca ACK", 60_000, () -> {
            try (JvmCluster c = cluster("rf64")) {
                int l = c.waitLeader(15_000);
                RaftNode leader = c.nodes[l];
                committedIndex(leader.submit(ev("e64-0", "a"), "rid-64-0", 5000));
                ExecutorService pool = Executors.newFixedThreadPool(3);
                try {
                    isolateLeader(c, l);
                    Future<ConsensusService.SubmitResult> a = pool.submit(() -> leader.submit(ev("e64", "a"), "rid-64", 10_000));
                    Thread.sleep(100);
                    // Mismo rid en curso pero para otro evento.
                    Future<ConsensusService.SubmitResult> b = pool.submit(() -> leader.submit(ev("e64-x", "a"), "rid-64", 10_000));
                    // Mismo evento en curso, pero con un rid que ya pertenece a e64-0.
                    Future<ConsensusService.SubmitResult> d = pool.submit(() -> leader.submit(ev("e64", "a"), "rid-64-0", 10_000));
                    Thread.sleep(200);
                    c.healAll();
                    committedIndex(a.get());
                    rejected(b.get(), "rid en curso para otro eid");
                    rejected(d.get(), "rid de un evento ya confirmado");
                    Check.isTrue(leader.stateMachine().byEid("e64-x") == null, "e64-x no se aplicó");
                } finally {
                    pool.shutdownNow();
                }
            }
        });

        t.add("RF-65", "[jvm] Asociaciones de rid tras reiniciar el clúster (incluido el rid de un reintento agrupado)", 90_000, () -> {
            try (JvmCluster c = cluster("rf65")) {
                int l = c.waitLeader(15_000);
                RaftNode leader = c.nodes[l];
                ExecutorService pool = Executors.newFixedThreadPool(2);
                long original;
                try {
                    isolateLeader(c, l);
                    Future<ConsensusService.SubmitResult> a = pool.submit(() -> leader.submit(ev("e65", "a"), "rid-65a", 10_000));
                    Thread.sleep(100);
                    Future<ConsensusService.SubmitResult> b = pool.submit(() -> leader.submit(ev("e65", "a"), "rid-65b", 10_000));
                    Thread.sleep(200);
                    c.healAll();
                    original = committedIndex(a.get());
                    committedIndex(b.get());
                    Check.isTrue(RaftHarness.waitFor(() -> {
                        for (RaftNode n : c.nodes) {
                            if (n.status().commitIndex() < leader.status().commitIndex()) {
                                return false;
                            }
                        }
                        return true;
                    }, 10_000), "todos al día antes de reiniciar");
                } finally {
                    pool.shutdownNow();
                }
                // Reinicio completo: el estado se reconstruye solo desde los WAL.
                c.close();
                c.startAll();
                int l2 = c.waitLeader(20_000);
                Check.isTrue(l2 >= 0, "líder tras reiniciar");
                RaftNode n = c.nodes[l2];
                rejected(n.submit(ev("otro-65", "a"), "rid-65a", 10_000), "rid-65a tras reiniciar");
                rejected(n.submit(ev("otro-65", "a"), "rid-65b", 10_000), "rid-65b tras reiniciar");
                Check.equal(original, committedIndex(n.submit(ev("e65", "a"), "rid-65b", 10_000)), "reintento legítimo");
            }
        });
    }
}
