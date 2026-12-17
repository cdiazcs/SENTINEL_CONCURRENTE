package sentinel.consensus.raft;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import sentinel.config.ClusterConfig;
import sentinel.consensus.ConsensusService;
import sentinel.consensus.raft.RaftHarness.JvmCluster;
import sentinel.consensus.raft.RaftHarness.ProcCluster;
import sentinel.consensus.raft.messages.AppendEntries;
import sentinel.consensus.raft.messages.AppendEntriesResponse;
import sentinel.consensus.raft.messages.RequestVote;
import sentinel.consensus.raft.messages.RequestVoteResponse;
import sentinel.event.SyntheticEvent;
import sentinel.interop.InteropTest;
import sentinel.protocol.v2.Envelope;
import sentinel.protocol.v2.MessageType;
import sentinel.protocol.v2.V2Client;
import sentinel.storage.LogEntry;
import sentinel.storage.StorageException;
import sentinel.storage.StorageFaults;
import sentinel.testkit.Check;
import sentinel.testkit.Procs;
import sentinel.testkit.TestRunner;
import sentinel.transport.TcpClient;

// Fase III: Raft (RF-01..RF-60). Cada nombre indica el tipo de prueba:
// [unidad] un nodo y RPC llamados directamente; [jvm] varios RaftNode en esta JVM hablando por TCP real;
// [procesos] procesos Java independientes (RaftMain) con puertos y directorios propios.
public final class RaftTest {
    private RaftTest() {
    }

    static final long PROC_TIMEOUT = 120_000;

    static SyntheticEvent ev(String eid) {
        return SyntheticEvent.of(eid, "sim-raft", 1_700_000_000_000L, "synthetic.detection", Map.of("zone", "lab-1"));
    }

    static LogEntry entry(long index, long term, String eid) {
        return LogEntry.event(index, term, ev(eid), null, null);
    }

    static List<LogEntry> entries(long from, long to, long term) {
        List<LogEntry> out = new ArrayList<>();
        for (long i = from; i <= to; i++) {
            out.add(entry(i, term, "u-" + i + "-" + term));
        }
        return out;
    }

    static AppendEntries ae(long term, String leader, long prev, long pterm, long commit, List<LogEntry> es) {
        return new AppendEntries(term, leader, prev, pterm, es, commit);
    }

    // Un solo nodo de un clúster de 3, con elecciones muy lentas: sirve para probar los RPC de forma directa.
    static JvmCluster single(String name) throws Exception {
        JvmCluster c = new JvmCluster(name, 3, 100, 30_000, 60_000);
        c.start(0);
        return c;
    }

    static Envelope submitTo(String addr, SyntheticEvent e, String rid) throws Exception {
        try (V2Client c = new V2Client(TcpClient.forTarget(addr, new TcpClient.Options(1000, 5000, 1, 0)), "test")) {
            return c.call(Envelope.of(MessageType.SUBMIT_EVENT, rid, "test", "event", e.canonical()));
        }
    }

    static List<String> eids(ProcCluster c, int i) throws Exception {
        try (RaftClient rc = c.client("ev")) {
            return rc.allEvents(c.addrs.get(i)).stream().map(SyntheticEvent::eventId).toList();
        }
    }

    // Envía n eventos con el cliente (con descubrimiento de líder) y exige que todos queden confirmados.
    static List<Envelope> commitN(ProcCluster c, String prefix, int n) {
        List<Envelope> out = new ArrayList<>();
        try (RaftClient rc = c.client("w-" + prefix)) {
            rc.findLeader();
            for (int i = 0; i < n; i++) {
                RaftClient.SubmitOutcome o = rc.submit(ev(prefix + "-" + i), 40, 100);
                Check.isTrue(o.committed(), "evento " + i + " sin confirmar: " + o.error());
                out.add(o.reply());
            }
        }
        return out;
    }

    static int other(int leader, int k) {
        int[] f = new int[2];
        int j = 0;
        for (int i = 0; i < 3; i++) {
            if (i != leader) {
                f[j++] = i;
            }
        }
        return f[k];
    }

    public static void register(TestRunner t) {
        registerUnit(t);
        registerJvm(t);
        registerProcesses(t);
    }

    // ------------------------------------------------------------------ unidad

    static void registerUnit(TestRunner t) {
        t.suite("fase3-raft-unidad");

        t.add("RF-01", "[unidad] Membresía y quorum: 3->2, 4->3, 5->3; ids, direcciones y directorios únicos", () -> {
            java.util.function.IntFunction<List<RaftConfig.Peer>> peers = n -> {
                List<RaftConfig.Peer> l = new ArrayList<>();
                for (int i = 1; i <= n; i++) {
                    l.add(new RaftConfig.Peer("r" + i, "127.0.0.1", 9200 + i, 10200 + i, "data/x/r" + i));
                }
                return l;
            };
            Check.equal(2, new RaftConfig("r1", peers.apply(3), 100, 500, 1000, 500, 250, 1000).quorum(), "3 nodos");
            Check.equal(3, new RaftConfig("r1", peers.apply(4), 100, 500, 1000, 500, 250, 1000).quorum(), "4 nodos");
            Check.equal(3, new RaftConfig("r1", peers.apply(5), 100, 500, 1000, 500, 250, 1000).quorum(), "5 nodos");
            List<RaftConfig.Peer> dupId = new ArrayList<>(peers.apply(3));
            dupId.add(new RaftConfig.Peer("r1", "127.0.0.1", 9300, 10300, "data/y"));
            Check.throwsType(IllegalArgumentException.class, () -> new RaftConfig("r1", dupId, 100, 500, 1000, 500, 250, 1000), "id repetido");
            List<RaftConfig.Peer> dupDir = new ArrayList<>(peers.apply(2));
            dupDir.add(new RaftConfig.Peer("r9", "127.0.0.1", 9300, 10300, "data/x/r1"));
            Check.throwsType(IllegalArgumentException.class, () -> new RaftConfig("r1", dupDir, 100, 500, 1000, 500, 250, 1000), "directorio repetido");
            List<RaftConfig.Peer> dupAddr = new ArrayList<>(peers.apply(2));
            dupAddr.add(new RaftConfig.Peer("r9", "127.0.0.1", 9201, 10400, "data/z"));
            Check.throwsType(IllegalArgumentException.class, () -> new RaftConfig("r1", dupAddr, 100, 500, 1000, 500, 250, 1000), "dirección repetida");
            Check.throwsType(IllegalArgumentException.class, () -> new RaftConfig("r7", peers.apply(3), 100, 500, 1000, 500, 250, 1000), "nodo ajeno");
            Check.throwsType(IllegalArgumentException.class, () -> new RaftConfig("r1", peers.apply(3), 600, 500, 1000, 500, 250, 1000), "heartbeat >= elección");
            RaftConfig ex = RaftConfig.from(ClusterConfig.loadCluster(Path.of("config/cluster-raft3.example.conf")), "r2");
            Check.equal(2, ex.quorum(), "ejemplo de 3 nodos");
            Check.equal(10202, ex.self().rpcPort(), "puerto RPC = app + 1000");
            Check.equal(2, ex.others().size(), "peers");
            Check.throwsType(IllegalArgumentException.class,
                    () -> RaftConfig.from(ClusterConfig.loadCluster(Path.of("config/cluster-pbft4.example.conf")), "p1"), "algo pbft");
            for (String f : List.of("config/cluster-raft4.example.conf", "config/cluster-raft5.example.conf")) {
                ClusterConfig.Cluster cl = ClusterConfig.loadCluster(Path.of(f));
                RaftConfig rc = RaftConfig.from(cl, cl.members().get(0).id());
                Check.equal(cl.members().size() / 2 + 1, rc.quorum(), f);
            }
        });

        t.add("RF-02", "[unidad] Un nodo nuevo arranca como follower en el término 0 y guarda raft.meta", () -> {
            try (JvmCluster c = single("rf02")) {
                RaftStatus s = c.nodes[0].status();
                Check.equal(RaftRole.FOLLOWER, s.role(), "rol inicial");
                Check.equal(0L, s.term(), "término");
                Check.isTrue(s.leaderId() == null && s.votedFor() == null, "sin líder ni voto");
                Check.isTrue(Files.exists(c.nodes[0].storage().raftState().file()), "raft.meta creado");
                Thread.sleep(300);
                Check.equal(RaftRole.FOLLOWER, c.nodes[0].status().role(), "sigue follower");
            }
        });

        t.add("RF-05", "[unidad] Término y voto persisten antes de responder y sobreviven al reinicio", () -> {
            try (JvmCluster c = single("rf05")) {
                RequestVoteResponse r = c.nodes[0].onRequestVote(new RequestVote(3, "r2", 0, 0));
                Check.isTrue(r.voteGranted(), "voto concedido");
                String meta = Files.readString(c.nodes[0].storage().raftState().file(), java.nio.charset.StandardCharsets.ISO_8859_1);
                Check.isTrue(meta.contains("term=3\nvoted_for=r2\n"), "en disco antes de seguir: " + meta);
                c.stop(0);
                c.start(0);
                RaftStatus s = c.nodes[0].status();
                Check.equal(3L, s.term(), "término tras reiniciar");
                Check.equal("r2", s.votedFor(), "voto tras reiniciar");
                Check.isTrue(!c.nodes[0].onRequestVote(new RequestVote(3, "r3", 5, 5)).voteGranted(), "no vota otra vez en el término 3");
            }
        });

        t.add("RF-06", "[unidad] Un solo voto por término: rechaza a otro candidato; repetir al mismo es válido", () -> {
            try (JvmCluster c = single("rf06")) {
                RaftNode n = c.nodes[0];
                Check.isTrue(n.onRequestVote(new RequestVote(3, "r2", 0, 0)).voteGranted(), "r2");
                Check.isTrue(!n.onRequestVote(new RequestVote(3, "r3", 0, 0)).voteGranted(), "r3 rechazado");
                Check.isTrue(n.onRequestVote(new RequestVote(3, "r2", 0, 0)).voteGranted(), "r2 de nuevo");
                Check.equal("r2", n.status().votedFor(), "voto intacto");
                Check.isTrue(!n.onRequestVote(new RequestVote(3, "x9", 0, 0)).voteGranted(), "candidato fuera de la membresía");
            }
        });

        t.add("RF-07", "[unidad] Rechaza a un candidato con log desactualizado (aunque su término sea mayor)", () -> {
            try (JvmCluster c = single("rf07")) {
                RaftNode n = c.nodes[0];
                Check.isTrue(n.onAppendEntries(ae(2, "r2", 0, 0, 0, entries(1, 3, 2))).success(), "log con término 2");
                RequestVoteResponse r = n.onRequestVote(new RequestVote(5, "r3", 10, 1));
                Check.isTrue(!r.voteGranted(), "log viejo rechazado");
                Check.equal(5L, r.term(), "pero adopta el término mayor");
                Check.isTrue(n.status().votedFor() == null, "sin voto en el término 5");
            }
        });

        t.add("RF-08", "[unidad] Comparación de logs: primero lastLogTerm y luego lastLogIndex", () -> {
            Check.isTrue(RaftLogic.upToDate(3, 1, 2, 9), "término mayor gana aunque el índice sea menor");
            Check.isTrue(!RaftLogic.upToDate(2, 8, 2, 9), "mismo término, índice menor");
            Check.isTrue(RaftLogic.upToDate(2, 9, 2, 9), "iguales");
            Check.isTrue(!RaftLogic.upToDate(1, 50, 2, 9), "término menor pierde aunque el índice sea mayor");
            try (JvmCluster c = single("rf08")) {
                RaftNode n = c.nodes[0];
                n.onAppendEntries(ae(2, "r2", 0, 0, 0, entries(1, 3, 2)));
                Check.isTrue(n.onRequestVote(new RequestVote(6, "r3", 1, 3)).voteGranted(), "término mayor, índice menor");
                Check.isTrue(!n.onRequestVote(new RequestVote(7, "r2", 2, 2)).voteGranted(), "mismo término, índice menor");
                Check.isTrue(n.onRequestVote(new RequestVote(8, "r2", 3, 2)).voteGranted(), "mismo término e índice");
            }
        });

        t.add("RF-10", "[unidad] Rechaza RequestVote y AppendEntries de términos obsoletos", () -> {
            try (JvmCluster c = single("rf10")) {
                RaftNode n = c.nodes[0];
                n.onRequestVote(new RequestVote(5, "r2", 0, 0));
                RequestVoteResponse v = n.onRequestVote(new RequestVote(4, "r3", 0, 0));
                Check.isTrue(!v.voteGranted() && v.term() == 5, "voto viejo: " + v);
                AppendEntriesResponse a = n.onAppendEntries(ae(4, "r3", 0, 0, 0, entries(1, 1, 4)));
                Check.isTrue(!a.success() && a.term() == 5, "AE viejo: " + a);
                Check.equal(0L, n.status().lastIndex(), "no anexó nada");
            }
        });

        t.add("RF-16", "[unidad] AppendEntries con prevLogIndex inexistente: rechazo con pista lastIndex+1", () -> {
            try (JvmCluster c = single("rf16")) {
                RaftNode n = c.nodes[0];
                Check.isTrue(n.onAppendEntries(ae(1, "r2", 0, 0, 0, entries(1, 3, 1))).success(), "base");
                AppendEntriesResponse r = n.onAppendEntries(ae(1, "r2", 10, 1, 0, List.of()));
                Check.isTrue(!r.success(), "rechazo");
                Check.equal(4L, r.conflictIndex(), "pista");
                Check.equal(3L, n.status().lastIndex(), "log intacto");
            }
        });

        t.add("RF-17", "[unidad] AppendEntries con prevLogTerm distinto: rechazo con el inicio del término en conflicto", () -> {
            try (JvmCluster c = single("rf17")) {
                RaftNode n = c.nodes[0];
                List<LogEntry> es = new ArrayList<>(entries(1, 2, 1));
                es.addAll(entries(3, 4, 2));
                Check.isTrue(n.onAppendEntries(ae(2, "r2", 0, 0, 0, es)).success(), "base");
                AppendEntriesResponse r = n.onAppendEntries(ae(3, "r3", 4, 3, 0, List.of()));
                Check.isTrue(!r.success(), "rechazo");
                Check.equal(3L, r.conflictIndex(), "primer índice del término 2");
                Check.isTrue(n.onAppendEntries(ae(3, "r3", 2, 1, 0, List.of())).success(), "prefijo que sí coincide");
                Check.equal(4L, n.status().lastIndex(), "un heartbeat no borra");
            }
        });

        t.add("RF-18", "[unidad] Reparación del sufijo en conflicto (no confirmado) con las entradas del líder nuevo", () -> {
            try (JvmCluster c = single("rf18")) {
                RaftNode n = c.nodes[0];
                n.onAppendEntries(ae(1, "r2", 0, 0, 2, entries(1, 5, 1)));
                AppendEntriesResponse r = n.onAppendEntries(ae(2, "r3", 3, 1, 2, List.of(entry(4, 2, "nuevo-4"))));
                Check.isTrue(r.success() && r.matchIndex() == 4, "respuesta " + r);
                Check.equal(4L, n.status().lastIndex(), "se borró el 5 y se reemplazó el 4");
                Check.equal(2L, n.storage().log().read(4).epoch(), "entrada 4 del término 2 en el WAL");
                Check.equal("nuevo-4", n.storage().log().read(4).opId(), "contenido nuevo");
                Check.equal(2L, n.status().commitIndex(), "lo confirmado no cambió");
            }
        });

        t.add("RF-19", "[unidad] Nunca se trunca un prefijo confirmado aunque llegue un AppendEntries en conflicto", () -> {
            try (JvmCluster c = single("rf19")) {
                RaftNode n = c.nodes[0];
                n.onAppendEntries(ae(1, "r2", 0, 0, 3, entries(1, 5, 1)));
                AppendEntriesResponse r = n.onAppendEntries(ae(3, "r3", 1, 1, 3, List.of(entry(2, 3, "otro"))));
                Check.isTrue(!r.success(), "rechazado");
                Check.equal(5L, n.status().lastIndex(), "sin truncar");
                Check.equal(1L, n.storage().log().read(2).epoch(), "la entrada 2 confirmada sigue igual");
                Check.equal(3L, n.status().commitIndex(), "commit intacto");
            }
        });

        t.add("RF-20", "[unidad] AppendEntries repetido: misma respuesta y ninguna entrada duplicada o truncada", () -> {
            try (JvmCluster c = single("rf20")) {
                RaftNode n = c.nodes[0];
                AppendEntries a = ae(1, "r2", 0, 0, 0, entries(1, 3, 1));
                AppendEntriesResponse r1 = n.onAppendEntries(a);
                AppendEntriesResponse r2 = n.onAppendEntries(a);
                Check.equal(r1, r2, "misma respuesta");
                Check.equal(3L, n.status().lastIndex(), "sin duplicados");
                Check.equal(0L, n.metrics().get("entries_truncated"), "sin truncar");
                Check.equal(3L, n.metrics().get("entries_appended"), "solo 3 anexadas");
            }
        });

        t.add("RF-21", "[unidad] Un heartbeat o un AE viejo con prefijo válido no elimina entradas posteriores", () -> {
            try (JvmCluster c = single("rf21")) {
                RaftNode n = c.nodes[0];
                n.onAppendEntries(ae(1, "r2", 0, 0, 0, entries(1, 5, 1)));
                AppendEntriesResponse hb = n.onAppendEntries(ae(1, "r2", 3, 1, 0, List.of()));
                Check.isTrue(hb.success() && hb.matchIndex() == 3, "heartbeat " + hb);
                AppendEntriesResponse old = n.onAppendEntries(ae(1, "r2", 1, 1, 0, entries(2, 3, 1)));
                Check.isTrue(old.success() && old.matchIndex() == 3, "AE viejo " + old);
                Check.equal(5L, n.status().lastIndex(), "4 y 5 siguen");
                Check.equal(0L, n.metrics().get("entries_truncated"), "sin truncar");
            }
        });

        t.add("RF-24", "[unidad] Lotes de AppendEntries limitados a 65536 bytes; ida y vuelta exacta por el codec", () -> {
            List<LogEntry> big = new ArrayList<>();
            for (int i = 1; i <= 40; i++) {
                Map<String, String> payload = new java.util.TreeMap<>();
                payload.put("k0", "ñ%".repeat(330));
                payload.put("k1", "ñ%".repeat(90));
                big.add(LogEntry.event(i, 1, SyntheticEvent.of("big-" + i, "sim-1", 1, "synthetic.detection", payload), null, null));
            }
            int n = RaftRpcCodec.fitting(big);
            Check.isTrue(n >= 1 && n < 40, "caben algunas: " + n);
            String body = RaftRpcCodec.encode(ae(1, "r2", 0, 0, 0, big.subList(0, n)));
            Check.isTrue(body.length() <= 65536, "tamaño " + body.length());
            Check.throwsType(IllegalArgumentException.class, () -> RaftRpcCodec.encode(ae(1, "r2", 0, 0, 0, big.subList(0, n + 1))), "una más no cabe");
            AppendEntries back = RaftRpcCodec.appendEntries(RaftRpcCodec.parse(body));
            Check.equal(big.subList(0, n), back.entries(), "entradas idénticas");
            String bad = body.substring(0, body.length() - 6) + "AAAAAA";
            Check.throwsType(IllegalArgumentException.class, () -> RaftRpcCodec.appendEntries(RaftRpcCodec.parse(bad)), "CRC detecta el cambio");
            try (JvmCluster c = single("rf24")) {
                String reply = c.nodes[0].handleRpc(body);
                Check.isTrue(reply.startsWith("RAFT/1 AER") && reply.contains("ok=1 match=" + n), "el seguidor acepta el lote: " + reply);
            }
        });

        t.add("RF-28", "[unidad] Regla del término actual: no se confirma una entrada vieja solo contando réplicas", () -> {
            long[] terms = {0, 1, 1, 2, 2, 3};
            java.util.function.LongUnaryOperator termAt = i -> terms[(int) i];
            Check.equal(null, RaftLogic.commitCandidate(4, 0, 3, termAt, new long[] {4, 4, 0}, 2), "entradas del término 2 en mayoría, término actual 3");
            Check.equal(5L, RaftLogic.commitCandidate(5, 0, 3, termAt, new long[] {5, 5, 0}, 2), "con una entrada del término 3 sí");
            Check.equal(null, RaftLogic.commitCandidate(5, 0, 3, termAt, new long[] {5, 0, 0}, 2), "sin mayoría");
        });

        t.add("RF-29", "[unidad] Confirmación indirecta: al confirmar N del término actual quedan confirmadas las anteriores", () -> {
            long[] terms = {0, 1, 1, 2, 2, 3, 3};
            java.util.function.LongUnaryOperator termAt = i -> terms[(int) i];
            Long n = RaftLogic.commitCandidate(6, 1, 3, termAt, new long[] {6, 5, 2}, 2);
            Check.equal(5L, n, "N=5 (término 3) en mayoría");
            Check.isTrue(n > 4, "las entradas 2..4 de términos 1 y 2 quedan confirmadas al avanzar a 5");
            Check.equal(6L, RaftLogic.commitCandidate(6, 5, 3, termAt, new long[] {6, 6, 2}, 2), "y luego 6");
            Check.equal(6L, RaftLogic.commitCandidate(6, 0, 3, termAt, new long[] {6, 6, 6, 0, 0}, 3), "5 nodos, quorum 3");
        });

        t.add("RF-35", "[unidad] Sin raft.meta en un nodo usado no arranca (no puede volver a votar en un término viejo)", () -> {
            Path dataDir;
            RaftConfig cfg;
            try (JvmCluster c = single("rf35")) {
                c.nodes[0].onAppendEntries(ae(2, "r2", 0, 0, 1, entries(1, 2, 2)));
                c.nodes[0].onRequestVote(new RequestVote(3, "r3", 2, 2));
                cfg = c.nodes[0].config();
                dataDir = Path.of(cfg.self().dataDir());
                c.stop(0);
                Files.delete(dataDir.resolve("metadata/raft.meta"));
                StorageException e = Check.throwsType(StorageException.class,
                        () -> RaftNode.open(cfg, dataDir, StorageFaults.NONE, false), "apertura");
                Check.equal(StorageException.Kind.MISSING_METADATA, e.kind(), "tipo");
                Check.isTrue(!Files.exists(dataDir.resolve("metadata/raft.meta")), "no se creó un término 0 falso");
                Check.isTrue(Files.size(dataDir.resolve("wal/wal.log")) > 0, "WAL conservado");
            }
        });
    }

    // ------------------------------------------------------------------ varios nodos en la JVM

    static void registerJvm(TestRunner t) {
        t.suite("fase3-raft-jvm");

        t.add("RF-09", "[jvm] Elecciones divididas (4 nodos, cada uno ve a un solo peer) y recuperación con timeouts aleatorios", 60_000, () -> {
            try (JvmCluster c = new JvmCluster("rf09", 4, 50, 200, 400)) {
                int[][] cuts = {{0, 1}, {0, 3}, {1, 2}, {2, 3}};
                for (int i = 0; i < 4; i++) {
                    RaftConfig cfg = RaftHarness.config(c.conf, "r" + (i + 1));
                    c.nodes[i] = RaftNode.open(cfg, Path.of(cfg.self().dataDir()), StorageFaults.NONE, true);
                }
                for (int[] p : cuts) {
                    c.cut(p[0], p[1]);
                }
                for (int i = 0; i < 4; i++) {
                    c.nodes[i].start(RaftHarness.HOST);
                }
                long end = System.nanoTime() + 2_500_000_000L;
                while (System.nanoTime() < end) {
                    Check.equal(-1, c.leader(), "nadie logra mayoría (máximo 2 votos de 4)");
                    Thread.sleep(20);
                }
                long maxTerm = 0;
                for (RaftNode n : c.nodes) {
                    maxTerm = Math.max(maxTerm, n.status().term());
                }
                Check.isTrue(maxTerm >= 2, "hubo varias elecciones fallidas: término " + maxTerm);
                c.healAll();
                int l = c.waitLeader(8000);
                Check.isTrue(l >= 0, "tras reparar la red se elige un líder");
                Check.isTrue(c.nodes[l].status().term() > maxTerm - 1, "en un término nuevo");
            }
        });

        t.add("RF-11", "[jvm] Un líder que ve un término mayor pasa a follower", 60_000, () -> {
            try (JvmCluster c = new JvmCluster("rf11", 3, 50, 300, 600)) {
                c.startAll();
                int l = c.waitLeader(8000);
                Check.isTrue(l >= 0, "líder");
                long term = c.nodes[l].status().term();
                String follower = "r" + (other(l, 0) + 1);
                RequestVoteResponse r = c.nodes[l].onRequestVote(new RequestVote(term + 5, follower, 0, 0));
                Check.isTrue(!r.voteGranted(), "no vota por un log más corto");
                RaftStatus s = c.nodes[l].status();
                Check.equal(RaftRole.FOLLOWER, s.role(), "dejó de ser líder");
                Check.equal(term + 5, s.term(), "adoptó el término mayor");
                Check.isTrue(c.waitLeader(8000) >= 0, "el clúster vuelve a tener líder");
            }
        });

        t.add("RF-12", "[jvm] Sin mayoría (1 de 3 vivo) no hay líder ni confirmaciones", 60_000, () -> {
            try (JvmCluster c = new JvmCluster("rf12", 3, 50, 150, 300)) {
                c.start(0);
                Thread.sleep(2000);
                RaftStatus s = c.nodes[0].status();
                Check.isTrue(s.role() != RaftRole.LEADER, "no es líder");
                Check.isTrue(s.term() >= 2, "intentó elecciones: término " + s.term());
                Check.equal(0L, s.commitIndex(), "nada confirmado");
                ConsensusService.SubmitResult r = c.nodes[0].submit(ev("sin-mayoria"), "rid-1", 500);
                Check.isTrue(r instanceof ConsensusService.NotLeader, "no acepta escrituras: " + r);
            }
        });

        t.add("RF-15", "[jvm] Replicación por lotes: 400 envíos concurrentes con menos de 400 force en el líder", 60_000, () -> {
            try (JvmCluster c = new JvmCluster("rf15", 3, 50, 300, 600)) {
                c.startAll();
                int l = c.waitLeader(8000);
                RaftNode leader = c.nodes[l];
                long forces0 = leader.storage().log().forces();
                ExecutorService pool = Executors.newFixedThreadPool(16);
                List<Future<ConsensusService.SubmitResult>> fs = new ArrayList<>();
                for (int i = 0; i < 400; i++) {
                    SyntheticEvent e = ev("lote-" + i);
                    fs.add(pool.submit(() -> leader.submit(e, null, 10_000)));
                }
                int ok = 0;
                for (Future<ConsensusService.SubmitResult> f : fs) {
                    ok += f.get() instanceof ConsensusService.Committed ? 1 : 0;
                }
                pool.shutdown();
                long forces = leader.storage().log().forces() - forces0;
                Check.equal(400, ok, "todos confirmados");
                Check.isTrue(forces < 400, "lotes: " + forces + " force para 400 entradas");
            }
        });

        t.add("RF-22", "[jvm] nextIndex y matchIndex: avanzan con respuestas válidas y se ponen al día tras un corte", 60_000, () -> {
            try (JvmCluster c = new JvmCluster("rf22", 3, 50, 300, 600)) {
                c.startAll();
                int l = c.waitLeader(8000);
                RaftNode leader = c.nodes[l];
                for (int i = 0; i < 10; i++) {
                    Check.isTrue(leader.submit(ev("m-" + i), null, 5000) instanceof ConsensusService.Committed, "confirmado " + i);
                }
                long last = leader.status().lastIndex();
                for (int k = 0; k < 2; k++) {
                    String p = "r" + (other(l, k) + 1);
                    Check.isTrue(RaftHarness.waitFor(() -> leader.matchIndexOf(p) == last && leader.nextIndexOf(p) == last + 1, 3000),
                            p + " match=" + leader.matchIndexOf(p) + " next=" + leader.nextIndexOf(p));
                }
                int lag = other(l, 1);
                String lagId = "r" + (lag + 1);
                c.cut(l, lag);
                for (int i = 0; i < 20; i++) {
                    Check.isTrue(leader.submit(ev("n-" + i), null, 5000) instanceof ConsensusService.Committed, "con mayoría " + i);
                }
                Check.equal(last, leader.matchIndexOf(lagId), "el seguidor cortado no avanza");
                c.healAll();
                long last2 = leader.status().lastIndex();
                Check.isTrue(RaftHarness.waitFor(() -> leader.matchIndexOf(lagId) == last2, 5000), "se pone al día");
                Check.equal(leader.status().stateHash(), c.nodes[lag].status().stateHash(), "mismo estado");
            }
        });

        t.add("RF-27", "[jvm] El líder nuevo anexa y confirma un NO_OP de su término, que no es un evento de usuario", 60_000, () -> {
            try (JvmCluster c = new JvmCluster("rf27", 3, 50, 300, 600)) {
                c.startAll();
                int l = c.waitLeader(8000);
                RaftNode leader = c.nodes[l];
                Check.isTrue(RaftHarness.waitFor(() -> leader.status().commitIndex() >= 1, 3000), "NO_OP confirmado");
                LogEntry first = leader.storage().log().read(1);
                Check.equal(LogEntry.Kind.NO_OP, first.kind(), "tipo");
                Check.equal(leader.status().term(), first.epoch(), "término del líder");
                Check.equal(0L, leader.status().events(), "no cuenta como evento");
                Check.equal(leader.status().term(), leader.lastDecision().term(), "decidido en el término actual");
                Check.isTrue(leader.lastDecision().voters().size() >= 2, "mayoría de votantes: " + leader.lastDecision().voters());
            }
        });

        t.add("RF-33", "[jvm] Respuestas obsoletas, de otro peer o incoherentes no avanzan matchIndex ni commitIndex", 60_000, () -> {
            try (JvmCluster c = new JvmCluster("rf33", 3, 50, 300, 600)) {
                c.startAll();
                int l = c.waitLeader(8000);
                RaftNode leader = c.nodes[l];
                Check.isTrue(leader.submit(ev("x"), null, 5000) instanceof ConsensusService.Committed, "base");
                String p = "r" + (other(l, 0) + 1);
                String q = "r" + (other(l, 1) + 1);
                long term = leader.status().term();
                long last = leader.status().lastIndex();
                long match0 = leader.matchIndexOf(p);
                long commit0 = leader.status().commitIndex();
                leader.handleAppendResponse(p, ae(term - 1, "r" + (l + 1), last, term, commit0, List.of()),
                        new AppendEntriesResponse(term - 1, true, last + 50, 0, p));
                leader.handleAppendResponse(p, ae(term, "r" + (l + 1), last, term, commit0, List.of()),
                        new AppendEntriesResponse(term, true, last + 50, 0, p));
                leader.handleAppendResponse(p, ae(term, "r" + (l + 1), last, term, commit0, List.of()),
                        new AppendEntriesResponse(term, true, last, 0, q));
                Check.isTrue(leader.matchIndexOf(p) <= last, "match no supera el log: " + leader.matchIndexOf(p));
                Check.isTrue(leader.matchIndexOf(p) >= match0, "match no retrocede");
                Check.equal(commit0, leader.status().commitIndex(), "commit sin cambios");
                Check.equal(RaftRole.LEADER, leader.status().role(), "sigue líder");
            }
        });

        t.add("RF-34", "[jvm] Fallo crítico del WAL en el líder: deja de liderar, votar y confirmar; el resto continúa", 60_000, () -> {
            try (JvmCluster c = new JvmCluster("rf34", 3, 50, 300, 600)) {
                Map<Integer, AtomicBoolean> fail = new HashMap<>();
                for (int i = 0; i < 3; i++) {
                    AtomicBoolean b = new AtomicBoolean();
                    fail.put(i, b);
                    c.faults.put(i, what -> {
                        if (b.get()) {
                            throw new java.io.IOException("disco simulado con fallo: " + what);
                        }
                    });
                }
                c.startAll();
                int l = c.waitLeader(8000);
                RaftNode bad = c.nodes[l];
                Check.isTrue(bad.submit(ev("antes"), null, 5000) instanceof ConsensusService.Committed, "base");
                long commitBefore = bad.status().commitIndex();
                fail.get(l).set(true);
                ConsensusService.SubmitResult r = bad.submit(ev("durante"), null, 3000);
                Check.isTrue(!(r instanceof ConsensusService.Committed), "no confirma: " + r);
                Check.isTrue(bad.status().failure() != null, "marcado no operativo");
                Check.equal(RaftRole.FOLLOWER, bad.status().role(), "dejó de liderar");
                fail.get(l).set(false);
                Check.isTrue(bad.onRequestVote(new RequestVote(99, "r" + (other(l, 0) + 1), 1000, 99)) == null, "no vota");
                Check.isTrue(RaftHarness.waitFor(() -> {
                    int nl = c.leader();
                    return nl >= 0 && nl != l;
                }, 8000), "otro nodo es líder");
                RaftNode good = c.nodes[c.leader()];
                Check.isTrue(good.submit(ev("despues"), null, 5000) instanceof ConsensusService.Committed, "la mayoría sana confirma");
                Thread.sleep(500);
                Check.equal(commitBefore, bad.status().commitIndex(), "el nodo fallado no confirma nada más");
                Check.isTrue(bad.submit(ev("rechazo"), null, 500) instanceof ConsensusService.Rejected, "rechaza escrituras");
            }
        });
    }

    // ------------------------------------------------------------------ procesos independientes

    static void registerProcesses(TestRunner t) {
        t.suite("fase3-raft-procesos");

        t.add("RF-03", "[procesos] Tres procesos eligen un líder por TCP y todos lo reconocen", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf03", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Check.isTrue(l >= 0, "líder elegido");
                int leaders = 0;
                Set<String> views = new HashSet<>();
                for (int i = 0; i < 3; i++) {
                    Envelope s = c.status(i);
                    leaders += "leader".equals(s.get("role")) ? 1 : 0;
                    views.add(s.get("leader") + "@" + s.get("term"));
                    Check.equal("raft", s.get("algo"), "algo");
                }
                Check.equal(1, leaders, "un solo líder");
                Check.equal(1, views.size(), "misma vista: " + views);
                for (int i = 0; i < 3; i++) {
                    Check.isTrue(Files.exists(Path.of(RaftHarness.config(c.conf, c.id(i)).self().dataDir(), "wal", "wal.log")), "WAL propio de " + c.id(i));
                }
            }
        });

        t.add("RF-04", "[procesos] Máximo un líder por término a lo largo de varias caídas del líder (según los logs)", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf04", 3)) {
                c.startAll();
                for (int round = 0; round < 3; round++) {
                    int l = c.waitLeader(10_000);
                    Check.isTrue(l >= 0, "líder en la ronda " + round);
                    c.kill(l);
                    Check.isTrue(c.waitLeader(10_000) >= 0, "nuevo líder tras matar a " + c.id(l));
                    c.start(l);
                }
                Map<Long, Set<String>> byTerm = new HashMap<>();
                Matcher m = Pattern.compile("raft-(r\\d+): LEADER term=(\\d+)").matcher(c.allLogs());
                while (m.find()) {
                    byTerm.computeIfAbsent(Long.parseLong(m.group(2)), k -> new HashSet<>()).add(m.group(1));
                }
                Check.isTrue(byTerm.size() >= 4, "hubo al menos 4 términos con líder: " + byTerm);
                for (var e : byTerm.entrySet()) {
                    Check.equal(1, e.getValue().size(), "término " + e.getKey() + " con líderes " + e.getValue());
                }
            }
        });

        t.add("RF-13", "[procesos] Replicación de una entrada en los tres WAL independientes", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf13", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Envelope r = submitTo(c.addrs.get(l), ev("uno"), "rid-uno");
                Check.equal(MessageType.ACK_COMMITTED, r.type(), "confirmado");
                Check.isTrue(RaftHarness.waitFor(c::converged, 5000), "réplicas iguales");
                for (int i = 0; i < 3; i++) {
                    Check.equal(List.of("uno"), eids(c, i), "eventos en " + c.id(i));
                }
            }
        });

        t.add("RF-14", "[procesos] Replicación de 50 entradas secuenciales con índices crecientes", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf14", 3)) {
                c.startAll();
                c.waitLeader(10_000);
                List<Envelope> acks = commitN(c, "seq", 50);
                long prev = 0;
                for (Envelope a : acks) {
                    long idx = Long.parseLong(a.get("index"));
                    Check.isTrue(idx > prev, "índices crecientes");
                    prev = idx;
                }
                Check.isTrue(RaftHarness.waitFor(c::converged, 5000), "convergen");
                for (int i = 0; i < 3; i++) {
                    Check.equal(50, eids(c, i).size(), "50 eventos en " + c.id(i));
                }
            }
        });

        t.add("RF-23", "[procesos] Un seguidor aislado se queda atrás y se recupera por AppendEntries al reparar la red", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf23", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                int f = other(l, 0);
                c.isolate(f);
                commitN(c, "atras", 40);
                Check.isTrue(c.commit(f) < c.commit(l), "el aislado quedó atrás");
                c.healAll();
                Check.isTrue(RaftHarness.waitFor(c::converged, 10_000), "se pone al día sin copiar archivos");
                Check.equal(eids(c, l), eids(c, f), "mismos eventos");
            }
        });

        t.add("RF-25", "[procesos] Confirmación por mayoría con un seguidor caído (2 de 3)", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf25", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                c.kill(other(l, 0));
                Envelope r = submitTo(c.addrs.get(l), ev("mayoria"), "rid-m");
                Check.equal(MessageType.ACK_COMMITTED, r.type(), "confirmado con 2 de 3");
            }
        });

        t.add("RF-26", "[procesos] Sin quorum no hay ACK_COMMITTED y el commit del líder no avanza", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf26", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Check.isTrue(RaftHarness.waitFor(() -> c.commit(l) >= 1, 5000), "NO_OP confirmado");
                long commit0 = c.commit(l);
                c.kill(other(l, 0));
                c.kill(other(l, 1));
                Envelope r = submitTo(c.addrs.get(l), ev("sin-quorum"), "rid-q");
                Check.isTrue(r.type() == MessageType.ACK_PENDING || r.type() == MessageType.NOT_LEADER, "sin confirmación: " + r.type());
                Thread.sleep(1500);
                Check.equal(commit0, c.commit(l), "commit sin cambios");
                Check.isTrue(!eids(c, l).contains("sin-quorum"), "no visible");
            }
        });

        t.add("RF-30", "[procesos] Aplicación ordenada: el orden de GET_EVENTS sigue el orden de confirmación en todos", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf30", 3)) {
                c.startAll();
                c.waitLeader(10_000);
                commitN(c, "orden", 30);
                Check.isTrue(RaftHarness.waitFor(c::converged, 5000), "convergen");
                List<String> expected = new ArrayList<>();
                for (int i = 0; i < 30; i++) {
                    expected.add("orden-" + i);
                }
                for (int i = 0; i < 3; i++) {
                    Check.equal(expected, eids(c, i), "orden en " + c.id(i));
                }
            }
        });

        t.add("RF-31", "[procesos] Igualdad del prefijo confirmado: mismos eventos, índices y hash en las tres réplicas", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf31", 3)) {
                c.startAll();
                c.waitLeader(10_000);
                commitN(c, "prefijo", 60);
                Check.isTrue(RaftHarness.waitFor(c::converged, 5000), "convergen");
                Check.equal(eids(c, 0), eids(c, 1), "r1 = r2");
                Check.equal(eids(c, 1), eids(c, 2), "r2 = r3");
                Check.equal(c.hash(0), c.hash(2), "mismo hash");
            }
        });

        t.add("RF-32", "[procesos] Una entrada pendiente (sin mayoría) no aparece en GET_EVENTS", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf32", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                c.isolate(l);
                Envelope r = submitTo(c.addrs.get(l), ev("pendiente"), "rid-p");
                Check.isTrue(r.type() != MessageType.ACK_COMMITTED, "no confirmado: " + r.type());
                for (int i = 0; i < 3; i++) {
                    Check.isTrue(!eids(c, i).contains("pendiente"), "no visible en " + c.id(i));
                }
            }
        });

        t.add("RF-36", "[procesos] GET_STATUS real: algo, rol, término, líder e índices coherentes", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf36", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                commitN(c, "st", 3);
                Check.isTrue(RaftHarness.waitFor(c::converged, 5000), "convergen");
                Envelope s = c.status(l);
                Check.equal("raft", s.get("algo"), "algo");
                Check.equal("leader", s.get("role"), "rol");
                Check.equal(c.id(l), s.get("leader"), "se reconoce líder");
                Check.equal("4", s.get("x_commit"), "NO_OP + 3 eventos");
                Check.equal("3", s.get("x_events"), "eventos");
                Check.equal("ok", s.get("x_health"), "salud");
                Envelope f = c.status(other(l, 0));
                Check.equal("follower", f.get("role"), "rol del seguidor");
                Check.equal(s.get("term"), f.get("term"), "mismo término");
            }
        });

        t.add("RF-37", "[procesos] SUBMIT_EVENT a un seguidor responde NOT_LEADER con el líder y su dirección", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf37", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Envelope r = submitTo(c.addrs.get(other(l, 0)), ev("redir"), "rid-r");
                Check.equal(MessageType.NOT_LEADER, r.type(), "tipo");
                Check.equal(c.id(l), r.get("leader"), "líder");
                Check.equal(c.addrs.get(l), r.get("leader_addr"), "dirección del líder");
                Check.isTrue(!eids(c, l).contains("redir"), "no se ejecutó");
            }
        });

        t.add("RF-38", "[procesos] SUBMIT_EVENT por TCP al líder queda en el log de la mayoría", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf38", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Envelope r = submitTo(c.addrs.get(l), ev("tcp"), "rid-t");
                long idx = Long.parseLong(r.get("index"));
                int have = 0;
                for (int i = 0; i < 3; i++) {
                    have += Long.parseLong(c.status(i).get("x_last")) >= idx ? 1 : 0;
                }
                Check.isTrue(have >= 2, "en el log de " + have + " nodos");
            }
        });

        t.add("RF-39", "[procesos] ACK_COMMITTED real: llega después de la mayoría y con el índice correcto", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf39", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Envelope r = submitTo(c.addrs.get(l), ev("ack"), "rid-a");
                Check.equal(MessageType.ACK_COMMITTED, r.type(), "tipo");
                Check.equal(ev("ack").sha256(), r.get("hash"), "hash del evento");
                long idx = Long.parseLong(r.get("index"));
                Check.isTrue(c.commit(l) >= idx, "commit del líder >= índice");
                Check.isTrue(RaftHarness.waitFor(() -> c.commit(other(l, 0)) >= idx && c.commit(other(l, 1)) >= idx, 3000), "seguidores");
            }
        });

        t.add("RF-40", "[procesos] ACK_PENDING controlado: el líder aislado no bloquea al cliente ni confirma", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf40", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                c.isolate(l);
                long t0 = System.nanoTime();
                Envelope r = submitTo(c.addrs.get(l), ev("pend"), "rid-pe");
                long ms = (System.nanoTime() - t0) / 1_000_000;
                Check.equal(MessageType.ACK_PENDING, r.type(), "pendiente");
                Check.equal(ev("pend").sha256(), r.get("hash"), "hash");
                Check.isTrue(ms < 5000, "respuesta acotada: " + ms + " ms");
            }
        });

        t.add("RF-41", "[procesos] GET_EVENTS paginado (250 eventos) respeta 100 por página y next", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf41", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                RaftCli.LoadResult lr = RaftCli.runLoad(c.addrs, new TcpClient.Options(1000, 5000, 1, 0), 250, 4, 60);
                Check.equal(250, lr.committed(), "confirmados");
                try (V2Client v = new V2Client(TcpClient.forTarget(c.addrs.get(l), TcpClient.Options.defaults()), "t")) {
                    Envelope p1 = v.callIdempotent(v.newRequest(MessageType.GET_EVENTS, "from", "0", "limit", "100"));
                    Check.equal("100", p1.get("count"), "primera página");
                    Check.equal("100", p1.get("next"), "next");
                    Check.equal("local-committed", p1.get("x_scope"), "alcance declarado");
                    Envelope p3 = v.callIdempotent(v.newRequest(MessageType.GET_EVENTS, "from", "200", "limit", "100"));
                    Check.equal("50", p3.get("count"), "última página");
                    Envelope p4 = v.callIdempotent(v.newRequest(MessageType.GET_EVENTS, "from", "250", "limit", "100"));
                    Check.equal("0", p4.get("count"), "vacía");
                    Check.equal("250", p4.get("next"), "next se mantiene");
                }
                Check.equal(250, new HashSet<>(eids(c, l)).size(), "250 distintos");
            }
        });

        t.add("RF-42", "[procesos] Mismo eid y mismo hash: devuelve el índice original y no duplica", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf42", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Envelope a = submitTo(c.addrs.get(l), ev("dup"), "rid-d1");
                Envelope b = submitTo(c.addrs.get(l), ev("dup"), "rid-d2");
                Envelope b2 = submitTo(c.addrs.get(l), ev("dup"), "rid-d1");
                Check.equal(MessageType.ACK_COMMITTED, b.type(), "reintento confirmado");
                Check.equal(a.get("index"), b.get("index"), "índice original");
                Check.equal(a.get("index"), b2.get("index"), "mismo rid");
                Check.equal(List.of("dup"), eids(c, l), "un solo evento");
            }
        });

        t.add("RF-43", "[procesos] Mismo eid con otro contenido: ERROR y se conserva el original", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf43", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                submitTo(c.addrs.get(l), ev("eid-x"), "rid-x1");
                SyntheticEvent other = SyntheticEvent.of("eid-x", "sim-raft", 2, "synthetic.detection", Map.of("zone", "otra"));
                Envelope r = submitTo(c.addrs.get(l), other, "rid-x2");
                Check.equal(MessageType.ERROR, r.type(), "conflicto");
                Check.equal("INVALID_FIELD", r.get("code"), "código");
                try (RaftClient rc = c.client("x")) {
                    Check.equal(ev("eid-x").sha256(), rc.allEvents(c.addrs.get(l)).get(0).sha256(), "original");
                }
            }
        });

        t.add("RF-44", "[procesos] rid reutilizado para otro evento: ERROR, también después de reiniciar el clúster", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf44", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Check.equal(MessageType.ACK_COMMITTED, submitTo(c.addrs.get(l), ev("e1"), "rid-compartido").type(), "primero");
                Envelope r = submitTo(c.addrs.get(l), ev("e2"), "rid-compartido");
                Check.equal(MessageType.ERROR, r.type(), "conflicto de rid");
                for (int i = 0; i < 3; i++) {
                    c.kill(i);
                }
                c.startAll();
                int l2 = c.waitLeader(10_000);
                Envelope r2 = submitTo(c.addrs.get(l2), ev("e2"), "rid-compartido");
                Check.equal(MessageType.ERROR, r2.type(), "sigue en conflicto tras reiniciar");
                Check.equal(List.of("e1"), eids(c, l2), "solo e1");
            }
        });

        t.add("RF-45", "[procesos] Cliente Python (nodes/python/client.py) envía a un seguidor y sigue NOT_LEADER solo con --config", PROC_TIMEOUT, () -> {
            String py = InteropTest.python();
            if (py == null) {
                throw new TestRunner.Pending("Python 3 no disponible");
            }
            try (ProcCluster c = new ProcCluster("rf45", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                // Sin configuración autorizada no se sigue la redirección.
                Procs.Result r0 = Procs.run("rf45-py0", 60_000, List.of(py, "-m", "nodes.python.client", c.addrs.get(other(l, 0)),
                        "submit-synthetic"));
                Check.isTrue(r0.output().contains("type=NOT_LEADER"), "sin --config: " + r0.output());
                Procs.Result r = Procs.run("rf45-py", 60_000, List.of(py, "-m", "nodes.python.client", c.addrs.get(other(l, 0)),
                        "submit-synthetic", "--config", c.conf.toString()));
                Check.isTrue(r.output().contains("type=ACK_COMMITTED"), "salida: " + r.output());
            }
        });

        t.add("RF-46", "[procesos] Cliente Java (Client y RaftCli) hacia el clúster Raft", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf46", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Procs.Result r = Procs.run("rf46-client", 30_000, List.of(InteropTest.java(), "-cp", "build/java", "Client",
                        c.addrs.get(l), "submit-synthetic"));
                Check.isTrue(r.output().contains("type=ACK_COMMITTED"), "Client: " + r.output());
                String nodes = c.addrs.get(other(l, 0)) + "," + c.addrs.get(other(l, 1)) + "," + c.addrs.get(l);
                Procs.Result r2 = Procs.run("rf46-raftcli", 30_000, List.of(InteropTest.java(), "-cp", "build/java",
                        "sentinel.consensus.raft.RaftCli", "--nodes", nodes, "submit", "--count", "2"));
                Check.equal(0, r2.exitCode(), "RaftCli: " + r2.output());
                Check.isTrue(r2.output().contains("redirecciones=1"), "siguió NOT_LEADER: " + r2.output());
            }
        });

        t.add("RF-47", "[procesos] Cliente Go (nodes/go/cmd/client) envía a un seguidor y sigue NOT_LEADER solo con -config", PROC_TIMEOUT, () -> {
            String go = InteropTest.go();
            if (go == null) {
                throw new TestRunner.Pending("Go no está instalado en esta máquina");
            }
            try (ProcCluster c = new ProcCluster("rf47", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Procs.Result r = Procs.run("rf47-go", 100_000, List.of(go, "run", "./nodes/go/cmd/client", "-target",
                        c.addrs.get(other(l, 0)), "-config", c.conf.toString(), "submit-synthetic"));
                Check.isTrue(r.output().contains("type=ACK_COMMITTED"), "salida: " + r.output());
            }
        });

        t.add("RF-48", "[procesos] Caída de un seguidor: el clúster sigue confirmando", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf48", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                c.kill(other(l, 1));
                commitN(c, "sigue", 20);
                Check.equal(20, eids(c, l).size(), "20 confirmados con 2 de 3");
            }
        });

        t.add("RF-49", "[procesos] Caída del líder: se elige otro en un término mayor (se mide el tiempo)", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf49", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                commitN(c, "antes", 5);
                long term = Long.parseLong(c.status(l).get("term"));
                long t0 = System.nanoTime();
                c.kill(l);
                int l2 = c.waitLeader(10_000);
                long ms = (System.nanoTime() - t0) / 1_000_000;
                Check.isTrue(l2 >= 0 && l2 != l, "nuevo líder");
                Check.isTrue(Long.parseLong(c.status(l2).get("term")) > term, "término mayor");
                Check.equal(5, eids(c, l2).size(), "conserva lo confirmado");
                System.out.println("    RF-49 tiempo de nueva elección: " + ms + " ms");
            }
        });

        t.add("RF-50", "[procesos] Caída del líder con una operación pendiente: el reintento la confirma una sola vez", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf50", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                c.isolate(l);
                Envelope r = submitTo(c.addrs.get(l), ev("en-vuelo"), "rid-v");
                Check.isTrue(r.type() != MessageType.ACK_COMMITTED, "pendiente: " + r.type());
                c.kill(l);
                c.healAll();
                Check.isTrue(c.waitLeader(10_000) >= 0, "nuevo líder");
                try (RaftClient rc = c.client("retry")) {
                    RaftClient.SubmitOutcome o = rc.submit(ev("en-vuelo"), 40, 100);
                    Check.isTrue(o.committed(), "reintento confirmado: " + o.error());
                }
                c.start(l);
                Check.isTrue(RaftHarness.waitFor(c::converged, 10_000), "convergen");
                for (int i = 0; i < 3; i++) {
                    Check.equal(1L, eids(c, i).stream().filter("en-vuelo"::equals).count(), "una sola vez en " + c.id(i));
                }
            }
        });

        t.add("RF-51", "[procesos] El líder anterior reinicia como follower y se pone al día", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf51", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                c.kill(l);
                int l2 = c.waitLeader(10_000);
                commitN(c, "nuevo", 15);
                c.start(l);
                Check.isTrue(RaftHarness.waitFor(c::converged, 10_000), "se pone al día");
                Envelope s = c.status(l);
                Check.equal("follower", s.get("role"), "vuelve como follower");
                Check.equal(c.id(l2), s.get("leader"), "reconoce al líder nuevo");
            }
        });

        t.add("RF-52", "[procesos] Reinicio de un seguidor: recupera término, WAL y estado y recibe lo que falta (se mide)", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf52", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                int f = other(l, 0);
                commitN(c, "a", 10);
                c.kill(f);
                commitN(c, "b", 100);
                long t0 = System.nanoTime();
                c.start(f);
                Check.isTrue(RaftHarness.waitFor(() -> c.commit(f) == c.commit(l) && c.converged(), 15_000), "al día");
                long ms = (System.nanoTime() - t0) / 1_000_000;
                Check.equal(110, eids(c, f).size(), "110 eventos");
                System.out.println("    RF-52 recuperación del seguidor (arranque + 100 entradas): " + ms + " ms");
            }
        });

        t.add("RF-53", "[procesos] Pérdida de quorum (2 de 3 caídos): no hay líder ni confirmaciones", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf53", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                int keep = other(l, 0);
                c.kill(l);
                c.kill(other(l, 1));
                Thread.sleep(2000);
                Envelope s = c.status(keep);
                Check.isTrue(!"leader".equals(s.get("role")), "no hay líder");
                Envelope r = submitTo(c.addrs.get(keep), ev("q"), "rid-q");
                Check.isTrue(r.type() != MessageType.ACK_COMMITTED, "sin confirmación: " + r.type());
            }
        });

        t.add("RF-54", "[procesos] Recuperación del quorum: al volver un nodo hay líder y se confirma", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf54", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                int a = other(l, 0);
                c.kill(l);
                c.kill(other(l, 1));
                Thread.sleep(1500);
                c.start(l);
                Check.isTrue(c.waitLeader(10_000) >= 0, "líder con 2 de 3");
                commitN(c, "vuelta", 5);
                Check.equal(5, eids(c, a).size(), "confirmados");
            }
        });

        t.add("RF-55", "[procesos] Partición controlada: la mayoría elige otro líder en un término mayor", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf55", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                long term = Long.parseLong(c.status(l).get("term"));
                c.isolate(l);
                int a = other(l, 0);
                int b = other(l, 1);
                Check.isTrue(RaftHarness.waitFor(() -> {
                    Envelope s = c.status(a);
                    Envelope s2 = c.status(b);
                    return s != null && s2 != null && ("leader".equals(s.get("role")) || "leader".equals(s2.get("role")))
                            && Long.parseLong(s.get("term")) > term;
                }, 10_000), "la mayoría tiene líder nuevo");
            }
        });

        t.add("RF-56", "[procesos] Un líder aislado no confirma entradas nuevas", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf56", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                // Esperamos a que el NO_OP del líder ya esté confirmado: así el aislamiento no corta una ronda en curso.
                Check.isTrue(RaftHarness.waitFor(() -> c.commit(l) >= 1, 5000), "NO_OP confirmado");
                long commit0 = c.commit(l);
                c.isolate(l);
                Envelope r = submitTo(c.addrs.get(l), ev("aislado"), "rid-ai");
                Check.isTrue(r.type() != MessageType.ACK_COMMITTED, "no confirmado: " + r.type());
                Thread.sleep(1000);
                Check.equal(commit0, c.commit(l), "commit del aislado sin cambios");
            }
        });

        t.add("RF-57", "[procesos] Al reparar la partición el líder viejo cede, descarta lo no confirmado y converge", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf57", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                c.isolate(l);
                Check.equal(MessageType.ACK_PENDING, submitTo(c.addrs.get(l), ev("perdido"), "rid-pp").type(), "anexado sin mayoría");
                int a = other(l, 0);
                int b = other(l, 1);
                Check.isTrue(RaftHarness.waitFor(() -> {
                    Envelope s = c.status(a);
                    Envelope s2 = c.status(b);
                    return s != null && s2 != null && ("leader".equals(s.get("role")) || "leader".equals(s2.get("role")));
                }, 10_000), "líder en la mayoría");
                try (RaftClient rc = new RaftClient(List.of(c.addrs.get(a), c.addrs.get(b)), "p", new TcpClient.Options(500, 3000, 1, 0))) {
                    for (int i = 0; i < 5; i++) {
                        Check.isTrue(rc.submit(ev("mayoria-" + i), 40, 100).committed(), "mayoría confirma " + i);
                    }
                }
                c.healAll();
                Check.isTrue(RaftHarness.waitFor(c::converged, 10_000), "convergen");
                Check.isTrue(!"leader".equals(c.status(l).get("role")) || c.agreedLeader() == l, "sin dos líderes");
                List<String> ev0 = eids(c, l);
                Check.isTrue(!ev0.contains("perdido"), "no visible como confirmado");
                Check.equal(eids(c, a), ev0, "mismo historial");
                Check.isTrue(RaftHarness.waitFor(() -> c.status(l).get("x_last").equals(c.status(a).get("x_last")), 5000),
                        "el log del líder viejo quedó igual al de la mayoría");
                byte[] wal = Files.readAllBytes(Path.of(RaftHarness.config(c.conf, c.id(l)).self().dataDir(), "wal", "wal.log"));
                Check.isTrue(!new String(wal, java.nio.charset.StandardCharsets.ISO_8859_1).contains("perdido"),
                        "la entrada no confirmada se truncó del WAL del líder viejo");
            }
        });

        t.add("RF-58", "[procesos] Caída y reinicio de todo el clúster: se conservan eventos, índices y hash", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf58", 3)) {
                c.startAll();
                c.waitLeader(10_000);
                commitN(c, "dur", 30);
                Check.isTrue(RaftHarness.waitFor(c::converged, 5000), "convergen");
                String hash = c.hash(0);
                List<String> before = eids(c, 0);
                for (int i = 0; i < 3; i++) {
                    c.kill(i);
                }
                c.startAll();
                Check.isTrue(c.waitLeader(10_000) >= 0, "nuevo líder");
                for (int i = 0; i < 3; i++) {
                    Check.equal(before, eids(c, i), "eventos en " + c.id(i));
                }
                commitN(c, "post", 3);
                Check.isTrue(RaftHarness.waitFor(c::converged, 5000), "convergen otra vez");
                Check.isTrue(!hash.equals(c.hash(0)), "el estado siguió avanzando");
            }
        });

        t.add("RF-59", "[procesos] Clientes concurrentes con reintentos del mismo eid: ningún evento duplicado", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf59", 3)) {
                c.startAll();
                c.waitLeader(10_000);
                List<String> errors = new CopyOnWriteArrayList<>();
                ExecutorService pool = Executors.newFixedThreadPool(8);
                for (int k = 0; k < 8; k++) {
                    final int cid = k;
                    pool.submit(() -> {
                        try (RaftClient rc = c.client("c" + cid)) {
                            rc.findLeader();
                            // Cada cliente envía 40 eventos; los clientes pares repiten los eventos de su vecino.
                            int base = cid % 2 == 0 ? cid : cid - 1;
                            for (int i = 0; i < 40; i++) {
                                RaftClient.SubmitOutcome o = rc.submit(ev("cc-" + base + "-" + i), 40, 100);
                                if (!o.committed()) {
                                    errors.add(cid + ":" + i + " " + o.error());
                                }
                            }
                        }
                    });
                }
                pool.shutdown();
                pool.awaitTermination(90, TimeUnit.SECONDS);
                Check.isTrue(errors.isEmpty(), "errores: " + errors);
                Check.isTrue(RaftHarness.waitFor(c::converged, 5000), "convergen");
                List<String> all = eids(c, 0);
                Check.equal(160, all.size(), "4 grupos x 40 eventos distintos");
                Check.equal(160, new HashSet<>(all).size(), "sin duplicados");
            }
        });

        t.add("RF-60", "[procesos] Convergencia del hash de estado para el mismo prefijo confirmado tras carga", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("rf60", 3)) {
                c.startAll();
                c.waitLeader(10_000);
                RaftCli.LoadResult r = RaftCli.runLoad(c.addrs, new TcpClient.Options(1000, 5000, 1, 0), 300, 6, 60);
                Check.equal(300, r.committed(), "confirmados");
                Check.isTrue(RaftHarness.waitFor(c::converged, 5000), "mismo commit, applied y hash en los tres");
            }
        });
    }
}
