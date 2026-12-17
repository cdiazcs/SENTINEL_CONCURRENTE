package sentinel.consensus.multipaxos;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import sentinel.consensus.ConsensusService;
import sentinel.consensus.multipaxos.MultiPaxosHarness.JvmCluster;
import sentinel.consensus.multipaxos.MultiPaxosHarness.ProcCluster;
import sentinel.consensus.multipaxos.MultiPaxosRpcCodec.Parsed;
import sentinel.consensus.multipaxos.MultiPaxosRpcCodec.SlotValue;
import sentinel.consensus.raft.RaftClient;
import sentinel.event.SyntheticEvent;
import sentinel.interop.InteropTest;
import sentinel.protocol.v2.Envelope;
import sentinel.protocol.v2.MessageType;
import sentinel.protocol.v2.V2Client;
import sentinel.storage.LogEntry;
import sentinel.storage.MultiPaxosAcceptorStore.Accepted;
import sentinel.storage.PersistenceHarness;
import sentinel.storage.StorageException;
import sentinel.testkit.Check;
import sentinel.testkit.Procs;
import sentinel.testkit.TestRunner;
import sentinel.transport.TcpClient;

import static sentinel.consensus.multipaxos.MultiPaxosHarness.ev;
import static sentinel.consensus.multipaxos.MultiPaxosHarness.waitFor;

// Pruebas de la Fase IV (Multi-Paxos): unidad, nodos reales dentro de la JVM con TCP y procesos independientes.
public final class MultiPaxosTest {
    private MultiPaxosTest() {
    }

    static final long PROC_TIMEOUT = 120_000;

    static LogEntry val(long slot, String eid, String rid) {
        return LogEntry.event(slot, 1, ev(eid), rid, null);
    }

    static SlotValue a(long slot, LogEntry e) {
        return new SlotValue(slot, false, null, e);
    }

    static SlotValue d(long slot, LogEntry e) {
        return new SlotValue(slot, true, null, e);
    }

    static Parsed rpc(MultiPaxosNode n, String body) {
        return MultiPaxosRpcCodec.parse(n.handleRpc(body));
    }

    // Un nodo de un clúster de 3 con plazos muy largos: nunca intenta liderar y sirve para probar el aceptador.
    static JvmCluster single(String name) throws Exception {
        JvmCluster c = new JvmCluster(name, 3, 100, 60_000, 120_000);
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

    static List<String> eids(MultiPaxosNode n) {
        List<String> out = new ArrayList<>();
        long from = 0;
        while (true) {
            var page = n.stateMachine().page(from, 100);
            if (page.events().isEmpty()) {
                return out;
            }
            page.events().forEach(e -> out.add(e.eid()));
            from = page.next();
        }
    }

    static List<Envelope> commitN(ProcCluster c, String prefix, int n) {
        List<Envelope> out = new ArrayList<>();
        try (RaftClient rc = c.client("w-" + prefix)) {
            rc.findLeader();
            for (int i = 0; i < n; i++) {
                RaftClient.SubmitOutcome o = rc.submit(ev(prefix + "-" + i), 40, 100);
                Check.isTrue(o.committed(), "evento " + i + " sin confirmar: " + o.error() + " " + o.reply());
                out.add(o.reply());
            }
        }
        return out;
    }

    static int other(int leader, int k) {
        int j = 0;
        for (int i = 0; i < 3; i++) {
            if (i != leader && j++ == k) {
                return i;
            }
        }
        throw new IllegalArgumentException();
    }

    public static void register(TestRunner t) {
        registerUnit(t);
        registerJvm(t);
        registerProcesses(t);
    }

    // ------------------------------------------------------------------ unidad

    static void registerUnit(TestRunner t) {
        t.suite("fase4-multipaxos-unidad");

        t.add("MP-01", "Orden total de ballots: primero el contador y luego el id del nodo", () -> {
            Ballot a1 = new Ballot(1, "p1");
            Ballot b1 = new Ballot(1, "p2");
            Ballot a2 = new Ballot(2, "p1");
            Check.isTrue(Ballot.ZERO.compareTo(a1) < 0 && a1.compareTo(b1) < 0 && b1.compareTo(a2) < 0, "0 < 1.p1 < 1.p2 < 2.p1");
            Check.isTrue(a2.greaterThan(b1) && !b1.greaterThan(a2) && a1.atLeast(new Ballot(1, "p1")), "relaciones");
            Check.equal(b1, Ballot.parse(b1.wire()), "ida y vuelta por el texto");
            Check.throwsType(IllegalArgumentException.class, () -> Ballot.parse("x.p1"), "contador inválido");
            Check.throwsType(IllegalArgumentException.class, () -> new Ballot(3, "-"), "nodo inválido");
        });

        t.add("MP-02", "Unicidad de ballots: dos nodos nunca generan el mismo y no hay desborde silencioso", () -> {
            Ballot seen = new Ballot(7, "p3");
            Ballot x = Ballot.nextAbove(seen, 2, "p1");
            Ballot y = Ballot.nextAbove(seen, 2, "p2");
            Check.isTrue(!x.equals(y) && x.greaterThan(seen) && y.greaterThan(seen), "distintos y mayores: " + x + " " + y);
            Check.equal(10L, Ballot.nextAbove(seen, 9, "p1").counter(), "supera también al contador propio");
            Check.throwsType(ArithmeticException.class, () -> Ballot.nextAbove(new Ballot(Long.MAX_VALUE, "p9"), 0, "p1"),
                    "desborde detectado");
        });

        t.add("MP-03", "El contador de ballots persiste: tras reabrir nunca se reutiliza uno anterior", () -> {
            Path dir = PersistenceHarness.freshDir("mp03");
            try (PaxosJournal j = PaxosJournal.open(dir, "c", "p1", 0)) {
                j.saveCounter(5);
                Check.throwsType(StorageException.class, () -> j.saveCounter(5), "no puede repetirse");
            }
            try (PaxosJournal j = PaxosJournal.open(dir, "c", "p1", 0)) {
                Check.equal(5L, j.counter(), "contador recuperado");
                Check.isTrue(Ballot.nextAbove(Ballot.ZERO, j.counter(), "p1").counter() > 5, "el siguiente es mayor");
            }
        });

        t.add("MP-04", "Promesas recuperadas al reabrir; registro final incompleto descartado; daño intermedio detectado", () -> {
            Path dir = PersistenceHarness.freshDir("mp04");
            try (PaxosJournal j = PaxosJournal.open(dir, "c", "p1", 0)) {
                j.promise(new Ballot(3, "p2"));
                j.saveAccepted(List.of(new Accepted(1, "3.p2", val(1, "e1", "r1"))));
                Check.throwsType(StorageException.class, () -> j.promise(new Ballot(2, "p3")), "la promesa no baja");
            }
            Path f = dir.resolve(PaxosJournal.FILE);
            // Simulamos una caída a mitad de un registro: bytes sueltos al final.
            Files.write(f, new byte[] {0, 0, 1, 0, 9, 9}, StandardOpenOption.APPEND);
            try (PaxosJournal j = PaxosJournal.open(dir, "c", "p1", 0)) {
                Check.equal(new Ballot(3, "p2"), j.promised(), "promesa recuperada");
                Check.isTrue(j.accepted(1).isPresent(), "aceptado recuperado");
                Check.isTrue(j.recoveredTornTail(), "cola incompleta detectada");
            }
            byte[] raw = Files.readAllBytes(f);
            raw[raw.length - 5] ^= 0x55;
            Files.write(f, raw);
            StorageException e = Check.throwsType(StorageException.class, () -> PaxosJournal.open(dir, "c", "p1", 0), "daño");
            Check.equal(StorageException.Kind.CORRUPTED, e.kind(), "tipo de error");
            StorageException other = Check.throwsType(StorageException.class, () -> PaxosJournal.open(dir.resolveSibling(dir.getFileName()), "c", "p9", 0), "otro nodo");
            Check.isTrue(other.kind() == StorageException.Kind.CORRUPTED || other.kind() == StorageException.Kind.NODE_MISMATCH, "rechazado");
        });

        t.add("MP-12", "Votos duplicados o de no miembros no cuentan para la mayoría", () -> {
            Path dir = PersistenceHarness.freshDir("mp12");
            Path conf = MultiPaxosHarness.writeConfig(dir, MultiPaxosHarness.ports(3), 100, 500, 1000, 1000);
            MultiPaxosConfig cfg = MultiPaxosHarness.config(conf, "p1");
            MultiPaxosNode.Proposal p = new MultiPaxosNode.Proposal(1, val(1, "e", "r"));
            Check.isTrue(!MultiPaxosNode.addVote(p, "p1", cfg), "1 de 3");
            Check.isTrue(!MultiPaxosNode.addVote(p, "p1", cfg), "el mismo voto otra vez no suma");
            Check.isTrue(!MultiPaxosNode.addVote(p, "intruso", cfg), "un no miembro no suma");
            Check.equal(1, p.acks.size(), "un solo votante");
            Check.isTrue(MultiPaxosNode.addVote(p, "p3", cfg), "2 de 3 distintos: mayoría");
        });

        t.add("MP-45", "Códec MPX/1: campos exactos, CRC de cada valor y límite de 65536 bytes", () -> {
            Check.throwsType(IllegalArgumentException.class, () -> MultiPaxosRpcCodec.parse("MPX/1 PREPARE b=1.p1 from=p1"), "falta slot");
            Check.throwsType(IllegalArgumentException.class, () -> MultiPaxosRpcCodec.parse("MPX/1 PREPARE b=1.p1 from=p1 slot=1 slot=2"), "repetido");
            String ok = MultiPaxosRpcCodec.accept(new Ballot(1, "p1"), "p1", 0, List.of(a(1, val(1, "e", "r"))));
            Check.equal(1, MultiPaxosRpcCodec.parse(ok).values().size(), "un valor");
            String bad = ok.substring(0, ok.length() - 6) + (ok.endsWith("AAAA") ? "BBBB" : "AAAA") + ok.substring(ok.length() - 2);
            Check.throwsType(IllegalArgumentException.class, () -> MultiPaxosRpcCodec.parse(bad), "CRC del valor");
            List<SlotValue> many = new ArrayList<>();
            for (int i = 1; i <= 400; i++) {
                many.add(a(i, val(i, "evento-grande-" + i, "r" + i)));
            }
            Check.throwsType(IllegalArgumentException.class, () -> MultiPaxosRpcCodec.accept(new Ballot(1, "p1"), "p1", 0, many),
                    "no se arma un mensaje de más de 65536 bytes");
        });
    }

    // ------------------------------------------------------------------ nodos reales en la JVM

    static void registerJvm(TestRunner t) {
        t.suite("fase4-multipaxos-jvm");

        t.add("MP-05", "[jvm] PREPARE con un ballot menor que la promesa se rechaza y la promesa no cambia", () -> {
            try (JvmCluster c = single("mp05")) {
                MultiPaxosNode n = c.nodes[0];
                Check.equal("1", rpc(n, MultiPaxosRpcCodec.prepare(new Ballot(5, "p2"), "p2", 1)).get("ok"), "5.p2 aceptado");
                Parsed r = rpc(n, MultiPaxosRpcCodec.prepare(new Ballot(4, "p3"), "p3", 1));
                Check.equal("0", r.get("ok"), "4.p3 rechazado");
                Check.equal("5.p2", r.get("promised"), "informa la promesa vigente");
                Check.equal(new Ballot(5, "p2"), n.status().promised(), "promesa intacta");
            }
        });

        t.add("MP-06", "[jvm] PREPARE válido: se guarda la promesa antes de responder y se informan los valores aceptados", () -> {
            try (JvmCluster c = single("mp06")) {
                MultiPaxosNode n = c.nodes[0];
                Check.equal("1", rpc(n, MultiPaxosRpcCodec.accept(new Ballot(1, "p2"), "p2", 0, List.of(a(1, val(1, "x", "rx"))))).get("ok"), "aceptado");
                Parsed r = rpc(n, MultiPaxosRpcCodec.prepare(new Ballot(2, "p3"), "p3", 1));
                Check.equal("1", r.get("ok"), "promesa");
                Check.equal(1, r.values().size(), "informa el aceptado");
                Check.equal(new Ballot(1, "p2"), r.values().get(0).ballot(), "con su ballot");
                Check.equal(new Ballot(2, "p3"), n.journal().promised(), "promesa en el journal");
                c.stop(0);
                try (PaxosJournal j = PaxosJournal.open(Path.of(c.cfg(0).self().dataDir(), "metadata"), "mptest", "p1", 0)) {
                    Check.equal(new Ballot(2, "p3"), j.promised(), "promesa en disco");
                }
            }
        });

        t.add("MP-07", "[jvm] Sin una mayoría de PROMISE no hay líder; con la mayoría sí", () -> {
            try (JvmCluster c = new JvmCluster("mp07", 3, 50, 200, 400)) {
                c.start(0);
                Thread.sleep(1500);
                Check.equal(-1, c.leader(), "un nodo de tres no lidera");
                Check.isTrue(c.nodes[0].metrics().get("elections") >= 2, "intentó la fase 1");
                c.start(1);
                Check.isTrue(c.waitLeader(5000) >= 0, "con 2 de 3 hay líder");
            }
        });

        t.add("MP-08", "[jvm] El nuevo líder adopta el valor aceptado con el mayor ballot de las promesas", () -> {
            try (JvmCluster c = new JvmCluster("mp08", 3, 50, 60_000, 120_000)) {
                c.start(0);
                c.start(1);
                // p1 aceptó Y con 2.p3; p2 aceptó X con 1.p3 (p3 está caído).
                rpc(c.nodes[1], MultiPaxosRpcCodec.accept(new Ballot(1, "p3"), "p3", 0, List.of(a(1, val(1, "valor-x", "rx")))));
                rpc(c.nodes[0], MultiPaxosRpcCodec.accept(new Ballot(2, "p3"), "p3", 0, List.of(a(1, val(1, "valor-y", "ry")))));
                Check.isTrue(MultiPaxosHarness.elect(c.nodes[1], () -> c.nodes[1].status().decided() >= 1, 8000), "slot 1 decidido");
                Check.equal(List.of("valor-y"), eids(c.nodes[1]), "se eligió Y (mayor ballot), no X");
                Check.isTrue(waitFor(() -> eids(c.nodes[0]).equals(List.of("valor-y")), 5000), "el otro aceptador aprende Y");
            }
        });

        t.add("MP-09", "[jvm] ACCEPT válido: se guarda antes de responder y el resumen coincide con lo enviado", () -> {
            try (JvmCluster c = single("mp09")) {
                MultiPaxosNode n = c.nodes[0];
                List<SlotValue> vs = List.of(a(3, val(3, "c", "rc")), a(1, val(1, "a", "ra")));
                Parsed r = rpc(n, MultiPaxosRpcCodec.accept(new Ballot(1, "p2"), "p2", 0, vs));
                Check.equal("1", r.get("ok"), "aceptado");
                Check.equal(MultiPaxosRpcCodec.digest(vs), r.get("digest"), "resumen");
                Check.isTrue(n.journal().accepted(1).isPresent() && n.journal().accepted(3).isPresent(), "en el journal, en cualquier orden");
                Check.equal(0L, n.status().decided(), "aceptar no es decidir");
            }
        });

        t.add("MP-10", "[jvm] ACCEPT con un ballot menor que la promesa se rechaza y no se guarda", () -> {
            try (JvmCluster c = single("mp10")) {
                MultiPaxosNode n = c.nodes[0];
                rpc(n, MultiPaxosRpcCodec.prepare(new Ballot(5, "p2"), "p2", 1));
                Parsed r = rpc(n, MultiPaxosRpcCodec.accept(new Ballot(4, "p3"), "p3", 0, List.of(a(1, val(1, "viejo", "rv")))));
                Check.equal("0", r.get("ok"), "rechazado");
                Check.isTrue(n.journal().accepted(1).isEmpty(), "no se guardó");
            }
        });

        t.add("MP-11", "[jvm] Lo aceptado está en disco cuando sale ACCEPTED (se relee el journal tras cerrar)", () -> {
            try (JvmCluster c = single("mp11")) {
                rpc(c.nodes[0], MultiPaxosRpcCodec.accept(new Ballot(2, "p2"), "p2", 0, List.of(a(1, val(1, "d", "rd")))));
                c.stop(0);
                try (PaxosJournal j = PaxosJournal.open(Path.of(c.cfg(0).self().dataDir(), "metadata"), "mptest", "p1", 0)) {
                    Check.equal("2.p2", j.accepted(1).orElseThrow().ballot(), "ballot del aceptado");
                    Check.equal("d", j.accepted(1).orElseThrow().value().opId(), "valor del aceptado");
                }
            }
        });

        t.add("MP-13", "[jvm] Decisión por mayoría: con 2 de 3 se confirma y la prueba lista votantes distintos", () -> {
            try (JvmCluster c = new JvmCluster("mp13", 3, 50, 200, 400)) {
                c.start(0);
                c.start(1);
                int l = c.waitLeader(5000);
                ConsensusService.SubmitResult r = c.nodes[l].submit(ev("mayoria"), "rid-m", 3000);
                Check.isTrue(r instanceof ConsensusService.Committed, "confirmado: " + r);
                ConsensusService.CommitProof p = ((ConsensusService.Committed) r).proof();
                Check.equal("multipaxos", p.algorithm(), "algoritmo");
                Check.equal(2, new HashSet<>(p.voters()).size(), "dos aceptadores distintos");
                Check.equal(2, p.quorum(), "mayoría de 3");
            }
        });

        t.add("MP-14", "[jvm] Sin mayoría no hay decisión: el líder aislado no confirma ni aplica", () -> {
            try (JvmCluster c = new JvmCluster("mp14", 3, 50, 200, 400)) {
                c.startAll();
                int l = c.waitLeader(5000);
                Check.isTrue(c.nodes[l].submit(ev("antes"), "rid-a", 3000) instanceof ConsensusService.Committed, "antes");
                long decided = c.nodes[l].status().decided();
                c.cut(l, (l + 1) % 3);
                c.cut(l, (l + 2) % 3);
                ConsensusService.SubmitResult r = c.nodes[l].submit(ev("aislado"), "rid-x", 800);
                Check.isTrue(!(r instanceof ConsensusService.Committed), "no confirma: " + r);
                Thread.sleep(500);
                Check.equal(decided, c.nodes[l].status().decided(), "nada nuevo decidido en el aislado");
                Check.isTrue(!eids(c.nodes[l]).contains("aislado"), "no se aplicó");
            }
        });

        t.add("MP-15", "[jvm] Ningún slot decide dos valores: tras cambios de líder con carga, todos los WAL coinciden slot a slot", () -> {
            try (JvmCluster c = new JvmCluster("mp15", 3, 30, 150, 300)) {
                c.startAll();
                AtomicInteger seq = new AtomicInteger();
                for (int round = 0; round < 3; round++) {
                    int l = c.waitLeader(5000);
                    Check.isTrue(l >= 0, "líder en la ronda " + round);
                    ExecutorService pool = Executors.newFixedThreadPool(4);
                    List<Future<?>> fs = new ArrayList<>();
                    for (int k = 0; k < 4; k++) {
                        fs.add(pool.submit(() -> {
                            for (int i = 0; i < 15; i++) {
                                int n = seq.incrementAndGet();
                                for (MultiPaxosNode node : c.nodes) {
                                    if (node != null && node.submit(ev("u-" + n), "rid-u-" + n, 500) instanceof ConsensusService.Committed) {
                                        break;
                                    }
                                }
                            }
                        }));
                    }
                    Thread.sleep(80);
                    c.stop(l);
                    for (Future<?> f : fs) {
                        f.get(60, TimeUnit.SECONDS);
                    }
                    pool.shutdown();
                    c.start(l);
                }
                Check.isTrue(waitFor(() -> {
                    long d0 = c.nodes[0].status().decided();
                    return d0 > 0 && d0 == c.nodes[1].status().decided() && d0 == c.nodes[2].status().decided();
                }, 15_000), "convergen");
                long n = c.nodes[0].status().decided();
                List<LogEntry> w0 = c.nodes[0].storage().log().readRange(1, n);
                for (int i = 1; i < 3; i++) {
                    Check.equal(w0, c.nodes[i].storage().log().readRange(1, n), "WAL de p" + (i + 1) + " igual slot a slot");
                }
                Check.equal(eids(c.nodes[0]).size(), new HashSet<>(eids(c.nodes[0])).size(), "sin eventos duplicados");
            }
        });

        t.add("MP-16", "[jvm] Un aceptador reiniciado conserva promesa y aceptados y sigue rechazando ballots menores", () -> {
            try (JvmCluster c = single("mp16")) {
                rpc(c.nodes[0], MultiPaxosRpcCodec.accept(new Ballot(4, "p2"), "p2", 0, List.of(a(1, val(1, "k", "rk")))));
                c.stop(0);
                c.start(0);
                Check.equal(new Ballot(4, "p2"), c.nodes[0].status().promised(), "promesa");
                Check.isTrue(c.nodes[0].journal().accepted(1).isPresent(), "aceptado");
                Check.equal("0", rpc(c.nodes[0], MultiPaxosRpcCodec.prepare(new Ballot(3, "p3"), "p3", 1)).get("ok"), "3.p3 rechazado");
            }
        });

        t.add("MP-21", "[jvm] Slots decididos fuera de orden: se aplican solo cuando el prefijo es continuo", () -> {
            try (JvmCluster c = single("mp21")) {
                MultiPaxosNode n = c.nodes[0];
                rpc(n, MultiPaxosRpcCodec.accept(new Ballot(1, "p2"), "p2", 0, List.of(d(2, val(2, "segundo", "r2")))));
                Thread.sleep(200);
                Check.equal(0L, n.status().decided(), "el slot 2 espera al 1");
                Check.equal(List.of(), eids(n), "nada aplicado");
                rpc(n, MultiPaxosRpcCodec.accept(new Ballot(1, "p2"), "p2", 0, List.of(d(1, val(1, "primero", "r1")))));
                Check.isTrue(waitFor(() -> n.status().decided() == 2, 3000), "prefijo 1..2");
                Check.equal(List.of("primero", "segundo"), eids(n), "orden de los slots");
            }
        });

        t.add("MP-22", "[jvm] Huecos: el nuevo líder recupera los slots aceptados y llena con NO_OP solo el hueco sin valor", () -> {
            try (JvmCluster c = new JvmCluster("mp22", 3, 50, 60_000, 120_000)) {
                c.start(0);
                c.start(1);
                rpc(c.nodes[0], MultiPaxosRpcCodec.accept(new Ballot(1, "p3"), "p3", 0,
                        List.of(a(1, val(1, "hueco-1", "h1")), a(3, val(3, "hueco-3", "h3")))));
                Check.isTrue(MultiPaxosHarness.elect(c.nodes[1], () -> c.nodes[1].status().decided() == 3, 8000), "slots 1..3 decididos");
                Check.equal(List.of("hueco-1", "hueco-3"), eids(c.nodes[1]), "valores recuperados en orden");
                Check.equal(1L, c.nodes[1].metrics().get("noops_proposed"), "un NO_OP para el slot 2");
                Check.equal(2L, c.nodes[1].metrics().get("recovered_values"), "dos valores recuperados");
            }
        });

        t.add("MP-23", "[jvm] NO_OP: ocupa su slot y avanza el prefijo pero nunca aparece como evento", () -> {
            try (JvmCluster c = new JvmCluster("mp23", 3, 50, 60_000, 120_000)) {
                c.start(0);
                c.start(1);
                rpc(c.nodes[0], MultiPaxosRpcCodec.accept(new Ballot(1, "p3"), "p3", 0, List.of(a(2, val(2, "tras-noop", "t2")))));
                Check.isTrue(MultiPaxosHarness.elect(c.nodes[1], () -> c.nodes[1].status().decided() == 2, 8000), "dos slots");
                LogEntry s1 = c.nodes[1].storage().log().read(1);
                Check.equal(LogEntry.Kind.NO_OP, s1.kind(), "slot 1 es NO_OP");
                Check.equal(List.of("tras-noop"), eids(c.nodes[1]), "solo el evento real");
                Check.equal(1L, c.nodes[1].stateMachine().stats().internal(), "una entrada interna");
            }
        });

        t.add("MP-24", "[jvm] Proponentes concurrentes: dos fases 1 a la vez terminan con un solo líder y logs iguales", () -> {
            try (JvmCluster c = new JvmCluster("mp24", 3, 50, 200, 400)) {
                c.startAll();
                c.waitLeader(5000);
                for (int round = 0; round < 3; round++) {
                    c.nodes[0].forceElection();
                    c.nodes[1].forceElection();
                    c.nodes[2].forceElection();
                    Thread.sleep(50);
                }
                int l = c.waitLeader(5000);
                Check.isTrue(l >= 0, "líder final");
                ExecutorService pool = Executors.newFixedThreadPool(8);
                AtomicInteger ok = new AtomicInteger();
                List<Future<?>> fs = new ArrayList<>();
                for (int k = 0; k < 8; k++) {
                    final int kk = k;
                    fs.add(pool.submit(() -> {
                        for (int i = 0; i < 25; i++) {
                            for (int tries = 0; tries < 20; tries++) {
                                int ld = c.leader();
                                if (ld >= 0 && c.nodes[ld].submit(ev("cc-" + kk + "-" + i), "rcc-" + kk + "-" + i, 2000)
                                        instanceof ConsensusService.Committed) {
                                    ok.incrementAndGet();
                                    break;
                                }
                                try {
                                    Thread.sleep(50);
                                } catch (InterruptedException e) {
                                    return;
                                }
                            }
                        }
                    }));
                }
                for (Future<?> f : fs) {
                    f.get(60, TimeUnit.SECONDS);
                }
                pool.shutdown();
                Check.equal(200, ok.get(), "200 confirmados con 8 clientes");
                Check.isTrue(waitFor(() -> {
                    long d = c.nodes[0].status().decided();
                    return d == c.nodes[1].status().decided() && d == c.nodes[2].status().decided();
                }, 5000), "convergen");
                Check.equal(eids(c.nodes[0]), eids(c.nodes[1]), "mismo historial p1/p2");
                Check.equal(eids(c.nodes[0]), eids(c.nodes[2]), "mismo historial p1/p3");
                Check.equal(200, new HashSet<>(eids(c.nodes[0])).size(), "200 eventos distintos");
            }
        });

        t.add("MP-29", "[jvm] Recuperación de valores aceptados por una minoría que pudo decidirse", () -> {
            try (JvmCluster c = new JvmCluster("mp29", 3, 50, 60_000, 120_000)) {
                c.start(0);
                c.start(1);
                // El líder anterior (p3) alcanzó a guardar el slot 1 en p1 y cayó; p2 lidera ahora.
                rpc(c.nodes[0], MultiPaxosRpcCodec.accept(new Ballot(1, "p3"), "p3", 0, List.of(a(1, val(1, "sobrevive", "rs")))));
                Check.isTrue(MultiPaxosHarness.elect(c.nodes[1], () -> eids(c.nodes[1]).equals(List.of("sobrevive")), 8000), "valor recuperado");
                c.start(2);
                Check.isTrue(waitFor(() -> eids(c.nodes[2]).equals(List.of("sobrevive")), 5000), "p3 lo aprende al volver");
            }
        });

        t.add("MP-41", "[jvm] Mensajes de un emisor desconocido o con un ballot ajeno se rechazan", () -> {
            try (JvmCluster c = single("mp41")) {
                String r1 = c.nodes[0].handleRpc(MultiPaxosRpcCodec.prepare(new Ballot(9, "zz"), "zz", 1));
                Check.isTrue(r1.contains("emisor-desconocido"), r1);
                String r2 = c.nodes[0].handleRpc(MultiPaxosRpcCodec.accept(new Ballot(9, "p3"), "p2", 0, List.of()));
                Check.isTrue(r2.contains("ballot-ajeno"), r2);
                Check.equal(Ballot.ZERO, c.nodes[0].status().promised(), "sin promesa");
            }
        });

        t.add("MP-42", "[jvm] Directorios incompatibles: sin paxos.journal con datos, o de un nodo Raft, el nodo no arranca", () -> {
            try (JvmCluster c = new JvmCluster("mp42", 3, 50, 200, 400)) {
                c.startAll();
                int l = c.waitLeader(5000);
                Check.isTrue(c.nodes[l].submit(ev("dato"), "rid-d", 3000) instanceof ConsensusService.Committed, "dato");
                c.close();
                Path meta = Path.of(c.cfg(l).self().dataDir(), "metadata");
                Files.delete(meta.resolve(PaxosJournal.FILE));
                StorageException e = Check.throwsType(StorageException.class, () -> c.start(l), "sin journal");
                Check.equal(StorageException.Kind.MISSING_METADATA, e.kind(), "tipo");
                Path raftDir = PersistenceHarness.freshDir("mp42raft");
                sentinel.storage.NodeStorage ns = sentinel.storage.NodeStorage.open(raftDir, "p1");
                ns.raftState().persist(3, "r1");
                ns.close();
                StorageException e2 = Check.throwsType(StorageException.class,
                        () -> MultiPaxosNode.open(c.cfg(0), raftDir, sentinel.storage.StorageFaults.NONE, false), "dir Raft");
                Check.equal(StorageException.Kind.NODE_MISMATCH, e2.kind(), "tipo");
            }
        });
    }

    // ------------------------------------------------------------------ procesos independientes

    static void registerProcesses(TestRunner t) {
        t.suite("fase4-multipaxos-procesos");

        t.add("MP-17", "[procesos] Líder estable: el mismo ballot y líder durante 200 eventos y 2 s sin carga", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp17", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                String ballot = c.field(l, "x_ballot");
                commitN(c, "estable", 200);
                Thread.sleep(2000);
                Check.equal(l, c.agreedLeader(), "mismo líder");
                Check.equal(ballot, c.field(l, "x_ballot"), "mismo ballot");
            }
        });

        t.add("MP-18", "[procesos] Fase 1 reutilizada: 100 eventos nuevos sin ningún PREPARE adicional", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp18", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                commitN(c, "calienta", 1);
                Map<String, Long> m0 = metrics(c, l);
                commitN(c, "reusa", 100);
                Map<String, Long> m1 = metrics(c, l);
                Check.equal(m0.get("prepare_sent"), m1.get("prepare_sent"), "sin PREPARE nuevos");
                Check.isTrue(m1.get("accept_sent") > m0.get("accept_sent"), "solo ACCEPT");
                Check.isTrue(m1.get("decisions") - m0.get("decisions") >= 100, "100 decisiones");
            }
        });

        t.add("MP-19", "[procesos] Múltiples slots: 50 eventos ocupan slots consecutivos y crecientes", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp19", 3)) {
                c.startAll();
                c.waitLeader(10_000);
                List<Envelope> acks = commitN(c, "slot", 50);
                long prev = 0;
                for (Envelope a : acks) {
                    long idx = Long.parseLong(a.get("index"));
                    Check.equal(prev + 1, idx, "slot consecutivo");
                    prev = idx;
                }
            }
        });

        t.add("MP-20", "[procesos] Aplicación ordenada: GET_EVENTS sigue el orden de los slots en las tres réplicas", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp20", 3)) {
                c.startAll();
                c.waitLeader(10_000);
                commitN(c, "orden", 30);
                Check.isTrue(waitFor(c::converged, 5000), "convergen");
                List<String> expected = new ArrayList<>();
                for (int i = 0; i < 30; i++) {
                    expected.add("orden-" + i);
                }
                for (int i = 0; i < 3; i++) {
                    Check.equal(expected, eids(c, i), "orden en " + c.id(i));
                }
            }
        });

        t.add("MP-25", "[procesos] Cambio de líder: al caer el líder otro gana con un ballot mayor y se conserva todo", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp25", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Ballot b0 = Ballot.parse(c.field(l, "x_ballot"));
                commitN(c, "pre", 20);
                long t0 = System.nanoTime();
                c.kill(l);
                int l2 = c.waitLeader(10_000);
                long ms = (System.nanoTime() - t0) / 1_000_000;
                Check.isTrue(l2 >= 0 && l2 != l, "nuevo líder");
                Check.isTrue(Ballot.parse(c.field(l2, "x_ballot")).greaterThan(b0), "ballot mayor");
                System.out.println("    MP-25 tiempo de cambio de líder: " + ms + " ms");
                commitN(c, "post", 20);
                Check.equal(40, eids(c, l2).size(), "40 eventos");
            }
        });

        t.add("MP-26", "[procesos] Caída después de PROMISE: la promesa sobrevive al reinicio y el clúster continúa", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp26", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                commitN(c, "p", 5);
                int f = other(l, 0);
                c.lab(f, "after-promise");
                c.kill(l);
                Check.isTrue(waitFor(() -> !c.alive(f), 10_000), "el seguidor cayó tras prometer");
                Check.equal(137, c.procs[f].exitValue(), "salida abrupta");
                String log = Procs.readLog(c.logName(f));
                java.util.regex.Matcher m = java.util.regex.Pattern.compile("LAB-CRASH point=after-promise ballot=(\\S+)").matcher(log);
                Check.isTrue(m.find(), "registró el punto de caída: " + log);
                Ballot promised = Ballot.parse(m.group(1));
                c.start(f);
                Check.isTrue(Ballot.parse(c.field(f, "x_ballot")).atLeast(promised), "promesa conservada tras reiniciar");
                c.start(l);
                Check.isTrue(c.waitLeader(15_000) >= 0, "hay líder otra vez");
                commitN(c, "q", 5);
                Check.isTrue(waitFor(c::converged, 10_000), "convergen");
                Check.equal(10, eids(c, f).size(), "10 eventos");
            }
        });

        t.add("MP-27", "[procesos] Caída después de guardar ACCEPTED: el valor sigue en el journal y se aplica una vez", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp27", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                int f = other(l, 0);
                c.lab(f, "after-accept");
                commitN(c, "acc", 3);
                Check.isTrue(waitFor(() -> !c.alive(f), 10_000), "cayó tras aceptar");
                Check.isTrue(Procs.readLog(c.logName(f)).contains("LAB-CRASH point=after-accept"), "punto de caída");
                c.start(f);
                Check.isTrue(waitFor(c::converged, 10_000), "se pone al día");
                Check.equal(List.of("acc-0", "acc-1", "acc-2"), eids(c, f), "cada evento una vez");
            }
        });

        t.add("MP-28", "[procesos] Caída del líder con mayoría lograda y antes de comunicarla: el valor se recupera y no se duplica", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp28", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                commitN(c, "base", 2);
                c.lab(l, "before-decide");
                SyntheticEvent e = ev("decidido-sin-aviso");
                try {
                    submitTo(c.addrs.get(l), e, "rid-sin-aviso");
                } catch (Exception ignored) {
                    // El líder cae antes de responder.
                }
                Check.isTrue(waitFor(() -> !c.alive(l), 10_000), "el líder cayó");
                Check.isTrue(Procs.readLog(c.logName(l)).contains("LAB-CRASH point=before-decide"), "punto de caída");
                int l2 = c.waitLeader(10_000);
                Check.isTrue(l2 >= 0, "nuevo líder");
                Check.isTrue(waitFor(() -> {
                    try {
                        return eids(c, l2).contains("decidido-sin-aviso");
                    } catch (Exception ex) {
                        return false;
                    }
                }, 10_000), "el nuevo líder recuperó el valor elegido");
                Envelope again = submitTo(c.addrs.get(l2), e, "rid-sin-aviso");
                Check.equal(MessageType.ACK_COMMITTED, again.type(), "reintento confirmado");
                Check.equal("3", again.get("index"), "mismo índice original");
                c.start(l);
                Check.isTrue(waitFor(c::converged, 10_000), "convergen");
                Check.equal(3, eids(c, l).size(), "una sola vez");
            }
        });

        t.add("MP-30", "[procesos] Pérdida de quorum: con 1 de 3 no hay líder ni confirmaciones", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp30", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                commitN(c, "q", 3);
                int s = other(l, 0);
                c.kill(l);
                c.kill(other(l, 1));
                Thread.sleep(2500);
                Check.equal(-1, c.agreedLeader(), "sin líder");
                Envelope r = submitTo(c.addrs.get(s), ev("sin-quorum"), "rid-sq");
                Check.isTrue(r.type() != MessageType.ACK_COMMITTED, "no confirma: " + r.type());
                Thread.sleep(500);
                Check.equal(List.of("q-0", "q-1", "q-2"), eids(c, s), "nada nuevo");
            }
        });

        t.add("MP-31", "[procesos] Recuperación del quorum: al volver un nodo hay líder y se confirma", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp31", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                int s = other(l, 0);
                c.kill(l);
                c.kill(other(l, 1));
                Thread.sleep(1500);
                long t0 = System.nanoTime();
                c.start(l);
                Check.isTrue(c.waitLeader(15_000) >= 0, "líder con 2 de 3");
                System.out.println("    MP-31 recuperación del quorum: " + (System.nanoTime() - t0) / 1_000_000 + " ms");
                commitN(c, "vuelve", 5);
                Check.equal(5, eids(c, s).size(), "eventos visibles en el sobreviviente");
            }
        });

        t.add("MP-32", "[procesos] Reinicio completo: mismos eventos, hash y promesas; el nuevo ballot es mayor", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp32", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                commitN(c, "full", 40);
                Check.isTrue(waitFor(c::converged, 5000), "convergen");
                String hash = c.field(0, "x_hash");
                Ballot b0 = Ballot.parse(c.field(l, "x_ballot"));
                for (int i = 0; i < 3; i++) {
                    c.kill(i);
                }
                c.startAll();
                int l2 = c.waitLeader(15_000);
                Check.isTrue(l2 >= 0, "líder tras el reinicio");
                Check.isTrue(Ballot.parse(c.field(l2, "x_ballot")).greaterThan(b0), "ballot mayor");
                for (int i = 0; i < 3; i++) {
                    Check.equal(hash, c.field(i, "x_hash"), "mismo hash en " + c.id(i));
                    Check.equal(40, eids(c, i).size(), "40 eventos en " + c.id(i));
                }
            }
        });

        t.add("MP-33", "[procesos] Mismo eid y contenido con otro rid: ACK_COMMITTED con el índice original y un solo evento", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp33", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Envelope a = submitTo(c.addrs.get(l), ev("dup"), "rid-1");
                Envelope b = submitTo(c.addrs.get(l), ev("dup"), "rid-2");
                Check.equal(MessageType.ACK_COMMITTED, b.type(), "duplicado confirmado");
                Check.equal(a.get("index"), b.get("index"), "índice original");
                Check.equal(List.of("dup"), eids(c, l), "un evento");
                SyntheticEvent other = SyntheticEvent.of("dup", "sim-mpx", 1L, "synthetic.detection", Map.of("zone", "otra"));
                Check.equal(MessageType.ERROR, submitTo(c.addrs.get(l), other, "rid-3").type(), "mismo eid con otro contenido");
            }
        });

        t.add("MP-34", "[procesos] rid reutilizado para otro evento: ERROR, también después de reiniciar el clúster", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp34", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Check.equal(MessageType.ACK_COMMITTED, submitTo(c.addrs.get(l), ev("uno"), "rid-fijo").type(), "primero");
                Check.equal(MessageType.ERROR, submitTo(c.addrs.get(l), ev("dos"), "rid-fijo").type(), "rid ajeno");
                for (int i = 0; i < 3; i++) {
                    c.kill(i);
                }
                c.startAll();
                int l2 = c.waitLeader(15_000);
                Check.equal(MessageType.ERROR, submitTo(c.addrs.get(l2), ev("tres"), "rid-fijo").type(), "tras reiniciar");
                Check.equal(List.of("uno"), eids(c, l2), "solo el primero");
            }
        });

        t.add("MP-35", "[procesos] GET_STATUS: algo, rol, líder, ballot, slots, quorum y salud coherentes", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp35", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                commitN(c, "st", 3);
                Check.isTrue(waitFor(c::converged, 5000), "convergen");
                int leaders = 0;
                for (int i = 0; i < 3; i++) {
                    Envelope s = c.status(i);
                    Check.equal("multipaxos", s.get("algo"), "algo");
                    leaders += "leader".equals(s.get("role")) ? 1 : 0;
                    Check.equal(c.id(l), s.get("leader"), "líder");
                    Check.equal(Ballot.parse(s.get("x_ballot")).counter(), Long.parseLong(s.get("term")), "term = contador del ballot");
                    Check.equal("3", s.get("x_decided"), "slots decididos");
                    Check.equal("3", s.get("x_applied"), "aplicados");
                    Check.equal("2", s.get("x_quorum"), "quorum");
                    Check.equal("ok", s.get("x_health"), "salud");
                }
                Check.equal(1, leaders, "un líder");
            }
        });

        t.add("MP-36", "[procesos] SUBMIT_EVENT por TCP: un seguidor responde NOT_LEADER con la dirección; el líder confirma", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp36", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                Envelope r = submitTo(c.addrs.get(other(l, 0)), ev("tcp"), "rid-tcp");
                Check.equal(MessageType.NOT_LEADER, r.type(), "redirección");
                Check.equal(c.addrs.get(l), r.get("leader_addr"), "dirección del líder");
                Envelope ok = submitTo(r.get("leader_addr"), ev("tcp"), "rid-tcp");
                Check.equal(MessageType.ACK_COMMITTED, ok.type(), "confirmado");
                Check.equal("1", ok.get("index"), "slot 1");
            }
        });

        t.add("MP-37", "[procesos] GET_EVENTS paginado: 250 eventos en páginas de 100 con next", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp37", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                var res = sentinel.consensus.raft.RaftCli.runLoad(c.addrs, new TcpClient.Options(1000, 5000, 1, 0), 250, 8, 60);
                Check.equal(250, res.committed(), "250 confirmados");
                try (V2Client v = new V2Client(TcpClient.forTarget(c.addrs.get(l), new TcpClient.Options(1000, 5000, 1, 0)), "pg")) {
                    Envelope p1 = v.call(Envelope.of(MessageType.GET_EVENTS, "r-p1", "pg", "from", "0", "limit", "100"));
                    Check.equal("100", p1.get("count"), "primera página");
                    Check.equal("100", p1.get("next"), "next");
                    Envelope p3 = v.call(Envelope.of(MessageType.GET_EVENTS, "r-p3", "pg", "from", "200", "limit", "100"));
                    Check.equal("50", p3.get("count"), "última página");
                    Check.equal("local-committed", p3.get("x_scope"), "alcance de la lectura");
                }
            }
        });

        t.add("MP-38", "[procesos] Clientes Python, Java y Go contra Multi-Paxos (redirección solo con configuración)", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp38", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                String follower = c.addrs.get(other(l, 0));
                Procs.Result j = Procs.run("mp38-java", 30_000, List.of(InteropTest.java(), "-cp", "build/java",
                        "sentinel.consensus.multipaxos.MultiPaxosCli", "--config", c.conf.toString(), "submit", "--count", "2"));
                Check.equal(0, j.exitCode(), "MultiPaxosCli: " + j.output());
                String py = InteropTest.python();
                List<String> pending = new ArrayList<>();
                if (py == null) {
                    pending.add("Python");
                } else {
                    Procs.Result r = Procs.run("mp38-py", 60_000, List.of(py, "-m", "nodes.python.client", follower,
                            "submit-synthetic", "--config", c.conf.toString()));
                    Check.isTrue(r.output().contains("type=ACK_COMMITTED"), "Python: " + r.output());
                }
                String go = InteropTest.go();
                if (go == null) {
                    pending.add("Go");
                } else {
                    Procs.Result r = Procs.run("mp38-go", 100_000, List.of(go, "run", "./nodes/go/cmd/client", "-target",
                            follower, "-config", c.conf.toString(), "submit-synthetic"));
                    Check.isTrue(r.output().contains("type=ACK_COMMITTED"), "Go: " + r.output());
                }
                if (!pending.isEmpty()) {
                    throw new TestRunner.Pending("Java verificado; sin " + pending + " en esta máquina");
                }
            }
        });

        t.add("MP-39", "[procesos] Igualdad del historial: mismos eventos, hash de estado e hash de historial en las réplicas", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp39", 3)) {
                c.startAll();
                c.waitLeader(10_000);
                var res = sentinel.consensus.raft.RaftCli.runLoad(c.addrs, new TcpClient.Options(1000, 5000, 1, 0), 300, 8, 60);
                Check.equal(300, res.committed(), "300 confirmados");
                Check.isTrue(waitFor(c::converged, 10_000), "convergen");
                List<String> e0 = eids(c, 0);
                Check.equal(300, new HashSet<>(e0).size(), "300 distintos");
                for (int i = 1; i < 3; i++) {
                    Check.equal(e0, eids(c, i), "mismo orden en " + c.id(i));
                    Check.equal(c.field(0, "x_history"), c.field(i, "x_history"), "mismo hash de historial");
                }
            }
        });

        t.add("MP-40", "[procesos] Convergencia tras partición, caída del líder y reinicios", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp40", 3)) {
                c.startAll();
                int l = c.waitLeader(10_000);
                commitN(c, "a", 10);
                int f = other(l, 0);
                c.isolate(f);
                commitN(c, "b", 10);
                c.kill(l);
                c.healAll();
                Check.isTrue(c.waitLeader(15_000) >= 0, "líder tras sanar");
                commitN(c, "c", 10);
                c.start(l);
                Check.isTrue(waitFor(c::converged, 15_000), "convergen");
                for (int i = 0; i < 3; i++) {
                    Check.equal(30, eids(c, i).size(), "30 eventos en " + c.id(i));
                }
            }
        });

        t.add("MP-43", "[procesos] Sin --lab-faults el nodo rechaza las órdenes de laboratorio", PROC_TIMEOUT, () -> {
            ProcCluster c = new ProcCluster("mp43", 1);
            try {
                c.starts[0]++;
                c.procs[0] = Procs.spawn(c.logName(0), List.of(InteropTest.java(), "-cp", "build/java",
                        "sentinel.consensus.multipaxos.MultiPaxosMain", "--config", c.conf.toString(), "--id", "p1"));
                Check.isTrue(waitFor(() -> Procs.readLog(c.logName(0)).contains("listo"), 20_000), "arrancó");
                try (TcpClient tc = new TcpClient(MultiPaxosHarness.HOST, c.ports[0] + 1000, new TcpClient.Options(500, 2000, 1, 0))) {
                    String r = tc.request(MultiPaxosRpcCodec.lab(Set.of(), "before-decide"));
                    Check.isTrue(r.contains("laboratorio-desactivado"), r);
                }
            } finally {
                c.close();
            }
        });

        t.add("MP-44", "[procesos] Journal dañado en medio: el proceso no arranca (código 3) y no participa", PROC_TIMEOUT, () -> {
            try (ProcCluster c = new ProcCluster("mp44", 3)) {
                c.startAll();
                c.waitLeader(10_000);
                commitN(c, "x", 5);
                c.kill(0);
                Path f = Path.of(MultiPaxosHarness.config(c.conf, "p1").self().dataDir(), "metadata", PaxosJournal.FILE);
                byte[] raw = Files.readAllBytes(f);
                raw[20] ^= 0x7F;
                Files.write(f, raw);
                Process p = c.spawn(0);
                Check.isTrue(p.waitFor(20, TimeUnit.SECONDS), "terminó");
                Check.equal(3, p.exitValue(), "código 3: " + Procs.readLog(c.logName(0)));
                c.procs[0] = null;
            }
        });
    }

    static Map<String, Long> metrics(ProcCluster c, int i) throws Exception {
        try (V2Client v = new V2Client(TcpClient.forTarget(c.addrs.get(i), new TcpClient.Options(1000, 5000, 1, 0)), "m")) {
            Envelope m = v.call(Envelope.of(MessageType.GET_METRICS, "r-m", "m"));
            java.util.Map<String, Long> out = new java.util.HashMap<>();
            for (String k : List.of("prepare_sent", "accept_sent", "decisions")) {
                out.put(k, Long.parseLong(m.get("x_" + k)));
            }
            return out;
        }
    }
}
