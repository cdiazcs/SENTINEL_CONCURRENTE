package sentinel.statemachine;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import sentinel.consensus.ConsensusService;
import sentinel.event.EventCodec;
import sentinel.event.SyntheticEvent;
import sentinel.protocol.CommandHandler;
import sentinel.protocol.ProtocolRouter;
import sentinel.protocol.v2.ApplicationHandler;
import sentinel.protocol.v2.Envelope;
import sentinel.protocol.v2.Grammar;
import sentinel.protocol.v2.MessageType;
import sentinel.protocol.v2.ProtocolCodec;
import sentinel.protocol.v2.V2Client;
import sentinel.storage.LogEntry;
import sentinel.storage.PersistenceHarness;
import sentinel.testkit.Check;
import sentinel.testkit.Net;
import sentinel.testkit.TestRunner;
import sentinel.transport.TcpClient;
import sentinel.transport.TcpServer;

/** Fase II: máquina de estado (SM-01..SM-13) e integración con el servidor (I2-01..I2-06). */
public final class StateMachineTest {
    private StateMachineTest() {
    }

    static LogEntry ev(long index, String eid, int seq, String rid) {
        return LogEntry.event(index, 1, PersistenceHarness.event(eid, seq), rid, null);
    }

    static LogEntry evWith(long index, SyntheticEvent e, String rid) {
        return LogEntry.event(index, 1, e, rid, null);
    }

    public static void register(TestRunner t) {
        t.suite("maquina-estado");
        t.add("SM-01", "Aplicación en orden; una entrada fuera de orden se rechaza", () -> {
            EventStateMachine sm = new EventStateMachine();
            Check.equal(ApplyResult.Outcome.APPLIED, sm.apply(ev(1, "a", 1, null)).outcome(), "1");
            Check.equal(2L, sm.apply(ev(2, "b", 2, null)).eventSeq(), "seq 2");
            Check.throwsType(IllegalStateException.class, () -> sm.apply(ev(4, "d", 4, null)), "salto");
            Check.throwsType(IllegalStateException.class, () -> sm.apply(ev(2, "b", 2, null)), "repetida");
            Check.equal(2L, sm.lastApplied(), "lastApplied");
        });

        t.add("SM-02", "Las entradas pendientes no se aplican", () -> {
            Path dir = PersistenceHarness.freshDir("sm02");
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                for (SyntheticEvent e : PersistenceHarness.events("x", 10)) {
                    h.append(e, null);
                }
                h.commit(4);
                Check.equal(4L, h.sm.lastApplied(), "aplicado hasta commitIndex");
                Check.equal(4L, h.sm.stats().events(), "solo 4 eventos visibles");
                Check.isTrue(h.sm.byEid("x-5") == null, "x-5 pendiente no visible");
            }
        });

        t.add("SM-03", "Aplicación idempotente: volver a aplicar lo confirmado no cambia el estado", () -> {
            Path dir = PersistenceHarness.freshDir("sm03");
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                for (SyntheticEvent e : PersistenceHarness.events("y", 5)) {
                    h.append(e, null);
                }
                h.commitAll();
                String hash = h.sm.stateHash();
                Check.equal(0, h.sm.applyCommitted(h.storage).size(), "nada nuevo que aplicar");
                Check.equal(hash, h.sm.stateHash(), "hash igual");
            }
        });

        t.add("SM-04", "Mismo eid y mismo contenido: duplicado, apunta al original y no se repite", () -> {
            EventStateMachine sm = new EventStateMachine();
            sm.apply(ev(1, "dup", 1, "r1"));
            ApplyResult r = sm.apply(ev(2, "dup", 1, "r2"));
            Check.equal(ApplyResult.Outcome.DUPLICATE, r.outcome(), "resultado");
            Check.equal(1L, r.eventSeq(), "referencia al original");
            Check.equal(1L, sm.stats().events(), "un solo evento");
            Check.equal(1L, sm.stats().duplicates(), "un duplicado");
        });

        t.add("SM-05", "Mismo eid con otro contenido: conflicto y se conserva el original", () -> {
            EventStateMachine sm = new EventStateMachine();
            sm.apply(ev(1, "c1", 1, null));
            String original = sm.byEid("c1").hash();
            ApplyResult r = sm.apply(ev(2, "c1", 99, null));
            Check.equal(ApplyResult.Outcome.EID_CONFLICT, r.outcome(), "resultado");
            Check.equal(original, sm.byEid("c1").hash(), "no se sobrescribió");
            Check.equal(1L, sm.stats().eidConflicts(), "conflictos");
            // Contenido igual con otro eid es OTRA operación (la identidad es el eid).
            SyntheticEvent same = PersistenceHarness.event("c2", 1);
            Check.equal(ApplyResult.Outcome.APPLIED, sm.apply(evWith(3, same, null)).outcome(), "otro eid, mismo contenido");
        });

        t.add("SM-06", "Reconstrucción desde el WAL: mismo hash y mismos contadores", () -> {
            Path dir = PersistenceHarness.freshDir("sm06");
            EventStateMachine.Stats before;
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                for (SyntheticEvent e : PersistenceHarness.events("z", 30)) {
                    h.append(e, "rid-" + e.eventId());
                }
                h.append(PersistenceHarness.event("z-3", 3), "rid-otro");
                h.commitAll();
                before = h.sm.stats();
            }
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                Check.equal(before, h.sm.stats(), "estado reconstruido idéntico");
            }
        });

        t.add("SM-07", "Dos estados equivalentes tienen el mismo hash; uno distinto no", () -> {
            Path d1 = PersistenceHarness.freshDir("sm07-a");
            Path d2 = PersistenceHarness.freshDir("sm07-b");
            try (PersistenceHarness a = PersistenceHarness.open(d1, "a1"); PersistenceHarness b = PersistenceHarness.open(d2, "b1")) {
                List<SyntheticEvent> evs = PersistenceHarness.events("q", 40);
                for (SyntheticEvent e : evs) {
                    a.append(e, null);
                }
                a.commitAll();
                // La otra réplica escribe por lotes y confirma en varios pasos: el resultado debe ser el mismo.
                List<LogEntry> batch = new ArrayList<>();
                for (SyntheticEvent e : evs) {
                    batch.add(LogEntry.event(0, 1, e, null, null));
                }
                b.storage.append(batch);
                b.commit(13);
                b.commit(40);
                Check.equal(a.sm.stateHash(), b.sm.stateHash(), "mismo prefijo, mismo hash");
                a.append(PersistenceHarness.event("extra", 1), null);
                a.commitAll();
                Check.isTrue(!a.sm.stateHash().equals(b.sm.stateHash()), "un prefijo distinto da otro hash");
            }
        });

        t.add("SM-08", "Consultas concurrentes mientras se aplican 3000 entradas", 120_000, () -> {
            EventStateMachine sm = new EventStateMachine();
            AtomicBoolean done = new AtomicBoolean();
            AtomicReference<String> failure = new AtomicReference<>();
            ExecutorService pool = Executors.newFixedThreadPool(4);
            List<Future<?>> readers = new ArrayList<>();
            for (int r = 0; r < 4; r++) {
                readers.add(pool.submit(() -> {
                    while (!done.get()) {
                        EventStateMachine.Page p = sm.page(0, 100);
                        for (int i = 0; i < p.events().size(); i++) {
                            if (p.events().get(i).seq() != i + 1) {
                                failure.set("seq fuera de orden en la página");
                            }
                        }
                        EventStateMachine.Stats s = sm.stats();
                        if (s.events() + s.internal() > s.lastApplied()) {
                            failure.set("contadores incoherentes: " + s);
                        }
                    }
                }));
            }
            for (int i = 1; i <= 3000; i++) {
                sm.apply(i % 7 == 0 ? LogEntry.noOp(i, 1, "noop-" + i) : ev(i, "c-" + i, i, null));
            }
            done.set(true);
            for (Future<?> f : readers) {
                f.get(30, TimeUnit.SECONDS);
            }
            pool.shutdownNow();
            Check.isTrue(failure.get() == null, String.valueOf(failure.get()));
            Check.equal(3000L, sm.lastApplied(), "todo aplicado");
        });

        t.add("SM-09", "Paginación: from exclusivo, next = from de la siguiente página, sin huecos", () -> {
            EventStateMachine sm = new EventStateMachine();
            long idx = 0;
            for (int i = 1; i <= 250; i++) {
                if (i % 10 == 0) {
                    sm.apply(LogEntry.noOp(++idx, 1, "n-" + i));
                }
                sm.apply(ev(++idx, "p-" + i, i, null));
            }
            long from = 0;
            List<String> seen = new ArrayList<>();
            List<Long> nexts = new ArrayList<>();
            while (true) {
                EventStateMachine.Page p = sm.page(from, 100);
                if (p.events().isEmpty()) {
                    Check.equal(from, p.next(), "página vacía conserva el cursor");
                    break;
                }
                p.events().forEach(e -> seen.add(e.eid()));
                nexts.add(p.next());
                from = p.next();
            }
            Check.equal(List.of(100L, 200L, 250L), nexts, "valores de next");
            Check.equal(250, seen.size(), "250 eventos sin repetir");
            Check.equal("p-1", seen.get(0), "primero");
            Check.equal("p-250", seen.get(249), "último");
            Check.equal(0, sm.page(1000, 10).events().size(), "from más allá del final");
            Check.throwsType(IllegalArgumentException.class, () -> sm.page(0, 101), "limit > 100");
        });

        t.add("SM-10", "Respuesta EVENTS nunca supera 65536 bytes y la siguiente página continúa sin huecos", () -> {
            EventStateMachine sm = new EventStateMachine();
            for (int i = 1; i <= 100; i++) {
                sm.apply(LogEntry.event(i, 1, bigEvent("g-" + i), null, null));
            }
            Envelope req = Envelope.of(MessageType.GET_EVENTS, "r1", "cli", "from", "0", "limit", "100");
            Envelope reply = sm.eventsReply(req, "n1", 0, 100);
            String body = ProtocolCodec.encode(reply);
            int count = Integer.parseInt(reply.get("count"));
            Check.isTrue(Grammar.utf8Length(body) <= ProtocolCodec.MAX_BODY_BYTES, "tamaño " + Grammar.utf8Length(body));
            Check.isTrue(count >= 1 && count < 100, "la página se recortó: " + count);
            Envelope decoded = ProtocolCodec.decode(body);
            Check.equal(count, EventCodec.decodeList(decoded.get("events")).size(), "eventos decodificados");
            Check.equal((long) count, decoded.getLong("next"), "next = último seq entregado");
            Envelope second = sm.eventsReply(req, "n1", count, 100);
            Check.equal("g-" + (count + 1), EventCodec.decodeList(second.get("events")).get(0).eventId(), "continúa sin huecos");
            Envelope empty = sm.eventsReply(req, "n1", 500, 10);
            Check.equal("0", empty.get("count"), "página vacía");
            Check.equal("500", empty.get("next"), "cursor conservado");
        });

        t.add("SM-11", "Deduplicación después de reiniciar (índice reconstruido desde lo confirmado)", () -> {
            Path dir = PersistenceHarness.freshDir("sm11");
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                h.append(PersistenceHarness.event("once", 1), "r1");
                h.commitAll();
            }
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                h.append(PersistenceHarness.event("once", 1), "r2");
                List<ApplyResult> r = h.commitAll();
                Check.equal(ApplyResult.Outcome.DUPLICATE, r.get(0).outcome(), "reintento tras reinicio");
                Check.equal(1L, h.sm.stats().events(), "un solo evento");
            }
        });

        t.add("SM-12", "Comandos internos (NO_OP, COMMAND) no aparecen como eventos; seq distinto de logIndex", () -> {
            EventStateMachine sm = new EventStateMachine();
            sm.apply(LogEntry.noOp(1, 2, "leader-noop"));
            sm.apply(new LogEntry(2, LogEntry.Kind.COMMAND, 2, "cmd-1", null, null, "config".getBytes()));
            ApplyResult r = sm.apply(ev(3, "real", 1, null));
            Check.equal(1L, r.eventSeq(), "primer evento de usuario");
            EventStateMachine.Page p = sm.page(0, 10);
            Check.equal(1, p.events().size(), "solo el evento de usuario");
            Check.equal(3L, p.events().get(0).logIndex(), "logIndex distinto de seq");
            Check.equal(2L, sm.stats().internal(), "internos contados aparte");
        });

        t.add("SM-13", "Conflictos con resultado determinista en dos réplicas (eid y rid reutilizados)", () -> {
            List<LogEntry> seq = List.of(ev(1, "a", 1, "r-a"), ev(2, "a", 2, "r-x"), ev(3, "b", 3, "r-a"),
                    ev(4, "a", 1, "r-y"), LogEntry.noOp(5, 1, "nop"), ev(6, "c", 6, "r-c"),
                    new LogEntry(7, LogEntry.Kind.EVENT, 1, "roto", null, null, "no es un evento".getBytes()));
            EventStateMachine x = new EventStateMachine();
            EventStateMachine y = new EventStateMachine();
            List<ApplyResult> rx = new ArrayList<>();
            List<ApplyResult> ry = new ArrayList<>();
            for (LogEntry e : seq) {
                rx.add(x.apply(e));
                ry.add(y.apply(e));
            }
            Check.equal(rx, ry, "mismos resultados");
            Check.equal(x.stateHash(), y.stateHash(), "mismo hash");
            Check.equal(List.of(ApplyResult.Outcome.APPLIED, ApplyResult.Outcome.EID_CONFLICT, ApplyResult.Outcome.RID_CONFLICT,
                    ApplyResult.Outcome.DUPLICATE, ApplyResult.Outcome.INTERNAL, ApplyResult.Outcome.APPLIED,
                    ApplyResult.Outcome.INVALID), rx.stream().map(ApplyResult::outcome).toList(), "resultados esperados");
            Check.equal(new EventStateMachine.Stats(7, 2, 1, 1, 1, 1, 1, x.stateHash()), x.stats(), "contadores");
        });
    }

    // Evento cercano a 8192 bytes con caracteres que crecen al codificarse dos veces.
    static SyntheticEvent bigEvent(String eid) {
        Map<String, String> payload = new java.util.TreeMap<>();
        payload.put("k0", "ñ%".repeat(330));
        payload.put("k1", "ñ%".repeat(90));
        return SyntheticEvent.of(eid, "sim-1", 1, "synthetic.detection", payload);
    }

    /** I2: integración con el servidor real. phaseOne = ids de las 100 pruebas anteriores. */
    public static void registerIntegration(TestRunner t, List<String> phaseOne) {
        t.suite("integracion-fase2");
        t.add("I2-01", "Regresión: las " + phaseOne.size() + " pruebas anteriores siguen sin FAIL en esta corrida", () -> {
            Set<String> ids = Set.copyOf(phaseOne);
            List<TestRunner.Result> old = t.results().stream().filter(r -> ids.contains(r.id())).toList();
            if (old.size() < phaseOne.size()) {
                throw new TestRunner.Pending("el filtro ejecutó " + old.size() + " de " + phaseOne.size() + " casos; ejecutar la suite completa");
            }
            List<String> failed = old.stream().filter(r -> r.status() == TestRunner.Status.FAIL).map(TestRunner.Result::id).toList();
            Check.isTrue(failed.isEmpty(), "fallaron: " + failed);
        });

        t.add("I2-02", "PING y ECHO v0.1 se conservan en el servidor con ConsensusService", () -> {
            TcpServer s = startServer(null);
            try (TcpClient c = new TcpClient(Net.LOCALHOST, s.port(), new TcpClient.Options(2000, 3000, 2, 20))) {
                Check.equal("PONG", c.ping(), "PING");
                Check.equal("ECHO Hola ñ", c.echo("Hola ñ"), "ECHO");
            } finally {
                s.close();
            }
        });

        t.add("I2-03", "GET_STATUS y GET_METRICS se conservan (algo=none, role=standalone)", () -> {
            TcpServer s = startServer(null);
            try (V2Client c = new V2Client(new TcpClient(Net.LOCALHOST, s.port(), new TcpClient.Options(2000, 3000, 2, 20)), "cli")) {
                Envelope st = c.status();
                Check.equal("none", st.get("algo"), "algo");
                Check.equal("standalone", st.get("role"), "role");
                Check.isTrue(st.get("term") == null && st.get("leader") == null, "sin term ni leader");
                Check.isTrue(Long.parseLong(c.metrics().get("v2_requests")) >= 1, "métricas");
            } finally {
                s.close();
            }
        });

        t.add("I2-04", "Sin consenso no hay ACK: 20 SUBMIT_EVENT -> NOT_IMPLEMENTED; ACK_COMMITTED exige CommitProof", () -> {
            TcpServer s = startServer(null);
            try (V2Client c = new V2Client(new TcpClient(Net.LOCALHOST, s.port(), new TcpClient.Options(2000, 3000, 1, 20)), "cli")) {
                for (int i = 1; i <= 20; i++) {
                    Envelope r = c.call(c.newRequest(MessageType.SUBMIT_EVENT, "event", PersistenceHarness.event("i-" + i, i).canonical()));
                    Check.equal(MessageType.ERROR, r.type(), "tipo");
                    Check.equal("NOT_IMPLEMENTED", r.get("code"), "código");
                }
                Envelope ev = c.callIdempotent(c.newRequest(MessageType.GET_EVENTS, "from", "0", "limit", "10"));
                Check.equal("NOT_IMPLEMENTED", ev.get("code"), "GET_EVENTS");
            } finally {
                s.close();
            }
            Check.throwsType(IllegalArgumentException.class, () -> new ConsensusService.Committed("e", "h", null), "sin prueba");
            Check.throwsType(IllegalArgumentException.class, () -> new ConsensusService.CommitProof("none", 1, 1, List.of("a", "b"), 2, 3), "algoritmo none");
        });

        t.add("I2-05", "Aislamiento entre nodos: dos directorios, estados y hashes distintos", () -> {
            Path d1 = PersistenceHarness.freshDir("i205-n1");
            Path d2 = PersistenceHarness.freshDir("i205-n2");
            try (PersistenceHarness a = PersistenceHarness.open(d1, "n1"); PersistenceHarness b = PersistenceHarness.open(d2, "n2")) {
                a.append(PersistenceHarness.event("solo-a", 1), null);
                a.commitAll();
                b.append(PersistenceHarness.event("solo-b", 1), null);
                b.commitAll();
                Check.isTrue(a.sm.byEid("solo-b") == null && b.sm.byEid("solo-a") == null, "sin datos cruzados");
                Check.isTrue(!a.sm.stateHash().equals(b.sm.stateHash()), "hashes distintos");
                Check.isTrue(!a.storage.dir().equals(b.storage.dir()), "directorios distintos");
            }
        });

        t.add("I2-06", "Estado confirmado de prueba recuperado y servido por GET_EVENTS sobre TCP (lector de pruebas, sin ACK)", () -> {
            Path dir = PersistenceHarness.freshDir("i206");
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                for (SyntheticEvent e : PersistenceHarness.events("k", 150)) {
                    h.append(e, null);
                }
                h.commit(120);
            }
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                TcpServer s = startServer(new TestOnlyReader(h.sm));
                try (V2Client c = new V2Client(new TcpClient(Net.LOCALHOST, s.port(), new TcpClient.Options(2000, 3000, 1, 20)), "cli")) {
                    long from = 0;
                    int total = 0;
                    while (true) {
                        Envelope r = c.callIdempotent(c.newRequest(MessageType.GET_EVENTS, "from", Long.toString(from), "limit", "100"));
                        Check.equal(MessageType.EVENTS, r.type(), "tipo");
                        int n = Integer.parseInt(r.get("count"));
                        if (n == 0) {
                            break;
                        }
                        total += n;
                        from = r.getLong("next");
                    }
                    Check.equal(120, total, "solo los 120 confirmados (los 30 pendientes no aparecen)");
                    Envelope sub = c.call(c.newRequest(MessageType.SUBMIT_EVENT, "event", PersistenceHarness.event("nuevo", 1).canonical()));
                    Check.equal("NOT_IMPLEMENTED", sub.get("code"), "el lector no acepta escrituras");
                } finally {
                    s.close();
                }
            }
        });
    }

    /** SOLO PRUEBAS: sirve lecturas de una máquina de estado recuperada. No confirma nada ni vota. */
    static final class TestOnlyReader implements ConsensusService {
        private final EventStateMachine sm;

        TestOnlyReader(EventStateMachine sm) {
            this.sm = sm;
        }

        @Override
        public String algorithm() {
            return "none";
        }

        @Override
        public String role() {
            return "standalone";
        }

        @Override
        public String leaderId() {
            return null;
        }

        @Override
        public long term() {
            return -1;
        }

        @Override
        public SubmitResult submit(SyntheticEvent event, String rid) {
            return new NotImplemented("lector de pruebas: no acepta escrituras");
        }

        @Override
        public Envelope events(Envelope request, String nodeId, long from, int limit) throws sentinel.protocol.v2.ProtocolException {
            return sm.eventsReply(request, nodeId, from, limit);
        }

        @Override
        public Map<String, Long> metrics() {
            return Map.of("events", sm.stats().events());
        }
    }

    static TcpServer startServer(ConsensusService service) throws Exception {
        AtomicReference<TcpServer> ref = new AtomicReference<>();
        ApplicationHandler app = service == null
                ? new ApplicationHandler("n1", () -> ref.get() == null ? null : ref.get().stats())
                : new ApplicationHandler("n1", () -> ref.get() == null ? null : ref.get().stats(), service);
        TcpServer s = Net.startServer(b -> b.workerThreads(4).queueCapacity(4).maxConnections(16),
                new ProtocolRouter(new CommandHandler(), app));
        ref.set(s);
        return s;
    }
}
