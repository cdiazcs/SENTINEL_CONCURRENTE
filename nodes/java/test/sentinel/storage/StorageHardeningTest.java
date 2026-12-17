package sentinel.storage;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import sentinel.consensus.ConsensusService;
import sentinel.statemachine.ApplyResult;
import sentinel.statemachine.EventStateMachine;
import sentinel.testkit.Check;
import sentinel.testkit.TestRunner;

// Fase III-A: refuerzo de la persistencia antes de usarla con Raft (RS-01..RS-08).
public final class StorageHardeningTest {
    private StorageHardeningTest() {
    }

    // Fallo de disco controlado por la prueba.
    static final class Faults implements StorageFaults {
        final AtomicBoolean failWal = new AtomicBoolean();
        final AtomicBoolean failMeta = new AtomicBoolean();

        @Override
        public void beforeSync(String what) throws IOException {
            if (what.startsWith("wal") && failWal.get() || what.equals("metadata") && failMeta.get()) {
                throw new IOException("fallo simulado en " + what);
            }
        }
    }

    public static void register(TestRunner t) {
        t.suite("fase3-persistencia");

        t.add("RS-01", "raft.meta: el término no baja, un voto por término, no se borra y es atómico entre hilos", () -> {
            Path dir = PersistenceHarness.freshDir("rs01");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                RaftHardStateStore hs = st.raftState();
                hs.openForRaft(true);
                hs.persist(3, "n2");
                Check.equal(StorageException.Kind.COMMITTED_VIOLATION,
                        Check.throwsType(StorageException.class, () -> hs.persist(3, "n3"), "segundo voto").kind(), "otro candidato");
                Check.throwsType(StorageException.class, () -> hs.persist(3, null), "borrar el voto");
                Check.throwsType(StorageException.class, () -> hs.persist(2, null), "término menor");
                // Aunque el llamador mienta sobre el estado anterior, se valida contra lo persistido.
                Check.throwsType(StorageException.class, () -> hs.save(new RaftHardStateStore.HardState(9, null),
                        new RaftHardStateStore.HardState(3, "n3")), "previous falso");
                hs.persist(3, "n2");
                hs.persist(4, null);
                // 16 hilos votan a la vez por candidatos distintos en el término 5: solo uno gana.
                AtomicInteger ok = new AtomicInteger();
                CountDownLatch go = new CountDownLatch(1);
                List<Thread> ts = new ArrayList<>();
                for (int i = 0; i < 16; i++) {
                    String cand = "c" + i;
                    Thread th = new Thread(() -> {
                        try {
                            go.await();
                            hs.persist(5, cand);
                            ok.incrementAndGet();
                        } catch (Exception ignored) {
                            // voto rechazado
                        }
                    });
                    ts.add(th);
                    th.start();
                }
                go.countDown();
                for (Thread th : ts) {
                    th.join();
                }
                Check.equal(1, ok.get(), "un solo voto en el término 5");
                RaftHardStateStore.HardState mem = hs.current();
                Check.equal(mem, new RaftHardStateStore(dir.resolve("metadata")).load(), "disco igual a memoria");
            }
        });

        t.add("RS-02", "raft.meta faltante en un nodo usado o dañado: no se asume término 0", () -> {
            Path dir = PersistenceHarness.freshDir("rs02");
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                h.append(PersistenceHarness.event("e1", 1), null);
            }
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                StorageException e = Check.throwsType(StorageException.class, () -> st.raftState().openForRaft(false), "sin raft.meta");
                Check.equal(StorageException.Kind.MISSING_METADATA, e.kind(), "tipo");
                Check.isTrue(!Files.exists(st.raftState().file()), "no se creó un raft.meta falso");
            }
            Path fresh = PersistenceHarness.freshDir("rs02b");
            try (NodeStorage st = NodeStorage.open(fresh, "n1")) {
                Check.equal(new RaftHardStateStore.HardState(0, null), st.raftState().openForRaft(true), "directorio nuevo");
                Files.writeString(st.raftState().file(), "basura");
                Check.equal(StorageException.Kind.CORRUPTED, Check.throwsType(StorageException.class,
                        () -> new RaftHardStateStore(fresh.resolve("metadata")).load(), "dañado").kind(), "tipo");
            }
        });

        t.add("RS-03", "Recuperación en modo consenso: entrada dañada no se borra; registro incompleto sí", () -> {
            Path dir = StorageTest.prepared("rs03", 6, 3);
            StorageTest.flipByte(StorageTest.wal(dir), StorageTest.offsetOf(dir, 5) + 40);
            String sha = StorageTest.fileSha(StorageTest.wal(dir));
            StorageException e = Check.throwsType(StorageException.class,
                    () -> NodeStorage.open(dir, "n1", RecoveryPolicy.CONSENSUS, StorageFaults.NONE), "CRC en no confirmada");
            Check.equal(StorageException.Kind.CORRUPTED, e.kind(), "tipo: " + e.getMessage());
            Check.equal(sha, StorageTest.fileSha(StorageTest.wal(dir)), "WAL intacto");
            Check.isTrue(!Files.exists(dir.resolve("wal/quarantine")), "sin cuarentena");
            // El mismo caso en modo standalone se sigue reparando como en la Fase II.
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                Check.equal(4L, st.lastLogIndex(), "standalone conserva 1..4");
            }
            Path torn = StorageTest.prepared("rs03b", 5, 3);
            byte[] next = LogCodec.encode(LogEntry.event(6, 1, PersistenceHarness.event("e-6", 6), null, null)).array();
            StorageTest.appendBytes(StorageTest.wal(torn), java.util.Arrays.copyOf(next, next.length - 3));
            try (NodeStorage st = NodeStorage.open(torn, "n1", RecoveryPolicy.CONSENSUS, StorageFaults.NONE)) {
                Check.equal(5L, st.lastLogIndex(), "registro incompleto descartado");
                Check.isTrue(st.recoveryReport().problem().startsWith("TORN"), "problema " + st.recoveryReport().problem());
            }
        });

        t.add("RS-04", "La cuarentena copia la cola completa aunque supere el bloque de copia (3 MiB)", () -> {
            Path dir = StorageTest.prepared("rs04", 4, 2);
            byte[] junk = new byte[3 * 1024 * 1024 + 123];
            for (int i = 0; i < junk.length; i++) {
                junk[i] = (byte) (i * 31 + 7);
            }
            StorageTest.appendBytes(StorageTest.wal(dir), junk);
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                Path q = st.recoveryReport().quarantineFile();
                Check.equal((long) junk.length, Files.size(q), "tamaño de la copia");
                Check.bytesEqual(junk, Files.readAllBytes(q), "bytes idénticos");
            }
        });

        t.add("RS-05", "Fallo de force o de metadatos deja el almacenamiento no operativo y no rebaja commitIndex", () -> {
            Path dir = PersistenceHarness.freshDir("rs05");
            Faults f = new Faults();
            NodeStorage st = NodeStorage.open(dir, "n1", RecoveryPolicy.CONSENSUS, f);
            try {
                st.append(List.of(LogEntry.event(0, 1, PersistenceHarness.event("a", 1), null, null)));
                st.markCommitted(1);
                f.failWal.set(true);
                Check.throwsType(StorageException.class,
                        () -> st.append(List.of(LogEntry.event(0, 1, PersistenceHarness.event("b", 2), null, null))), "force falla");
                f.failWal.set(false);
                Check.isTrue(st.failure() != null, "queda marcado el fallo");
                Check.equal(StorageException.Kind.FAILED, Check.throwsType(StorageException.class,
                        () -> st.append(List.of(LogEntry.event(0, 1, PersistenceHarness.event("c", 3), null, null))), "no acepta más").kind(), "tipo");
                Check.throwsType(StorageException.class, () -> st.truncateSuffix(2), "tampoco trunca");
            } finally {
                st.close();
            }
            Path dir2 = PersistenceHarness.freshDir("rs05b");
            Faults g = new Faults();
            NodeStorage s2 = NodeStorage.open(dir2, "n1", RecoveryPolicy.CONSENSUS, g);
            s2.append(List.of(LogEntry.event(0, 1, PersistenceHarness.event("a", 1), null, null),
                    LogEntry.event(0, 1, PersistenceHarness.event("b", 2), null, null)));
            s2.markCommitted(1);
            g.failMeta.set(true);
            Check.throwsType(StorageException.class, () -> s2.markCommitted(2), "metadatos fallan");
            g.failMeta.set(false);
            Check.equal(StorageException.Kind.FAILED, Check.throwsType(StorageException.class, () -> s2.markCommitted(2), "bloqueado").kind(), "tipo");
            s2.close();
            String meta = new String(AtomicFile.read(dir2.resolve("metadata/state.meta")).orElseThrow(), StandardCharsets.UTF_8);
            Check.isTrue(meta.contains("commit_index=1"), "el cierre no reescribió metadatos: " + meta);
        });

        t.add("RS-06", "Un solo aplicador: 8 hilos llaman applyCommitted a la vez y cada índice se aplica una vez", () -> {
            Path dir = PersistenceHarness.freshDir("rs06");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                List<LogEntry> es = new ArrayList<>();
                for (var ev : PersistenceHarness.events("x", 3000)) {
                    es.add(LogEntry.event(0, 1, ev, null, null));
                }
                st.append(es);
                st.markCommitted(3000);
                EventStateMachine sm = new EventStateMachine();
                AtomicInteger applied = new AtomicInteger();
                List<Throwable> errors = new java.util.concurrent.CopyOnWriteArrayList<>();
                List<Thread> ts = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    Thread th = new Thread(() -> {
                        try {
                            applied.addAndGet(sm.applyCommitted(st).size());
                        } catch (Throwable e) {
                            errors.add(e);
                        }
                    });
                    ts.add(th);
                    th.start();
                }
                for (Thread th : ts) {
                    th.join();
                }
                Check.isTrue(errors.isEmpty(), "sin errores: " + errors);
                Check.equal(3000, applied.get(), "cada índice una sola vez");
                Check.equal(3000L, sm.stats().events(), "eventos");
            }
        });

        t.add("RS-07", "Conflictos de rid antes y después de reiniciar (también un duplicado con rid ajeno)", () -> {
            Path dir = PersistenceHarness.freshDir("rs07");
            List<ApplyResult.Outcome> before;
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                h.append(PersistenceHarness.event("a", 1), "r-a");
                h.append(PersistenceHarness.event("b", 2), "r-b");
                h.append(PersistenceHarness.event("c", 3), "r-a");
                h.append(PersistenceHarness.event("b", 2), "r-a");
                h.append(PersistenceHarness.event("b", 2), "r-b");
                before = h.commitAll().stream().map(ApplyResult::outcome).toList();
            }
            Check.equal(List.of(ApplyResult.Outcome.APPLIED, ApplyResult.Outcome.APPLIED, ApplyResult.Outcome.RID_CONFLICT,
                    ApplyResult.Outcome.RID_CONFLICT, ApplyResult.Outcome.DUPLICATE), before, "antes de reiniciar");
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                h.append(PersistenceHarness.event("d", 4), "r-b");
                h.append(PersistenceHarness.event("a", 1), "r-b");
                h.append(PersistenceHarness.event("a", 1), "r-a");
                List<ApplyResult.Outcome> after = h.commitAll().stream().map(ApplyResult::outcome).toList();
                Check.equal(List.of(ApplyResult.Outcome.RID_CONFLICT, ApplyResult.Outcome.RID_CONFLICT,
                        ApplyResult.Outcome.DUPLICATE), after, "después de reiniciar");
                Check.equal(2L, h.sm.stats().events(), "solo a y b son eventos");
            }
        });

        t.add("RS-08", "CommitProof exige mayoría real: votantes distintos, quorum correcto y término válido", () -> {
            Check.throwsType(IllegalArgumentException.class, () -> new ConsensusService.CommitProof("raft", 1, 1, List.of(), 2, 3), "sin votantes");
            Check.throwsType(IllegalArgumentException.class, () -> new ConsensusService.CommitProof("raft", 1, 1, List.of("a", "a"), 2, 3), "repetidos");
            Check.throwsType(IllegalArgumentException.class, () -> new ConsensusService.CommitProof("raft", 1, 1, List.of("a"), 2, 3), "menos que quorum");
            Check.throwsType(IllegalArgumentException.class, () -> new ConsensusService.CommitProof("raft", 1, 1, List.of("a", "b"), 1, 3), "quorum falso");
            Check.throwsType(IllegalArgumentException.class, () -> new ConsensusService.CommitProof("raft", 1, 0, List.of("a", "b"), 2, 3), "término 0");
            Check.throwsType(IllegalArgumentException.class, () -> new ConsensusService.CommitProof("raft", 0, 1, List.of("a", "b"), 2, 3), "índice 0");
            Check.equal(2, new ConsensusService.CommitProof("raft", 5, 2, List.of("a", "b"), 2, 3).voters().size(), "válida");
        });
    }
}
