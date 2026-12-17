package sentinel.storage;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import sentinel.interop.InteropTest;
import sentinel.testkit.Check;
import sentinel.testkit.Procs;
import sentinel.testkit.TestRunner;

/** Fase II: WAL (S-01..S-15), metadatos y recuperación (M-01..M-08) y evidencias (B-01..B-08). */
public final class StorageTest {
    private StorageTest() {
    }

    static Path wal(Path dir) {
        return dir.resolve("wal").resolve("wal.log");
    }

    static String fileSha(Path p) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(p)));
    }

    // Cambia un byte del archivo para simular corrupción en el disco.
    static void flipByte(Path p, long pos) throws IOException {
        try (FileChannel ch = FileChannel.open(p, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            ByteBuffer b = ByteBuffer.allocate(1);
            ch.read(b, pos);
            b.flip();
            byte v = b.get();
            ch.write(ByteBuffer.wrap(new byte[] {(byte) (v ^ 0x5A)}), pos);
        }
    }

    static void appendBytes(Path p, byte[] bytes) throws IOException {
        Files.write(p, bytes, StandardOpenOption.APPEND);
    }

    static void truncateFile(Path p, long size) throws IOException {
        try (FileChannel ch = FileChannel.open(p, StandardOpenOption.WRITE)) {
            ch.truncate(size);
        }
    }

    /** Offset del registro con índice i (1..n) en un WAL cerrado. */
    static long offsetOf(Path dir, long index) throws StorageException {
        return DurableLog.scan(wal(dir)).offsets().get((int) (index - 1));
    }

    /** Crea un nodo con n entradas y commit confirmadas, y lo cierra. */
    static Path prepared(String name, int n, long commit) throws Exception {
        Path dir = PersistenceHarness.freshDir(name);
        try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
            for (var ev : PersistenceHarness.events("e", n)) {
                h.append(ev, null);
            }
            h.storage.markCommitted(commit);
        }
        return dir;
    }

    static String classpath() {
        return "build/java" + File.pathSeparator + "build/java-test";
    }

    public static void register(TestRunner t) {
        t.suite("wal");
        t.add("S-01", "Registro vacío: directorio nuevo con WAL de 0 bytes y metadatos commit=0", () -> {
            Path dir = PersistenceHarness.freshDir("s01");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                Check.equal(0L, st.lastLogIndex(), "lastLogIndex");
                Check.equal(0L, st.commitIndex(), "commitIndex");
                Check.isTrue(st.recoveryReport().freshNode(), "nodo nuevo");
                Check.equal(0L, Files.size(wal(dir)), "WAL vacío");
                Check.isTrue(Files.exists(dir.resolve("metadata/state.meta")), "metadatos creados antes de escribir el WAL");
            }
        });

        t.add("S-02", "Una entrada persiste y se lee igual después de cerrar y abrir", () -> {
            Path dir = PersistenceHarness.freshDir("s02");
            LogEntry stored;
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                stored = st.append(List.of(LogEntry.event(0, 7, PersistenceHarness.event("a1", 1), "r1",
                        "meta-raft".getBytes(StandardCharsets.UTF_8)))).get(0);
                Check.equal(1L, stored.index(), "índice asignado");
            }
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                LogEntry back = st.log().read(1);
                Check.equal(stored, back, "entrada idéntica");
                Check.equal(7L, back.epoch(), "epoch del consenso");
                Check.equal("a1", back.decodeEvent().eventId(), "evento canónico");
            }
        });

        t.add("S-03", "Entradas consecutivas (sueltas y por lote); un índice no consecutivo se rechaza", () -> {
            Path dir = PersistenceHarness.freshDir("s03");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                for (int i = 1; i <= 20; i++) {
                    Check.equal((long) i, st.append(List.of(LogEntry.noOp(0, 1, "noop-" + i))).get(0).index(), "índice " + i);
                }
                List<LogEntry> batch = new ArrayList<>();
                for (int i = 21; i <= 50; i++) {
                    batch.add(LogEntry.event(0, 1, PersistenceHarness.event("b" + i, i), null, null));
                }
                List<LogEntry> out = st.append(batch);
                Check.equal(21L, out.get(0).index(), "primer índice del lote");
                Check.equal(50L, out.get(29).index(), "último índice del lote");
                StorageException e = Check.throwsType(StorageException.class,
                        () -> st.append(List.of(LogEntry.noOp(52, 1, "salto"))), "índice con hueco");
                Check.equal(StorageException.Kind.INVALID, e.kind(), "tipo");
                Check.equal(50L, st.lastLogIndex(), "el rechazo no escribió nada");
            }
        });

        t.add("S-04", "Recuperación tras reinicio: mismo WAL, mismo commitIndex", () -> {
            Path dir = prepared("s04", 20, 10);
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                Check.equal(20L, st.lastLogIndex(), "lastLogIndex");
                Check.equal(10L, st.commitIndex(), "commitIndex");
                Check.isTrue(!st.recoveryReport().repaired(), "sin reparaciones");
                Check.equal("e-20", st.log().read(20).opId(), "última entrada");
            }
        });

        t.add("S-05", "Lectura por índice y por rango; rangos inválidos se rechazan", () -> {
            Path dir = prepared("s05", 12, 12);
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                List<LogEntry> r = st.log().readRange(3, 7);
                Check.equal(5, r.size(), "tamaño del rango");
                for (int i = 0; i < 5; i++) {
                    Check.equal(3L + i, r.get(i).index(), "índice en el rango");
                }
                Check.equal("e-9", st.log().read(9).opId(), "lectura por índice");
                for (long[] bad : new long[][] {{0, 1}, {5, 4}, {12, 13}, {13, 13}}) {
                    Check.throwsType(StorageException.class, () -> st.log().readRange(bad[0], bad[1]), "rango inválido");
                }
            }
        });

        t.add("S-06", "Registro incompleto al final (no confirmado): se detecta, se copia a quarantine y se trunca", () -> {
            Path dir = prepared("s06", 5, 3);
            byte[] next = LogCodec.encode(LogEntry.event(6, 1, PersistenceHarness.event("e-6", 6), null, null)).array();
            long before = Files.size(wal(dir));
            appendBytes(wal(dir), java.util.Arrays.copyOf(next, 20));
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                RecoveryManager.Report rep = st.recoveryReport();
                Check.isTrue(rep.repaired() && rep.problem().startsWith("TORN"), "problema: " + rep.problem());
                Check.equal(20L, rep.discardedBytes(), "bytes descartados");
                Check.equal(20L, Files.size(rep.quarantineFile()), "copia de la cola descartada");
                Check.equal(5L, st.lastLogIndex(), "entradas válidas intactas");
                Check.equal(before, Files.size(wal(dir)), "WAL truncado al último registro válido");
            }
            // Registro 5 cortado a la mitad: 5 > commitIndex=3, se puede descartar.
            truncateFile(wal(dir), Files.size(wal(dir)) - 7);
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                Check.equal(4L, st.lastLogIndex(), "se descartó la entrada 5 incompleta");
                Check.equal(3L, st.commitIndex(), "commitIndex intacto");
            }
        });

        t.add("S-07", "Checksum incorrecto en una entrada no confirmada: se detecta y se descarta desde ahí", () -> {
            Path dir = prepared("s07", 6, 3);
            flipByte(wal(dir), offsetOf(dir, 5) + 40);
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                RecoveryManager.Report rep = st.recoveryReport();
                Check.isTrue(rep.problem() != null && rep.problem().contains("CRC32C"), "problema: " + rep.problem());
                Check.equal(4L, st.lastLogIndex(), "se conservan 1..4");
                Check.equal(3L, st.commitIndex(), "commitIndex intacto");
            }
        });

        t.add("S-08", "Corrupción dentro del prefijo confirmado: falla y no modifica ningún archivo", () -> {
            Path dir = prepared("s08", 6, 4);
            flipByte(wal(dir), offsetOf(dir, 2) + 30);
            String walSha = fileSha(wal(dir));
            String metaSha = fileSha(dir.resolve("metadata/state.meta"));
            StorageException e = Check.throwsType(StorageException.class, () -> NodeStorage.open(dir, "n1"), "apertura");
            Check.equal(StorageException.Kind.CORRUPTED_COMMITTED, e.kind(), "tipo: " + e.getMessage());
            Check.equal(walSha, fileSha(wal(dir)), "WAL sin cambios");
            Check.equal(metaSha, fileSha(dir.resolve("metadata/state.meta")), "metadatos sin cambios");
            Check.isTrue(!Files.exists(dir.resolve("wal/quarantine")), "no se creó quarantine");
            Check.throwsType(StorageException.class, () -> NodeStorage.open(dir, "n1"), "sigue fallando (no se ocultó)");
        });

        t.add("S-09", "Tamaños inválidos: payload, meta, opId y longitud de registro fuera de rango", () -> {
            Check.throwsType(IllegalArgumentException.class,
                    () -> new LogEntry(0, LogEntry.Kind.COMMAND, 0, "c1", null, null, new byte[LogEntry.MAX_PAYLOAD_BYTES + 1]), "payload");
            Check.throwsType(IllegalArgumentException.class,
                    () -> new LogEntry(0, LogEntry.Kind.COMMAND, 0, "c1", null, new byte[LogEntry.MAX_META_BYTES + 1], null), "meta");
            Check.throwsType(IllegalArgumentException.class,
                    () -> new LogEntry(0, LogEntry.Kind.NO_OP, 0, "id con espacio", null, null, null), "opId");
            Check.throwsType(IllegalArgumentException.class,
                    () -> new LogEntry(-1, LogEntry.Kind.NO_OP, 0, "x", null, null, null), "índice negativo");
            Path dir = prepared("s09", 3, 3);
            // Cabecera con longitud de 2 GiB al final: debe leerse como corrupción, no reservar memoria.
            ByteBuffer h = ByteBuffer.allocate(12).putInt(LogCodec.MAGIC).put((byte) 1).put((byte) 1).putShort((short) 0).putInt(Integer.MAX_VALUE);
            appendBytes(wal(dir), h.array());
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                Check.isTrue(st.recoveryReport().problem().contains("longitud de cuerpo inválida"), st.recoveryReport().problem());
                Check.equal(3L, st.lastLogIndex(), "entradas confirmadas intactas");
            }
        });

        t.add("S-10", "Escritores concurrentes: 8 hilos x 200 entradas, índices 1..1600 sin huecos ni repetidos", 120_000, () -> {
            Path dir = PersistenceHarness.freshDir("s10");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                runWriters(st, 8, 200);
                Check.equal(1600L, st.lastLogIndex(), "total");
                Set<String> ops = new HashSet<>();
                List<LogEntry> all = st.log().readRange(1, 1600);
                for (int i = 0; i < all.size(); i++) {
                    Check.equal(i + 1L, all.get(i).index(), "índice consecutivo");
                    Check.isTrue(ops.add(all.get(i).opId()), "opId repetido " + all.get(i).opId());
                }
            }
        });

        t.add("S-11", "Sin corrupción por concurrencia: el WAL escrito por 8 hilos se relee limpio tras reabrir", 120_000, () -> {
            Path dir = PersistenceHarness.freshDir("s11");
            Set<String> written = new HashSet<>();
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                runWriters(st, 8, 150);
                for (LogEntry e : st.log().readRange(1, st.lastLogIndex())) {
                    written.add(e.opId() + "#" + HexFormat.of().formatHex(e.payload()));
                }
            }
            DurableLog.Scan scan = DurableLog.scan(wal(dir));
            Check.isTrue(scan.clean(), "scan limpio: " + scan.detail());
            Check.equal(1200L, scan.validEntries(), "entradas");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                Set<String> reread = new HashSet<>();
                for (LogEntry e : st.log().readRange(1, st.lastLogIndex())) {
                    reread.add(e.opId() + "#" + HexFormat.of().formatHex(e.payload()));
                }
                Check.equal(written, reread, "mismo contenido");
            }
        });

        t.add("S-12", "Directorios de dos nodos aislados; un directorio no se abre con otro id de nodo", () -> {
            Path d1 = PersistenceHarness.freshDir("s12-n1");
            Path d2 = PersistenceHarness.freshDir("s12-n2");
            try (NodeStorage a = NodeStorage.open(d1, "n1"); NodeStorage b = NodeStorage.open(d2, "n2")) {
                a.append(List.of(LogEntry.noOp(0, 1, "solo-n1")));
                b.append(List.of(LogEntry.noOp(0, 1, "solo-n2"), LogEntry.noOp(0, 1, "otra-n2")));
                Check.equal(1L, a.lastLogIndex(), "n1");
                Check.equal(2L, b.lastLogIndex(), "n2");
                Check.equal("solo-n1", a.log().read(1).opId(), "n1 no ve datos de n2");
            }
            StorageException e = Check.throwsType(StorageException.class, () -> NodeStorage.open(d1, "n2"), "id equivocado");
            Check.equal(StorageException.Kind.NODE_MISMATCH, e.kind(), "tipo");
        });

        t.add("S-13", "Bloqueo exclusivo: misma JVM y otro proceso real; se libera cuando el proceso muere", 90_000, () -> {
            Path dir = PersistenceHarness.freshDir("s13");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                StorageException e = Check.throwsType(StorageException.class, () -> NodeStorage.open(dir, "n1"), "segunda apertura");
                Check.equal(StorageException.Kind.LOCKED, e.kind(), "misma JVM");
                Check.equal(0L, st.lastLogIndex(), "la primera instancia sigue utilizable");
            }
            Process p = Procs.spawn("s13-hold", List.of(InteropTest.java(), "-cp", classpath(), "sentinel.storage.CrashWorker",
                    "hold", dir.toString(), "n1"));
            try {
                Check.eventually(() -> Procs.readLog("s13-hold").contains("READY"), 20_000, "el proceso hijo abrió el directorio");
                StorageException e = Check.throwsType(StorageException.class, () -> NodeStorage.open(dir, "n1"), "otro proceso");
                Check.equal(StorageException.Kind.LOCKED, e.kind(), "otro proceso: " + e.getMessage());
            } finally {
                // Terminación abrupta del hijo: el sistema operativo libera su bloqueo.
                p.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
                Procs.kill(p);
            }
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                Check.equal(0L, st.lastLogIndex(), "se pudo abrir tras la muerte del proceso");
            }
        });

        t.add("S-14", "Truncamiento de un sufijo no confirmado y nuevo anexado en ese índice", () -> {
            Path dir = prepared("s14", 10, 6);
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                st.truncateSuffix(8);
                Check.equal(7L, st.lastLogIndex(), "quedan 1..7");
                Check.equal(8L, st.append(List.of(LogEntry.noOp(0, 2, "nuevo-8"))).get(0).index(), "se reutiliza el índice 8");
            }
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                Check.equal(8L, st.lastLogIndex(), "persistido");
                Check.equal("nuevo-8", st.log().read(8).opId(), "contenido nuevo");
                Check.equal(6L, st.commitIndex(), "commitIndex intacto");
            }
        });

        t.add("S-15", "Prohibido truncar o reducir lo confirmado", () -> {
            Path dir = prepared("s15", 10, 6);
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                for (long from : new long[] {6, 3, 1}) {
                    StorageException e = Check.throwsType(StorageException.class, () -> st.truncateSuffix(from), "truncar desde " + from);
                    Check.equal(StorageException.Kind.COMMITTED_VIOLATION, e.kind(), "tipo");
                }
                StorageException down = Check.throwsType(StorageException.class, () -> st.markCommitted(5), "bajar commitIndex");
                Check.equal(StorageException.Kind.COMMITTED_VIOLATION, down.kind(), "tipo");
                StorageException beyond = Check.throwsType(StorageException.class, () -> st.markCommitted(11), "commit más allá del WAL");
                Check.equal(StorageException.Kind.INVALID, beyond.kind(), "tipo");
                Check.equal(10L, st.lastLogIndex(), "nada se borró");
            }
        });

        registerMetadata(t);
        registerRenameRetry(t);
        registerEvidence(t);
    }

    static void runWriters(NodeStorage st, int threads, int perThread) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> fs = new ArrayList<>();
            for (int w = 0; w < threads; w++) {
                int id = w;
                fs.add(pool.submit(() -> {
                    for (int i = 0; i < perThread; i++) {
                        // Mezclamos escrituras sueltas y por lote.
                        if (i % 10 == 0 && i + 1 < perThread) {
                            st.append(List.of(LogEntry.noOp(0, 1, "w" + id + "-" + i), LogEntry.noOp(0, 1, "w" + id + "-" + (i + 1))));
                            i++;
                        } else {
                            st.append(List.of(LogEntry.event(0, 1, PersistenceHarness.event("w" + id + "-" + i, i), null, null)));
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> f : fs) {
                f.get(60, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    static void registerMetadata(TestRunner t) {
        t.suite("metadatos");
        t.add("M-01", "Metadatos: creación, persistencia y estado específico de Raft (término no baja)", () -> {
            Path dir = prepared("m01", 4, 2);
            var m = new MetadataStore(dir.resolve("metadata")).load().orElseThrow();
            Check.equal(2L, m.commitIndex(), "commitIndex persistido");
            Check.equal("n1", m.nodeId(), "nodo");
            Check.equal(MetadataStore.STORAGE_VERSION, m.storageVersion(), "versión");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                RaftHardStateStore raft = st.raftState();
                var zero = raft.load();
                Check.equal(0L, zero.currentTerm(), "término inicial");
                var t3 = new RaftHardStateStore.HardState(3, "n2");
                raft.save(zero, t3);
                Check.equal(t3, raft.load(), "término y voto persistidos");
                StorageException e = Check.throwsType(StorageException.class,
                        () -> raft.save(t3, new RaftHardStateStore.HardState(2, null)), "término menor");
                Check.equal(StorageException.Kind.COMMITTED_VIOLATION, e.kind(), "tipo");
            }
        });

        t.add("M-02", "commitIndex y lastApplied persistidos se recuperan", () -> {
            Path dir = PersistenceHarness.freshDir("m02");
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                for (var ev : PersistenceHarness.events("m", 8)) {
                    h.append(ev, null);
                }
                h.commit(5);
                Check.equal(5L, h.sm.lastApplied(), "aplicado");
            }
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                Check.equal(5L, st.commitIndex(), "commitIndex");
                Check.equal(5L, st.recoveryReport().lastApplied(), "lastApplied guardado al cerrar");
                Check.equal(8L, st.lastLogIndex(), "lastLogIndex calculado del WAL");
            }
        });

        t.add("M-03", "Índices inconsistentes: commitIndex > WAL o lastApplied > commitIndex se rechazan", () -> {
            Path dir = prepared("m03", 5, 5);
            Path meta = dir.resolve("metadata/state.meta");
            AtomicFile.write(meta, "format=1\nnode=n1\ncommit_index=9\nlast_applied=0\n".getBytes(StandardCharsets.UTF_8));
            StorageException a = Check.throwsType(StorageException.class, () -> NodeStorage.open(dir, "n1"), "commit > WAL");
            Check.equal(StorageException.Kind.CORRUPTED_COMMITTED, a.kind(), "tipo");
            AtomicFile.write(meta, "format=1\nnode=n1\ncommit_index=3\nlast_applied=4\n".getBytes(StandardCharsets.UTF_8));
            StorageException b = Check.throwsType(StorageException.class, () -> NodeStorage.open(dir, "n1"), "applied > commit");
            Check.equal(StorageException.Kind.CORRUPTED, b.kind(), "tipo");
            Check.throwsType(IllegalArgumentException.class, () -> new MetadataStore.Metadata(1, "n1", 2, 3), "constructor");
        });

        t.add("M-04", "Metadatos dañados o faltantes: falla explícita sin borrar archivos", () -> {
            Path dir = prepared("m04", 5, 2);
            Path meta = dir.resolve("metadata/state.meta");
            flipByte(meta, 15);
            String sha = fileSha(meta);
            StorageException a = Check.throwsType(StorageException.class, () -> NodeStorage.open(dir, "n1"), "metadatos dañados");
            Check.equal(StorageException.Kind.CORRUPTED, a.kind(), "tipo");
            Check.equal(sha, fileSha(meta), "el archivo dañado se conserva");
            Files.move(meta, dir.resolve("metadata/state.meta.dañado"));
            String walSha = fileSha(wal(dir));
            StorageException b = Check.throwsType(StorageException.class, () -> NodeStorage.open(dir, "n1"), "metadatos faltantes");
            Check.equal(StorageException.Kind.MISSING_METADATA, b.kind(), "tipo");
            Check.equal(walSha, fileSha(wal(dir)), "WAL intacto");
            Check.isTrue(!Files.exists(meta), "no se inventaron metadatos nuevos");
        });

        t.add("M-05", "Fallo entre escritura y confirmación: las entradas quedan pendientes y no se aplican", () -> {
            Path dir = PersistenceHarness.freshDir("m05");
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                for (var ev : PersistenceHarness.events("p", 3)) {
                    h.append(ev, null);
                }
                h.commit(3);
                for (var ev : PersistenceHarness.events("q", 4)) {
                    h.append(ev, null);
                }
                // Simulamos la caída aquí: el WAL ya tiene 7 entradas pero solo 3 están confirmadas.
            }
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                Check.equal(7L, h.storage.lastLogIndex(), "las 4 pendientes siguen en el WAL");
                Check.equal(3L, h.storage.commitIndex(), "solo 3 confirmadas");
                Check.equal(3L, h.sm.stats().events(), "la máquina de estado no aplicó las pendientes");
                Check.isTrue(h.sm.byEid("q-1") == null, "q-1 no visible");
            }
        });

        t.add("M-06", "Fallo entre confirmación y aplicación: al reiniciar se aplica lo confirmado", () -> {
            Path dir = PersistenceHarness.freshDir("m06");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                for (var ev : PersistenceHarness.events("c", 6)) {
                    st.append(List.of(LogEntry.event(0, 1, ev, null, null)));
                }
                st.markCommitted(6);
                // Caída antes de aplicar: nadie llamó a la máquina de estado.
            }
            try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                Check.equal(6L, h.sm.lastApplied(), "se aplicó todo lo confirmado");
                Check.equal(6L, h.sm.stats().events(), "eventos");
            }
        });

        t.add("M-07", "Terminación abrupta de un proceso Java real (2 veces): nada confirmado se pierde", 180_000, () -> {
            Path dir = PersistenceHarness.freshDir("m07");
            long lastCommitted = 0;
            for (int round = 1; round <= 2; round++) {
                String log = "m07-worker-" + round;
                Process p = Procs.spawn(log, List.of(InteropTest.java(), "-cp", classpath(), "sentinel.storage.CrashWorker",
                        "write", dir.toString(), "n1", "25"));
                long target = lastCommitted + 400;
                long seen = lastCommitted;
                try {
                    long deadline = System.nanoTime() + 60_000_000_000L;
                    while (seen < target && System.nanoTime() < deadline && p.isAlive()) {
                        Thread.sleep(20);
                        seen = Math.max(seen, maxValue(Procs.readLog(log), "COMMITTED "));
                    }
                } finally {
                    // Matamos el proceso en medio de su trabajo: TerminateProcess en Windows, SIGKILL en Linux.
                    p.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
                    Procs.kill(p);
                }
                String out = Procs.readLog(log);
                long printedCommit = maxValue(out, "COMMITTED ");
                long printedAppend = maxValue(out, "APPENDED ");
                Check.isTrue(printedCommit >= target, "el hijo llegó a confirmar " + printedCommit + " (esperado " + target + ")");
                try (PersistenceHarness h = PersistenceHarness.open(dir, "n1")) {
                    Check.isTrue(h.storage.commitIndex() >= printedCommit,
                            "commitIndex " + h.storage.commitIndex() + " >= último COMMITTED impreso " + printedCommit);
                    Check.isTrue(h.storage.lastLogIndex() >= printedAppend,
                            "lastLogIndex " + h.storage.lastLogIndex() + " >= último APPENDED impreso " + printedAppend);
                    Check.equal(h.storage.commitIndex(), h.sm.lastApplied(), "se reaplicó todo lo confirmado");
                    Check.equal(h.storage.commitIndex(), h.sm.stats().events(), "un evento por entrada confirmada");
                    Check.equal("crash-" + h.storage.commitIndex(), h.storage.log().read(h.storage.commitIndex()).opId(), "última confirmada");
                    lastCommitted = h.storage.commitIndex();
                }
            }
        });

        t.add("M-08", "Archivos incompletos: cola del WAL y temporales se recuperan solo si es seguro", () -> {
            Path dir = prepared("m08", 6, 4);
            // Restos de una caída: cola del WAL cortada, metadatos temporales y una evidencia a medio escribir.
            truncateFile(wal(dir), Files.size(wal(dir)) - 3);
            Files.writeString(dir.resolve("metadata/state.meta.tmp"), "basura a medio escribir");
            Files.createDirectories(dir.resolve("objects/tmp"));
            Files.writeString(dir.resolve("objects/tmp/x.part"), "parcial");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                Check.equal(5L, st.lastLogIndex(), "se descartó solo la entrada 6, no confirmada");
                Check.equal(4L, st.commitIndex(), "el temporal de metadatos se ignoró");
                Check.equal(1, st.evidence().discardedPartials(), "evidencia parcial descartada");
            }
            // Si el corte cae dentro de lo confirmado, no se repara.
            truncateFile(wal(dir), offsetOf(dir, 4) + 10);
            String sha = fileSha(wal(dir));
            StorageException e = Check.throwsType(StorageException.class, () -> NodeStorage.open(dir, "n1"), "corte en lo confirmado");
            Check.equal(StorageException.Kind.CORRUPTED_COMMITTED, e.kind(), "tipo");
            Check.equal(sha, fileSha(wal(dir)), "WAL conservado");
        });
    }

    static void registerRenameRetry(TestRunner t) {
        t.add("M-09", "Rename de metadatos bloqueado por otro lector (defecto hallado en el benchmark de Windows)", 60_000, () -> {
            boolean windows = System.getProperty("os.name").toLowerCase(java.util.Locale.ROOT).contains("win");
            Path dir = prepared("m09", 6, 1);
            Path meta = dir.resolve("metadata/state.meta");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                long before = AtomicFile.renameRetries();
                // Bloqueo breve: FileInputStream en Windows no comparte el permiso de borrar/renombrar.
                java.io.FileInputStream hold = new java.io.FileInputStream(meta.toFile());
                Thread releaser = new Thread(() -> {
                    try {
                        Thread.sleep(150);
                        hold.close();
                    } catch (Exception ignored) {
                        // La prueba revisa el resultado de markCommitted.
                    }
                });
                releaser.start();
                st.markCommitted(3);
                releaser.join();
                Check.equal(3L, st.commitIndex(), "confirmado tras el bloqueo breve");
                if (windows) {
                    Check.isTrue(AtomicFile.renameRetries() > before, "hubo reintentos del rename");
                }
                // Bloqueo permanente: debe fallar sin cambiar commitIndex ni los metadatos en disco.
                try (java.io.FileInputStream permanent = new java.io.FileInputStream(meta.toFile())) {
                    if (windows) {
                        StorageException e = Check.throwsType(StorageException.class, () -> st.markCommitted(5), "bloqueo permanente");
                        Check.equal(StorageException.Kind.IO, e.kind(), "tipo");
                        Check.equal(3L, st.commitIndex(), "commitIndex en memoria sin cambios");
                        Check.equal(3L, new MetadataStore(dir.resolve("metadata")).load().orElseThrow().commitIndex(), "en disco sin cambios");
                    } else {
                        // En Linux el rename reemplaza aunque haya lectores abiertos.
                        st.markCommitted(5);
                    }
                    Check.isTrue(permanent.available() >= 0, "lector abierto");
                }
                if (windows) {
                    // Fase III (A3): tras un fallo de persistencia el nodo queda no operativo aunque se libere el archivo.
                    StorageException f = Check.throwsType(StorageException.class, () -> st.markCommitted(6), "sigue no operativo");
                    Check.equal(StorageException.Kind.FAILED, f.kind(), "tipo");
                    Check.equal(3L, st.commitIndex(), "commitIndex sin cambios");
                } else {
                    st.markCommitted(6);
                    Check.equal(6L, st.commitIndex(), "confirmado");
                }
            }
            // Solo después de reabrir (recuperación) vuelve a confirmar.
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                st.markCommitted(6);
                Check.equal(6L, st.commitIndex(), "confirmado tras la recuperación");
            }
        });
    }

    static long maxValue(String log, String prefix) {
        long max = 0;
        for (String line : log.split("\\R")) {
            if (line.startsWith(prefix)) {
                max = Math.max(max, Long.parseLong(line.substring(prefix.length()).trim()));
            }
        }
        return max;
    }

    static void registerEvidence(TestRunner t) {
        t.suite("evidencias");
        byte[] fake = "JPEG-SINTETICO: no es una foto real, solo bytes de prueba".getBytes(StandardCharsets.UTF_8);

        t.add("B-01", "Evidencia sintética: guardar y recuperar por SHA-256", () -> {
            Path dir = PersistenceHarness.freshDir("b01");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                String sha = st.evidence().put(fake);
                Check.bytesEqual(fake, st.evidence().get(sha), "contenido");
                Check.isTrue(st.evidence().contains(sha), "existe");
                byte[] chunk = new byte[10];
                Check.equal(10, st.evidence().readChunk(sha, 5, chunk, 0, 10), "lectura por bloque");
                Check.bytesEqual(java.util.Arrays.copyOfRange(fake, 5, 15), chunk, "bloque");
            }
        });

        t.add("B-02", "El id es el SHA-256 del contenido", () -> {
            Path dir = PersistenceHarness.freshDir("b02");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                String expected = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(fake));
                Check.equal(expected, st.evidence().put(fake), "hash");
                Check.isTrue(Files.exists(dir.resolve("objects").resolve(expected.substring(0, 2)).resolve(expected)), "ruta por hash");
            }
        });

        t.add("B-03", "Mismo contenido dos veces: un solo objeto", () -> {
            Path dir = PersistenceHarness.freshDir("b03");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                String a = st.evidence().put(fake);
                String b = st.evidence().put(fake.clone());
                Check.equal(a, b, "mismo id");
                Check.equal(List.of(a), st.evidence().list(), "un solo objeto");
            }
        });

        t.add("B-04", "Ids y rutas inválidas se rechazan (sin salir del directorio)", () -> {
            Path dir = PersistenceHarness.freshDir("b04");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                for (String bad : new String[] {"../../etc/passwd", "A".repeat(64), "a".repeat(63), "a".repeat(62) + "/x",
                        "..\\" + "a".repeat(61), ""}) {
                    StorageException e = Check.throwsType(StorageException.class, () -> st.evidence().get(bad), "id " + bad);
                    Check.equal(StorageException.Kind.INVALID, e.kind(), "tipo");
                }
                Check.throwsType(StorageException.class, () -> st.evidence().put(new byte[0]), "evidencia vacía");
                EvidenceStore small = EvidenceStore.open(dir.resolve("objects-small"), 16);
                Check.throwsType(StorageException.class, () -> small.put(new byte[17]), "límite de tamaño");
                Check.equal(List.of(), small.list(), "nada publicado al superar el límite");
            }
        });

        t.add("B-05", "Objeto dañado en disco: se detecta y no se borra", () -> {
            Path dir = PersistenceHarness.freshDir("b05");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                String sha = st.evidence().put(fake);
                Path p = st.evidence().pathOf(sha);
                flipByte(p, 3);
                StorageException e = Check.throwsType(StorageException.class, () -> st.evidence().get(sha), "lectura");
                Check.equal(StorageException.Kind.CORRUPTED, e.kind(), "tipo");
                Check.isTrue(Files.exists(p), "el archivo dañado se conserva");
            }
        });

        t.add("B-06", "Escrituras concurrentes (8 hilos, contenido repetido y distinto)", 60_000, () -> {
            Path dir = PersistenceHarness.freshDir("b06");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                ExecutorService pool = Executors.newFixedThreadPool(8);
                List<Future<String>> fs = new ArrayList<>();
                for (int i = 0; i < 64; i++) {
                    int k = i % 5;
                    fs.add(pool.submit(() -> st.evidence().put(("objeto-sintetico-" + k).getBytes(StandardCharsets.UTF_8))));
                }
                Set<String> ids = new HashSet<>();
                for (Future<String> f : fs) {
                    ids.add(f.get(30, TimeUnit.SECONDS));
                }
                pool.shutdownNow();
                Check.equal(5, ids.size(), "5 contenidos distintos");
                Check.equal(5, st.evidence().list().size(), "5 objetos publicados");
                for (String id : ids) {
                    st.evidence().verify(id);
                }
                try (var tmp = Files.list(dir.resolve("objects/tmp"))) {
                    Check.equal(0L, tmp.count(), "sin temporales sueltos");
                }
            }
        });

        t.add("B-07", "Evidencias disponibles después de reiniciar", () -> {
            Path dir = PersistenceHarness.freshDir("b07");
            String sha;
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                sha = st.evidence().put(fake);
            }
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                Check.bytesEqual(fake, st.evidence().get(sha), "contenido tras reinicio");
            }
        });

        t.add("B-08", "Un archivo parcial nunca aparece publicado y se limpia al abrir", () -> {
            Path dir = PersistenceHarness.freshDir("b08");
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                st.evidence().put(fake);
            }
            Files.write(dir.resolve("objects/tmp/caida.part"), java.util.Arrays.copyOf(fake, 7));
            try (NodeStorage st = NodeStorage.open(dir, "n1")) {
                Check.equal(1, st.evidence().list().size(), "solo el objeto completo");
                Check.equal(1, st.evidence().discardedPartials(), "parcial descartado");
                Check.isTrue(!Files.exists(dir.resolve("objects/tmp/caida.part")), "parcial borrado");
            }
        });
    }
}
