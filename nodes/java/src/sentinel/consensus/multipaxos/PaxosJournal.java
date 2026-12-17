package sentinel.consensus.multipaxos;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.zip.CRC32C;

import sentinel.storage.AtomicFile;
import sentinel.storage.LogCodec;
import sentinel.storage.MultiPaxosAcceptorStore;
import sentinel.storage.StorageException;

// Estado durable del aceptador y del proponente de Multi-Paxos, en data_dir/metadata/paxos.journal.
// Es un journal de solo anexado: cada registro es [u32 largo][u32 ~largo][u32 CRC32C][cuerpo] y se fuerza a disco
// antes de responder. Tipos: HEADER (clúster y nodo), PROMISE (ballot), COUNTER (contador propio) y
// ACCEPT (slot, ballot y la entrada del WAL con su propio CRC). Los slots pueden aceptarse en cualquier orden.
public final class PaxosJournal implements MultiPaxosAcceptorStore, AutoCloseable {
    static final String FILE = "paxos.journal";
    private static final byte HEADER = 0;
    private static final byte PROMISE = 1;
    private static final byte COUNTER = 2;
    private static final byte ACCEPT = 3;
    private static final int MAX_RECORD = LogCodec.MAX_BODY + 1024;

    private final Path file;
    private final String cluster;
    private final String node;
    private FileChannel ch;
    private Ballot promised = Ballot.ZERO;
    private long counter;
    private final TreeMap<Long, Accepted> accepted = new TreeMap<>();
    private long forces;
    private boolean torn;
    private String failure;

    private PaxosJournal(Path file, String cluster, String node) {
        this.file = file;
        this.cluster = cluster;
        this.node = node;
    }

    // Abre el journal: verifica identidad y CRC, descarta solo un último registro incompleto y compacta.
    // keepAfter: los slots hasta aquí ya están decididos en el WAL y no hace falta conservarlos.
    public static PaxosJournal open(Path metadataDir, String cluster, String node, long keepAfter)
            throws StorageException {
        PaxosJournal j = new PaxosJournal(metadataDir.resolve(FILE), cluster, node);
        try {
            if (Files.exists(j.file)) {
                j.load();
            }
            j.rewrite(keepAfter);
            j.ch = FileChannel.open(j.file, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
            return j;
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo abrir " + j.file + ": " + e, e);
        }
    }

    static boolean exists(Path metadataDir) {
        return Files.exists(metadataDir.resolve(FILE));
    }

    private void load() throws IOException, StorageException {
        byte[] all = Files.readAllBytes(file);
        ByteBuffer b = ByteBuffer.wrap(all);
        boolean header = false;
        while (b.remaining() > 0) {
            int start = b.position();
            if (b.remaining() < 12) {
                torn = true;
                break;
            }
            int len = b.getInt();
            int check = b.getInt();
            int crc = b.getInt();
            // El largo va con su complemento: un largo dañado no se confunde con un registro incompleto.
            if (check != ~len || len < 1 || len > MAX_RECORD) {
                throw corrupt("cabecera de registro inválida en el byte " + start);
            }
            if (b.remaining() < len) {
                // Un registro que nunca terminó su force: solo puede estar al final.
                torn = true;
                break;
            }
            byte[] body = new byte[len];
            b.get(body);
            CRC32C c = new CRC32C();
            c.update(body);
            if ((int) c.getValue() != crc) {
                // Un registro completo con CRC incorrecto es daño, aunque sea el último.
                throw corrupt("CRC inválido en el byte " + start);
            }
            ByteBuffer r = ByteBuffer.wrap(body);
            byte type = r.get();
            if (!header && type != HEADER) {
                throw corrupt("falta la cabecera");
            }
            switch (type) {
                case HEADER -> {
                    String[] id = str(r).split("\n", -1);
                    if (id.length != 2 || !id[0].equals(cluster) || !id[1].equals(node)) {
                        throw new StorageException(StorageException.Kind.NODE_MISMATCH,
                                "el journal es de otro clúster o nodo: " + String.join("/", id));
                    }
                    header = true;
                }
                case PROMISE -> {
                    Ballot p = Ballot.parse(str(r));
                    if (p.compareTo(promised) < 0) {
                        throw corrupt("una promesa retrocede");
                    }
                    promised = p;
                }
                case COUNTER -> counter = Math.max(counter, r.getLong());
                case ACCEPT -> {
                    long slot = r.getLong();
                    Ballot bal = Ballot.parse(shortStr(r));
                    byte[] raw = new byte[r.getInt()];
                    r.get(raw);
                    LogCodec.Decoded d = LogCodec.decode(raw, slot);
                    if (d.entry() == null) {
                        throw corrupt("valor aceptado inválido en el slot " + slot + ": " + d.detail());
                    }
                    accepted.put(slot, new Accepted(slot, bal.wire(), d.entry()));
                }
                default -> throw corrupt("tipo de registro desconocido " + type);
            }
        }
    }

    private StorageException corrupt(String why) {
        return new StorageException(StorageException.Kind.CORRUPTED, file + ": " + why);
    }

    // Reescribe el journal compacto en un temporal y lo publica con un rename atómico.
    private void rewrite(long keepAfter) throws IOException, StorageException {
        accepted.headMap(keepAfter, true).clear();
        Path tmp = file.resolveSibling(FILE + ".tmp");
        try (FileChannel t = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            List<ByteBuffer> recs = new ArrayList<>();
            recs.add(record(HEADER, utf(cluster + "\n" + node)));
            recs.add(counterRecord(counter));
            recs.add(record(PROMISE, utf(promised.wire())));
            for (Accepted a : accepted.values()) {
                recs.add(acceptRecord(a));
            }
            for (ByteBuffer r : recs) {
                while (r.hasRemaining()) {
                    t.write(r);
                }
            }
            t.force(true);
        }
        AtomicFile.moveWithRetry(tmp, file);
        AtomicFile.syncDirectory(file.getParent());
    }

    // --------------------------------------------------------------- escrituras durables

    private void append(List<ByteBuffer> recs) throws StorageException {
        if (failure != null) {
            throw new StorageException(StorageException.Kind.FAILED, failure);
        }
        long size = 0;
        try {
            size = ch.size();
            for (ByteBuffer r : recs) {
                while (r.hasRemaining()) {
                    ch.write(r);
                }
            }
            // Guardamos la promesa o el valor aceptado antes de responder.
            ch.force(false);
            forces++;
        } catch (IOException e) {
            try {
                ch.truncate(size);
            } catch (IOException ignored) {
                // La recuperación descartará el registro incompleto.
            }
            failure = "falló la escritura del journal: " + e;
            throw new StorageException(StorageException.Kind.IO, failure, e);
        }
    }

    @Override
    public synchronized String promisedBallot() {
        return promised.wire();
    }

    public synchronized Ballot promised() {
        return promised;
    }

    @Override
    public synchronized void savePromise(String ballot) throws StorageException {
        promise(Ballot.parse(ballot));
    }

    // Guardamos la promesa antes de responder; nunca retrocede.
    public synchronized void promise(Ballot b) throws StorageException {
        if (b.compareTo(promised) < 0) {
            throw new StorageException(StorageException.Kind.INVALID, "la promesa no puede bajar de " + promised + " a " + b);
        }
        if (b.equals(promised)) {
            return;
        }
        append(List.of(record(PROMISE, utf(b.wire()))));
        promised = b;
    }

    public synchronized long counter() {
        return counter;
    }

    // Reserva un contador de ballot en disco: tras reiniciar nunca se vuelve a usar uno anterior.
    public synchronized void saveCounter(long c) throws StorageException {
        if (c <= counter) {
            throw new StorageException(StorageException.Kind.INVALID, "el contador de ballots debe crecer");
        }
        append(List.of(counterRecord(c)));
        counter = c;
    }

    @Override
    public synchronized Optional<Accepted> accepted(long slot) {
        return Optional.ofNullable(accepted.get(slot));
    }

    // Copia de lo aceptado desde el slot indicado (para responder PREPARE).
    public synchronized List<Accepted> acceptedFrom(long slot, int max) {
        List<Accepted> out = new ArrayList<>();
        for (Accepted a : accepted.tailMap(slot, true).values()) {
            if (out.size() >= max) {
                break;
            }
            out.add(a);
        }
        return out;
    }

    public synchronized long highestAccepted() {
        return accepted.isEmpty() ? 0 : accepted.lastKey();
    }

    @Override
    public synchronized void saveAccepted(List<Accepted> list) throws StorageException {
        if (list.isEmpty()) {
            return;
        }
        List<ByteBuffer> recs = new ArrayList<>();
        for (Accepted a : list) {
            if (Ballot.parse(a.ballot()).compareTo(promised) < 0) {
                throw new StorageException(StorageException.Kind.INVALID, "aceptación con un ballot menor que la promesa");
            }
            recs.add(acceptRecord(a));
        }
        append(recs);
        for (Accepted a : list) {
            accepted.put(a.slot(), a);
        }
    }

    // PREPARE: promete si el ballot no es menor que la promesa actual (comprobación y escritura atómicas).
    public synchronized boolean promiseIfAtLeast(Ballot b) throws StorageException {
        if (b.compareTo(promised) < 0) {
            return false;
        }
        promise(b);
        return true;
    }

    // ACCEPT: si el ballot no es menor que la promesa, guarda promesa y valores con un solo force.
    public synchronized boolean acceptIfAllowed(Ballot b, List<Accepted> list) throws StorageException {
        if (b.compareTo(promised) < 0) {
            return false;
        }
        List<ByteBuffer> recs = new ArrayList<>();
        if (b.greaterThan(promised)) {
            recs.add(record(PROMISE, utf(b.wire())));
        }
        for (Accepted a : list) {
            recs.add(acceptRecord(a));
        }
        if (!recs.isEmpty()) {
            append(recs);
        }
        promised = b;
        for (Accepted a : list) {
            accepted.put(a.slot(), a);
        }
        return true;
    }

    // Libera memoria de slots ya decididos y guardados en el WAL (el disco se compacta al reabrir).
    public synchronized void forgetUpTo(long slot) {
        accepted.headMap(slot, true).clear();
    }

    public synchronized long forces() {
        return forces;
    }

    public synchronized long sizeBytes() {
        try {
            return ch == null ? 0 : ch.size();
        } catch (IOException e) {
            return -1;
        }
    }

    public synchronized boolean recoveredTornTail() {
        return torn;
    }

    public synchronized String failure() {
        return failure;
    }

    public synchronized Map<Long, Accepted> snapshot() {
        return new TreeMap<>(accepted);
    }

    @Override
    public synchronized void close() {
        try {
            if (ch != null) {
                ch.close();
            }
        } catch (IOException ignored) {
            // Todo lo confirmado ya se forzó antes.
        }
    }

    // --------------------------------------------------------------- formato

    private static ByteBuffer acceptRecord(Accepted a) {
        byte[] bal = utf(a.ballot());
        ByteBuffer entry = LogCodec.encode(a.value().withIndex(a.slot()));
        ByteBuffer body = ByteBuffer.allocate(8 + 2 + bal.length + 4 + entry.remaining());
        body.putLong(a.slot()).putShort((short) bal.length).put(bal).putInt(entry.remaining()).put(entry);
        return record(ACCEPT, body.array());
    }

    private static ByteBuffer counterRecord(long c) {
        return record(COUNTER, ByteBuffer.allocate(8).putLong(c).array());
    }

    private static ByteBuffer record(byte type, byte[] data) {
        byte[] body = new byte[1 + data.length];
        body[0] = type;
        System.arraycopy(data, 0, body, 1, data.length);
        CRC32C c = new CRC32C();
        c.update(body);
        ByteBuffer b = ByteBuffer.allocate(12 + body.length);
        b.putInt(body.length).putInt(~body.length).putInt((int) c.getValue()).put(body);
        b.flip();
        return b;
    }

    private static byte[] utf(String s) {
        byte[] raw = s.getBytes(StandardCharsets.UTF_8);
        if (raw.length > Short.MAX_VALUE) {
            throw new IllegalArgumentException("texto demasiado largo");
        }
        return raw;
    }

    // Resto del cuerpo como texto (HEADER y PROMISE).
    private static String str(ByteBuffer r) {
        byte[] raw = new byte[r.remaining()];
        r.get(raw);
        return new String(raw, StandardCharsets.UTF_8);
    }

    // Texto con largo de 2 bytes (el ballot dentro de ACCEPT).
    private static String shortStr(ByteBuffer r) {
        int n = r.getShort();
        if (n < 0 || n > r.remaining()) {
            throw new IllegalArgumentException("texto truncado");
        }
        byte[] raw = new byte[n];
        r.get(raw);
        return new String(raw, StandardCharsets.UTF_8);
    }
}
