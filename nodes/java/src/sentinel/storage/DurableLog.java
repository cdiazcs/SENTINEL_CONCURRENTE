package sentinel.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Write-Ahead Log binario de solo anexado (un archivo por nodo). Índices consecutivos desde 1.
 *
 * <p>Concurrencia: un ReentrantReadWriteLock. Anexar y truncar toman el candado de escritura (un solo
 * escritor a la vez); las lecturas usan el de lectura y pueden ir en paralelo. Cada llamada a append
 * termina con FileChannel.force, así que al retornar la entrada ya está en el disco.
 *
 * <p>No sabe qué está confirmado: esa regla la aplica {@link NodeStorage}.
 */
public final class DurableLog implements AutoCloseable {
    private final Path file;
    private final FileChannel channel;
    private final ReentrantReadWriteLock rw = new ReentrantReadWriteLock();
    // offsets.get(i) = posición del registro con índice i+1; el último valor es el final del archivo.
    private final List<Long> offsets = new ArrayList<>();
    private long endOffset;
    private long forces;
    private boolean closed;
    private final StorageFaults faults;
    // Si un force o truncate falla, el WAL queda bloqueado hasta una recuperación segura.
    private volatile String failure;

    private DurableLog(Path file, FileChannel channel, List<Long> offsets, long end, StorageFaults faults) {
        this.file = file;
        this.channel = channel;
        this.faults = faults;
        this.offsets.addAll(offsets);
        this.endOffset = end;
    }

    /** Resultado de recorrer el archivo: entradas válidas y, si lo hay, el problema que cortó la lectura. */
    public record Scan(long validEntries, long validBytes, long fileSize, LogCodec.Problem problem, String detail,
                       List<Long> offsets) {
        public boolean clean() {
            return problem == null;
        }
    }

    /** Recorre el WAL sin modificarlo. */
    static Scan scan(Path file) throws StorageException {
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.READ)) {
            long size = ch.size();
            long offset = 0;
            List<Long> offs = new ArrayList<>();
            while (offset < size) {
                LogCodec.Decoded d = LogCodec.read(ch, offset, size, offs.size() + 1L);
                if (d.problem() != null) {
                    return new Scan(offs.size(), offset, size, d.problem(), d.detail(), offs);
                }
                offs.add(offset);
                offset = d.nextOffset();
            }
            return new Scan(offs.size(), offset, size, null, null, offs);
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo leer " + file + ": " + e, e);
        }
    }

    /** Abre un WAL que ya fue verificado por {@link RecoveryManager} (sin problemas pendientes). */
    static DurableLog open(Path file, Scan scan) throws StorageException {
        return open(file, scan, StorageFaults.NONE);
    }

    static DurableLog open(Path file, Scan scan, StorageFaults faults) throws StorageException {
        if (!scan.clean()) {
            throw new IllegalStateException("el WAL debe repararse antes de abrirlo");
        }
        try {
            FileChannel ch = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.READ,
                    StandardOpenOption.WRITE);
            return new DurableLog(file, ch, scan.offsets(), scan.validBytes(), faults);
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo abrir " + file + ": " + e, e);
        }
    }

    public Path file() {
        return file;
    }

    // Motivo del fallo que dejó el WAL no operativo, o null si está sano.
    public String failure() {
        return failure;
    }

    public long lastIndex() {
        rw.readLock().lock();
        try {
            return offsets.size();
        } finally {
            rw.readLock().unlock();
        }
    }

    public long sizeBytes() {
        rw.readLock().lock();
        try {
            return endOffset;
        } finally {
            rw.readLock().unlock();
        }
    }

    /** Número de llamadas a force (para medir el costo de la durabilidad). */
    public long forces() {
        rw.readLock().lock();
        try {
            return forces;
        } finally {
            rw.readLock().unlock();
        }
    }

    /** Anexa una entrada; si su índice es 0 se le asigna el siguiente. Vuelve cuando ya está en disco. */
    public LogEntry append(LogEntry entry) throws StorageException {
        return appendAll(List.of(entry)).get(0);
    }

    /** Anexa varias entradas con un solo force al final (escritura por lotes). */
    public List<LogEntry> appendAll(List<LogEntry> entries) throws StorageException {
        if (entries.isEmpty()) {
            return List.of();
        }
        // Un solo escritor a la vez: así los índices quedan consecutivos y sin huecos.
        rw.writeLock().lock();
        try {
            ensureWritable();
            List<LogEntry> stored = new ArrayList<>(entries.size());
            List<ByteBuffer> buffers = new ArrayList<>(entries.size());
            long next = offsets.size() + 1L;
            for (LogEntry e : entries) {
                if (e.index() != 0 && e.index() != next) {
                    throw new StorageException(StorageException.Kind.INVALID,
                            "índice " + e.index() + " no es consecutivo; se esperaba " + next);
                }
                LogEntry withIndex = e.index() == 0 ? e.withIndex(next) : e;
                try {
                    buffers.add(LogCodec.encode(withIndex));
                } catch (IllegalArgumentException ex) {
                    throw new StorageException(StorageException.Kind.INVALID, ex.getMessage());
                }
                stored.add(withIndex);
                next++;
            }
            long pos = endOffset;
            List<Long> newOffsets = new ArrayList<>(entries.size());
            try {
                for (ByteBuffer b : buffers) {
                    newOffsets.add(pos);
                    int len = b.remaining();
                    LogCodec.writeFully(channel, b, pos);
                    pos += len;
                }
                // Guardamos la entrada en disco antes de informar que se escribió.
                faults.beforeSync("wal-append");
                channel.force(false);
                forces++;
            } catch (IOException ex) {
                // Si falló a mitad, cortamos lo que haya quedado para no dejar basura detrás del último registro válido.
                try {
                    channel.truncate(endOffset);
                    channel.force(false);
                } catch (IOException ignored) {
                    // La recuperación detectará y descartará la cola no confirmada.
                }
                // No sabemos qué quedó en disco: dejamos de aceptar escrituras hasta reabrir con recuperación.
                failure = "falló la escritura del WAL: " + ex;
                throw new StorageException(StorageException.Kind.IO, failure, ex);
            }
            offsets.addAll(newOffsets);
            endOffset = pos;
            return stored;
        } finally {
            rw.writeLock().unlock();
        }
    }

    /** Lee una entrada y vuelve a verificar su CRC. */
    public LogEntry read(long index) throws StorageException {
        List<LogEntry> r = readRange(index, index);
        return r.get(0);
    }

    /** Lee las entradas [from, to] (inclusive). */
    public List<LogEntry> readRange(long from, long to) throws StorageException {
        rw.readLock().lock();
        try {
            ensureOpen();
            if (from < 1 || to < from || to > offsets.size()) {
                throw new StorageException(StorageException.Kind.INVALID,
                        "rango [" + from + ", " + to + "] fuera de 1.." + offsets.size());
            }
            List<LogEntry> out = new ArrayList<>((int) Math.min(to - from + 1, 4096));
            for (long i = from; i <= to; i++) {
                long off = offsets.get((int) (i - 1));
                LogCodec.Decoded d = LogCodec.read(channel, off, endOffset, i);
                if (d.problem() != null) {
                    throw new StorageException(StorageException.Kind.CORRUPTED,
                            "la entrada " + i + " se dañó después de abrir el WAL: " + d.detail());
                }
                out.add(d.entry());
            }
            return out;
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo leer " + file + ": " + e, e);
        } finally {
            rw.readLock().unlock();
        }
    }

    /** Borra las entradas con índice >= fromIndex. Solo lo llama NodeStorage después de revisar commitIndex. */
    void truncateFrom(long fromIndex) throws StorageException {
        rw.writeLock().lock();
        try {
            ensureWritable();
            if (fromIndex < 1 || fromIndex > offsets.size() + 1L) {
                throw new StorageException(StorageException.Kind.INVALID, "no existe la entrada " + fromIndex);
            }
            if (fromIndex == offsets.size() + 1L) {
                return;
            }
            long cut = offsets.get((int) (fromIndex - 1));
            channel.truncate(cut);
            faults.beforeSync("wal-truncate");
            channel.force(false);
            forces++;
            offsets.subList((int) (fromIndex - 1), offsets.size()).clear();
            endOffset = cut;
        } catch (IOException e) {
            failure = "no se pudo truncar " + file + ": " + e;
            throw new StorageException(StorageException.Kind.IO, failure, e);
        } finally {
            rw.writeLock().unlock();
        }
    }

    private void ensureOpen() throws StorageException {
        if (closed) {
            throw new StorageException(StorageException.Kind.CLOSED, "el WAL está cerrado");
        }
    }

    private void ensureWritable() throws StorageException {
        ensureOpen();
        if (failure != null) {
            throw new StorageException(StorageException.Kind.FAILED, "WAL no operativo tras un fallo anterior: " + failure);
        }
    }

    @Override
    public void close() {
        rw.writeLock().lock();
        try {
            if (!closed) {
                closed = true;
                channel.close();
            }
        } catch (IOException ignored) {
            // Todo lo escrito ya fue forzado; cerrar no agrega datos.
        } finally {
            rw.writeLock().unlock();
        }
    }
}
