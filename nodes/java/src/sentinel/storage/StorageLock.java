package sentinel.storage;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/** Bloqueo exclusivo del directorio de un nodo: evita que dos procesos escriban el mismo WAL. */
public final class StorageLock implements AutoCloseable {
    private final FileChannel channel;
    private final FileLock lock;

    private StorageLock(FileChannel channel, FileLock lock) {
        this.channel = channel;
        this.lock = lock;
    }

    /** Toma el bloqueo del archivo LOCK; falla de inmediato si otro proceso o instancia ya lo tiene. */
    public static StorageLock acquire(Path dir) throws StorageException {
        Path file = dir.resolve("LOCK");
        FileChannel ch = null;
        try {
            ch = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            // El sistema operativo libera este bloqueo si el proceso muere, aunque sea de forma abrupta.
            FileLock l = ch.tryLock();
            if (l == null) {
                ch.close();
                throw new StorageException(StorageException.Kind.LOCKED, "otro proceso usa " + dir);
            }
            return new StorageLock(ch, l);
        } catch (OverlappingFileLockException e) {
            closeQuietly(ch);
            throw new StorageException(StorageException.Kind.LOCKED, "esta JVM ya tiene abierto " + dir);
        } catch (IOException e) {
            closeQuietly(ch);
            throw new StorageException(StorageException.Kind.IO, "no se pudo bloquear " + dir + ": " + e, e);
        }
    }

    @Override
    public void close() {
        try {
            lock.release();
        } catch (IOException ignored) {
            // Al cerrar el canal el sistema libera el bloqueo de todas formas.
        }
        closeQuietly(channel);
    }

    private static void closeQuietly(FileChannel ch) {
        if (ch != null) {
            try {
                ch.close();
            } catch (IOException ignored) {
                // Nada más que hacer al cerrar.
            }
        }
    }
}
