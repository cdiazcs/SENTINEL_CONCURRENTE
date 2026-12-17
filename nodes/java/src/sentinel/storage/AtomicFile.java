package sentinel.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Optional;
import java.util.zip.CRC32C;

/**
 * Archivo pequeño que se reemplaza completo de forma atómica (metadatos).
 *
 * <p>Formato: "SATF" | u8 versión=1 | u32 longitud | contenido | u32 CRC32C de todo lo anterior.
 * Orden al escribir: archivo temporal en el mismo directorio, write, force, rename atómico, force del
 * directorio si el sistema lo permite. Un lector ve el archivo anterior completo o el nuevo completo.
 */
public final class AtomicFile {
    private static final int MAGIC = 0x53415446;
    public static final int MAX_CONTENT = 64 * 1024;

    private AtomicFile() {
    }

    /** Reemplaza el contenido. Si el rename atómico no está soportado falla en vez de escribir a medias. */
    public static void write(Path path, byte[] content) throws StorageException {
        if (content.length > MAX_CONTENT) {
            throw new StorageException(StorageException.Kind.INVALID, "contenido demasiado grande: " + path);
        }
        Path tmp = path.resolveSibling(path.getFileName() + ".tmp");
        ByteBuffer b = ByteBuffer.allocate(4 + 1 + 4 + content.length + 4);
        b.putInt(MAGIC).put((byte) 1).putInt(content.length).put(content);
        CRC32C crc = new CRC32C();
        crc.update(b.array(), 0, b.position());
        b.putInt((int) crc.getValue());
        b.flip();
        try {
            // Primero dejamos el archivo temporal completo y forzado en disco.
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                LogCodec.writeFully(ch, b, 0);
                ch.force(true);
            }
            // Luego lo publicamos con un rename atómico: no existe un estado intermedio visible.
            moveWithRetry(tmp, path);
        } catch (AtomicMoveNotSupportedException e) {
            deleteQuietly(tmp);
            throw new StorageException(StorageException.Kind.ATOMIC_MOVE_UNSUPPORTED,
                    "el sistema de archivos no permite rename atómico en " + path.getParent(), e);
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo escribir " + path + ": " + e, e);
        }
        syncDirectory(path.getParent());
    }

    /**
     * En Windows el rename falla si otro proceso (antivirus, indexador) tiene abierto el destino un instante.
     * Reintentamos de forma acotada: el temporal ya está completo, así que repetir el rename es seguro.
     */
    public static void moveWithRetry(Path tmp, Path path) throws IOException {
        long sleepMs = 5;
        for (int attempt = 1; ; attempt++) {
            try {
                Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                return;
            } catch (AtomicMoveNotSupportedException e) {
                throw e;
            } catch (java.nio.file.FileSystemException e) {
                boolean transientLock = e instanceof java.nio.file.AccessDeniedException
                        || e.getClass() == java.nio.file.FileSystemException.class;
                if (!transientLock || attempt >= RENAME_ATTEMPTS) {
                    throw e;
                }
                renameRetries.incrementAndGet();
                try {
                    Thread.sleep(sleepMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
                sleepMs = Math.min(sleepMs * 2, 200);
            }
        }
    }

    static final int RENAME_ATTEMPTS = 20;
    private static final java.util.concurrent.atomic.AtomicLong renameRetries = new java.util.concurrent.atomic.AtomicLong();

    /** Cuántas veces hubo que repetir un rename (para pruebas y diagnóstico). */
    public static long renameRetries() {
        return renameRetries.get();
    }

    /** Lee y verifica el contenido; vacío si el archivo no existe. Un archivo dañado no se borra. */
    public static Optional<byte[]> read(Path path) throws StorageException {
        byte[] all;
        try {
            all = Files.readAllBytes(path);
        } catch (NoSuchFileException e) {
            return Optional.empty();
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo leer " + path + ": " + e, e);
        }
        if (all.length < 13) {
            throw new StorageException(StorageException.Kind.CORRUPTED, "archivo truncado: " + path);
        }
        ByteBuffer b = ByteBuffer.wrap(all);
        int magic = b.getInt();
        int version = b.get() & 0xFF;
        int len = b.getInt();
        if (magic != MAGIC || version != 1 || len < 0 || len != all.length - 13) {
            throw new StorageException(StorageException.Kind.CORRUPTED, "cabecera inválida: " + path);
        }
        CRC32C crc = new CRC32C();
        crc.update(all, 0, 9 + len);
        if ((int) crc.getValue() != ByteBuffer.wrap(all, 9 + len, 4).getInt()) {
            throw new StorageException(StorageException.Kind.CORRUPTED, "CRC32C no coincide: " + path);
        }
        byte[] content = new byte[len];
        System.arraycopy(all, 9, content, 0, len);
        return Optional.of(content);
    }

    /** True si el sistema permitió forzar el directorio (Linux sí; Windows no lo permite desde Java). */
    public static boolean syncDirectory(Path dir) {
        // Forzamos el directorio para que el rename también quede en disco; en Windows no es posible.
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
            ch.force(true);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    static void deleteQuietly(Path p) {
        try {
            Files.deleteIfExists(p);
        } catch (IOException ignored) {
            // Un temporal sin publicar nunca se lee; si queda, se sobrescribe en la próxima escritura.
        }
    }
}
