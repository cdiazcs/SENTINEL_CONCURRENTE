package sentinel.storage;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Evidencias binarias (por ejemplo, la foto de una detección) guardadas por su SHA-256 en objects/aa/aabb....
 *
 * <p>Escritura: temporal en objects/tmp, force, rename atómico. Un objeto publicado siempre está completo.
 * Dos escrituras del mismo contenido producen un solo archivo. El evento v0.2 solo lleva el hash; los
 * bytes nunca viajan dentro de una trama de eventos. La replicación entre nodos todavía no existe.
 */
public final class EvidenceStore implements BlobChunkSource {
    public static final long DEFAULT_MAX_BYTES = 8L << 20;
    private static final Pattern SHA256 = Pattern.compile("[0-9a-f]{64}");

    private final Path root;
    private final Path tmpDir;
    private final long maxBytes;
    private final int discardedPartials;

    private EvidenceStore(Path root, long maxBytes, int discardedPartials) {
        this.root = root;
        this.tmpDir = root.resolve("tmp");
        this.maxBytes = maxBytes;
        this.discardedPartials = discardedPartials;
    }

    /** Abre el almacén y borra temporales que nunca se publicaron (no son evidencias, solo escrituras cortadas). */
    public static EvidenceStore open(Path root, long maxBytes) throws StorageException {
        Path r = root.toAbsolutePath().normalize();
        int removed = 0;
        try {
            Files.createDirectories(r.resolve("tmp"));
            try (DirectoryStream<Path> ds = Files.newDirectoryStream(r.resolve("tmp"), "*.part")) {
                for (Path p : ds) {
                    Files.deleteIfExists(p);
                    removed++;
                }
            }
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo abrir " + r + ": " + e, e);
        }
        return new EvidenceStore(r, maxBytes, removed);
    }

    public int discardedPartials() {
        return discardedPartials;
    }

    public static boolean isValidId(String sha) {
        return sha != null && SHA256.matcher(sha).matches();
    }

    /** Ruta del objeto; rechaza ids inválidos y cualquier ruta fuera del directorio autorizado. */
    Path pathOf(String sha) throws StorageException {
        if (!isValidId(sha)) {
            throw new StorageException(StorageException.Kind.INVALID, "identificador de evidencia inválido: " + sha);
        }
        Path p = root.resolve(sha.substring(0, 2)).resolve(sha).normalize();
        if (!p.startsWith(root)) {
            throw new StorageException(StorageException.Kind.INVALID, "ruta fuera del almacén: " + sha);
        }
        return p;
    }

    public String put(byte[] data) throws StorageException {
        return put(new java.io.ByteArrayInputStream(data));
    }

    /** Guarda el contenido leído en bloques y devuelve su SHA-256. */
    public String put(InputStream in) throws StorageException {
        MessageDigest md = sha256();
        Path tmp = tmpDir.resolve(UUID.randomUUID() + ".part");
        long total = 0;
        try {
            // Escribimos en un temporal mientras calculamos el hash; nadie ve este archivo todavía.
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                byte[] buf = new byte[64 * 1024];
                int n;
                while ((n = in.read(buf)) > 0) {
                    total += n;
                    if (total > maxBytes) {
                        throw new StorageException(StorageException.Kind.INVALID, "evidencia mayor que " + maxBytes + " bytes");
                    }
                    md.update(buf, 0, n);
                    LogCodec.writeFully(ch, ByteBuffer.wrap(buf, 0, n), total - n);
                }
                ch.force(true);
            }
            if (total == 0) {
                throw new StorageException(StorageException.Kind.INVALID, "evidencia vacía");
            }
            String sha = HexFormat.of().formatHex(md.digest());
            Path target = pathOf(sha);
            Files.createDirectories(target.getParent());
            if (Files.exists(target)) {
                // Mismo contenido ya guardado: no lo duplicamos, pero verificamos que el existente esté sano.
                verify(sha);
            } else {
                try {
                    Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE);
                } catch (AtomicMoveNotSupportedException e) {
                    throw new StorageException(StorageException.Kind.ATOMIC_MOVE_UNSUPPORTED, "rename atómico no soportado en " + root, e);
                } catch (java.nio.file.FileAlreadyExistsException | java.nio.file.AccessDeniedException e) {
                    // Otro hilo publicó el mismo contenido al mismo tiempo.
                    verify(sha);
                }
                AtomicFile.syncDirectory(target.getParent());
            }
            return sha;
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo guardar la evidencia: " + e, e);
        } finally {
            AtomicFile.deleteQuietly(tmp);
        }
    }

    public boolean contains(String sha) throws StorageException {
        return Files.isRegularFile(pathOf(sha));
    }

    /** Lee el objeto completo y comprueba que su hash coincida con el nombre. */
    public byte[] get(String sha) throws StorageException {
        Path p = pathOf(sha);
        byte[] data;
        try {
            data = Files.readAllBytes(p);
        } catch (NoSuchFileException e) {
            throw new StorageException(StorageException.Kind.INVALID, "no existe la evidencia " + sha);
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo leer " + sha + ": " + e, e);
        }
        String actual = HexFormat.of().formatHex(sha256().digest(data));
        if (!actual.equals(sha)) {
            throw new StorageException(StorageException.Kind.CORRUPTED, "la evidencia " + sha + " está dañada (hash " + actual + ")");
        }
        return data;
    }

    public void verify(String sha) throws StorageException {
        get(sha);
    }

    /** Lista los objetos publicados (los temporales no cuentan). */
    public List<String> list() throws StorageException {
        List<String> out = new ArrayList<>();
        try (DirectoryStream<Path> dirs = Files.newDirectoryStream(root, p -> p.getFileName().toString().matches("[0-9a-f]{2}"))) {
            for (Path d : dirs) {
                try (DirectoryStream<Path> files = Files.newDirectoryStream(d)) {
                    for (Path f : files) {
                        if (isValidId(f.getFileName().toString())) {
                            out.add(f.getFileName().toString());
                        }
                    }
                }
            }
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo listar " + root + ": " + e, e);
        }
        out.sort(null);
        return out;
    }

    @Override
    public long size(String sha) throws StorageException {
        try {
            return Files.size(pathOf(sha));
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.INVALID, "no existe la evidencia " + sha);
        }
    }

    @Override
    public int readChunk(String sha, long offset, byte[] dst, int off, int len) throws StorageException {
        try (FileChannel ch = FileChannel.open(pathOf(sha), StandardOpenOption.READ)) {
            if (offset < 0 || offset > ch.size()) {
                throw new StorageException(StorageException.Kind.INVALID, "offset fuera del objeto");
            }
            int n = ch.read(ByteBuffer.wrap(dst, off, len), offset);
            return Math.max(n, 0);
        } catch (IOException e) {
            throw new StorageException(StorageException.Kind.IO, "no se pudo leer " + sha + ": " + e, e);
        }
    }

    /** Copia un objeto verificado a un flujo (útil para exportar evidencias de prueba). */
    public void copyTo(String sha, OutputStream out) throws StorageException, IOException {
        out.write(get(sha));
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
