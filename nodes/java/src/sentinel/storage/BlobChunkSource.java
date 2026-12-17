package sentinel.storage;

/**
 * Lectura por bloques de una evidencia. Es la base para la futura transferencia entre nodos por TCP:
 * el receptor pide bloques por offset y verifica el SHA-256 completo al final. Aún no se usa por red.
 */
public interface BlobChunkSource {
    /** Tamaño total del objeto en bytes. */
    long size(String sha256) throws StorageException;

    /** Copia hasta len bytes desde offset; devuelve cuántos copió (0 al final del objeto). */
    int readChunk(String sha256, long offset, byte[] dst, int off, int len) throws StorageException;
}
