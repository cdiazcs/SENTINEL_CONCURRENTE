package sentinel.storage;

/** Error del almacenamiento durable. El tipo indica si es seguro continuar o hay que revisar a mano. */
public final class StorageException extends Exception {
    private static final long serialVersionUID = 1L;

    /** Clasificación del fallo. */
    public enum Kind {
        // Otro proceso (u otra instancia) ya usa el mismo directorio.
        LOCKED,
        // Datos dañados en una zona que no se puede descartar sin perder información confirmada.
        CORRUPTED_COMMITTED,
        // Archivo dañado (metadatos, evidencia o registro) que se conserva intacto para revisión.
        CORRUPTED,
        // Faltan metadatos pero el WAL tiene datos: no se puede saber qué estaba confirmado.
        MISSING_METADATA,
        // El directorio pertenece a otro nodo.
        NODE_MISMATCH,
        // Se intentó borrar o reducir algo ya confirmado.
        COMMITTED_VIOLATION,
        // Argumentos inválidos (índices, tamaños, identificadores).
        INVALID,
        // El sistema de archivos no permite renombrar de forma atómica.
        ATOMIC_MOVE_UNSUPPORTED,
        // El almacenamiento ya está cerrado.
        CLOSED,
        // Error de entrada/salida del sistema operativo.
        IO,
        // Un fallo anterior de force, truncate o metadatos dejó el almacenamiento no operativo hasta recuperarlo.
        FAILED
    }

    private final Kind kind;

    public StorageException(Kind kind, String message) {
        super(kind + ": " + message);
        this.kind = kind;
    }

    public StorageException(Kind kind, String message, Throwable cause) {
        super(kind + ": " + message, cause);
        this.kind = kind;
    }

    public Kind kind() {
        return kind;
    }
}
