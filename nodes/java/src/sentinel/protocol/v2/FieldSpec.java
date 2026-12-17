package sentinel.protocol.v2;

/**
 * Definición de un campo adicional de un tipo de mensaje: clave, obligatoriedad y
 * formato del valor (ya decodificado del percent-encoding).
 */
public record FieldSpec(String key, boolean required, Kind kind) {

    /** Formatos de valor. Las reglas exactas están en common/PROTOCOL-V02-DRAFT.md §4. */
    public enum Kind {
        /** Identificador [A-Za-z0-9][A-Za-z0-9._-]{0,63}. */
        ID,
        /** Entero sin signo 0..9223372036854775807. */
        UINT,
        /** Entero 1..9223372036854775807 (posición en el log replicado). */
        INDEX,
        /** Entero 1..100 (tamaño de página). */
        LIMIT,
        /** Entero 0..100 (eventos en una respuesta). */
        COUNT,
        /** Entero 0..600000 (ms). */
        RETRY_AFTER,
        /** Exactamente 64 caracteres hex en minúscula. */
        SHA256,
        /** Evento canónico (sentinel.event.EventCodec). */
        EVENT,
        /** Eventos canónicos separados por LF (0x0A). */
        EVENT_LIST,
        /** Uno de los nombres de ErrorCode. */
        ERROR_CODE,
        /** Texto UTF-8 libre de 1 a 512 bytes. */
        TEXT512,
        /** host:puerto, 3 a 255 bytes ASCII imprimibles, puerto 1..65535. */
        ADDR,
        /** none | raft | multipaxos | pbft | hashgraph. */
        ALGO,
        /** standalone | follower | candidate | leader | replica. */
        ROLE,
        /** Exactamente "0.2". */
        PROTO
    }

    public static FieldSpec required(String key, Kind kind) {
        return new FieldSpec(key, true, kind);
    }

    public static FieldSpec optional(String key, Kind kind) {
        return new FieldSpec(key, false, kind);
    }
}
