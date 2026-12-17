package sentinel.protocol.v2;

/**
 * Códigos de error del protocolo v0.2 (borrador). Los nombres viajan tal cual en el
 * campo {@code code} de un mensaje ERROR. El orden de validación que decide QUÉ código
 * se reporta cuando un mensaje tiene varios defectos está fijado en
 * common/PROTOCOL-V02-DRAFT.md §6 para que Java, Python y Go coincidan.
 */
public enum ErrorCode {
    /** Sintaxis inválida: tokens vacíos, clave o valor mal formados, '%' incompleto, UTF-8 inválido. */
    MALFORMED,
    /** Sintaxis válida pero no canónica: hex en minúscula, carácter no reservado codificado, orden de campos. */
    NON_CANONICAL,
    /** El prefijo es SENTINEL/&lt;n&gt;.&lt;m&gt; pero no 0.2. */
    UNSUPPORTED_VERSION,
    /** Una clave aparece más de una vez. */
    DUPLICATE_FIELD,
    /** El valor de {@code type} no es un tipo conocido. */
    UNKNOWN_TYPE,
    /** Campo no definido para ese tipo (y sin prefijo de extensión {@code x_}). */
    UNKNOWN_FIELD,
    /** Falta un campo obligatorio. */
    MISSING_FIELD,
    /** Un campo tiene un valor fuera de su formato o rango. */
    INVALID_FIELD,
    /** Se recibió como petición un tipo que solo puede ser respuesta (p. ej. PONG). */
    UNEXPECTED_TYPE,
    /** La operación está definida en el contrato pero aún no implementada (sin consenso ni almacenamiento). */
    NOT_IMPLEMENTED,
    /** El mensaje codificado superaría 65 536 bytes. */
    TOO_LARGE,
    /** Error interno del nodo al procesar una petición válida. */
    INTERNAL;

    public static ErrorCode parse(String s) {
        for (ErrorCode c : values()) {
            if (c.name().equals(s)) {
                return c;
            }
        }
        return null;
    }
}
