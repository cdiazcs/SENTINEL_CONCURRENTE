package sentinel.transport;

import java.io.IOException;

/**
 * Violación del contrato de tramas de common/PROTOCOL.md v0.1:
 * longitud fuera de [1, 65536] o cuerpo que no es UTF-8 válido.
 *
 * <p>Es una {@link IOException} porque, según el contrato, la única reacción
 * correcta es cerrar la conexión: no existe mensaje de error a nivel de trama.
 */
public class FrameException extends IOException {
    public FrameException(String message) {
        super(message);
    }
}
