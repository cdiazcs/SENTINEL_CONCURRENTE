package sentinel.protocol;

import sentinel.protocol.v2.ApplicationHandler;
import sentinel.protocol.v2.ProtocolCodec;

/**
 * Enruta cada cuerpo recibido a la versión de protocolo correspondiente:
 *
 * <ul>
 *   <li>Empieza por {@code "SENTINEL/"} → v0.2 ({@link ApplicationHandler}).</li>
 *   <li>Cualquier otro cuerpo → v0.1 ({@link CommandHandler}), sin cambios:
 *       PING, ECHO y ERROR UNKNOWN_COMMAND siguen funcionando igual.</li>
 * </ul>
 *
 * <p>La regla es inequívoca porque ningún comando v0.1 válido empieza por
 * {@code "SENTINEL/"}: ese cuerpo ya era un comando desconocido en v0.1. Ambas
 * versiones pueden alternarse en la MISMA conexión, petición a petición.
 * Thread-safe si lo son los manejadores (ambos lo son).
 */
public final class ProtocolRouter implements MessageHandler {
    private final MessageHandler v1;
    private final ApplicationHandler v2;

    public ProtocolRouter(MessageHandler v1, ApplicationHandler v2) {
        this.v1 = v1;
        this.v2 = v2;
    }

    @Override
    public String handle(String request) {
        if (ProtocolCodec.isV2(request)) {
            return v2.handle(request);
        }
        v2.countV1();
        return v1.handle(request);
    }
}
