package sentinel.protocol;

/**
 * Comandos del protocolo v0.1 (common/PROTOCOL.md), idénticos a los nodos Python y Go:
 *
 * <table>
 *   <tr><th>Petición</th><th>Respuesta</th></tr>
 *   <tr><td>{@code PING}</td><td>{@code PONG}</td></tr>
 *   <tr><td>{@code ECHO <texto>}</td><td>el mismo mensaje</td></tr>
 *   <tr><td>cualquier otro</td><td>{@code ERROR UNKNOWN_COMMAND}</td></tr>
 * </table>
 *
 * <p>Las comparaciones distinguen mayúsculas y no recortan espacios, igual que
 * las otras implementaciones: {@code "ping"}, {@code "PING "} y {@code "ECHO"}
 * (sin espacio) son comandos desconocidos.
 *
 * <p>Sin estado, por lo tanto thread-safe.
 */
public final class CommandHandler implements MessageHandler {
    public static final String PING = "PING";
    public static final String PONG = "PONG";
    public static final String ECHO_PREFIX = "ECHO ";
    public static final String UNKNOWN_COMMAND = "ERROR UNKNOWN_COMMAND";

    @Override
    public String handle(String request) {
        if (PING.equals(request)) {
            return PONG;
        }
        if (request.startsWith(ECHO_PREFIX)) {
            return request;
        }
        return UNKNOWN_COMMAND;
    }
}
