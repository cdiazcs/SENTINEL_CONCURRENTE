package sentinel.protocol;

/**
 * Procesa el cuerpo de una petición y devuelve el cuerpo de la respuesta.
 *
 * <p>Separa el transporte (bytes, sockets, hilos) de la lógica de aplicación.
 * En fases posteriores, Raft y Multi-Paxos aportarán su propio manejador sin
 * modificar el servidor TCP.
 *
 * <p><b>Contrato de concurrencia:</b> el servidor invoca {@code handle} desde
 * varios hilos a la vez (uno por conexión). Las implementaciones deben ser
 * thread-safe.
 */
@FunctionalInterface
public interface MessageHandler {
    String handle(String request);
}
