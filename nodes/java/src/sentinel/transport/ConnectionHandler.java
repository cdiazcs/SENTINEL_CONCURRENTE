package sentinel.transport;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import sentinel.protocol.MessageHandler;
import sentinel.util.Log;

/**
 * Atiende <b>una</b> conexión TCP en un hilo del pool: lee tramas, delega cada
 * petición al {@link MessageHandler} y escribe la respuesta, en orden, hasta que
 * la conexión termina.
 *
 * <h2>Fases (máquina de estados atómica)</h2>
 * <pre>
 *   QUEUED ──run()──► RUNNING ──close()──► CLOSED
 *      └────────────close()──────────────────┘
 * </pre>
 * <ul>
 *   <li>{@code run()} solo avanza si logra el CAS QUEUED→RUNNING: una conexión
 *       cerrada mientras esperaba en la cola nunca toca el socket.</li>
 *   <li>{@code close()} hace {@code getAndSet(CLOSED)}: solo el primer llamador
 *       (el propio hilo o el hilo que apaga el servidor) ejecuta la limpieza, así
 *       que el permiso del semáforo se devuelve <b>exactamente una vez</b>.</li>
 *   <li>La fase anterior indica al servidor si la conexión llegó a ser atendida
 *       ({@code served}), para una contabilidad exacta.</li>
 * </ul>
 *
 * <p>Solo el hilo del pool lee y escribe en el socket: no hacen falta bloqueos
 * para el flujo de datos. Cualquier error de framing, UTF-8, timeout o E/S cierra
 * la conexión, como exige common/PROTOCOL.md (v0.1 no define respuesta de error de trama).
 */
final class ConnectionHandler implements Runnable {
    /** Notificación única de cierre. {@code served} = la conexión llegó a ejecutarse en un hilo. */
    @FunctionalInterface
    interface CloseListener {
        void closed(ConnectionHandler connection, boolean served);
    }

    private static final Log LOG = Log.get("conn");
    private static final int QUEUED = 0;
    private static final int RUNNING = 1;
    private static final int CLOSED = 2;

    private final long id;
    private final Socket socket;
    private final MessageHandler handler;
    private final CloseListener listener;
    private final AtomicInteger phase = new AtomicInteger(QUEUED);

    ConnectionHandler(long id, Socket socket, MessageHandler handler, CloseListener listener) {
        this.id = id;
        this.socket = socket;
        this.handler = handler;
        this.listener = listener;
    }

    long id() {
        return id;
    }

    @Override
    public void run() {
        if (!phase.compareAndSet(QUEUED, RUNNING)) {
            return; // se cerró mientras esperaba en la cola: nada que atender
        }
        String reason = "cierre del cliente";
        long requests = 0;
        try {
            InputStream in = new BufferedInputStream(socket.getInputStream());
            OutputStream out = new BufferedOutputStream(socket.getOutputStream());
            while (true) {
                byte[] body = FrameCodec.readFrame(in);
                if (body == null) {
                    break; // el cliente cerró limpiamente entre tramas
                }
                String request = FrameCodec.decodeUtf8(body);
                String reply = handler.handle(request);
                FrameCodec.writeMessage(out, reply);
                requests++;
            }
        } catch (FrameException e) {
            reason = "trama inválida: " + e.getMessage();
            LOG.warn("conexión #" + id + " cerrada por " + reason);
        } catch (SocketTimeoutException e) {
            reason = "timeout de lectura";
        } catch (EOFException e) {
            reason = "desconexión a mitad de trama";
        } catch (IOException e) {
            reason = phase.get() == CLOSED ? "cerrada por el servidor" : "error de E/S: " + e.getMessage();
        } catch (RuntimeException e) {
            reason = "error del manejador: " + e;
            LOG.error("conexión #" + id + " " + reason);
        } finally {
            close();
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("conexión #" + id + " finalizada (" + reason + ", " + requests + " peticiones)");
        }
    }

    /**
     * Cierra la conexión solo si todavía espera en la cola (CAS QUEUED→CLOSED).
     * Lo usa el cierre del servidor ANTES de cerrar las activas: así, un hilo que se
     * libere durante el cierre no puede empezar a atender una conexión encolada.
     */
    void closeIfQueued() {
        if (phase.compareAndSet(QUEUED, CLOSED)) {
            release(false);
        }
    }

    /** Idempotente y seguro entre hilos: cierra el socket y notifica al servidor una sola vez. */
    void close() {
        int previous = phase.getAndSet(CLOSED);
        if (previous == CLOSED) {
            return;
        }
        release(previous == RUNNING);
    }

    private void release(boolean served) {
        try {
            socket.close(); // desbloquea un read() en curso en el hilo del pool
        } catch (IOException ignored) {
            // el descriptor queda liberado igualmente
        } finally {
            listener.closed(this, served);
        }
    }
}
