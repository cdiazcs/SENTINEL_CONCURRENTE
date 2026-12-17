package sentinel.transport;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

import sentinel.config.NodeConfig;
import sentinel.protocol.MessageHandler;
import sentinel.util.Log;

/**
 * Servidor TCP concurrente: un hilo aceptador + un pool acotado de hilos trabajadores.
 *
 * <pre>
 *  accept() ──► ¿hay permiso? (ConnectionLimiter) ──no──► cerrar socket (rechazo)
 *                     │ sí
 *                     ▼
 *              pool.execute(handler) ──cola llena──► cerrar socket (rechazo)
 *                     │
 *                     ▼
 *         hilo trabajador: bucle leer trama → manejar → responder
 * </pre>
 *
 * <p><b>Recursos acotados</b>: hilos = {@code workerThreads}; cola de espera =
 * {@code queueCapacity} (ArrayBlockingQueue, nunca ilimitada); conexiones
 * simultáneas (activas + en cola) = {@code maxConnections}.
 *
 * <p><b>Sincronización</b>:
 * <ul>
 *   <li>{@code start()} y {@code close()} se serializan con un lock de <i>ciclo de vida</i>.
 *       Ni el aceptador ni los trabajadores lo toman nunca, así que no bloquea E/S de red
 *       ni puede provocar interbloqueos con ellos.</li>
 *   <li>El estado es {@code volatile}: se escribe solo con el lock y se lee sin él.</li>
 *   <li>Conexiones: conjunto concurrente; permisos: semáforo; métricas: atómicos.</li>
 * </ul>
 *
 * <p><b>Contabilidad</b> (en reposo): {@code accepted = rejectedByLimit + discarded + completed + open}.
 * {@code discarded} cuenta las conexiones registradas que se cerraron sin ser atendidas
 * (rechazo por cola, cierre del servidor mientras esperaban, fallo al configurar el socket);
 * {@code rejectedByQueue} es un subconjunto de {@code discarded}.
 */
public final class TcpServer implements AutoCloseable {
    /** Instantánea de métricas (cada campo es exacto; el conjunto no es atómico mientras hay tráfico). */
    public record Stats(long accepted, int open, long rejectedByLimit, long rejectedByQueue,
                        long discarded, long completed, int queued, int busyWorkers) {
        /** Invariante de contabilidad; solo es exacta cuando no hay conexiones en tránsito. */
        public boolean balanced() {
            return accepted == rejectedByLimit + discarded + completed + open;
        }
    }

    private enum State { NEW, RUNNING, STOPPING, STOPPED }

    /** Espera máxima para entregar una conexión a un hilo que se está liberando justo en ese instante. */
    private static final long HANDOFF_TIMEOUT_MS = 100;
    /** Espera adicional y acotada para confirmar la terminación tras forzar el cierre (nunca infinita). */
    private static final long FORCE_WAIT_MS = 1_000;

    private final NodeConfig config;
    private final MessageHandler handler;
    private final Log log;
    private final ConnectionLimiter limiter;
    private final ThreadPoolExecutor workers;
    private final Set<ConnectionHandler> connections = ConcurrentHashMap.newKeySet();
    private final ReentrantLock lifecycle = new ReentrantLock();
    private final CountDownLatch stopped = new CountDownLatch(1);

    private final AtomicLong nextConnectionId = new AtomicLong();
    private final AtomicLong accepted = new AtomicLong();
    private final AtomicLong rejectedByQueue = new AtomicLong();
    private final AtomicLong discarded = new AtomicLong();
    private final AtomicLong completed = new AtomicLong();

    private volatile State state = State.NEW;
    private volatile ServerSocket serverSocket;
    private volatile Thread acceptor;

    public TcpServer(NodeConfig config, MessageHandler handler) {
        this.config = config;
        this.handler = handler;
        this.log = Log.get("server/" + config.nodeId());
        this.limiter = new ConnectionLimiter(config.maxConnections());
        BlockingQueue<Runnable> queue = config.queueCapacity() == 0
                ? new SynchronousQueue<>()                         // sin cola: entrega directa a un hilo libre
                : new ArrayBlockingQueue<>(config.queueCapacity()); // cola ACOTADA
        this.workers = new ThreadPoolExecutor(
                config.workerThreads(), config.workerThreads(), 0L, TimeUnit.MILLISECONDS,
                queue, namedThreads("sentinel-" + config.nodeId() + "-worker"), new HandoffOrReject());
    }

    // ------------------------------------------------------------------ ciclo de vida

    /**
     * Abre el puerto y lanza el hilo aceptador. El bind es síncrono: si el puerto
     * está ocupado, la excepción llega al llamador y no queda ningún recurso abierto.
     * Un servidor solo puede iniciarse una vez; tras {@code close()} no puede reiniciarse.
     */
    public void start() throws IOException {
        lifecycle.lock();
        try {
            if (state != State.NEW) {
                throw new IllegalStateException("El servidor no puede iniciarse en estado " + state);
            }
            ServerSocket ss = new ServerSocket();
            try {
                ss.bind(new InetSocketAddress(config.host(), config.port()), config.backlog());
                Thread t = new Thread(() -> acceptLoop(ss), "sentinel-" + config.nodeId() + "-acceptor");
                serverSocket = ss;
                acceptor = t;
                state = State.RUNNING; // antes de t.start(): el aceptador debe ver RUNNING
                t.start();             // Thread.start() publica serverSocket/state al nuevo hilo (happens-before)
            } catch (IOException | RuntimeException | Error e) {
                closeQuietly(ss);
                state = State.STOPPED;
                workers.shutdownNow();
                stopped.countDown();
                throw e;
            }
        } finally {
            lifecycle.unlock();
        }
        log.info("escuchando en " + config.host() + ":" + port() + " (workers=" + config.workerThreads()
                + ", cola=" + config.queueCapacity() + ", maxConexiones=" + config.maxConnections()
                + ", readTimeout=" + config.readTimeoutMs() + " ms)");
    }

    /** Puerto real de escucha (útil cuando se configuró el puerto 0). */
    public int port() {
        ServerSocket ss = serverSocket;
        if (ss == null) {
            throw new IllegalStateException("El servidor no está escuchando");
        }
        return ss.getLocalPort();
    }

    public boolean isRunning() {
        return state == State.RUNNING;
    }

    /**
     * Cierre ordenado, idempotente y seguro desde cualquier hilo (incluido un shutdown hook).
     * Llamadas concurrentes se serializan: la segunda espera a que termine la primera.
     * <ol>
     *   <li>deja de aceptar: cierra el ServerSocket, lo que desbloquea {@code accept()};</li>
     *   <li>espera (acotado) al hilo aceptador: ya no se registran conexiones nuevas;</li>
     *   <li>impide nuevas tareas en el pool ({@code shutdown});</li>
     *   <li>cierra todas las conexiones (activas y en cola), lo que desbloquea los {@code read()};</li>
     *   <li>espera a los hilos hasta {@code shutdownTimeoutMs}; si no terminan, {@code shutdownNow}
     *       y una espera final acotada;</li>
     *   <li>solo si se verifica que no queda ningún hilo ni socket, pasa a STOPPED. Si no,
     *       queda en STOPPING, lo informa y un nuevo {@code close()} reintenta.</li>
     * </ol>
     */
    @Override
    public void close() {
        lifecycle.lock();
        try {
            switch (state) {
                case NEW -> {
                    state = State.STOPPED;
                    workers.shutdownNow();
                    stopped.countDown();
                    return;
                }
                case STOPPED -> {
                    return;
                }
                case RUNNING -> {
                    state = State.STOPPING; // dispatch() lo ve y no entrega más conexiones al pool
                    log.info("cerrando servidor...");
                    closeQuietly(serverSocket);
                }
                case STOPPING -> log.info("reintentando un cierre incompleto...");
            }
            terminate();
        } finally {
            lifecycle.unlock();
        }
    }

    /** Requiere el lock de ciclo de vida. */
    private void terminate() {
        boolean interrupted = Thread.interrupted(); // se completa el cierre aunque el llamador esté interrumpido
        long grace = config.shutdownTimeoutMs();

        Thread t = acceptor;
        if (t != null && t != Thread.currentThread()) {
            interrupted |= joinQuietly(t, Math.max(grace, FORCE_WAIT_MS)); // nunca join(0) = espera infinita
        }
        workers.shutdown();
        // 1º las encoladas: si se cerraran primero las activas, sus hilos quedarían libres y
        //    shutdown() todavía les permitiría tomar (y atender) una conexión de la cola.
        for (ConnectionHandler c : connections) {
            c.closeIfQueued();
        }
        // 2º las activas: cerrar el socket desbloquea el read() del hilo trabajador.
        for (ConnectionHandler c : connections) {
            c.close();
        }
        boolean done = false;
        if (grace > 0) {
            try {
                done = workers.awaitTermination(grace, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (!done) {
            if (grace > 0) {
                log.warn("hilos sin terminar tras " + grace + " ms; forzando shutdownNow");
            }
            List<Runnable> neverStarted = workers.shutdownNow(); // interrumpe hilos y vacía la cola
            for (Runnable r : neverStarted) {
                if (r instanceof ConnectionHandler c) {
                    c.close();
                }
            }
            try {
                workers.awaitTermination(FORCE_WAIT_MS, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }

        if (isTerminated()) {
            state = State.STOPPED;
            stopped.countDown();
            log.info("servidor detenido " + stats());
        } else {
            Thread a = acceptor;
            log.warn("cierre INCOMPLETO: aceptadorVivo=" + (a != null && a.isAlive())
                    + ", hilosActivos=" + workers.getActiveCount() + ", conexiones=" + connections.size()
                    + ". El estado sigue en STOPPING; llame a close() de nuevo.");
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * {@code true} solo si no queda ningún recurso: ServerSocket cerrado, aceptador
     * terminado, todos los hilos del pool terminados y ninguna conexión registrada.
     */
    public boolean isTerminated() {
        ServerSocket ss = serverSocket;
        Thread a = acceptor;
        return (ss == null || ss.isClosed())
                && (a == null || !a.isAlive())
                && workers.isTerminated()
                && connections.isEmpty();
    }

    /** Bloquea hasta que el servidor esté completamente detenido ({@link #isTerminated()}). */
    public void awaitStopped() throws InterruptedException {
        stopped.await();
    }

    public boolean awaitStopped(long timeout, TimeUnit unit) throws InterruptedException {
        return stopped.await(timeout, unit);
    }

    /** {@code true} cuando todos los hilos del pool terminaron. */
    public boolean workersTerminated() {
        return workers.isTerminated();
    }

    public Stats stats() {
        return new Stats(accepted.get(), connections.size(), limiter.rejectedCount(), rejectedByQueue.get(),
                discarded.get(), completed.get(), workers.getQueue().size(), workers.getActiveCount());
    }

    // ------------------------------------------------------------------ aceptación

    private void acceptLoop(ServerSocket ss) {
        while (state == State.RUNNING) {
            Socket socket;
            try {
                socket = ss.accept();
            } catch (IOException e) {
                if (state != State.RUNNING) {
                    break; // cierre normal: close() cerró el ServerSocket
                }
                log.warn("error en accept(): " + e.getMessage());
                pause(50); // evita un bucle caliente si el SO no tiene descriptores libres
                continue;
            }
            dispatch(socket);
        }
    }

    private void dispatch(Socket socket) {
        accepted.incrementAndGet();
        long id = nextConnectionId.incrementAndGet();
        String remote = String.valueOf(socket.getRemoteSocketAddress());

        if (!limiter.tryAcquire()) { // cuenta rejectedByLimit
            log.warn("rechazo #" + id + " de " + remote + ": límite de " + config.maxConnections() + " conexiones");
            closeQuietly(socket);
            return;
        }
        try {
            socket.setSoTimeout(config.readTimeoutMs()); // timeout de LECTURA (no de escritura)
            socket.setTcpNoDelay(true);                   // peticiones pequeñas: sin esperar a Nagle
            socket.setKeepAlive(true);
        } catch (IOException e) {
            limiter.release();
            discarded.incrementAndGet();
            closeQuietly(socket);
            return;
        }

        ConnectionHandler task = new ConnectionHandler(id, socket, handler, this::onConnectionClosed);
        connections.add(task);
        if (state != State.RUNNING) {
            // close() empezó en paralelo: no entregar al pool. Si close() ya recorrió el registro,
            // esta comprobación (posterior al add) lo detecta; si no, close() la cerrará.
            task.close();
            return;
        }
        try {
            workers.execute(task);
            log.debug("conexión #" + id + " aceptada de " + remote);
        } catch (RejectedExecutionException e) {
            if (state == State.RUNNING) {
                rejectedByQueue.incrementAndGet();
                log.warn("rechazo #" + id + " de " + remote + ": pool y cola saturados");
            }
            task.close(); // cierra el socket, lo quita del registro y devuelve el permiso
        }
    }

    /** Invocado exactamente una vez por conexión registrada (garantizado por ConnectionHandler.close()). */
    private void onConnectionClosed(ConnectionHandler c, boolean served) {
        connections.remove(c);
        limiter.release();
        if (served) {
            completed.incrementAndGet();
        } else {
            discarded.incrementAndGet();
        }
    }

    /**
     * Si todos los hilos están ocupados y la cola llena, se intenta una entrega con
     * espera corta: cubre la carrera en la que un hilo ya liberó su conexión pero
     * aún no volvió a tomar trabajo de la cola. Durante el cierre ({@code isShutdown})
     * se rechaza de inmediato, sin esperar.
     */
    private static final class HandoffOrReject implements RejectedExecutionHandler {
        @Override
        public void rejectedExecution(Runnable task, ThreadPoolExecutor pool) {
            if (!pool.isShutdown()) {
                try {
                    if (pool.getQueue().offer(task, HANDOFF_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                        return;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            throw new RejectedExecutionException(pool.isShutdown() ? "servidor cerrándose" : "pool y cola saturados");
        }
    }

    // ------------------------------------------------------------------ utilidades

    private static ThreadFactory namedThreads(String prefix) {
        AtomicInteger n = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, prefix + "-" + n.incrementAndGet());
            t.setDaemon(false);
            return t;
        };
    }

    /** @return {@code true} si el hilo actual fue interrumpido durante la espera. */
    private static boolean joinQuietly(Thread t, long millis) {
        try {
            t.join(millis);
            return false;
        } catch (InterruptedException e) {
            return true;
        }
    }

    private static void pause(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static void closeQuietly(AutoCloseable c) {
        if (c == null) {
            return;
        }
        try {
            c.close();
        } catch (Exception ignored) {
            // cierre de mejor esfuerzo
        }
    }
}
