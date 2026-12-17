package sentinel.transport;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

import sentinel.protocol.CommandHandler;

/**
 * Cliente TCP nativo para el protocolo v0.1. Funciona igual contra los nodos
 * Python, Java y Go porque solo depende del contrato de tramas.
 *
 * <h2>Concurrencia</h2>
 * El protocolo v0.1 no tiene identificadores de petición: la única forma de
 * asociar una respuesta con su petición es el <b>orden</b> en el socket. Por eso
 * cada instancia permite una sola petición en curso: un {@link ReentrantLock}
 * cubre el par "escribir petición → leer respuesta". Sin ese bloqueo, dos hilos
 * podrían intercalar bytes de sus tramas o leer la respuesta del otro.
 * El bloqueo es <i>por conexión</i>, no global: clientes hacia nodos distintos
 * no se bloquean entre sí. Para paralelismo hacia un mismo nodo, usar varias instancias.
 *
 * <h2>Fallos y reconexión</h2>
 * La conexión se abre de forma perezosa y se reutiliza. Ante cualquier error de E/S
 * se descarta (se cierra) el socket: así nunca se lee una respuesta atrasada de una
 * petición anterior. La siguiente llamada abre un socket nuevo.
 *
 * <h2>Reintentos</h2>
 * Solo {@link #ping()} y {@link #echo(String)} reintentan, porque son idempotentes.
 * {@link #request(String)} hace <b>un único intento</b>: una operación futura no
 * idempotente (p. ej. registrar un evento) podría haberse ejecutado aunque la
 * respuesta se perdiera, y repetirla a ciegas la duplicaría.
 *
 * <h2>Timeouts</h2>
 * {@code connectTimeoutMs} limita el handshake TCP (no la resolución DNS, que ocurre
 * antes; en el laboratorio se usan IPs). {@code readTimeoutMs} se aplica con
 * {@link Socket#setSoTimeout(int)}: limita <b>cada</b> {@code read()} por separado, no la
 * respuesta completa. Un par que envíe 1 byte justo antes de cada vencimiento podría
 * alargar una respuesta; el peor caso de {@code ping()} es aproximadamente
 * {@code maxAttempts × (connectTimeout + readTimeout) + backoff} cuando el servidor no
 * envía nada. {@code setSoTimeout} limita <b>solo las lecturas</b>. No hay
 * timeout de escritura: Java no lo ofrece en sockets bloqueantes y este cliente no lo
 * implementa. Una escritura solo se bloquearía si el búfer de envío se llenara porque
 * el otro extremo dejó de leer; con una petición en curso de máx. 64 KiB no ocurre en
 * la práctica, pero no está garantizado.
 */
public final class TcpClient implements AutoCloseable {

    /** @param maxAttempts intentos totales para operaciones idempotentes (1 = sin reintentos) */
    public record Options(int connectTimeoutMs, int readTimeoutMs, int maxAttempts, long retryBackoffMs) {
        public Options {
            if (connectTimeoutMs < 0 || readTimeoutMs < 0 || maxAttempts < 1 || retryBackoffMs < 0) {
                throw new IllegalArgumentException("Opciones de cliente inválidas");
            }
        }

        public static Options defaults() {
            return new Options(3_000, 10_000, 3, 100);
        }
    }

    private final String host;
    private final int port;
    private final String endpoint;
    private final Options options;
    private final ReentrantLock lock = new ReentrantLock();
    private final AtomicLong connectionsOpened = new AtomicLong();

    // Protegidos por 'lock' (salvo 'socket', que además es volatile para que close() lo vea).
    private volatile Socket socket;
    private InputStream in;
    private OutputStream out;

    private volatile boolean closed;

    public TcpClient(String host, int port) {
        this(host, port, Options.defaults());
    }

    public TcpClient(String host, int port, Options options) {
        this.host = host;
        this.port = port;
        this.endpoint = host + ":" + port;
        this.options = options;
    }

    /** Crea un cliente a partir de "host:puerto". */
    public static TcpClient forTarget(String target, Options options) {
        int idx = target.lastIndexOf(':');
        if (idx <= 0 || idx == target.length() - 1) {
            throw new IllegalArgumentException("Destino inválido (se espera host:puerto): " + target);
        }
        int p;
        try {
            p = Integer.parseInt(target.substring(idx + 1));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Puerto inválido en " + target);
        }
        if (p < 1 || p > 65535) {
            throw new IllegalArgumentException("Puerto fuera de rango en " + target);
        }
        return new TcpClient(target.substring(0, idx), p, options);
    }

    public String endpoint() {
        return endpoint;
    }

    /** Número de sockets abiertos a lo largo de la vida del cliente (1 = la conexión se reutilizó siempre). */
    public long connectionsOpened() {
        return connectionsOpened.get();
    }

    // ------------------------------------------------------------------ API pública

    /**
     * Valida (y opcionalmente interpreta) una respuesta <b>dentro</b> de la sección crítica
     * de la petición. Si lanza {@link RejectedReply}, el socket se descarta antes de liberar
     * el lock y el llamador recibe {@code UNEXPECTED_RESPONSE}.
     */
    @FunctionalInterface
    public interface ReplyValidator<T> {
        T validate(String reply) throws RejectedReply;
    }

    /** Respuesta bien enmarcada pero incoherente con la petición (tipo, correlación...). */
    public static final class RejectedReply extends Exception {
        private static final long serialVersionUID = 1L;

        public RejectedReply(String reason) {
            super(reason);
        }
    }

    /** PING idempotente, con reintentos limitados. Devuelve "PONG" o lanza excepción. */
    public String ping() throws TransportException {
        return exchangeIdempotent(CommandHandler.PING, expect(CommandHandler.PONG));
    }

    /** ECHO idempotente, con reintentos limitados. Verifica que la respuesta sea idéntica. */
    public String echo(String text) throws TransportException {
        String message = CommandHandler.ECHO_PREFIX + text;
        return exchangeIdempotent(message, expect(message));
    }

    /**
     * Envía una petición arbitraria y devuelve la respuesta. <b>Un solo intento, sin
     * reintentos</b>: seguro para operaciones no idempotentes. Si falla, la próxima
     * llamada usará una conexión nueva.
     */
    public String request(String message) throws TransportException {
        return exchange(message, reply -> reply);
    }

    /**
     * Un único intento: escribir, leer y validar en la misma sección crítica. Para
     * operaciones que <b>no</b> deben repetirse automáticamente (escrituras).
     */
    public <T> T exchange(String message, ReplyValidator<T> validator) throws TransportException {
        return attempt(message, validator);
    }

    /**
     * Como {@link #exchange} pero con hasta {@code maxAttempts} intentos ante errores
     * reintentables. Solo para operaciones idempotentes: el MISMO mensaje (incluido su
     * identificador de petición, si lo tiene) se reenvía en cada intento.
     */
    public <T> T exchangeIdempotent(String message, ReplyValidator<T> validator) throws TransportException {
        return withRetries(message, validator);
    }

    /**
     * Cierra el cliente. Puede llamarse desde otro hilo y no toma el lock: cerrar el
     * socket desbloquea un {@code connect()}, {@code write()} o {@code read()} en curso,
     * que terminará con {@code CLIENT_CLOSED}.
     */
    @Override
    public void close() {
        closed = true;
        Socket s = socket;
        if (s != null) {
            TcpServer.closeQuietly(s);
        }
    }

    // ------------------------------------------------------------------ internos

    private static ReplyValidator<String> expect(String expected) {
        return reply -> {
            if (!expected.equals(reply)) {
                throw new RejectedReply("respuesta inesperada: " + abbreviate(reply));
            }
            return reply;
        };
    }

    private <T> T withRetries(String message, ReplyValidator<T> validator) throws TransportException {
        TransportException last = null;
        for (int attemptNo = 1; attemptNo <= options.maxAttempts(); attemptNo++) {
            try {
                return attempt(message, validator);
            } catch (TransportException e) {
                last = e.withAttempts(attemptNo);
                if (!e.retryable() || attemptNo == options.maxAttempts()) {
                    throw last;
                }
                sleepBackoff(attemptNo); // sin mantener el bloqueo: otros hilos pueden usar el cliente
            }
        }
        throw last; // inalcanzable: el bucle siempre retorna o lanza
    }

    /**
     * Un intento: (conectar si hace falta) → escribir trama → leer trama → validar.
     *
     * <p>Toda la secuencia, incluida la validación de la respuesta y el descarte de un
     * socket incoherente, ocurre en <b>una sola sección crítica</b>. Si la validación se
     * hiciera después de liberar el lock, otro hilo podría usar un socket desincronizado
     * (p. ej. con una trama sobrante) y leer como suya una respuesta ajena.
     */
    private <T> T attempt(String message, ReplyValidator<T> validator) throws TransportException {
        byte[] frame;
        try {
            frame = FrameCodec.encode(FrameCodec.encodeUtf8(message)); // se valida ANTES de tocar la red
        } catch (FrameException e) {
            throw new TransportException(TransportException.Kind.PROTOCOL, endpoint,
                    "petición inválida: " + e.getMessage(), e);
        }
        lock.lock();
        try {
            if (closed) {
                throw new TransportException(TransportException.Kind.CLIENT_CLOSED, endpoint, "cliente cerrado", null);
            }
            ensureConnected();
            String reply;
            try {
                out.write(frame);
                out.flush();
                reply = FrameCodec.readMessage(in);
                if (reply == null) {
                    throw new EOFException("el servidor cerró la conexión sin responder");
                }
            } catch (IOException e) {
                discardConnection(); // nunca reutilizar un socket en estado incierto
                throw classifyIo(e);
            }
            try {
                return validator.validate(reply);
            } catch (RejectedReply r) {
                discardConnection(); // incoherente: se descarta ANTES de liberar el lock
                throw new TransportException(TransportException.Kind.UNEXPECTED_RESPONSE, endpoint, r.getMessage(), null);
            } catch (RuntimeException ex) {
                discardConnection(); // un validador defectuoso tampoco deja el socket en uso
                throw ex;
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Requiere 'lock'. El socket se publica en el campo volatile ANTES de {@code connect()}:
     * así {@link #close()} puede cerrarlo y abortar un handshake en curso en lugar de
     * esperar hasta {@code connectTimeoutMs}. La relectura de {@code closed} después de
     * publicar cubre el caso en que close() se ejecutó justo antes (patrón escritura-volatile
     * / lectura-volatile cruzado: al menos uno de los dos hilos ve la escritura del otro).
     */
    private void ensureConnected() throws TransportException {
        if (socket != null) {
            return;
        }
        Socket s = new Socket();
        socket = s;
        if (closed) {
            discardConnection();
            throw new TransportException(TransportException.Kind.CLIENT_CLOSED, endpoint, "cliente cerrado", null);
        }
        try {
            s.connect(new InetSocketAddress(host, port), options.connectTimeoutMs());
            s.setSoTimeout(options.readTimeoutMs()); // SOLO lectura
            s.setTcpNoDelay(true);
            s.setKeepAlive(true);
            in = new BufferedInputStream(s.getInputStream());
            out = new BufferedOutputStream(s.getOutputStream());
        } catch (IOException e) {
            discardConnection();
            throw classifyConnect(e);
        }
        connectionsOpened.incrementAndGet();
    }

    /** Requiere 'lock'. */
    private void discardConnection() {
        Socket s = socket;
        socket = null;
        in = null;
        out = null;
        TcpServer.closeQuietly(s);
    }

    private TransportException classifyConnect(IOException e) {
        TransportException.Kind kind;
        if (closed) {
            kind = TransportException.Kind.CLIENT_CLOSED;
        } else if (e instanceof SocketTimeoutException) {
            kind = TransportException.Kind.CONNECT_TIMEOUT;
        } else if (e instanceof ConnectException) {
            kind = TransportException.Kind.CONNECT_REFUSED;
        } else {
            kind = TransportException.Kind.CONNECT_FAILED;
        }
        return new TransportException(kind, endpoint, String.valueOf(e.getMessage()), e);
    }

    private TransportException classifyIo(IOException e) {
        TransportException.Kind kind;
        if (closed) {
            kind = TransportException.Kind.CLIENT_CLOSED;
        } else if (e instanceof SocketTimeoutException) {
            kind = TransportException.Kind.READ_TIMEOUT;
        } else if (e instanceof FrameException) {
            kind = TransportException.Kind.PROTOCOL;
        } else if (e instanceof EOFException || e instanceof java.net.SocketException) {
            kind = TransportException.Kind.CONNECTION_CLOSED; // FIN, RST o "broken pipe"
        } else {
            kind = TransportException.Kind.IO;
        }
        return new TransportException(kind, endpoint, String.valueOf(e.getMessage()), e);
    }

    private void sleepBackoff(int attemptNo) throws TransportException {
        try {
            Thread.sleep(options.retryBackoffMs() * attemptNo); // espera lineal: 1x, 2x, 3x...
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new TransportException(TransportException.Kind.IO, endpoint, "interrumpido durante el reintento", ie);
        }
    }

    private static String abbreviate(String s) {
        return s.length() > 80 ? s.substring(0, 80) + "..." : s;
    }
}
