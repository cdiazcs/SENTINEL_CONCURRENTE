package sentinel.config;

import java.util.ArrayList;
import java.util.List;

/**
 * Configuración inmutable de un nodo Java. Al ser un {@code record} inmutable,
 * puede compartirse entre hilos sin sincronización.
 *
 * <p>Compatibilidad con la versión v0.1: {@code Node 127.0.0.1 9102} sigue
 * funcionando (host y puerto posicionales). Las opciones nuevas usan {@code --clave valor}.
 *
 * @param nodeId            identificador lógico del nodo (para logs; en fases de consenso, el ID de réplica)
 * @param host              dirección de escucha (127.0.0.1 local, 0.0.0.0 para LAN)
 * @param port              puerto TCP (0 = puerto efímero, útil en pruebas)
 * @param workerThreads     hilos del pool; cada conexión activa ocupa un hilo
 * @param queueCapacity     conexiones aceptadas que pueden esperar un hilo libre (0 = sin cola)
 * @param maxConnections    conexiones simultáneas máximas (activas + en cola)
 * @param readTimeoutMs     timeout de lectura por conexión (SO_TIMEOUT); 0 = infinito
 * @param backlog           cola de conexiones pendientes del sistema operativo (listen backlog)
 * @param shutdownTimeoutMs espera de gracia a que terminen los hilos al cerrar; 0 = forzar de inmediato
 *                          ({@code shutdownNow}). En ambos casos hay una espera final acotada de 1 s
 *                          para confirmar la terminación; nunca se espera indefinidamente.
 * @param logLevel          DEBUG, INFO, WARN, ERROR u OFF
 */
public record NodeConfig(
        String nodeId,
        String host,
        int port,
        int workerThreads,
        int queueCapacity,
        int maxConnections,
        int readTimeoutMs,
        int backlog,
        int shutdownTimeoutMs,
        String logLevel) {

    public static final String DEFAULT_HOST = "127.0.0.1";
    public static final int DEFAULT_PORT = 9102;
    public static final int DEFAULT_WORKERS = 32;
    public static final int DEFAULT_QUEUE = 32;
    public static final int DEFAULT_MAX_CONNECTIONS = 64;
    public static final int DEFAULT_READ_TIMEOUT_MS = 10_000; // common/PROTOCOL.md
    public static final int DEFAULT_BACKLOG = 128;
    public static final int DEFAULT_SHUTDOWN_TIMEOUT_MS = 5_000;

    public NodeConfig {
        require(nodeId != null && !nodeId.isBlank(), "--id no puede estar vacío");
        require(host != null && !host.isBlank(), "--host no puede estar vacío");
        require(port >= 0 && port <= 65535, "--port debe estar entre 0 y 65535");
        require(workerThreads >= 1 && workerThreads <= 4096, "--workers debe estar entre 1 y 4096");
        require(queueCapacity >= 0 && queueCapacity <= 100_000, "--queue debe estar entre 0 y 100000");
        require(maxConnections >= 1 && maxConnections <= 100_000, "--max-connections debe estar entre 1 y 100000");
        require(readTimeoutMs >= 0, "--read-timeout-ms debe ser >= 0");
        require(backlog >= 1, "--backlog debe ser >= 1");
        require(shutdownTimeoutMs >= 0, "--shutdown-timeout-ms debe ser >= 0");
        require(logLevel != null, "--log-level no puede ser nulo");
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Interpreta los argumentos de línea de comandos.
     * Acepta hasta dos argumentos posicionales (host y puerto) por compatibilidad.
     */
    public static NodeConfig parse(String[] args) {
        Builder b = builder();
        List<String> positional = new ArrayList<>();
        boolean idGiven = false;
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (!arg.startsWith("--")) {
                positional.add(arg);
                continue;
            }
            if (i + 1 >= args.length) {
                throw new IllegalArgumentException("Falta el valor de " + arg);
            }
            String value = args[++i];
            switch (arg) {
                case "--id" -> { b.nodeId(value); idGiven = true; }
                case "--host" -> b.host(value);
                case "--port" -> b.port(parseInt(arg, value));
                case "--workers" -> b.workerThreads(parseInt(arg, value));
                case "--queue" -> b.queueCapacity(parseInt(arg, value));
                case "--max-connections" -> b.maxConnections(parseInt(arg, value));
                case "--read-timeout-ms" -> b.readTimeoutMs(parseInt(arg, value));
                case "--backlog" -> b.backlog(parseInt(arg, value));
                case "--shutdown-timeout-ms" -> b.shutdownTimeoutMs(parseInt(arg, value));
                case "--log-level" -> b.logLevel(value);
                default -> throw new IllegalArgumentException("Opción desconocida: " + arg);
            }
        }
        if (positional.size() > 2) {
            throw new IllegalArgumentException("Demasiados argumentos posicionales: " + positional);
        }
        if (!positional.isEmpty()) {
            b.host(positional.get(0));
        }
        if (positional.size() == 2) {
            b.port(parseInt("puerto", positional.get(1)));
        }
        if (!idGiven) {
            b.nodeId("java-" + b.port);
        }
        return b.build();
    }

    private static int parseInt(String name, String value) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " debe ser un entero: " + value);
        }
    }

    public static String usage() {
        return """
                Uso: java -cp build/java Node [host] [puerto] [opciones]
                  --id <texto>               identificador del nodo (por defecto java-<puerto>)
                  --host <ip>                dirección de escucha (por defecto 127.0.0.1)
                  --port <n>                 puerto TCP (por defecto 9102)
                  --workers <n>              hilos del pool (por defecto 32)
                  --queue <n>                capacidad de la cola de espera (por defecto 32)
                  --max-connections <n>      conexiones simultáneas máximas (por defecto 64)
                  --read-timeout-ms <ms>     timeout de lectura por conexión (por defecto 10000)
                  --backlog <n>              backlog de listen (por defecto 128)
                  --shutdown-timeout-ms <ms> espera de gracia al cerrar; 0 = forzar (por defecto 5000)
                  --log-level <nivel>        DEBUG, INFO, WARN, ERROR, OFF (por defecto INFO)
                """;
    }

    /** Constructor fluido; usado por pruebas y por {@link #parse(String[])}. */
    public static final class Builder {
        private String nodeId;
        private String host = DEFAULT_HOST;
        private int port = DEFAULT_PORT;
        private int workerThreads = DEFAULT_WORKERS;
        private int queueCapacity = DEFAULT_QUEUE;
        private int maxConnections = DEFAULT_MAX_CONNECTIONS;
        private int readTimeoutMs = DEFAULT_READ_TIMEOUT_MS;
        private int backlog = DEFAULT_BACKLOG;
        private int shutdownTimeoutMs = DEFAULT_SHUTDOWN_TIMEOUT_MS;
        private String logLevel = "INFO";

        public Builder nodeId(String v) { nodeId = v; return this; }
        public Builder host(String v) { host = v; return this; }
        public Builder port(int v) { port = v; return this; }
        public Builder workerThreads(int v) { workerThreads = v; return this; }
        public Builder queueCapacity(int v) { queueCapacity = v; return this; }
        public Builder maxConnections(int v) { maxConnections = v; return this; }
        public Builder readTimeoutMs(int v) { readTimeoutMs = v; return this; }
        public Builder backlog(int v) { backlog = v; return this; }
        public Builder shutdownTimeoutMs(int v) { shutdownTimeoutMs = v; return this; }
        public Builder logLevel(String v) { logLevel = v; return this; }

        public NodeConfig build() {
            String id = nodeId != null ? nodeId : "java-" + port;
            return new NodeConfig(id, host, port, workerThreads, queueCapacity, maxConnections,
                    readTimeoutMs, backlog, shutdownTimeoutMs, logLevel);
        }
    }
}
