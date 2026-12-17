package sentinel.node;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicReference;

import sentinel.config.NodeConfig;
import sentinel.protocol.CommandHandler;
import sentinel.protocol.ProtocolRouter;
import sentinel.protocol.v2.ApplicationHandler;
import sentinel.transport.TcpServer;
import sentinel.util.Log;

/**
 * Punto de entrada del nodo Java. {@code Node.java} (raíz de nodes/java) delega aquí
 * para conservar el comando de ejecución de la versión v0.1.
 *
 * <p>Códigos de salida: 0 normal, 1 no se pudo abrir el puerto, 2 argumentos inválidos.
 */
public final class Main {
    private Main() {
    }

    public static void main(String[] args) throws InterruptedException {
        for (String a : args) {
            if (a.equals("--help") || a.equals("-h")) {
                System.out.print(NodeConfig.usage());
                return;
            }
        }
        NodeConfig config;
        try {
            config = NodeConfig.parse(args);
            Log.setLevel(Log.parseLevel(config.logLevel()));
        } catch (IllegalArgumentException e) {
            System.err.println("Error: " + e.getMessage());
            System.err.print(NodeConfig.usage());
            System.exit(2);
            return;
        }

        // v0.1 (PING/ECHO) y v0.2 (cuerpos "SENTINEL/...") en el mismo puerto.
        AtomicReference<TcpServer> serverRef = new AtomicReference<>();
        ApplicationHandler v2;
        try {
            v2 = new ApplicationHandler(config.nodeId(), () -> {
                TcpServer s = serverRef.get();
                return s == null ? null : s.stats();
            });
        } catch (IllegalArgumentException e) {
            System.err.println("Error: --id debe cumplir [A-Za-z0-9][A-Za-z0-9._-]{0,63} (protocolo v0.2): "
                    + config.nodeId());
            System.exit(2);
            return;
        }
        TcpServer server = new TcpServer(config, new ProtocolRouter(new CommandHandler(), v2));
        serverRef.set(server);
        try {
            server.start();
        } catch (IOException e) {
            System.err.println("Error: no se pudo escuchar en " + config.host() + ":" + config.port()
                    + " -> " + e.getMessage());
            System.exit(1);
            return;
        }
        // Ctrl+C (Windows y Linux) o SIGTERM: cierre ordenado del servidor.
        Runtime.getRuntime().addShutdownHook(new Thread(server::close, "sentinel-shutdown"));

        // Misma línea de arranque que la versión v0.1 (otros scripts pueden depender de ella).
        System.out.println("Java TCP " + config.host() + ":" + server.port());
        System.out.flush();
        server.awaitStopped();
    }
}
