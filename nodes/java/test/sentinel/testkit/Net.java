package sentinel.testkit;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;

import sentinel.config.NodeConfig;
import sentinel.protocol.CommandHandler;
import sentinel.protocol.MessageHandler;
import sentinel.transport.FrameCodec;
import sentinel.transport.TcpServer;

/**
 * Utilidades de red para pruebas. Los sockets "crudos" permiten enviar bytes
 * arbitrarios (tramas inválidas, fragmentadas) que un cliente correcto nunca enviaría.
 */
public final class Net {
    public static final String LOCALHOST = "127.0.0.1";

    private Net() {
    }

    /** Inicia un servidor en un puerto efímero con la configuración ajustada por {@code tweak}. */
    public static TcpServer startServer(Consumer<NodeConfig.Builder> tweak) throws IOException {
        return startServer(tweak, new CommandHandler());
    }

    /** Igual, con un manejador de mensajes dado (p. ej. el router v0.1/v0.2). */
    public static TcpServer startServer(Consumer<NodeConfig.Builder> tweak, MessageHandler handler) throws IOException {
        NodeConfig.Builder b = NodeConfig.builder().nodeId("test").host(LOCALHOST).port(0)
                .shutdownTimeoutMs(3000).logLevel("OFF");
        tweak.accept(b);
        TcpServer server = new TcpServer(b.build(), handler);
        server.start();
        return server;
    }

    public static Socket connect(int port) throws IOException {
        Socket s = new Socket();
        s.connect(new InetSocketAddress(LOCALHOST, port), 3000);
        s.setSoTimeout(5000);
        s.setTcpNoDelay(true);
        return s;
    }

    public static void send(Socket s, byte[] bytes) throws IOException {
        OutputStream out = s.getOutputStream();
        out.write(bytes);
        out.flush();
    }

    public static void sendMessage(Socket s, String message) throws IOException {
        FrameCodec.writeMessage(s.getOutputStream(), message);
    }

    public static String readMessage(Socket s) throws IOException {
        String m = FrameCodec.readMessage(s.getInputStream());
        if (m == null) {
            throw new IOException("el servidor cerró la conexión sin responder");
        }
        return m;
    }

    public static String request(Socket s, String message) throws IOException {
        sendMessage(s, message);
        return readMessage(s);
    }

    public static byte[] header(long length) {
        return new byte[] {(byte) (length >>> 24), (byte) (length >>> 16), (byte) (length >>> 8), (byte) length};
    }

    public static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Verifica que el servidor cerró la conexión: {@code read()} devuelve -1 (FIN)
     * o lanza "connection reset" (RST, habitual en Windows si quedaron bytes sin leer).
     * Falla si el servidor envía datos o si no cierra dentro del plazo.
     */
    public static void assertClosedByServer(Socket s, int timeoutMs, String message) throws IOException {
        s.setSoTimeout(timeoutMs);
        InputStream in = s.getInputStream();
        try {
            int b = in.read();
            Check.isTrue(b == -1, message + ": el servidor envió datos en lugar de cerrar (byte " + b + ")");
        } catch (SocketTimeoutException e) {
            throw new AssertionError(message + ": la conexión siguió abierta tras " + timeoutMs + " ms");
        } catch (SocketException e) {
            // RST: también es un cierre por parte del servidor
        }
    }

    /** Puerto TCP libre en este instante (puede haber una carrera mínima hasta usarlo). */
    public static int freePort() throws IOException {
        try (ServerSocket ss = new ServerSocket(0, 1, java.net.InetAddress.getByName(LOCALHOST))) {
            return ss.getLocalPort();
        }
    }

    /**
     * Escucha local (127.0.0.1) que <b>nunca acepta</b>, con la cola de conexiones del SO
     * saturada mediante sockets de relleno. Un {@code connect()} adicional queda sin
     * completar el handshake: permite provocar un timeout de conexión sin depender de
     * direcciones externas ni de la red del laboratorio.
     *
     * <p>Depende del SO: Linux descarta el SYN cuando la cola está llena (el connect espera
     * → reproducible); Windows suele responder con RST (conexión rechazada) o usa una cola
     * dinámica mayor. Si no se logra la saturación, {@link #tryCreate()} devuelve null y la
     * prueba queda PENDING con el motivo.
     */
    public static final class Blackhole implements AutoCloseable {
        private final ServerSocket server;
        private final java.util.List<Socket> fillers;
        private final String outcome;

        private Blackhole(ServerSocket server, java.util.List<Socket> fillers, String outcome) {
            this.server = server;
            this.fillers = fillers;
            this.outcome = outcome;
        }

        /** @return el agujero negro listo, o un objeto con {@link #ready()} == false y el motivo. */
        public static Blackhole tryCreate() throws IOException {
            ServerSocket ss = new ServerSocket(0, 1, java.net.InetAddress.getByName(LOCALHOST));
            java.util.List<Socket> fillers = new java.util.ArrayList<>();
            for (int i = 0; i < 64; i++) {
                Socket f = new Socket();
                try {
                    f.connect(new InetSocketAddress(LOCALHOST, ss.getLocalPort()), 300);
                    fillers.add(f);
                } catch (SocketTimeoutException e) {
                    closeQuietly(f);
                    return new Blackhole(ss, fillers, null); // cola llena: el SO ya no completa handshakes
                } catch (IOException e) {
                    closeQuietly(f);
                    Blackhole b = new Blackhole(ss, fillers, "el SO rechazó la conexión " + (i + 1)
                            + " con la cola llena (" + e.getClass().getSimpleName() + ") en vez de dejarla pendiente");
                    b.close();
                    return b;
                }
            }
            Blackhole b = new Blackhole(ss, fillers, "la cola del SO no se saturó con 64 conexiones");
            b.close();
            return b;
        }

        public boolean ready() {
            return outcome == null;
        }

        public String reason() {
            return outcome;
        }

        public int port() {
            return server.getLocalPort();
        }

        @Override
        public void close() {
            fillers.forEach(Net::closeQuietly);
            closeQuietly(server);
        }
    }

    public static void closeQuietly(AutoCloseable c) {
        if (c != null) {
            try {
                c.close();
            } catch (Exception ignored) {
                // limpieza de prueba
            }
        }
    }
}
