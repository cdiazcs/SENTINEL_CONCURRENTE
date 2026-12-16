package sentinel.transport;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import sentinel.config.NodeConfig;
import sentinel.protocol.CommandHandler;
import sentinel.testkit.Check;
import sentinel.testkit.Net;
import sentinel.testkit.TestRunner;
import sentinel.transport.TransportException.Kind;

/** Pruebas del cliente TCP: reutilización, timeouts, reconexión, reintentos y concurrencia. */
public final class TcpClientTest {
    private TcpClientTest() {
    }

    /**
     * Servidor de prueba controlado. Con {@code responder == null} acepta conexiones
     * pero nunca responde (para provocar timeouts de lectura).
     */
    static final class FakeServer implements AutoCloseable {
        final ServerSocket server;
        final AtomicInteger accepted = new AtomicInteger();
        final List<Socket> sockets = new CopyOnWriteArrayList<>();
        final Thread thread;

        FakeServer(UnaryOperator<String> responder) throws IOException {
            server = new ServerSocket(0, 50, InetAddress.getByName(Net.LOCALHOST));
            thread = new Thread(() -> {
                while (!server.isClosed()) {
                    try {
                        Socket s = server.accept();
                        accepted.incrementAndGet();
                        sockets.add(s);
                        if (responder != null) {
                            Thread.ofPlatform().daemon().start(() -> serve(s, responder));
                        }
                    } catch (IOException e) {
                        return;
                    }
                }
            }, "fake-server");
            thread.setDaemon(true);
            thread.start();
        }

        private static void serve(Socket s, UnaryOperator<String> responder) {
            try (s) {
                InputStream in = s.getInputStream();
                String m;
                while ((m = FrameCodec.readMessage(in)) != null) {
                    FrameCodec.writeMessage(s.getOutputStream(), responder.apply(m));
                }
            } catch (IOException ignored) {
                // fin de la conexión de prueba
            }
        }

        int port() {
            return server.getLocalPort();
        }

        @Override
        public void close() {
            Net.closeQuietly(server);
            sockets.forEach(Net::closeQuietly);
        }
    }

    private static TcpClient.Options opts(int readTimeoutMs, int attempts) {
        return new TcpClient.Options(2_000, readTimeoutMs, attempts, 50);
    }

    public static void register(TestRunner t) {
        t.suite("cliente");

        t.add("C-20", "Cliente Java -> servidor Java: PING, ECHO ASCII/Unicode, desconocido", () -> {
            TcpServer server = Net.startServer(b -> { });
            try (TcpClient c = new TcpClient(Net.LOCALHOST, server.port())) {
                Check.equal("PONG", c.ping(), "ping");
                Check.equal("ECHO Hola UNI", c.echo("Hola UNI"), "echo ASCII");
                Check.equal("ECHO ñandú 日本 😀", c.echo("ñandú 日本 😀"), "echo Unicode");
                Check.equal("ERROR UNKNOWN_COMMAND", c.request("BAD"), "desconocido vía request()");
            } finally {
                server.close();
            }
        });

        t.add("CL-01", "Reutiliza una sola conexión para 200 peticiones", () -> {
            TcpServer server = Net.startServer(b -> { });
            try (TcpClient c = new TcpClient(Net.LOCALHOST, server.port())) {
                for (int i = 0; i < 200; i++) {
                    Check.equal("ECHO " + i, c.echo(String.valueOf(i)), "echo " + i);
                }
                Check.equal(1L, c.connectionsOpened(), "conexiones abiertas");
                Check.equal(1L, server.stats().accepted(), "el servidor vio una sola conexión");
            } finally {
                server.close();
            }
        });

        t.add("CL-02", "16 hilos comparten un cliente: sin mezcla de tramas (16 x 100 ECHO)", 60_000, () -> {
            TcpServer server = Net.startServer(b -> { });
            ExecutorService pool = Executors.newFixedThreadPool(16);
            try (TcpClient shared = new TcpClient(Net.LOCALHOST, server.port())) {
                CountDownLatch go = new CountDownLatch(1);
                List<Future<Integer>> fs = new ArrayList<>();
                for (int th = 0; th < 16; th++) {
                    int id = th;
                    fs.add(pool.submit((Callable<Integer>) () -> {
                        go.await();
                        for (int i = 0; i < 100; i++) {
                            String text = "hilo-" + id + "-" + i + "-" + "z".repeat(id * 50);
                            Check.equal("ECHO " + text, shared.echo(text), "cada hilo recibe SU respuesta");
                        }
                        return 100;
                    }));
                }
                go.countDown();
                int total = 0;
                for (Future<Integer> f : fs) {
                    total += f.get(30, TimeUnit.SECONDS);
                }
                Check.equal(1600, total, "respuestas correctas");
                Check.equal(1L, shared.connectionsOpened(), "una sola conexión compartida");
            } finally {
                pool.shutdownNow();
                server.close();
            }
        });

        t.add("C-14b", "Timeout de lectura del cliente: request() 1 intento, ping() 3 intentos", () -> {
            try (FakeServer silent = new FakeServer(null)) {
                try (TcpClient c = new TcpClient(Net.LOCALHOST, silent.port(), opts(200, 3))) {
                    long start = System.nanoTime();
                    TransportException e = Check.throwsType(TransportException.class, () -> c.request("PING"), "request");
                    long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                    Check.equal(Kind.READ_TIMEOUT, e.kind(), "tipo de error");
                    Check.equal(1, e.attempts(), "request() no reintenta");
                    Check.isTrue(ms >= 180 && ms < 2000, "respeta el timeout de 200 ms (" + ms + " ms)");
                    Check.equal(1, silent.accepted.get(), "una sola conexión para request()");

                    TransportException p = Check.throwsType(TransportException.class, c::ping, "ping");
                    Check.equal(Kind.READ_TIMEOUT, p.kind(), "tipo de error en ping");
                    Check.equal(3, p.attempts(), "ping() agota sus 3 intentos");
                    Check.eventually(() -> silent.accepted.get() == 4, 1000,
                            "cada intento usa un socket nuevo (1 + 3 conexiones)");
                }
            }
        });

        t.add("C-15", "Timeout de conexión contra escucha local saturada (300 ms, sin red externa)", () -> {
            try (Net.Blackhole hole = Net.Blackhole.tryCreate()) {
                if (!hole.ready()) {
                    throw new TestRunner.Pending("no reproducible de forma controlada en este SO: " + hole.reason());
                }
                try (TcpClient c = new TcpClient(Net.LOCALHOST, hole.port(), new TcpClient.Options(300, 1000, 1, 0))) {
                    long start = System.nanoTime();
                    TransportException e = Check.throwsType(TransportException.class, c::ping, "handshake imposible");
                    long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                    Check.equal(Kind.CONNECT_TIMEOUT, e.kind(), "tipo de error");
                    Check.isTrue(ms >= 250 && ms < 3000, "duración acorde al timeout de 300 ms (" + ms + " ms)");
                    Check.equal(0L, c.connectionsOpened(), "no cuenta como conexión abierta");
                }
            }
        });

        t.add("C-15b", "Conexión rechazada: CONNECT_REFUSED, ping reintenta y request no", () -> {
            int port = Net.freePort(); // nadie escucha aquí
            try (TcpClient c = new TcpClient(Net.LOCALHOST, port, opts(1000, 2))) {
                TransportException p = Check.throwsType(TransportException.class, c::ping, "ping");
                Check.equal(Kind.CONNECT_REFUSED, p.kind(), "tipo");
                Check.equal(2, p.attempts(), "ping reintenta");
                TransportException r = Check.throwsType(TransportException.class, () -> c.request("PING"), "request");
                Check.equal(1, r.attempts(), "request no reintenta");
            }
        });

        t.add("CL-03", "Reconexión: el servidor cierra la conexión inactiva y ping() se recupera", () -> {
            TcpServer server = Net.startServer(b -> b.readTimeoutMs(200));
            try (TcpClient c = new TcpClient(Net.LOCALHOST, server.port(), opts(2000, 3))) {
                Check.equal("PONG", c.ping(), "primer ping");
                Check.eventually(() -> server.stats().open() == 0, 3000, "el servidor cerró por inactividad");
                Check.equal("PONG", c.ping(), "ping tras el cierre (reintento con socket nuevo)");
                Check.equal(2L, c.connectionsOpened(), "se abrió una segunda conexión");
            } finally {
                server.close();
            }
        });

        t.add("CL-04", "request() no reintenta tras un cierre remoto; la llamada siguiente reconecta", () -> {
            TcpServer server = Net.startServer(b -> b.readTimeoutMs(200));
            try (TcpClient c = new TcpClient(Net.LOCALHOST, server.port(), opts(2000, 3))) {
                Check.equal("PONG", c.request("PING"), "primera petición");
                Check.eventually(() -> server.stats().open() == 0, 3000, "el servidor cerró por inactividad");
                TransportException e = Check.throwsType(TransportException.class, () -> c.request("PING"),
                        "la petición sobre el socket muerto falla");
                Check.equal(Kind.CONNECTION_CLOSED, e.kind(), "tipo");
                Check.equal(1, e.attempts(), "un único intento");
                Check.equal("PONG", c.request("PING"), "la siguiente llamada usa una conexión nueva");
            } finally {
                server.close();
            }
        });

        t.add("CL-05", "Caída y reinicio del servidor en el mismo puerto", () -> {
            TcpServer first = Net.startServer(b -> { });
            int port = first.port();
            try (TcpClient c = new TcpClient(Net.LOCALHOST, port, opts(1000, 2))) {
                Check.equal("PONG", c.ping(), "antes de la caída");
                first.close();
                TransportException down = Check.throwsType(TransportException.class, c::ping, "servidor caído");
                Check.isTrue(down.retryable(), "error reintentable: " + down.kind());
                TcpServer second = new TcpServer(NodeConfig.builder().nodeId("restart").host(Net.LOCALHOST)
                        .port(port).logLevel("OFF").build(), new CommandHandler());
                second.start();
                try {
                    Check.equal("PONG", c.ping(), "tras el reinicio");
                } finally {
                    second.close();
                }
            } finally {
                first.close();
            }
        });

        t.add("CL-06", "close() desde otro hilo desbloquea una lectura en curso", () -> {
            try (FakeServer silent = new FakeServer(null)) {
                TcpClient c = new TcpClient(Net.LOCALHOST, silent.port(), opts(10_000, 3));
                ExecutorService ex = Executors.newSingleThreadExecutor();
                try {
                    Future<TransportException> f = ex.submit(() -> {
                        try {
                            c.ping();
                            return null;
                        } catch (TransportException e) {
                            return e;
                        }
                    });
                    Check.eventually(() -> silent.accepted.get() == 1, 2000, "conectado");
                    Thread.sleep(100);
                    long start = System.nanoTime();
                    c.close();
                    TransportException e = f.get(3, TimeUnit.SECONDS);
                    long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                    Check.isTrue(e != null, "debe fallar");
                    Check.equal(Kind.CLIENT_CLOSED, e.kind(), "tipo");
                    Check.isTrue(ms < 2000, "se desbloquea sin esperar el timeout de 10 s (" + ms + " ms)");
                    Check.equal(1, silent.accepted.get(), "no reintenta tras close()");
                } finally {
                    ex.shutdownNow();
                }
            }
        });

        t.add("CL-07", "Petición inválida se rechaza localmente sin abrir conexión", () -> {
            try (TcpClient c = new TcpClient(Net.LOCALHOST, 1)) {
                for (String bad : new String[] {"", "x".repeat(65537), "ECHO \uD800"}) {
                    TransportException e = Check.throwsType(TransportException.class, () -> c.request(bad), "inválida");
                    Check.equal(Kind.PROTOCOL, e.kind(), "tipo");
                }
                Check.equal(0L, c.connectionsOpened(), "no se abrió ningún socket");
            }
        });

        t.add("CL-08", "Respuesta inesperada a PING -> UNEXPECTED_RESPONSE sin reintentos", () -> {
            try (FakeServer wrong = new FakeServer(m -> "PONG?")) {
                try (TcpClient c = new TcpClient(Net.LOCALHOST, wrong.port(), opts(2000, 3))) {
                    TransportException e = Check.throwsType(TransportException.class, c::ping, "respuesta incorrecta");
                    Check.equal(Kind.UNEXPECTED_RESPONSE, e.kind(), "tipo");
                    Check.equal(1, e.attempts(), "no se reintenta un error que no cambia");
                }
            }
        });

        t.add("CL-09", "CLI: ping/echo con código de salida 0 y fallo con código 1", () -> {
            TcpServer server = Net.startServer(b -> { });
            try {
                String target = Net.LOCALHOST + ":" + server.port();
                Check.equal(0, sentinel.node.ClientMain.run(new String[] {"--count", "3", target, "ping"}), "ping");
                Check.equal(0, sentinel.node.ClientMain.run(new String[] {target, "echo", "Hola", "UNI", "ñ"}), "echo");
                String dead = Net.LOCALHOST + ":" + Net.freePort();
                Check.equal(1, sentinel.node.ClientMain.run(new String[] {"--attempts", "1", dead, "ping"}), "destino caído");
                Check.throwsType(IllegalArgumentException.class,
                        () -> sentinel.node.ClientMain.run(new String[] {target}), "sin comando");
            } finally {
                server.close();
            }
        });
    }
}
