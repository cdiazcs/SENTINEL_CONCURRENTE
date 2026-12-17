package sentinel.transport;

import static sentinel.testkit.Net.assertClosedByServer;
import static sentinel.testkit.Net.closeQuietly;
import static sentinel.testkit.Net.connect;
import static sentinel.testkit.Net.request;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import sentinel.config.NodeConfig;
import sentinel.protocol.CommandHandler;
import sentinel.protocol.MessageHandler;
import sentinel.testkit.Check;
import sentinel.testkit.Net;
import sentinel.testkit.TestRunner;
import sentinel.transport.TransportException.Kind;

/** Pruebas de regresión de la auditoría I-F (cada una corresponde a un hallazgo). */
public final class AuditRegressionTest {
    private AuditRegressionTest() {
    }

    private static NodeConfig.Builder base(String id) {
        return NodeConfig.builder().nodeId(id).host(Net.LOCALHOST).port(0).shutdownTimeoutMs(3000).logLevel("OFF");
    }

    /** Hilos vivos cuyo nombre empieza por el prefijo dado (aceptador y trabajadores de un nodo). */
    private static long liveThreads(String prefix) {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.isAlive() && t.getName().startsWith(prefix)).count();
    }

    /**
     * Servidor defectuoso: a cada PING responde con DOS tramas ("PONG?" y "STALE"),
     * dejando el socket desincronizado; al resto responde con eco.
     */
    private static final class DesyncServer implements AutoCloseable {
        final ServerSocket server;

        DesyncServer() throws IOException {
            server = new ServerSocket(0, 50, InetAddress.getByName(Net.LOCALHOST));
            Thread.ofPlatform().daemon().name("desync-accept").start(() -> {
                while (!server.isClosed()) {
                    try {
                        Socket s = server.accept();
                        Thread.ofPlatform().daemon().start(() -> serve(s));
                    } catch (IOException e) {
                        return;
                    }
                }
            });
        }

        private static void serve(Socket s) {
            try (s) {
                InputStream in = s.getInputStream();
                OutputStream out = s.getOutputStream();
                String m;
                while ((m = FrameCodec.readMessage(in)) != null) {
                    if (m.equals("PING")) {
                        FrameCodec.writeMessage(out, "PONG?");
                        FrameCodec.writeMessage(out, "STALE");
                    } else {
                        FrameCodec.writeMessage(out, m);
                    }
                }
            } catch (IOException ignored) {
                // fin de la conexión
            }
        }

        int port() {
            return server.getLocalPort();
        }

        @Override
        public void close() {
            closeQuietly(server);
        }
    }

    public static void register(TestRunner t) {
        t.suite("auditoria");

        // ---------------------------------------------------------------- cliente

        t.add("R-01", "Cliente: respuesta incoherente se descarta en la misma sección crítica", 60_000, () -> {
            try (DesyncServer bad = new DesyncServer();
                 TcpClient c = new TcpClient(Net.LOCALHOST, bad.port(), new TcpClient.Options(2000, 2000, 1, 0))) {
                AtomicBoolean stop = new AtomicBoolean();
                List<String> wrong = new CopyOnWriteArrayList<>();
                AtomicInteger unexpected = new AtomicInteger();
                ExecutorService pool = Executors.newFixedThreadPool(5);
                try {
                    Future<?> pinger = pool.submit(() -> {
                        while (!stop.get()) {
                            try {
                                c.ping();
                            } catch (TransportException e) {
                                if (e.kind() == Kind.UNEXPECTED_RESPONSE) {
                                    unexpected.incrementAndGet();
                                }
                            }
                        }
                        return null;
                    });
                    List<Future<?>> echoers = new ArrayList<>();
                    for (int k = 0; k < 4; k++) {
                        int id = k;
                        echoers.add(pool.submit(() -> {
                            for (int i = 0; i < 400; i++) {
                                String m = "ECHO e" + id + "-" + i;
                                String r = c.request(m); // un intento; nunca debe recibir una trama ajena
                                if (!m.equals(r)) {
                                    wrong.add(m + " => " + r);
                                }
                            }
                            return null;
                        }));
                    }
                    for (Future<?> f : echoers) {
                        f.get(40, TimeUnit.SECONDS);
                    }
                    stop.set(true);
                    pinger.get(10, TimeUnit.SECONDS);
                } finally {
                    stop.set(true);
                    pool.shutdownNow();
                }
                Check.isTrue(unexpected.get() > 0, "el escenario debe ejercitar respuestas incoherentes");
                Check.isTrue(wrong.isEmpty(), wrong.size() + " peticiones recibieron una respuesta ajena, p. ej. "
                        + (wrong.isEmpty() ? "" : wrong.get(0)));
            }
        });

        t.add("R-02", "Cliente: close() aborta un connect() en curso (escucha local saturada)", () -> {
            try (Net.Blackhole hole = Net.Blackhole.tryCreate()) {
                if (!hole.ready()) {
                    throw new TestRunner.Pending("no reproducible de forma controlada en este SO: " + hole.reason());
                }
                TcpClient c = new TcpClient(Net.LOCALHOST, hole.port(), new TcpClient.Options(10_000, 1000, 3, 0));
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
                    Thread.sleep(300); // el hilo está dentro de connect()
                    long start = System.nanoTime();
                    c.close();
                    TransportException e = f.get(5, TimeUnit.SECONDS);
                    long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                    Check.isTrue(e != null, "debe fallar");
                    Check.equal(Kind.CLIENT_CLOSED, e.kind(), "tipo");
                    Check.isTrue(ms < 2000, "no espera el connectTimeout de 10 s (" + ms + " ms)");
                    Check.equal(1, e.attempts(), "CLIENT_CLOSED no se reintenta");
                } finally {
                    ex.shutdownNow();
                }
            }
        });

        // ---------------------------------------------------------------- servidor

        t.add("R-03", "Servidor: start() y close() concurrentes x200 sin puertos ni hilos filtrados", 120_000, () -> {
            int started = 0;
            for (int i = 0; i < 200; i++) {
                TcpServer s = new TcpServer(base("r03").build(), new CommandHandler());
                CyclicBarrier barrier = new CyclicBarrier(2);
                AtomicInteger port = new AtomicInteger(-1);
                Thread starter = Thread.ofPlatform().start(() -> {
                    try {
                        barrier.await();
                        s.start();
                        port.set(s.port());
                    } catch (IllegalStateException e) {
                        // close() ganó la carrera: el servidor ya no puede iniciarse (correcto)
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });
                Thread closer = Thread.ofPlatform().start(() -> {
                    try {
                        barrier.await();
                        s.close();
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });
                starter.join(5000);
                closer.join(5000);
                s.close(); // si start() ganó, este close() lo detiene
                Check.isTrue(s.isTerminated(), "iteración " + i + ": sin recursos vivos");
                Check.isTrue(!s.isRunning(), "iteración " + i + ": no queda en RUNNING");
                if (port.get() > 0) {
                    started++;
                    try (Socket probe = new Socket()) {
                        int p = port.get();
                        Check.throwsType(IOException.class,
                                () -> probe.connect(new InetSocketAddress(Net.LOCALHOST, p), 2000),
                                "iteración " + i + ": el puerto " + p + " quedó escuchando");
                    }
                }
            }
            Check.eventually(() -> liveThreads("sentinel-r03-") == 0, 3000, "hilos sentinel-r03-* terminados");
            System.out.println("        R-03: start() ganó la carrera en " + started + "/200 iteraciones");
        });

        t.add("R-04", "Servidor: close() simultáneo desde 8 hilos con conexiones activas", () -> {
            TcpServer s = new TcpServer(base("r04").build(), new CommandHandler());
            s.start();
            List<Socket> clients = new ArrayList<>();
            ExecutorService pool = Executors.newFixedThreadPool(8);
            try {
                for (int i = 0; i < 4; i++) {
                    Socket c = connect(s.port());
                    Check.equal("PONG", request(c, "PING"), "conexión " + i);
                    clients.add(c);
                }
                CountDownLatch go = new CountDownLatch(1);
                List<Future<?>> fs = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    fs.add(pool.submit(() -> {
                        go.await();
                        s.close();
                        return null;
                    }));
                }
                go.countDown();
                for (Future<?> f : fs) {
                    f.get(10, TimeUnit.SECONDS);
                }
                Check.isTrue(s.isTerminated(), "terminado tras cierres concurrentes");
                Check.isTrue(s.awaitStopped(1, TimeUnit.SECONDS), "awaitStopped");
                TcpServer.Stats st = s.stats();
                Check.isTrue(st.balanced(), "contabilidad: " + st);
                Check.equal(4L, st.completed(), "4 conexiones atendidas y cerradas");
                for (Socket c : clients) {
                    assertClosedByServer(c, 2000, "cliente cerrado");
                }
            } finally {
                pool.shutdownNow();
                clients.forEach(Net::closeQuietly);
                s.close();
            }
        });

        t.add("R-05", "Servidor: shutdownTimeoutMs=0 cierra activas y encoladas y confirma terminación", () -> {
            TcpServer s = new TcpServer(base("r05").shutdownTimeoutMs(0).workerThreads(2).queueCapacity(2).build(),
                    new CommandHandler());
            s.start();
            List<Socket> clients = new ArrayList<>();
            try {
                for (int i = 0; i < 2; i++) {
                    Socket c = connect(s.port());
                    Check.equal("PONG", request(c, "PING"), "activa " + i);
                    clients.add(c);
                }
                for (int i = 0; i < 2; i++) {
                    clients.add(connect(s.port()));
                }
                Check.eventually(() -> s.stats().queued() == 2, 2000, "dos conexiones en cola");
                long start = System.nanoTime();
                s.close();
                long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                Check.isTrue(ms < 3000, "close() acotado con timeout 0 (" + ms + " ms)");
                Check.isTrue(s.isTerminated(), "terminado");
                TcpServer.Stats st = s.stats();
                Check.equal(2L, st.completed(), "2 atendidas");
                Check.equal(2L, st.discarded(), "2 encoladas descartadas sin atender");
                Check.isTrue(st.balanced(), "contabilidad: " + st);
                for (Socket c : clients) {
                    assertClosedByServer(c, 2000, "socket cliente");
                }
            } finally {
                clients.forEach(Net::closeQuietly);
                s.close();
            }
        });

        t.add("R-06", "Servidor: con un hilo bloqueado no se declara detenido; un 2º close() completa", 30_000, () -> {
            CountDownLatch entered = new CountDownLatch(1);
            MessageHandler stubborn = req -> {
                if (!req.equals("BLOCK")) {
                    return "OK";
                }
                entered.countDown();
                long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(2500);
                while (System.nanoTime() < until) { // ignora interrupciones a propósito
                    try {
                        Thread.sleep(50);
                    } catch (InterruptedException ignored) {
                        // un manejador mal escrito: sigue bloqueado
                    }
                }
                return "DONE";
            };
            TcpServer s = new TcpServer(base("r06").shutdownTimeoutMs(200).build(), stubborn);
            s.start();
            Socket c = connect(s.port());
            try {
                Net.sendMessage(c, "BLOCK");
                Check.isTrue(entered.await(3, TimeUnit.SECONDS), "el manejador está bloqueado");
                long start = System.nanoTime();
                s.close();
                long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                Check.isTrue(ms < 2500, "close() no se cuelga (" + ms + " ms)");
                Check.isTrue(!s.isRunning(), "ya no acepta");
                Check.isTrue(!s.isTerminated(), "NO debe declararse terminado con un hilo vivo");
                Check.isTrue(!s.awaitStopped(0, TimeUnit.MILLISECONDS), "awaitStopped sigue bloqueado");

                Check.eventually(() -> s.stats().busyWorkers() == 0, 5000, "el manejador terminó por su cuenta");
                s.close(); // reintento
                Check.isTrue(s.isTerminated(), "terminado tras el segundo close()");
                Check.isTrue(s.awaitStopped(1, TimeUnit.SECONDS), "awaitStopped liberado");
                Check.isTrue(s.stats().balanced(), "contabilidad: " + s.stats());
            } finally {
                closeQuietly(c);
                s.close();
            }
        });

        t.add("R-07", "Servidor: contabilidad accepted = rechazadas + descartadas + completadas + abiertas", () -> {
            // (a) rechazo por cola: 1 hilo + cola 1
            TcpServer a = new TcpServer(base("r07a").workerThreads(1).queueCapacity(1).maxConnections(10).build(),
                    new CommandHandler());
            a.start();
            Socket c1 = connect(a.port());
            Socket c2 = null;
            try {
                Check.equal("PONG", request(c1, "PING"), "c1");
                c2 = connect(a.port());
                Net.sendMessage(c2, "PING");
                Check.eventually(() -> a.stats().queued() == 1, 2000, "c2 en cola");
                try (Socket c3 = connect(a.port())) {
                    assertClosedByServer(c3, 3000, "c3 rechazada por cola");
                }
                c1.close();
                Check.equal("PONG", Net.readMessage(c2), "c2 atendida");
                c2.close();
                Check.eventually(() -> a.stats().open() == 0, 3000, "todas cerradas");
                TcpServer.Stats st = a.stats();
                Check.equal(3L, st.accepted(), "aceptadas");
                Check.equal(1L, st.rejectedByQueue(), "rechazo por cola");
                Check.equal(1L, st.discarded(), "el rechazo por cola es una conexión descartada");
                Check.equal(2L, st.completed(), "c1 y c2 completadas (antes el rechazo también se contaba aquí)");
                Check.isTrue(st.balanced(), "contabilidad (a): " + st);
            } finally {
                closeQuietly(c1);
                closeQuietly(c2);
                a.close();
            }
            // (b) rechazo por límite
            TcpServer b = new TcpServer(base("r07b").workerThreads(2).queueCapacity(0).maxConnections(1).build(),
                    new CommandHandler());
            b.start();
            try (Socket d1 = connect(b.port())) {
                Check.equal("PONG", request(d1, "PING"), "d1");
                try (Socket d2 = connect(b.port())) {
                    assertClosedByServer(d2, 3000, "d2 rechazada por límite");
                }
                Check.eventually(() -> b.stats().rejectedByLimit() == 1, 2000, "rechazo por límite");
            } finally {
                b.close();
            }
            TcpServer.Stats sb = b.stats();
            Check.equal(1L, sb.completed(), "d1 completada");
            Check.isTrue(sb.balanced(), "contabilidad (b): " + sb);
        });

        t.add("R-08", "Servidor: tras start() fallido o close() no puede reiniciarse", () -> {
            TcpServer s = new TcpServer(base("r08").build(), new CommandHandler());
            s.close(); // cerrar antes de iniciar
            Check.isTrue(s.isTerminated(), "terminado sin haber iniciado");
            Check.throwsType(IllegalStateException.class, s::start, "start() tras close()");
            TcpServer s2 = new TcpServer(base("r08b").build(), new CommandHandler());
            s2.start();
            Check.throwsType(IllegalStateException.class, s2::start, "doble start()");
            s2.close();
            Check.isTrue(s2.isTerminated(), "terminado");
        });
    }
}
