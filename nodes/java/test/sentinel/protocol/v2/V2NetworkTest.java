package sentinel.protocol.v2;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import sentinel.interop.InteropTest;
import sentinel.protocol.CommandHandler;
import sentinel.protocol.ProtocolRouter;
import sentinel.testkit.Check;
import sentinel.testkit.Net;
import sentinel.testkit.Procs;
import sentinel.testkit.TestRunner;
import sentinel.transport.FrameCodec;
import sentinel.transport.TcpClient;
import sentinel.transport.TcpServer;
import sentinel.transport.TransportException;

/**
 * Pruebas v0.2 sobre TCP real (loopback 127.0.0.1): P-19..P-23 y P-26.
 * Ningún caso usa direcciones externas.
 */
public final class V2NetworkTest {
    private V2NetworkTest() {
    }

    static final TcpClient.Options FAST = new TcpClient.Options(2_000, 3_000, 3, 20);

    /** Comprueba un nodo v0.2 de otro lenguaje con V2Client y con el CLI Java interop-check. */
    static void checkV2Peer(int port, String nodeId, String log) throws Exception {
        try (V2Client c = new V2Client(new TcpClient(Net.LOCALHOST, port, FAST), "cli-" + log)) {
            Envelope st = c.status();
            Check.equal(MessageType.STATUS, st.type(), "tipo STATUS");
            Check.equal(nodeId, st.senderId(), "sid del nodo");
            Check.equal("none", st.get("algo"), "sin algoritmo de consenso");
            Envelope sub = c.call(c.newRequest(MessageType.SUBMIT_EVENT, "event",
                    sentinel.event.SyntheticEvent.of("evt-" + log, "sim-" + log, 1, "synthetic.detection",
                            java.util.Map.of("zone", "lab-1")).canonical()));
            Check.equal(MessageType.ERROR, sub.type(), "SUBMIT_EVENT sin consenso");
            Check.equal("NOT_IMPLEMENTED", sub.get("code"), "código");
        }
        String java = InteropTest.java();
        Procs.Result r = Procs.run(log + "-cli-interop", 30_000, List.of(java, "-cp", "build/java", "Client",
                Net.LOCALHOST + ":" + port, "interop-check"));
        Check.isTrue(r.finished() && r.exitCode() == 0 && r.output().contains("pass=10 fail=0"), "interop-check: " + r.output());
    }

    /** Servidor real con el router v0.1/v0.2, como en Main. */
    static TcpServer startV2Server(int workers, int maxConnections) throws Exception {
        AtomicReference<TcpServer> ref = new AtomicReference<>();
        ApplicationHandler app = new ApplicationHandler("java-v2", () -> {
            TcpServer s = ref.get();
            return s == null ? null : s.stats();
        });
        TcpServer s = Net.startServer(b -> b.workerThreads(workers).queueCapacity(workers).maxConnections(maxConnections),
                new ProtocolRouter(new CommandHandler(), app));
        ref.set(s);
        return s;
    }

    /**
     * Servidor de pruebas de una sola conexión: por cada trama recibida escribe las
     * respuestas que devuelva {@code script} (0, 1 o varias tramas). Cuenta las tramas
     * recibidas en {@code received}.
     */
    static final class ScriptedPeer implements AutoCloseable {
        final ServerSocket ss;
        final AtomicInteger received = new AtomicInteger();
        final AtomicInteger connections = new AtomicInteger();
        final Thread thread;

        ScriptedPeer(Function<String, List<String>> script) throws Exception {
            ss = new ServerSocket(0, 50, java.net.InetAddress.getByName(Net.LOCALHOST));
            thread = new Thread(() -> {
                while (!ss.isClosed()) {
                    try (Socket s = ss.accept()) {
                        connections.incrementAndGet();
                        InputStream in = s.getInputStream();
                        OutputStream out = s.getOutputStream();
                        String msg;
                        while ((msg = FrameCodec.readMessage(in)) != null) {
                            received.incrementAndGet();
                            List<String> replies = script.apply(msg);
                            if (replies == null) {
                                break; // cerrar sin responder
                            }
                            for (String r : replies) {
                                FrameCodec.writeMessage(out, r);
                            }
                            out.flush();
                        }
                    } catch (Exception e) {
                        // conexión terminada o servidor cerrado
                    }
                }
            }, "scripted-peer");
            thread.setDaemon(true);
            thread.start();
        }

        int port() {
            return ss.getLocalPort();
        }

        @Override
        public void close() throws java.io.IOException {
            ss.close();
            try {
                thread.join(2_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    static String ridOf(String body) {
        return ProtocolCodec.bestEffortRequestId(body);
    }

    public static void register(TestRunner t) {
        t.suite("protocolo-v2-red");

        t.add("P-19", "Correlación: vectores de correlación y rid devuelto por un servidor real", () -> {
            for (String[] r : Vectors.correlation()) {
                Envelope req = ProtocolCodec.decode(r[1]);
                Check.equal(V2Client.Correlation.valueOf(r[3]), V2Client.correlate(req, r[2]).correlation(), r[0]);
            }
            TcpServer s = startV2Server(4, 16);
            try (V2Client c = new V2Client(new TcpClient(Net.LOCALHOST, s.port(), FAST), "cli-19")) {
                for (int i = 0; i < 50; i++) {
                    Envelope req = c.newRequest(i % 2 == 0 ? MessageType.PING : MessageType.GET_STATUS);
                    Envelope resp = c.callIdempotent(req);
                    Check.equal(req.requestId(), resp.requestId(), "rid de la respuesta " + i);
                    Check.equal(i % 2 == 0 ? MessageType.PONG : MessageType.STATUS, resp.type(), "tipo " + i);
                }
                Check.equal(1L, c.transport().connectionsOpened(), "una sola conexión reutilizada");
            } finally {
                s.close();
            }
        });

        t.add("P-20", "Respuesta con rid incorrecto o tardía: se rechaza y el socket se descarta en la sección crítica", 30_000, () -> {
            // 1) El par responde siempre con otro rid.
            try (ScriptedPeer peer = new ScriptedPeer(m -> List.of(
                    "SENTINEL/0.2 type=PONG rid=otro-rid sid=falso"));
                 V2Client c = new V2Client(new TcpClient(Net.LOCALHOST, peer.port(), new TcpClient.Options(2_000, 2_000, 3, 10)), "cli-20")) {
                TransportException e = Check.throwsType(TransportException.class, c::ping, "rid ajeno");
                Check.equal(TransportException.Kind.UNEXPECTED_RESPONSE, e.kind(), "tipo de error");
                Check.isTrue(e.getMessage().contains("rid no correlacionado"), e.getMessage());
                Check.equal(1, peer.received.get(), "UNEXPECTED_RESPONSE no se reintenta");
            }
            // 2) Respuesta tardía: la 1ª petición vence por timeout; el par contesta tarde y además envía
            //    la respuesta de la 2ª. El cliente nunca debe aceptar la respuesta vieja como nueva.
            AtomicInteger n = new AtomicInteger();
            try (ScriptedPeer peer = new ScriptedPeer(m -> {
                    if (n.incrementAndGet() == 1) {
                        try {
                            Thread.sleep(700); // supera el timeout de lectura de 300 ms
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return List.of("SENTINEL/0.2 type=PONG rid=" + ridOf(m) + " sid=p");
                });
                 V2Client c = new V2Client(new TcpClient(Net.LOCALHOST, peer.port(), new TcpClient.Options(2_000, 300, 1, 0)), "cli-20")) {
                Envelope first = c.newRequest(MessageType.PING);
                TransportException e = Check.throwsType(TransportException.class, () -> c.callIdempotent(first), "timeout");
                Check.equal(TransportException.Kind.READ_TIMEOUT, e.kind(), "1ª petición");
                Thread.sleep(800); // la respuesta tardía ya llegó al socket viejo (descartado)
                Envelope second = c.newRequest(MessageType.PING);
                Envelope resp = c.callIdempotent(second);
                Check.equal(second.requestId(), resp.requestId(), "la 2ª petición recibe SU respuesta, no la tardía");
                Check.equal(2L, c.transport().connectionsOpened(), "tras el timeout se usó un socket nuevo");
            }
            // 3) Par que envía DOS respuestas por petición (una ajena y la buena): se descarta la conexión.
            try (ScriptedPeer peer = new ScriptedPeer(m -> List.of(
                    "SENTINEL/0.2 type=PONG rid=ajeno sid=p", "SENTINEL/0.2 type=PONG rid=" + ridOf(m) + " sid=p"));
                 V2Client c = new V2Client(new TcpClient(Net.LOCALHOST, peer.port(), new TcpClient.Options(2_000, 2_000, 1, 0)), "cli-20")) {
                Check.throwsType(TransportException.class, c::ping, "1ª respuesta ajena");
                Check.throwsType(TransportException.class, c::ping, "nuevo socket, de nuevo ajena primero");
                Check.equal(2L, c.transport().connectionsOpened(), "cada rechazo descartó el socket");
            }
        });

        t.add("P-21", "Mensajes v0.2 fragmentados por TCP (cabecera y cuerpo byte a byte)", () -> {
            TcpServer s = startV2Server(2, 8);
            try (Socket sock = Net.connect(s.port())) {
                String body = ProtocolCodec.encode(Envelope.of(MessageType.GET_STATUS, "r-frag", "cli-21"));
                byte[] frame = FrameCodec.encode(FrameCodec.encodeUtf8(body));
                OutputStream out = sock.getOutputStream();
                for (byte b : frame) {
                    out.write(b);
                    out.flush();
                    Thread.sleep(2);
                }
                Envelope resp = ProtocolCodec.decode(Net.readMessage(sock));
                Check.equal(MessageType.STATUS, resp.type(), "tipo");
                Check.equal("r-frag", resp.requestId(), "rid");
                // Dos mensajes v0.2 en un solo write: el servidor responde a ambos en orden.
                String a = ProtocolCodec.encode(Envelope.of(MessageType.PING, "r-a", "cli-21"));
                String b2 = ProtocolCodec.encode(Envelope.of(MessageType.PING, "r-b", "cli-21"));
                byte[] fa = FrameCodec.encode(FrameCodec.encodeUtf8(a));
                byte[] fb = FrameCodec.encode(FrameCodec.encodeUtf8(b2));
                byte[] both = new byte[fa.length + fb.length];
                System.arraycopy(fa, 0, both, 0, fa.length);
                System.arraycopy(fb, 0, both, fa.length, fb.length);
                Net.send(sock, both);
                Check.equal("r-a", ProtocolCodec.decode(Net.readMessage(sock)).requestId(), "1ª");
                Check.equal("r-b", ProtocolCodec.decode(Net.readMessage(sock)).requestId(), "2ª");
            } finally {
                s.close();
            }
        });

        t.add("P-22", "v0.1 y v0.2 alternados sobre la MISMA conexión; un error v0.2 no cierra la conexión", () -> {
            TcpServer s = startV2Server(2, 8);
            try (Socket sock = Net.connect(s.port())) {
                Check.equal("PONG", Net.request(sock, "PING"), "v0.1 PING");
                Check.equal("SENTINEL/0.2 type=PONG rid=r1 sid=java-v2",
                        Net.request(sock, "SENTINEL/0.2 type=PING rid=r1 sid=cli-22"), "v0.2 PING");
                Check.equal("ECHO SENTINEL/0.2 type=PING", Net.request(sock, "ECHO SENTINEL/0.2 type=PING"),
                        "ECHO con texto v0.2 sigue siendo v0.1");
                String err = Net.request(sock, "SENTINEL/0.2 type=PING rid=r2 sid=cli-22 foo=1");
                Check.isTrue(err.startsWith("SENTINEL/0.2 type=ERROR rid=r2 sid=java-v2 code=UNKNOWN_FIELD"), err);
                Check.equal(CommandHandler.UNKNOWN_COMMAND, Net.request(sock, "{\"cmd\":\"PING\"}"),
                        "JSON del hashgraph en este puerto: comando v0.1 desconocido");
                Check.equal(CommandHandler.UNKNOWN_COMMAND, Net.request(sock, "sentinel/0.2 type=PING rid=r3 sid=c"),
                        "prefijo en minúsculas no es v0.2");
                Envelope m = ProtocolCodec.decode(Net.request(sock, "SENTINEL/0.2 type=GET_METRICS rid=r4 sid=cli-22"));
                Check.equal("4", m.get("v1_requests"), "métrica v1_requests (PING, ECHO, JSON, minúsculas)");
                Check.equal("3", m.get("v2_requests"), "métrica v2_requests (incluye esta)");
                Check.equal("1", m.get("v2_errors"), "métrica v2_errors");
                Check.equal("PONG", Net.request(sock, "PING"), "la conexión sigue viva");
            } finally {
                s.close();
            }
        });

        t.add("P-23", "Concurrencia: 16 clientes x 100 peticiones mixtas + 1 cliente compartido por 8 hilos", 90_000, () -> {
            TcpServer s = startV2Server(24, 64); // un hilo por conexión: 17 conexiones persistentes
            ExecutorService pool = Executors.newFixedThreadPool(24);
            try {
                CountDownLatch go = new CountDownLatch(1);
                List<Future<Integer>> futures = new ArrayList<>();
                for (int i = 0; i < 16; i++) {
                    final int id = i;
                    futures.add(pool.submit(() -> {
                        go.await();
                        int ok = 0;
                        try (V2Client c = new V2Client(new TcpClient(Net.LOCALHOST, s.port(), FAST), "cli-" + id)) {
                            for (int k = 0; k < 100; k++) {
                                switch (k % 5) {
                                    case 0 -> Check.equal("PONG", c.transport().ping(), "v0.1");
                                    case 1 -> Check.equal(MessageType.PONG, c.ping().type(), "v0.2 PING");
                                    case 2 -> Check.equal(MessageType.STATUS, c.status().type(), "STATUS");
                                    case 3 -> Check.equal(MessageType.METRICS, c.metrics().type(), "METRICS");
                                    default -> {
                                        Envelope r = c.call(c.newRequest(MessageType.SUBMIT_EVENT, "event",
                                                sentinel.event.SyntheticEvent.of("evt-" + id + "-" + k, "sim-" + id,
                                                        1_767_225_600_000L + k, "synthetic.load", null).canonical()));
                                        Check.equal("NOT_IMPLEMENTED", r.get("code"), "SUBMIT");
                                    }
                                }
                                ok++;
                            }
                            Check.equal(1L, c.transport().connectionsOpened(), "conexión reutilizada por cliente " + id);
                        }
                        return ok;
                    }));
                }
                V2Client shared = new V2Client(new TcpClient(Net.LOCALHOST, s.port(), FAST), "cli-shared");
                AtomicInteger sharedOk = new AtomicInteger();
                for (int i = 0; i < 8; i++) {
                    futures.add(pool.submit(() -> {
                        go.await();
                        for (int k = 0; k < 100; k++) {
                            Envelope req = shared.newRequest(MessageType.PING);
                            Check.equal(req.requestId(), shared.callIdempotent(req).requestId(), "cliente compartido");
                            sharedOk.incrementAndGet();
                        }
                        return 0;
                    }));
                }
                go.countDown();
                int total = 0;
                for (Future<Integer> f : futures) {
                    total += f.get(80, TimeUnit.SECONDS);
                }
                shared.close();
                Check.equal(1_600, total, "peticiones correctas de 16 clientes");
                Check.equal(800, sharedOk.get(), "peticiones correctas del cliente compartido");
                Check.equal(1L, shared.transport().connectionsOpened(), "el cliente compartido nunca desincronizó su socket");
            } finally {
                pool.shutdownNow();
                s.close();
            }
            Check.isTrue(s.isTerminated(), "servidor terminado");
        });

        t.add("P-24b", "SUBMIT_EVENT nunca se reintenta: un solo envío aunque maxAttempts=3 y la conexión se corte", () -> {
            try (ScriptedPeer peer = new ScriptedPeer(m -> null); // cierra sin responder
                 V2Client c = new V2Client(new TcpClient(Net.LOCALHOST, peer.port(), new TcpClient.Options(2_000, 2_000, 3, 10)), "cli-24")) {
                Envelope req = c.newRequest(MessageType.SUBMIT_EVENT, "event", Vectors.EV_MIN.canonical());
                TransportException e = Check.throwsType(TransportException.class, () -> c.call(req), "conexión cortada");
                Check.equal(TransportException.Kind.CONNECTION_CLOSED, e.kind(), "tipo");
                Thread.sleep(200);
                Check.equal(1, peer.received.get(), "la escritura se envió exactamente una vez");
                // En cambio una lectura idempotente SÍ se reintenta y con el MISMO rid.
                Envelope ping = c.newRequest(MessageType.PING);
                Check.throwsType(TransportException.class, () -> c.callIdempotent(ping), "3 intentos fallidos");
                Thread.sleep(200);
                Check.equal(4, peer.received.get(), "1 SUBMIT + 3 intentos de PING");
            }
            List<String> rids = new java.util.concurrent.CopyOnWriteArrayList<>();
            try (ScriptedPeer peer = new ScriptedPeer(m -> {
                    rids.add(ridOf(m));
                    return null;
                });
                 V2Client c = new V2Client(new TcpClient(Net.LOCALHOST, peer.port(), new TcpClient.Options(2_000, 2_000, 3, 10)), "cli-24")) {
                Envelope ping = c.newRequest(MessageType.PING);
                Check.throwsType(TransportException.class, () -> c.callIdempotent(ping), "reintentos");
                Thread.sleep(200);
                Check.equal(List.of(ping.requestId(), ping.requestId(), ping.requestId()), List.copyOf(rids),
                        "los reintentos conservan el rid de la operación lógica");
            }
        });

        t.add("P-26", "Procesos Java reales: nodo Node + CLI Client (v0.1 y v0.2) y V2Client hacia el proceso", 90_000, () -> {
            int port = Net.freePort();
            String java = InteropTest.java();
            Process node = Procs.spawn("p26-node", List.of(java, "-cp", "build/java", "Node", Net.LOCALHOST,
                    String.valueOf(port), "--id", "java-p26"));
            InteropTest.waitReady(node, port, 20_000, "p26-node");
            String target = Net.LOCALHOST + ":" + port;
            Procs.Result v1 = Procs.run("p26-cli-ping", 20_000, List.of(java, "-cp", "build/java", "Client", target, "ping"));
            Check.isTrue(v1.finished() && v1.exitCode() == 0 && v1.output().contains("PING -> PONG"), "CLI ping: " + v1.output());
            Procs.Result st = Procs.run("p26-cli-status", 20_000, List.of(java, "-cp", "build/java", "Client", target, "status"));
            Check.isTrue(st.finished() && st.exitCode() == 0 && st.output().contains("type=STATUS")
                    && st.output().contains("sid=java-p26") && st.output().contains("algo=none"), "CLI status: " + st.output());
            Procs.Result sub = Procs.run("p26-cli-submit", 20_000, List.of(java, "-cp", "build/java", "Client", target, "submit-synthetic"));
            Check.isTrue(sub.finished() && sub.exitCode() == 3 && sub.output().contains("code=NOT_IMPLEMENTED"),
                    "CLI submit-synthetic (código 3 = ERROR v0.2 correlacionado): " + sub.output());
            try (V2Client c = new V2Client(new TcpClient(Net.LOCALHOST, port, FAST), "cli-p26")) {
                Envelope m = c.metrics();
                Check.equal("java-p26", m.senderId(), "sid del proceso");
                Check.isTrue(Long.parseLong(m.get("accepted")) >= 4, "el proceso contó las conexiones previas: " + m);
                Check.isTrue(Long.parseLong(m.get("v2_requests")) >= 3, "peticiones v0.2 contadas: " + m);
            }
            Check.isTrue(node.isAlive(), "el nodo sigue vivo tras todas las peticiones");
        });

        t.add("P-26b", "Cliente v0.2 hacia un nodo Python solo v0.1 (--v1-only): detecta que no implementa v0.2", 60_000, () -> {
            String py = InteropTest.python();
            if (py == null) {
                throw new TestRunner.Pending("Python 3 no disponible en PATH");
            }
            int port = Net.freePort();
            Process p = InteropTest.startPythonNode("p26b-python", py, port, "--v1-only");
            InteropTest.waitReady(p, port, 20_000, "p26b-python");
            try (V2Client c = new V2Client(new TcpClient(Net.LOCALHOST, port, FAST), "cli-p26b")) {
                TransportException e = Check.throwsType(TransportException.class, c::ping, "v0.2 contra nodo v0.1");
                Check.equal(TransportException.Kind.UNEXPECTED_RESPONSE, e.kind(), "tipo");
                Check.isTrue(e.getMessage().contains(V2Client.PEER_V1_ONLY), e.getMessage());
                Check.equal("PONG", c.transport().ping(), "el mismo cliente sigue hablando v0.1 con ese nodo");
            }
        });

        t.add("P-26c", "Proceso Python v0.2 real: V2Client Java y CLI interop-check (sin ACK sin consenso)", 90_000, () -> {
            String py = InteropTest.python();
            if (py == null) {
                throw new TestRunner.Pending("Python 3 no disponible en PATH");
            }
            int port = Net.freePort();
            Process p = InteropTest.startPythonNode("p26c-python", py, port, "--id", "py-p26c");
            InteropTest.waitReady(p, port, 20_000, "p26c-python");
            checkV2Peer(port, "py-p26c", "p26c");
        });

        t.add("P-26d", "Proceso Go v0.2 real: V2Client Java y CLI interop-check (sin ACK sin consenso)", 240_000, () -> {
            String go = InteropTest.go();
            if (go == null) {
                throw new TestRunner.Pending("Go no está instalado en esta máquina (go version falló)");
            }
            int port = Net.freePort();
            Process g = InteropTest.startGoNode("p26d-go", go, port, "-id", "go-p26d");
            InteropTest.waitReady(g, port, 150_000, "p26d-go");
            checkV2Peer(port, "go-p26d", "p26d");
        });
    }
}
