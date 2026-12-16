package sentinel.transport;

import static sentinel.testkit.Net.assertClosedByServer;
import static sentinel.testkit.Net.closeQuietly;
import static sentinel.testkit.Net.connect;
import static sentinel.testkit.Net.header;
import static sentinel.testkit.Net.request;
import static sentinel.testkit.Net.send;
import static sentinel.testkit.Net.startServer;
import static sentinel.testkit.Net.utf8;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import sentinel.testkit.Check;
import sentinel.testkit.Net;
import sentinel.testkit.TestRunner;

/** Pruebas del servidor TCP con sockets reales sobre 127.0.0.1 (casos C-01 a C-19 del plan). */
public final class TcpServerTest {
    private TcpServerTest() {
    }

    @FunctionalInterface
    private interface ServerBody {
        void run(TcpServer server) throws Exception;
    }

    /** Ejecuta {@code body} con un servidor de configuración por defecto y lo cierra siempre. */
    private static void withServer(ServerBody body) throws Exception {
        TcpServer server = startServer(b -> { });
        try {
            body.run(server);
        } finally {
            server.close();
        }
    }

    /** Tras un cierre por trama inválida, el servidor debe seguir atendiendo a otros clientes. */
    private static void assertStillServing(TcpServer server) throws IOException {
        try (Socket s = connect(server.port())) {
            Check.equal("PONG", request(s, "PING"), "el servidor sigue atendiendo");
        }
    }

    public static void register(TestRunner t) {
        t.suite("servidor");

        t.add("C-01", "PING -> PONG", () -> withServer(server -> {
            try (Socket s = connect(server.port())) {
                Check.equal("PONG", request(s, "PING"), "respuesta");
            }
        }));

        t.add("C-02", "ECHO con caracteres ASCII", () -> withServer(server -> {
            try (Socket s = connect(server.port())) {
                Check.equal("ECHO Hola UNI 2026-II !@#$%", request(s, "ECHO Hola UNI 2026-II !@#$%"), "eco");
            }
        }));

        t.add("C-03", "ECHO con caracteres Unicode (ñ, tildes, CJK, emoji)", () -> withServer(server -> {
            String m = "ECHO Ingeniería ñandú 日本語 😀 Ω";
            try (Socket s = connect(server.port())) {
                Check.equal(m, request(s, m), "eco Unicode");
            }
        }));

        t.add("C-04", "Comando desconocido -> ERROR UNKNOWN_COMMAND", () -> withServer(server -> {
            try (Socket s = connect(server.port())) {
                Check.equal("ERROR UNKNOWN_COMMAND", request(s, "BAD"), "BAD");
                Check.equal("ERROR UNKNOWN_COMMAND", request(s, "ping"), "minúsculas");
                Check.equal("PONG", request(s, "PING"), "la conexión sigue viva tras un comando desconocido");
            }
        }));

        t.add("C-05", "Cabecera fragmentada (2 + 1 + 1 bytes con pausas)", () -> withServer(server -> {
            byte[] body = utf8("PING");
            byte[] h = header(body.length);
            try (Socket s = connect(server.port())) {
                send(s, Arrays.copyOfRange(h, 0, 2));
                Thread.sleep(80);
                send(s, Arrays.copyOfRange(h, 2, 3));
                Thread.sleep(80);
                send(s, Arrays.copyOfRange(h, 3, 4));
                Thread.sleep(80);
                send(s, body);
                Check.equal("PONG", Net.readMessage(s), "respuesta tras cabecera fragmentada");
            }
        }));

        t.add("C-06", "Cuerpo fragmentado (3 segmentos con pausas)", () -> withServer(server -> {
            String m = "ECHO cuerpo fragmentado ñ";
            byte[] body = utf8(m);
            try (Socket s = connect(server.port())) {
                send(s, header(body.length));
                // corta en medio de la 'ñ' (2 bytes en UTF-8) para probar que se decodifica tras leer el cuerpo completo
                int cut = body.length - 1;
                send(s, Arrays.copyOfRange(body, 0, 5));
                Thread.sleep(80);
                send(s, Arrays.copyOfRange(body, 5, cut));
                Thread.sleep(80);
                send(s, Arrays.copyOfRange(body, cut, body.length));
                Check.equal(m, Net.readMessage(s), "eco tras cuerpo fragmentado");
            }
        }));

        t.add("C-07", "Múltiples tramas en una conexión (3 en un solo write + 200 seguidas)", () -> withServer(server -> {
            ByteArrayOutputStream burst = new ByteArrayOutputStream();
            for (String m : new String[] {"PING", "ECHO uno", "BAD"}) {
                burst.writeBytes(FrameCodec.encode(utf8(m)));
            }
            try (Socket s = connect(server.port())) {
                send(s, burst.toByteArray()); // tres tramas pegadas en el mismo segmento
                Check.equal("PONG", Net.readMessage(s), "1ra");
                Check.equal("ECHO uno", Net.readMessage(s), "2da");
                Check.equal("ERROR UNKNOWN_COMMAND", Net.readMessage(s), "3ra");
                for (int i = 0; i < 200; i++) {
                    Check.equal("ECHO n" + i, request(s, "ECHO n" + i), "petición " + i);
                }
            }
        }));

        t.add("C-08", "Trama de exactamente 65536 bytes (ECHO + relleno)", () -> withServer(server -> {
            String m = "ECHO " + "x".repeat(65536 - 5);
            Check.equal(65536, utf8(m).length, "tamaño de la petición");
            try (Socket s = connect(server.port())) {
                Check.equal(m, request(s, m), "eco de 65536 bytes");
            }
        }));

        t.add("C-09", "Longitud cero -> el servidor cierra la conexión", () -> withServer(server -> {
            try (Socket s = connect(server.port())) {
                send(s, header(0));
                assertClosedByServer(s, 3000, "longitud 0");
            }
            assertStillServing(server);
        }));

        t.add("C-10", "Longitud 65537 -> el servidor cierra la conexión", () -> withServer(server -> {
            try (Socket s = connect(server.port())) {
                send(s, header(65537));
                assertClosedByServer(s, 3000, "longitud 65537");
            }
            assertStillServing(server);
        }));

        t.add("C-11", "Cabecera unsigned fuera de rango (0x80000000, 0xFFFFFFFF) -> cierre", () -> withServer(server -> {
            for (long len : new long[] {0x80000000L, 0xFFFFFFFFL}) {
                try (Socket s = connect(server.port())) {
                    send(s, header(len));
                    assertClosedByServer(s, 3000, "longitud " + len);
                }
            }
            assertStillServing(server);
        }));

        t.add("C-12", "UTF-8 inválido (C3 28) -> cierre", () -> withServer(server -> {
            try (Socket s = connect(server.port())) {
                send(s, header(2));
                send(s, new byte[] {(byte) 0xC3, 0x28});
                assertClosedByServer(s, 3000, "UTF-8 inválido");
            }
            assertStillServing(server);
        }));

        t.add("C-13", "Desconexión del cliente a mitad de trama libera la conexión", () -> withServer(server -> {
            try (Socket s = connect(server.port())) {
                Check.equal("PONG", request(s, "PING"), "conexión establecida");
                send(s, header(10));
                send(s, utf8("abc")); // 3 de 10 bytes y se cierra
            }
            Check.eventually(() -> server.stats().open() == 0, 3000, "el servidor libera la conexión");
            assertStillServing(server);
        }));

        t.add("C-14", "Timeout de lectura del servidor (300 ms): conexión inactiva y trama incompleta", () -> {
            TcpServer server = startServer(b -> b.readTimeoutMs(300));
            try {
                try (Socket idle = connect(server.port())) {
                    long start = System.nanoTime();
                    assertClosedByServer(idle, 3000, "conexión inactiva");
                    long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                    Check.isTrue(ms >= 250, "no debe cerrar antes del timeout (cerró a los " + ms + " ms)");
                }
                try (Socket slow = connect(server.port())) {
                    send(slow, header(100));
                    send(slow, utf8("ECHO lento")); // nunca completa los 100 bytes
                    assertClosedByServer(slow, 3000, "trama incompleta (slowloris)");
                }
                Check.eventually(() -> server.stats().open() == 0, 2000, "conexiones liberadas");
            } finally {
                server.close();
            }
        });

        t.add("C-16", "32 conexiones simultáneas x 50 peticiones (payloads únicos)", 60_000, () -> withServer(server -> {
            int clients = 32;
            int perClient = 50;
            ExecutorService pool = Executors.newFixedThreadPool(clients);
            CountDownLatch go = new CountDownLatch(1);
            try {
                List<Future<Integer>> results = new ArrayList<>();
                for (int c = 0; c < clients; c++) {
                    int clientId = c;
                    results.add(pool.submit((Callable<Integer>) () -> {
                        try (Socket s = connect(server.port())) {
                            go.await();
                            for (int i = 0; i < perClient; i++) {
                                String m = "ECHO cliente-" + clientId + "-msg-" + i;
                                Check.equal(m, request(s, m), "respuesta propia de cada conexión");
                            }
                        }
                        return perClient;
                    }));
                }
                go.countDown(); // todas empiezan a la vez
                int total = 0;
                for (Future<Integer> f : results) {
                    total += f.get(30, TimeUnit.SECONDS);
                }
                Check.equal(clients * perClient, total, "peticiones completadas");
            } finally {
                pool.shutdownNow();
            }
            Check.eventually(() -> server.stats().open() == 0, 3000, "todas las conexiones liberadas");
        }));

        t.add("C-17a", "Saturación por límite de conexiones: la 3ra se rechaza y se cierra", () -> {
            TcpServer server = startServer(b -> b.workerThreads(4).queueCapacity(4).maxConnections(2));
            Socket c1 = null;
            Socket c2 = null;
            try {
                c1 = connect(server.port());
                c2 = connect(server.port());
                Check.equal("PONG", request(c1, "PING"), "c1 atendida");
                Check.equal("PONG", request(c2, "PING"), "c2 atendida");
                try (Socket c3 = connect(server.port())) {
                    assertClosedByServer(c3, 3000, "c3 debe ser rechazada");
                }
                Check.eventually(() -> server.stats().rejectedByLimit() == 1, 2000, "contador de rechazos por límite");
                Check.equal(2, server.stats().open(), "el socket rechazado no queda registrado");

                // C-18: recuperación de capacidad
                c1.close();
                Check.eventually(() -> server.stats().open() == 1, 3000, "c1 liberada");
                try (Socket c4 = connect(server.port())) {
                    Check.equal("PONG", request(c4, "PING"), "C-18: nueva conexión atendida tras liberar capacidad");
                }
            } finally {
                closeQuietly(c1);
                closeQuietly(c2);
                server.close();
            }
        });

        t.add("C-17b", "Saturación del pool: 1 hilo + cola 1 -> 2da espera en cola, 3ra rechazada", () -> {
            TcpServer server = startServer(b -> b.workerThreads(1).queueCapacity(1).maxConnections(10));
            Socket c1 = null;
            Socket c2 = null;
            try {
                c1 = connect(server.port());
                Check.equal("PONG", request(c1, "PING"), "c1 ocupa el único hilo");
                c2 = connect(server.port());
                Net.sendMessage(c2, "PING"); // queda en la cola: aún sin respuesta
                Check.eventually(() -> server.stats().queued() == 1, 2000, "c2 en la cola acotada");
                try (Socket c3 = connect(server.port())) {
                    assertClosedByServer(c3, 3000, "c3 rechazada: hilo ocupado y cola llena");
                }
                Check.equal(1L, server.stats().rejectedByQueue(), "contador de rechazos por cola");

                // C-18: al liberar el hilo, la conexión encolada se atiende
                c1.close();
                Check.equal("PONG", Net.readMessage(c2), "c2 atendida tras liberarse el hilo");
                Check.eventually(() -> server.stats().open() == 1, 2000, "solo c2 abierta");
            } finally {
                closeQuietly(c1);
                closeQuietly(c2);
                server.close();
            }
        });

        t.add("C-18", "Recuperación tras ráfaga de rechazos (40 intentos con límite 4)", 30_000, () -> {
            TcpServer server = startServer(b -> b.workerThreads(4).queueCapacity(0).maxConnections(4));
            List<Socket> held = new ArrayList<>();
            try {
                for (int i = 0; i < 4; i++) {
                    Socket s = connect(server.port());
                    Check.equal("PONG", request(s, "PING"), "conexión " + i + " atendida");
                    held.add(s);
                }
                for (int i = 0; i < 40; i++) {
                    try (Socket extra = connect(server.port())) {
                        assertClosedByServer(extra, 3000, "intento extra " + i);
                    }
                }
                Check.eventually(() -> server.stats().rejectedByLimit() == 40, 2000, "40 rechazos contabilizados");
                for (Socket s : held) {
                    s.close();
                }
                held.clear();
                Check.eventually(() -> server.stats().open() == 0, 3000, "capacidad liberada");
                for (int i = 0; i < 4; i++) {
                    Socket s = connect(server.port());
                    held.add(s);
                    Check.equal("PONG", request(s, "PING"), "capacidad completa recuperada (" + i + ")");
                }
            } finally {
                held.forEach(Net::closeQuietly);
                server.close();
            }
        });

        t.add("C-19", "Cierre ordenado: conexiones activas y encoladas cerradas, hilos terminados", () -> {
            TcpServer server = startServer(b -> b.workerThreads(1).queueCapacity(2).maxConnections(10));
            int port = server.port();
            Socket active = connect(port);
            Socket queued = connect(port);
            try {
                Check.equal("PONG", request(active, "PING"), "conexión activa");
                Check.eventually(() -> server.stats().queued() == 1, 2000, "una conexión en cola");

                long start = System.nanoTime();
                server.close();
                long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                Check.isTrue(ms < 3000, "close() no debe esperar al timeout (tardó " + ms + " ms)");

                assertClosedByServer(active, 2000, "conexión activa cerrada");
                assertClosedByServer(queued, 2000, "conexión encolada cerrada");
                Check.isTrue(server.workersTerminated(), "todos los hilos del pool terminaron");
                Check.isTrue(server.isTerminated(), "sin aceptador, hilos, sockets ni conexiones vivas");
                Check.equal(1L, server.stats().completed(), "la conexión activa cuenta como completada");
                Check.equal(1L, server.stats().discarded(), "la encolada se descartó sin atenderse");
                Check.isTrue(server.stats().balanced(), "contabilidad: " + server.stats());
                Check.equal(0, server.stats().open(), "registro de conexiones vacío");
                Check.isTrue(!server.isRunning(), "estado detenido");
                Check.isTrue(server.awaitStopped(1, TimeUnit.SECONDS), "awaitStopped libera");
                server.close(); // idempotente

                try (Socket after = new Socket()) {
                    Check.throwsType(IOException.class,
                            () -> after.connect(new InetSocketAddress(Net.LOCALHOST, port), 3000),
                            "el puerto ya no acepta conexiones");
                }
            } finally {
                closeQuietly(active);
                closeQuietly(queued);
                server.close();
            }
        });

        t.add("C-19b", "Puerto ocupado: start() falla con excepción controlada", () -> withServer(server -> {
            TcpServer second = new TcpServer(sentinel.config.NodeConfig.builder().nodeId("dup")
                    .host(Net.LOCALHOST).port(server.port()).logLevel("OFF").build(),
                    new sentinel.protocol.CommandHandler());
            Check.throwsType(java.net.BindException.class, second::start, "bind sobre puerto en uso");
            Check.isTrue(second.workersTerminated(), "el pool del servidor fallido se libera");
            second.close(); // idempotente tras un start() fallido
        }));
    }
}
