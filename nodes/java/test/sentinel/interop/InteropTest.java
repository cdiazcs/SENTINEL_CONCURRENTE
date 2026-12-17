package sentinel.interop;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import sentinel.testkit.Check;
import sentinel.testkit.Net;
import sentinel.testkit.Procs;
import sentinel.testkit.TestRunner;
import sentinel.transport.TcpClient;
import sentinel.transport.TransportException;

/**
 * Pruebas de interoperabilidad con <b>procesos reales</b> de los otros lenguajes.
 * No se modifica ningún archivo de Python ni de Go: solo se ejecutan tal como están.
 *
 * <ul>
 *   <li>Todos los procesos se lanzan con {@link Procs}: salida a archivo, esperas acotadas
 *       y terminación garantizada (también si la prueba vence su timeout).</li>
 *   <li>Cada prueba levanta sus propios nodos: ninguna depende de otra, así que cualquier
 *       filtro da el mismo resultado que la suite completa.</li>
 *   <li>Si Python o Go no están instalados, la prueba queda PENDING (no PASS).</li>
 * </ul>
 * Requiere ejecutarse desde la raíz del repositorio (los scripts build.* lo hacen).
 */
public final class InteropTest {
    private InteropTest() {
    }

    // ------------------------------------------------------------------ detección de herramientas

    private static volatile String pythonExe;
    private static volatile String goExe;
    private static volatile boolean detected;

    /** Detecta Python 3 y Go una sola vez por corrida. */
    private static synchronized void detect() throws IOException, InterruptedException {
        if (detected) {
            return;
        }
        // En Ubuntu suele ser python3; en Windows, python (python3 puede ser el alias de la Microsoft Store).
        pythonExe = findExecutable("detect-python", List.of("python3", "python"), "--version", "Python 3");
        goExe = findExecutable("detect-go", List.of("go"), "version", "go version");
        detected = true;
    }

    /**
     * Devuelve el primer candidato que responda como se espera. La salida se lee del
     * archivo de log solo cuando el proceso ya terminó; si no termina en 15 s se destruye.
     */
    static String findExecutable(String logName, List<String> candidates, String arg, String expectedPrefix)
            throws InterruptedException {
        for (String exe : candidates) {
            try {
                Procs.Result r = Procs.run(logName, 15_000, List.of(exe, arg));
                if (r.finished() && r.exitCode() == 0 && r.output().trim().startsWith(expectedPrefix)) {
                    return exe;
                }
            } catch (IOException e) {
                // ejecutable inexistente: probar el siguiente
            }
        }
        return null;
    }

    public static String python() throws IOException, InterruptedException {
        detect();
        return pythonExe;
    }

    public static String go() throws IOException, InterruptedException {
        detect();
        return goExe;
    }

    public static String java() {
        return ProcessHandle.current().info().command().orElse("java");
    }

    // ------------------------------------------------------------------ nodos

    static Process startJavaNode(String logName, int port) throws IOException {
        return Procs.spawn(logName, List.of(java(), "-cp", "build/java", "Node", Net.LOCALHOST, String.valueOf(port)));
    }

    public static Process startPythonNode(String logName, String py, int port, String... extra) throws IOException {
        List<String> cmd = new ArrayList<>(List.of(py, "nodes/python/node.py", "--host", Net.LOCALHOST,
                "--port", String.valueOf(port)));
        cmd.addAll(List.of(extra));
        return Procs.spawn(logName, cmd);
    }

    public static Process startGoNode(String logName, String go, int port, String... extra) throws IOException {
        List<String> cmd = new ArrayList<>(List.of(go, "run", "nodes/go/main.go", "-host", Net.LOCALHOST,
                "-port", String.valueOf(port)));
        cmd.addAll(List.of(extra));
        return Procs.spawn(logName, cmd);
    }

    /** Espera a que el nodo responda PING; falla con el final del log si el proceso muere antes. */
    public static void waitReady(Process p, int port, long timeoutMs, String logName) throws Exception {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        TcpClient.Options quick = new TcpClient.Options(500, 1000, 1, 0);
        while (System.nanoTime() < deadline) {
            if (!p.isAlive()) {
                throw new AssertionError("el proceso terminó (código " + p.exitValue() + "). Log: " + tail(logName));
            }
            try (TcpClient c = new TcpClient(Net.LOCALHOST, port, quick)) {
                if ("PONG".equals(c.ping())) {
                    return;
                }
            } catch (TransportException e) {
                Thread.sleep(150);
            }
        }
        throw new AssertionError("el nodo no respondió en " + timeoutMs + " ms. Log: " + tail(logName));
    }

    public static String tail(String logName) {
        String s = Procs.readLog(logName);
        return s.length() > 1500 ? s.substring(s.length() - 1500) : s;
    }

    /** Ejecuta tests/smoke.py SIN modificar contra los destinos dados; verifica código 0 y "PASS:". */
    static void runOriginalSmoke(String py, String logName, List<String> targets) throws Exception {
        List<String> cmd = new ArrayList<>(List.of(py, "tests/smoke.py", "--targets"));
        cmd.addAll(targets);
        Procs.Result r = Procs.run(logName, 60_000, cmd);
        Check.isTrue(r.finished(), "smoke.py terminó dentro de 60 s (se destruyó si no)");
        Check.equal(0, r.exitCode(), "código de salida de smoke.py. Salida: " + r.output());
        Check.isTrue(r.output().contains("PASS:"), "smoke.py reporta PASS");
        System.out.println("        " + logName + ": " + r.output().strip().replace("\r", "").replace("\n", " | "));
    }

    // SHA-256 de tests/smoke.py (con fin de línea LF); si se cambia smoke.py a propósito, actualizar este valor.
    static final String SMOKE_SHA256 = "a4f6e2e3b890e92ccd674a68ee92521fd29be2108cd51a902651b5abcabc9e15";

    /** Verifica, sin git ni procesos externos, que tests/smoke.py es el original (hash SHA-256). */
    static void assertSmokeUnmodified() throws Exception {
        byte[] raw = Files.readAllBytes(Path.of("tests", "smoke.py"));
        // Se normaliza CRLF a LF para que un checkout de Windows con autocrlf dé el mismo hash.
        byte[] lf = new String(raw, StandardCharsets.UTF_8).replace("\r\n", "\n").getBytes(StandardCharsets.UTF_8);
        String actual = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(lf));
        Check.isTrue(SMOKE_SHA256.equals(actual),
                "tests/smoke.py cambió (SHA-256 esperado " + SMOKE_SHA256 + ", obtenido " + actual + "). "
                + "Si el cambio es intencional, copie el valor obtenido en InteropTest.SMOKE_SHA256.");
    }

    /** Batería común: la misma para Python, Java y Go, porque el contrato es el mismo. */
    static void exerciseNode(int port, String label) throws Exception {
        try (TcpClient c = new TcpClient(Net.LOCALHOST, port)) {
            Check.equal("PONG", c.ping(), label + " PING");
            Check.equal("ECHO Hola UNI", c.echo("Hola UNI"), label + " ECHO ASCII");
            Check.equal("ECHO Ingeniería ñandú 日本 😀", c.echo("Ingeniería ñandú 日本 😀"), label + " ECHO Unicode");
            Check.equal("ERROR UNKNOWN_COMMAND", c.request("BAD"), label + " desconocido");
            String big = "x".repeat(65536 - 5);
            Check.equal("ECHO " + big, c.echo(big), label + " trama de 65536 bytes");
            for (int i = 0; i < 100; i++) {
                Check.equal("ECHO r" + i, c.echo("r" + i), label + " reutilización " + i);
            }
            Check.equal(1L, c.connectionsOpened(), label + ": una sola conexión reutilizada");
        }
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Future<Integer>> fs = new ArrayList<>();
            for (int k = 0; k < 8; k++) {
                int id = k;
                fs.add(pool.submit((Callable<Integer>) () -> {
                    try (TcpClient c = new TcpClient(Net.LOCALHOST, port)) {
                        for (int i = 0; i < 25; i++) {
                            Check.equal("ECHO c" + id + "-" + i, c.echo("c" + id + "-" + i), label + " concurrente");
                        }
                    }
                    return 25;
                }));
            }
            int total = 0;
            for (Future<Integer> f : fs) {
                total += f.get(30, TimeUnit.SECONDS);
            }
            Check.equal(200, total, label + ": peticiones concurrentes");
        } finally {
            pool.shutdownNow();
        }
    }

    // ------------------------------------------------------------------ pruebas

    public static void register(TestRunner t) {
        t.suite("interop");

        t.add("C-20b", "Cliente Java -> proceso Java (entrada compatible: Node host puerto)", 60_000, () -> {
            int port = Net.freePort();
            Process p = startJavaNode("c20b-java", port);
            try {
                waitReady(p, port, 20_000, "c20b-java");
                long bannerDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (p.isAlive() && !Procs.readLog("c20b-java").contains("Java TCP " + Net.LOCALHOST + ":" + port)
                        && System.nanoTime() < bannerDeadline) {
                    Thread.sleep(10);
                }
                Check.isTrue(Procs.readLog("c20b-java").contains("Java TCP " + Net.LOCALHOST + ":" + port),
                        "conserva la línea de arranque de v0.1");
                exerciseNode(port, "Java");
            } finally {
                Procs.kill(p);
            }
        });

        t.add("C-19c", "Proceso Node: SIGTERM ejecuta el cierre ordenado (shutdown hook)", 60_000, () -> {
            if (System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win")) {
                throw new TestRunner.Pending("en Windows Process.destroy() usa TerminateProcess (sin señal); "
                        + "verificar con Ctrl+C manualmente o ejecutar en Ubuntu");
            }
            int port = Net.freePort();
            Process p = startJavaNode("c19c-sigterm", port);
            try {
                waitReady(p, port, 20_000, "c19c-sigterm");
                p.destroy(); // SIGTERM en Linux/macOS
                Check.isTrue(p.waitFor(10, TimeUnit.SECONDS), "el proceso terminó tras SIGTERM");
                Check.isTrue(Procs.readLog("c19c-sigterm").contains("servidor detenido"),
                        "el shutdown hook cerró el servidor por completo. Log: " + tail("c19c-sigterm"));
            } finally {
                Procs.kill(p);
            }
        });

        t.add("C-21", "Cliente Java -> nodo Python (nodes/python/node.py sin cambios)", 60_000, () -> {
            String py = python();
            if (py == null) {
                throw new TestRunner.Pending("Python 3 no disponible en PATH");
            }
            int port = Net.freePort();
            Process p = startPythonNode("c21-python", py, port);
            try {
                waitReady(p, port, 20_000, "c21-python");
                exerciseNode(port, "Python");
            } finally {
                Procs.kill(p);
            }
        });

        t.add("C-22", "Cliente Java -> nodo Go (go run nodes/go/main.go sin cambios)", 180_000, () -> {
            String go = go();
            if (go == null) {
                throw new TestRunner.Pending("Go no está instalado en esta máquina (go version falló)");
            }
            int port = Net.freePort();
            Process p = startGoNode("c22-go", go, port);
            try {
                waitReady(p, port, 150_000, "c22-go"); // incluye la compilación de go run
                exerciseNode(port, "Go");
            } finally {
                Procs.kill(p);
            }
        });

        t.add("C-23", "tests/smoke.py original contra Node Java + nodo Python", 120_000, () -> {
            String py = python();
            if (py == null) {
                throw new TestRunner.Pending("Python 3 no disponible: no se puede ejecutar smoke.py");
            }
            assertSmokeUnmodified();
            int javaPort = Net.freePort();
            Process j = startJavaNode("c23-java", javaPort);
            Process p = null;
            try {
                waitReady(j, javaPort, 20_000, "c23-java");
                int pyPort = Net.freePort();
                p = startPythonNode("c23-python", py, pyPort);
                waitReady(p, pyPort, 20_000, "c23-python");
                runOriginalSmoke(py, "c23-smoke", List.of(Net.LOCALHOST + ":" + javaPort, Net.LOCALHOST + ":" + pyPort));
            } finally {
                Procs.kill(j);
                Procs.kill(p);
            }
        });

        t.add("C-23-go", "tests/smoke.py original contra Node Java + nodo Go (independiente de C-23)", 240_000, () -> {
            String py = python();
            String go = go();
            if (go == null) {
                throw new TestRunner.Pending("Go no instalado: no se puede incluir el nodo Go en smoke.py");
            }
            if (py == null) {
                throw new TestRunner.Pending("Python 3 no disponible: no se puede ejecutar smoke.py");
            }
            assertSmokeUnmodified();
            int javaPort = Net.freePort();
            Process j = startJavaNode("c23go-java", javaPort);
            Process g = null;
            try {
                waitReady(j, javaPort, 20_000, "c23go-java");
                int goPort = Net.freePort();
                g = startGoNode("c23go-go", go, goPort);
                waitReady(g, goPort, 150_000, "c23go-go");
                runOriginalSmoke(py, "c23go-smoke", List.of(Net.LOCALHOST + ":" + javaPort, Net.LOCALHOST + ":" + goPort));
            } finally {
                Procs.kill(j);
                Procs.kill(g);
            }
        });
    }
}
