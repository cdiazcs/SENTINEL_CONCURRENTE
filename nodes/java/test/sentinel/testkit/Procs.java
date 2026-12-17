package sentinel.testkit;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/**
 * Procesos externos lanzados por las pruebas.
 *
 * <ul>
 *   <li>Cada proceso se <b>registra</b> al crearse. El runner llama a {@link #killAll()}
 *       después de cada prueba (también si venció su timeout) y un shutdown hook lo hace
 *       al salir de la JVM: no quedan procesos huérfanos.</li>
 *   <li>Solo se terminan procesos de este registro y sus descendientes
 *       ({@code go run} lanza el binario compilado como hijo). Nunca se busca por nombre.</li>
 *   <li>La salida se redirige a un archivo, nunca a un pipe: un pipe lleno bloquearía al
 *       hijo, y leerlo con {@code readAllBytes()} bloquearía la prueba hasta que el hijo
 *       termine. El archivo se lee solo después de que el proceso terminó.</li>
 * </ul>
 */
public final class Procs {
    private static final List<Process> TRACKED = new CopyOnWriteArrayList<>();

    static {
        Runtime.getRuntime().addShutdownHook(new Thread(Procs::killAll, "test-procs-cleanup"));
    }

    private Procs() {
    }

    /** Resultado de un proceso que se esperó hasta su fin (o hasta el timeout). */
    public record Result(boolean finished, int exitCode, String output) {}

    /** Identifica la plataforma para separar reportes y logs (windows, linux, linux-wsl...). */
    public static String platformTag() {
        String os = System.getProperty("os.name", "os").toLowerCase(Locale.ROOT);
        String tag;
        if (os.contains("win")) {
            tag = "windows";
        } else if (os.contains("linux")) {
            tag = isWsl() ? "linux-wsl" : "linux";
        } else {
            tag = os.replaceAll("[^a-z0-9]+", "-");
        }
        return tag + "-jdk" + Runtime.version().feature();
    }

    private static boolean isWsl() {
        try {
            return Files.readString(Path.of("/proc/version")).toLowerCase(Locale.ROOT).contains("microsoft");
        } catch (IOException | RuntimeException e) {
            return false;
        }
    }

    /** Directorio de logs de procesos de esta plataforma: build/test-logs/&lt;plataforma&gt;/. */
    public static Path logDir() {
        return Path.of("build", "test-logs", platformTag());
    }

    /** Lanza un proceso de larga duración (p. ej. un nodo) con salida a build/test-logs/&lt;plataforma&gt;/&lt;name&gt;.log. */
    public static Process spawn(String name, List<String> command) throws IOException {
        Files.createDirectories(logDir());
        File log = logDir().resolve(name + ".log").toFile();
        Process p = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(log)
                .start();
        TRACKED.add(p);
        return p;
    }

    /**
     * Ejecuta un comando corto y espera como máximo {@code timeoutMs}. Si no termina,
     * se destruye (con sus descendientes) y {@code finished} es false. Nunca bloquea más
     * que el timeout (más una espera acotada de destrucción).
     */
    public static Result run(String name, long timeoutMs, List<String> command) throws IOException, InterruptedException {
        Process p = spawn(name, command);
        boolean finished = p.waitFor(timeoutMs, TimeUnit.MILLISECONDS);
        if (!finished) {
            kill(p);
        }
        TRACKED.remove(p);
        String out = readLog(name);
        return new Result(finished, finished ? p.exitValue() : -1, out);
    }

    public static String readLog(String name) {
        try {
            // Decodificación tolerante: en Windows el hijo puede escribir acentos en la página de códigos local.
            return new String(Files.readAllBytes(logDir().resolve(name + ".log")), StandardCharsets.UTF_8);
        } catch (IOException e) {
            return "(sin log)";
        }
    }

    /** Termina el proceso y sus descendientes; espera de forma acotada. */
    public static void kill(Process p) {
        if (p == null) {
            return;
        }
        List<ProcessHandle> children = new ArrayList<>();
        p.descendants().forEach(children::add);
        children.forEach(ProcessHandle::destroyForcibly);
        p.destroyForcibly();
        try {
            p.waitFor(5, TimeUnit.SECONDS);
            for (ProcessHandle c : children) {
                c.onExit().get(5, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception ignored) {
            // espera de mejor esfuerzo
        }
        TRACKED.remove(p);
    }

    /** Termina todos los procesos registrados que sigan vivos. Devuelve cuántos había. */
    public static int killAll() {
        int alive = 0;
        for (Process p : TRACKED) {
            if (p.isAlive() || p.descendants().findAny().isPresent()) {
                alive++;
            }
            kill(p);
        }
        TRACKED.clear();
        return alive;
    }

    /** Procesos registrados aún vivos (para pruebas del propio runner). */
    public static long aliveCount() {
        return TRACKED.stream().filter(Process::isAlive).count();
    }
}
