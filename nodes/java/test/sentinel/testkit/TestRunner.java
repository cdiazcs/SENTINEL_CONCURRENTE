package sentinel.testkit;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Ejecutor de pruebas mínimo, solo con la biblioteca estándar (sin JUnit).
 *
 * <ul>
 *   <li>Cada prueba corre en un hilo propio con timeout. Si vence, se cancela con
 *       interrupción, se marca FAIL y se continúa con las demás.</li>
 *   <li>Tras <b>cada</b> prueba se terminan los procesos externos que haya dejado vivos
 *       ({@link Procs#killAll()}), incluso si venció su timeout.</li>
 *   <li>{@link Pending} marca una prueba como PENDING: <b>nunca</b> cuenta como PASS.</li>
 *   <li>Cada prueba es independiente: ninguna depende del resultado de otra, de modo que
 *       un filtro no produce falsos PASS o FAIL.</li>
 *   <li>Código de salida: 0 sin fallos, 1 con algún FAIL, 2 si el filtro no seleccionó ninguna prueba.</li>
 * </ul>
 */
public final class TestRunner {
    public enum Status { PASS, FAIL, PENDING }

    @FunctionalInterface
    public interface Body {
        void run() throws Exception;
    }

    /** Lanzar desde una prueba para marcarla como PENDING con un motivo. */
    public static final class Pending extends RuntimeException {
        public Pending(String reason) {
            super(reason);
        }
    }

    public record Result(String id, String suite, String name, Status status, long millis, String detail) {}

    private record Case(String id, String suite, String name, long timeoutMs, Body body) {}

    private final List<Case> cases = new ArrayList<>();
    private final List<Result> results = new ArrayList<>();
    private final StringBuilder failureTraces = new StringBuilder();
    private final boolean quiet;
    private String currentSuite = "general";

    public TestRunner() {
        this(false);
    }

    /** @param quiet no imprime cada resultado (usado al probar el propio runner). */
    public TestRunner(boolean quiet) {
        this.quiet = quiet;
    }

    public void suite(String name) {
        currentSuite = name;
    }

    public void add(String id, String name, Body body) {
        add(id, name, 20_000, body);
    }

    public void add(String id, String name, long timeoutMs, Body body) {
        cases.add(new Case(id, currentSuite, name, timeoutMs, body));
    }

    /** Ejecuta las pruebas cuyo id, suite o nombre contengan {@code filter} (o todas si es null). */
    public List<Result> run(String filter) {
        for (Case c : cases) {
            if (filter != null && !matches(c, filter)) {
                continue;
            }
            Result r = runOne(c);
            results.add(r);
            if (!quiet) {
                System.out.println(String.format(Locale.ROOT, "[%-7s] %-6s %-10s %-60s %6d ms%s",
                        r.status(), r.id(), r.suite(), r.name(), r.millis(),
                        r.detail().isEmpty() ? "" : "  -> " + r.detail()));
            }
        }
        return results;
    }

    private static boolean matches(Case c, String filter) {
        String f = filter.toLowerCase(Locale.ROOT);
        return c.id().toLowerCase(Locale.ROOT).contains(f)
                || c.suite().toLowerCase(Locale.ROOT).contains(f)
                || c.name().toLowerCase(Locale.ROOT).contains(f);
    }

    private Result runOne(Case c) {
        ExecutorService single = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "test-" + c.id());
            t.setDaemon(true); // una prueba que ignore la interrupción no impide terminar la JVM
            return t;
        });
        long start = System.nanoTime();
        Status status;
        String detail;
        Future<?> f = single.submit(() -> {
            c.body().run();
            return null;
        });
        try {
            f.get(c.timeoutMs(), TimeUnit.MILLISECONDS);
            status = Status.PASS;
            detail = "";
        } catch (TimeoutException e) {
            f.cancel(true);
            status = Status.FAIL;
            detail = "timeout de prueba (" + c.timeoutMs() + " ms)";
            recordTrace(c, "timeout", null);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Pending p) {
                status = Status.PENDING;
                detail = p.getMessage();
            } else {
                status = Status.FAIL;
                detail = cause.getClass().getSimpleName() + ": " + cause.getMessage();
                recordTrace(c, detail, cause);
            }
        } catch (InterruptedException e) {
            f.cancel(true);
            Thread.currentThread().interrupt();
            status = Status.FAIL;
            detail = "interrumpida";
        } finally {
            single.shutdownNow();
        }
        int orphans = Procs.killAll();
        if (orphans > 0) {
            detail = (detail.isEmpty() ? "" : detail + "; ") + orphans + " proceso(s) externo(s) terminados por el runner";
        }
        return new Result(c.id(), c.suite(), c.name(), status, elapsed(start), detail);
    }

    private void recordTrace(Case c, String detail, Throwable cause) {
        failureTraces.append("=== ").append(c.id()).append(" ").append(c.name()).append('\n').append(detail).append('\n');
        if (cause != null) {
            StringWriter sw = new StringWriter();
            cause.printStackTrace(new PrintWriter(sw));
            failureTraces.append(sw);
            if (Boolean.getBoolean("sentinel.test.stacktraces")) {
                System.out.println(sw);
            }
        }
        failureTraces.append('\n');
    }

    private static long elapsed(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    /** Ids de los casos registrados hasta ahora, en orden. */
    public List<String> ids() {
        return cases.stream().map(Case::id).toList();
    }

    public List<Result> results() {
        return List.copyOf(results);
    }

    public long count(Status s) {
        return results.stream().filter(r -> r.status() == s).count();
    }

    public int exitCode() {
        if (results.isEmpty()) {
            return 2;
        }
        return count(Status.FAIL) == 0 ? 0 : 1;
    }

    public void printSummary() {
        System.out.println();
        if (results.isEmpty()) {
            System.out.println("NINGUNA prueba coincide con el filtro: no hay nada aprobado (código de salida 2).");
            return;
        }
        System.out.printf(Locale.ROOT, "Total ejecutadas: %d | PASS: %d | FAIL: %d | PENDING: %d%n",
                results.size(), count(Status.PASS), count(Status.FAIL), count(Status.PENDING));
        if (count(Status.PENDING) > 0) {
            System.out.println("Las pruebas PENDING no se ejecutaron por completo y NO cuentan como aprobadas.");
        }
    }

    /**
     * Guarda los resultados como tabla Markdown en
     * build/test-reports/java-transport-&lt;plataforma&gt;-&lt;fecha&gt;[-filtro].md, de modo que las
     * corridas de Windows y Ubuntu (o dos corridas seguidas) no se sobrescriben. Si hubo
     * FAIL, las trazas van a un archivo .failures.log con el mismo nombre.
     */
    public Path writeReport(String environment, String filter) throws IOException {
        String stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS"));
        String suffix = filter == null ? "" : "-filtro-" + filter.replaceAll("[^A-Za-z0-9_-]+", "_");
        String base = "java-transport-" + Procs.platformTag() + "-" + stamp + suffix;
        Path dir = Path.of("build", "test-reports");
        Files.createDirectories(dir);

        StringBuilder sb = new StringBuilder();
        sb.append("# Resultados de pruebas — transporte Java\n\n");
        sb.append("Fecha: ").append(LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME)).append("\n\n");
        sb.append(environment).append("\n\n");
        sb.append("| ID | Suite | Prueba | Estado | ms | Detalle |\n|---|---|---|---|---|---|\n");
        for (Result r : results) {
            sb.append("| ").append(r.id()).append(" | ").append(r.suite()).append(" | ")
                    .append(r.name()).append(" | ").append(r.status()).append(" | ")
                    .append(r.millis()).append(" | ").append(r.detail().replace("|", "\\|")).append(" |\n");
        }
        sb.append(String.format(Locale.ROOT, "%nTotal: %d | PASS: %d | FAIL: %d | PENDING: %d (PENDING no cuenta como aprobado)%n",
                results.size(), count(Status.PASS), count(Status.FAIL), count(Status.PENDING)));
        Path report = dir.resolve(base + ".md");
        Files.writeString(report, sb.toString(), StandardCharsets.UTF_8);
        if (failureTraces.length() > 0) {
            Files.writeString(dir.resolve(base + ".failures.log"), failureTraces.toString(), StandardCharsets.UTF_8);
        }
        return report;
    }
}
