package sentinel.testkit;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Pruebas del propio runner: limpieza de procesos, PENDING y filtros. */
public final class RunnerSelfTest {
    private RunnerSelfTest() {
    }

    static String java() {
        return ProcessHandle.current().info().command().orElse("java");
    }

    public static void register(TestRunner t) {
        t.suite("runner");

        t.add("R-09", "Runner: proceso externo de una prueba que vence su timeout se termina", 30_000, () -> {
            AtomicReference<Process> spawned = new AtomicReference<>();
            TestRunner inner = new TestRunner(true);
            inner.add("X-1", "prueba colgada", 1000, () -> {
                // Nodo Java real como proceso de larga duración (puerto efímero).
                spawned.set(Procs.spawn("r09-orphan",
                        List.of(java(), "-cp", "build/java", "Node", Net.LOCALHOST, "0", "--log-level", "OFF")));
                Thread.sleep(60_000); // excede el timeout de 1 s
            });
            List<TestRunner.Result> rs = inner.run(null);
            Check.equal(1, rs.size(), "una prueba");
            Check.equal(TestRunner.Status.FAIL, rs.get(0).status(), "timeout => FAIL");
            Check.isTrue(rs.get(0).detail().contains("timeout"), "detalle: " + rs.get(0).detail());
            Process p = spawned.get();
            Check.isTrue(p != null, "la prueba lanzó el proceso");
            Check.isTrue(p.waitFor(5, TimeUnit.SECONDS), "el proceso huérfano fue terminado por el runner");
            Check.isTrue(rs.get(0).detail().contains("terminados por el runner"), "queda registrado: " + rs.get(0).detail());
            Check.equal(0L, Procs.aliveCount(), "registro de procesos vacío");
        });

        t.add("R-10", "Runner: PENDING no cuenta como PASS; filtro vacío => código 2; FAIL => código 1", () -> {
            TestRunner inner = new TestRunner(true);
            inner.add("X-2", "pendiente", () -> {
                throw new TestRunner.Pending("motivo");
            });
            inner.add("X-3", "falla", () -> {
                throw new AssertionError("x");
            });
            inner.add("X-4", "pasa", () -> { });

            TestRunner onlyPending = new TestRunner(true);
            onlyPending.add("X-2", "pendiente", () -> {
                throw new TestRunner.Pending("motivo");
            });
            onlyPending.run(null);
            Check.equal(0L, onlyPending.count(TestRunner.Status.PASS), "PENDING no es PASS");
            Check.equal(1L, onlyPending.count(TestRunner.Status.PENDING), "PENDING contado aparte");

            TestRunner none = new TestRunner(true);
            none.add("X-4", "pasa", () -> { });
            none.run("no-existe");
            Check.equal(2, none.exitCode(), "filtro sin coincidencias => 2 (no es un éxito)");

            inner.run(null);
            Check.equal(1, inner.exitCode(), "con un FAIL => 1");
            Check.equal(1L, inner.count(TestRunner.Status.PASS), "un PASS");
        });
    }
}
