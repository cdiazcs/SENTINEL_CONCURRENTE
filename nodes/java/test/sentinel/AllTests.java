package sentinel;

import java.nio.file.Path;

import sentinel.interop.InteropTest;
import java.util.List;
import java.util.Set;

import sentinel.protocol.CommandAndConfigTest;
import sentinel.protocol.v2.ProtocolV2Test;
import sentinel.protocol.v2.V2NetworkTest;
import sentinel.protocol.v2.VectorConformanceTest;
import sentinel.testkit.Procs;
import sentinel.testkit.RunnerSelfTest;
import sentinel.testkit.TestRunner;
import sentinel.transport.AuditRegressionTest;
import sentinel.transport.FrameCodecTest;
import sentinel.transport.TcpClientTest;
import sentinel.transport.TcpServerTest;
import sentinel.util.Log;

/**
 * Punto de entrada de las pruebas del transporte Java.
 *
 * <p>Uso (desde la raíz del repositorio; los scripts lo hacen):
 * {@code build.ps1 -Test [-Filter texto]} o {@code build.sh --test [texto]}.
 * El filtro selecciona pruebas cuyo id, suite o nombre contengan el texto.
 *
 * <p>Código de salida: 0 sin fallos, 1 con algún FAIL, 2 si el filtro no seleccionó nada.
 */
public final class AllTests {
    private AllTests() {
    }

    public static void main(String[] args) throws Exception {
        Log.setLevel(Log.parseLevel(System.getProperty("sentinel.log", "OFF")));
        TestRunner t = new TestRunner();
        FrameCodecTest.register(t);
        CommandAndConfigTest.register(t);
        TcpServerTest.register(t);
        TcpClientTest.register(t);
        AuditRegressionTest.register(t);
        RunnerSelfTest.register(t);
        InteropTest.register(t);
        List<String> phaseOne = t.ids(); // los 63 casos de la Fase I / I-F

        // Fase II-A: protocolo v0.2
        ProtocolV2Test.register(t);
        V2NetworkTest.register(t);
        VectorConformanceTest.register(t);
        registerRegression(t, phaseOne);

        String filter = args.length > 0 ? args[0] : null;
        t.run(filter);
        t.printSummary();

        String env = "Entorno: Java " + System.getProperty("java.version")
                + " (" + System.getProperty("java.vendor") + "), SO " + System.getProperty("os.name")
                + " " + System.getProperty("os.version") + ", plataforma=" + Procs.platformTag()
                + ", filtro=" + (filter == null ? "ninguno" : filter);
        Path report = t.writeReport(env, filter);
        System.out.println("Reporte: " + report.toAbsolutePath());
        System.exit(t.exitCode());
    }

    /**
     * P-27: la Fase II-A no rompe la Fase I. Se registra al final y examina los resultados
     * de los casos anteriores ejecutados en ESTA misma corrida (no los repite).
     */
    static void registerRegression(TestRunner t, List<String> phaseOne) {
        t.suite("regresion");
        t.add("P-27", "Regresión completa de la Fase I e I-F en la misma corrida (" + phaseOne.size() + " casos)", () -> {
            Set<String> ids = Set.copyOf(phaseOne);
            List<TestRunner.Result> old = t.results().stream().filter(r -> ids.contains(r.id())).toList();
            if (old.size() < phaseOne.size()) {
                throw new TestRunner.Pending("el filtro ejecutó " + old.size() + " de " + phaseOne.size()
                        + " casos anteriores; ejecutar la suite completa");
            }
            List<String> failed = old.stream().filter(r -> r.status() == TestRunner.Status.FAIL).map(TestRunner.Result::id).toList();
            if (!failed.isEmpty()) {
                throw new AssertionError("casos de la Fase I en FAIL: " + failed);
            }
        });
    }
}
