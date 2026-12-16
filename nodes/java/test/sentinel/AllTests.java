package sentinel;

import java.nio.file.Path;

import sentinel.interop.InteropTest;
import sentinel.protocol.CommandAndConfigTest;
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
}
