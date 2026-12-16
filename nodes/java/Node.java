/**
 * Punto de entrada compatible con la versión v0.1 de SENTINEL-D.
 *
 * <p>El servidor monolítico original se modularizó en {@code nodes/java/src/sentinel/}.
 * Esta clase solo delega en {@link sentinel.node.Main}, de modo que el comando de
 * ejecución documentado en el README no cambia:
 *
 * <pre>
 *   java -cp build/java Node 127.0.0.1 9102
 * </pre>
 *
 * <p>Compilación (cambia respecto a v0.1 porque ahora hay varios paquetes):
 * <pre>
 *   powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1     (Windows)
 *   sh nodes/java/build.sh                                            (Ubuntu)
 *   javac --release 21 -d build/java -sourcepath nodes/java/src nodes/java/Node.java   (equivalente manual)
 * </pre>
 */
public class Node {
    public static void main(String[] args) throws Exception {
        sentinel.node.Main.main(args);
    }
}
