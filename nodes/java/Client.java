/**
 * Atajo para el cliente CLI Java: {@code java -cp build/java Client 127.0.0.1:9101 ping}.
 * Delega en {@link sentinel.node.ClientMain}. Se compila con build.ps1 / build.sh.
 */
public class Client {
    public static void main(String[] args) {
        sentinel.node.ClientMain.main(args);
    }
}
