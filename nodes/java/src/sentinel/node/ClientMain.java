package sentinel.node;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import sentinel.transport.TcpClient;
import sentinel.transport.TransportException;

/**
 * Cliente de línea de comandos para enviar PING o ECHO a nodos Python, Java o Go.
 *
 * <pre>
 *   java -cp build/java Client 127.0.0.1:9101 127.0.0.1:9102 127.0.0.1:9103 ping
 *   java -cp build/java Client 192.168.1.11:9102 echo Hola UNI ñ
 *   java -cp build/java Client --count 5 --read-timeout-ms 2000 127.0.0.1:9103 ping
 * </pre>
 *
 * <p>Códigos de salida: 0 todos respondieron correctamente, 1 algún destino falló, 2 uso incorrecto.
 */
public final class ClientMain {
    private ClientMain() {
    }

    static String usage() {
        return """
                Uso: java -cp build/java Client [opciones] <host:puerto> [<host:puerto> ...] ping|echo [texto...]
                  --connect-timeout-ms <ms>  timeout de conexión TCP (por defecto 3000)
                  --read-timeout-ms <ms>     timeout de lectura de la respuesta (por defecto 10000)
                  --attempts <n>             intentos totales para PING/ECHO (por defecto 3)
                  --count <n>                peticiones por destino sobre la MISMA conexión (por defecto 1)
                """;
    }

    public static void main(String[] args) {
        int code;
        try {
            code = run(args);
        } catch (IllegalArgumentException e) {
            System.err.println("Error: " + e.getMessage());
            System.err.print(usage());
            code = 2;
        }
        System.exit(code);
    }

    /** Ejecuta el CLI sin terminar la JVM (usado por las pruebas). Devuelve el código de salida. */
    public static int run(String[] args) {
        int connectTimeout = 3_000;
        int readTimeout = 10_000;
        int attempts = 3;
        int count = 1;
        List<String> targets = new ArrayList<>();
        String command = null;
        StringBuilder text = new StringBuilder();

        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            if (command != null) { // todo lo que sigue a "echo" es el texto
                if (text.length() > 0) {
                    text.append(' ');
                }
                text.append(a);
                continue;
            }
            switch (a) {
                case "--help", "-h" -> {
                    System.out.print(usage());
                    return 0;
                }
                case "--connect-timeout-ms" -> connectTimeout = intArg(args, ++i, a);
                case "--read-timeout-ms" -> readTimeout = intArg(args, ++i, a);
                case "--attempts" -> attempts = intArg(args, ++i, a);
                case "--count" -> count = intArg(args, ++i, a);
                default -> {
                    String lower = a.toLowerCase(Locale.ROOT);
                    if (lower.equals("ping") || lower.equals("echo")) {
                        command = lower;
                    } else if (a.startsWith("--")) {
                        throw new IllegalArgumentException("Opción desconocida: " + a);
                    } else {
                        targets.add(a);
                    }
                }
            }
        }
        if (targets.isEmpty()) {
            throw new IllegalArgumentException("Indique al menos un destino host:puerto");
        }
        if (command == null) {
            throw new IllegalArgumentException("Indique el comando: ping o echo");
        }
        if (count < 1) {
            throw new IllegalArgumentException("--count debe ser >= 1");
        }

        TcpClient.Options options = new TcpClient.Options(connectTimeout, readTimeout, attempts, 100);
        int failures = 0;
        for (String target : targets) {
            try (TcpClient client = TcpClient.forTarget(target, options)) {
                for (int n = 1; n <= count; n++) {
                    long start = System.nanoTime();
                    String reply = command.equals("ping") ? client.ping() : client.echo(text.toString());
                    double ms = (System.nanoTime() - start) / 1_000_000.0;
                    System.out.printf(Locale.ROOT, "%s %s -> %s (%.2f ms, conexiones abiertas=%d)%n",
                            target, command.toUpperCase(Locale.ROOT), reply, ms, client.connectionsOpened());
                }
            } catch (TransportException e) {
                failures++;
                System.out.println(target + " FALLO " + e.getMessage());
            }
        }
        return failures == 0 ? 0 : 1;
    }

    private static int intArg(String[] args, int i, String name) {
        if (i >= args.length) {
            throw new IllegalArgumentException("Falta el valor de " + name);
        }
        try {
            return Integer.parseInt(args[i]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " debe ser un entero: " + args[i]);
        }
    }
}
