package sentinel.node;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import sentinel.event.SyntheticEvent;
import sentinel.protocol.v2.Envelope;
import sentinel.protocol.v2.MessageType;
import sentinel.protocol.v2.ProtocolCodec;
import sentinel.protocol.v2.ProtocolException;
import sentinel.protocol.v2.V2Client;
import sentinel.transport.TcpClient;
import sentinel.transport.TransportException;

/**
 * Cliente de línea de comandos. Comandos v0.1 ({@code ping}, {@code echo}) para nodos
 * Python, Java o Go; comandos v0.2 ({@code v2-ping}, {@code status}, {@code metrics},
 * {@code submit-synthetic}) para nodos que implementen common/PROTOCOL-V02-DRAFT.md.
 *
 * <pre>
 *   java -cp build/java Client 127.0.0.1:9101 127.0.0.1:9102 127.0.0.1:9103 ping
 *   java -cp build/java Client 192.168.1.11:9102 echo Hola UNI ñ
 *   java -cp build/java Client --count 5 --read-timeout-ms 2000 127.0.0.1:9103 ping
 * </pre>
 *
 * <p>Códigos de salida: 0 todos respondieron correctamente, 1 algún destino falló
 * (transporte, respuesta incoherente o par sin v0.2), 2 uso incorrecto, 3 algún destino
 * respondió un ERROR v0.2 correlacionado (p. ej. NOT_IMPLEMENTED) y ninguno falló.
 */
public final class ClientMain {
    private ClientMain() {
    }

    static String usage() {
        return """
                Uso: java -cp build/java Client [opciones] <host:puerto> [<host:puerto> ...] <comando> [texto...]
                Comandos v0.1: ping | echo <texto>
                Comandos v0.2: v2-ping | status | metrics | get-events | submit-synthetic (evento sintético;
                               sin consenso el nodo lo valida y responde ERROR code=NOT_IMPLEMENTED)
                               interop-check (batería común de 10 comprobaciones; un solo destino)
                  --sid <id>                 emisor declarado en v0.2 (por defecto java-cli)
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
        String sid = "java-cli";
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
                case "--sid" -> sid = strArg(args, ++i, a);
                default -> {
                    String lower = a.toLowerCase(Locale.ROOT);
                    if (COMMANDS.contains(lower)) {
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
            throw new IllegalArgumentException("Indique el comando: " + String.join(", ", COMMANDS));
        }
        if (count < 1) {
            throw new IllegalArgumentException("--count debe ser >= 1");
        }
        if (!command.equals("ping") && !command.equals("echo")) {
            if (text.length() > 0) {
                throw new IllegalArgumentException("El comando " + command + " no admite texto");
            }
            if (command.equals("interop-check")) {
                if (targets.size() != 1) {
                    throw new IllegalArgumentException("interop-check admite un único destino");
                }
                return InteropCheck.run(targets.get(0), new TcpClient.Options(connectTimeout, readTimeout, attempts, 100), sid);
            }
            return runV2(command, targets, new TcpClient.Options(connectTimeout, readTimeout, attempts, 100), sid, count);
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

    private static final List<String> COMMANDS = List.of("ping", "echo", "v2-ping", "status", "metrics", "submit-synthetic",
            "get-events", "interop-check");

    private static int runV2(String command, List<String> targets, TcpClient.Options options, String sid, int count) {
        int failures = 0;
        int errors = 0;
        for (String target : targets) {
            try (V2Client client = new V2Client(TcpClient.forTarget(target, options), sid)) {
                for (int n = 1; n <= count; n++) {
                    long start = System.nanoTime();
                    Envelope reply = switch (command) {
                        case "v2-ping" -> client.ping();
                        case "status" -> client.status();
                        case "metrics" -> client.metrics();
                        case "get-events" -> client.callIdempotent(client.newRequest(MessageType.GET_EVENTS,
                                "from", "0", "limit", "10"));
                        default -> client.call(client.newRequest(MessageType.SUBMIT_EVENT,
                                "event", syntheticEvent().canonical())); // escritura: un solo intento
                    };
                    double ms = (System.nanoTime() - start) / 1_000_000.0;
                    System.out.printf(Locale.ROOT, "%s %s -> %s (%.2f ms, conexiones abiertas=%d)%n",
                            target, command.toUpperCase(Locale.ROOT), ProtocolCodec.encode(reply), ms,
                            client.transport().connectionsOpened());
                    if (reply.type() == MessageType.ERROR || reply.type() == MessageType.ERROR_BUSY) {
                        errors++;
                    }
                }
            } catch (TransportException | ProtocolException e) {
                failures++;
                System.out.println(target + " FALLO " + e.getMessage());
            }
        }
        return failures > 0 ? 1 : errors > 0 ? 3 : 0;
    }

    /** Evento 100 % sintético: sin biometría, fotos, nombres ni datos personales. */
    static SyntheticEvent syntheticEvent() {
        String eid = "syn-" + UUID.randomUUID().toString().substring(0, 12);
        return SyntheticEvent.of(eid, "sim-cli", System.currentTimeMillis(), "synthetic.detection",
                Map.of("conf", "0.9000", "zone", "lab-1"));
    }

    private static String strArg(String[] args, int i, String name) {
        if (i >= args.length) {
            throw new IllegalArgumentException("Falta el valor de " + name);
        }
        return args[i];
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
