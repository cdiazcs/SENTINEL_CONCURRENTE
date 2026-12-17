package sentinel.protocol;

import sentinel.config.NodeConfig;
import sentinel.testkit.Check;
import sentinel.testkit.TestRunner;

/** Pruebas unitarias de los comandos v0.1 y de la configuración del nodo. */
public final class CommandAndConfigTest {
    private CommandAndConfigTest() {
    }

    public static void register(TestRunner t) {
        t.suite("protocolo");
        CommandHandler h = new CommandHandler();

        t.add("U-11", "PING->PONG, ECHO conserva, desconocidos -> ERROR", () -> {
            Check.equal("PONG", h.handle("PING"), "PING");
            Check.equal("ECHO Hola ñ", h.handle("ECHO Hola ñ"), "ECHO");
            Check.equal("ECHO ", h.handle("ECHO "), "ECHO con texto vacío (igual que Python/Go)");
            for (String bad : new String[] {"ping", "PING ", "ECHO", "ECHOX", "BAD", " PING"}) {
                Check.equal(CommandHandler.UNKNOWN_COMMAND, h.handle(bad), "desconocido: '" + bad + "'");
            }
        });

        t.suite("config");

        t.add("U-12", "Argumentos posicionales v0.1: host puerto", () -> {
            NodeConfig c = NodeConfig.parse(new String[] {"0.0.0.0", "9102"});
            Check.equal("0.0.0.0", c.host(), "host");
            Check.equal(9102, c.port(), "puerto");
            Check.equal("java-9102", c.nodeId(), "id por defecto");
            Check.equal(10_000, c.readTimeoutMs(), "timeout por defecto de PROTOCOL.md");
        });

        t.add("U-13", "Opciones --clave valor y valores por defecto", () -> {
            NodeConfig c = NodeConfig.parse(new String[] {"--id", "n1", "--port", "9200", "--workers", "4",
                    "--queue", "0", "--max-connections", "8", "--read-timeout-ms", "500"});
            Check.equal("n1", c.nodeId(), "id");
            Check.equal("127.0.0.1", c.host(), "host por defecto");
            Check.equal(4, c.workerThreads(), "workers");
            Check.equal(0, c.queueCapacity(), "cola");
            Check.equal(8, c.maxConnections(), "max");
            Check.equal(500, c.readTimeoutMs(), "timeout");
        });

        t.add("U-14", "Configuración inválida -> IllegalArgumentException", () -> {
            String[][] invalid = {
                    {"--port", "70000"}, {"--workers", "0"}, {"--queue", "-1"}, {"--max-connections", "0"},
                    {"--port", "abc"}, {"--desconocida", "1"}, {"--port"}, {"a", "1", "extra"}};
            for (String[] args : invalid) {
                Check.throwsType(IllegalArgumentException.class, () -> NodeConfig.parse(args),
                        "debe rechazar " + String.join(" ", args));
            }
        });
    }
}
