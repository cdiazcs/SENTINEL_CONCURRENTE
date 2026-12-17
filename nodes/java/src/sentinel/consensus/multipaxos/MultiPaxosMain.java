package sentinel.consensus.multipaxos;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicReference;

import sentinel.config.ClusterConfig;
import sentinel.config.NodeConfig;
import sentinel.protocol.CommandHandler;
import sentinel.protocol.ProtocolRouter;
import sentinel.protocol.v2.ApplicationHandler;
import sentinel.storage.StorageException;
import sentinel.storage.StorageFaults;
import sentinel.transport.TcpServer;
import sentinel.util.Log;

// Proceso de un nodo Multi-Paxos: servidor de aplicación (v0.1 + v0.2) y servidor RPC MPX/1 entre nodos.
//   java -cp build/java sentinel.consensus.multipaxos.MultiPaxosMain --config config/cluster-multipaxos3.example.conf --id p1
// Códigos de salida: 0 normal, 1 puerto ocupado, 2 argumentos inválidos, 3 almacenamiento inseguro o dañado.
public final class MultiPaxosMain {
    private MultiPaxosMain() {
    }

    static String usage() {
        return """
                Uso: java -cp build/java sentinel.consensus.multipaxos.MultiPaxosMain (--config <cluster.conf> --id <nodo> | --local <local.conf>)
                       [--bind <ip>] [--data <dir>] [--lab-faults] [--log-level INFO]
                  --config      archivo del clúster (cluster.algo = multipaxos)
                  --id          nodo de este proceso (debe estar en cluster.members)
                  --local       configuración local de la laptop (local.node_id y local.cluster_file)
                  --bind        IP donde escuchar (por defecto la del nodo en la configuración)
                  --data        directorio de datos (por defecto node.<id>.data_dir)
                  --lab-faults  habilita particiones y puntos de caída del laboratorio (solo pruebas)
                Puerto RPC entre nodos = puerto de aplicación + 1000.
                """;
    }

    public static void main(String[] args) throws InterruptedException {
        String configFile = null;
        String localFile = null;
        String id = null;
        String bind = null;
        String data = null;
        boolean lab = false;
        String level = "INFO";
        try {
            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--config" -> configFile = arg(args, ++i);
                    case "--local" -> localFile = arg(args, ++i);
                    case "--id" -> id = arg(args, ++i);
                    case "--bind" -> bind = arg(args, ++i);
                    case "--data" -> data = arg(args, ++i);
                    case "--lab-faults" -> lab = true;
                    case "--log-level" -> level = arg(args, ++i);
                    case "--help", "-h" -> {
                        System.out.print(usage());
                        return;
                    }
                    default -> throw new IllegalArgumentException("opción desconocida: " + args[i]);
                }
            }
            Log.setLevel(Log.parseLevel(level));
            ClusterConfig.Cluster cluster;
            if (localFile != null) {
                ClusterConfig.Local local = ClusterConfig.loadLocal(Path.of(localFile));
                cluster = local.cluster();
                id = id != null ? id : local.nodeId();
                bind = bind != null ? bind : local.effectiveHost();
            } else if (configFile != null && id != null) {
                cluster = ClusterConfig.loadCluster(Path.of(configFile));
            } else {
                throw new IllegalArgumentException("indique --config y --id, o --local");
            }
            MultiPaxosConfig cfg = MultiPaxosConfig.from(cluster, id);
            run(cfg, bind != null ? bind : cfg.self().host(), Path.of(data != null ? data : cfg.self().dataDir()), lab);
        } catch (IllegalArgumentException | IOException e) {
            System.err.println("Error: " + e.getMessage());
            System.err.print(usage());
            System.exit(2);
        }
    }

    private static void run(MultiPaxosConfig cfg, String bind, Path dataDir, boolean lab) throws InterruptedException {
        MultiPaxosNode node;
        try {
            node = MultiPaxosNode.open(cfg, dataDir, StorageFaults.NONE, lab);
        } catch (StorageException e) {
            // No arrancamos un nodo cuyo estado durable no es seguro: podría votar o confirmar mal.
            System.err.println("ERROR almacenamiento (" + e.kind() + "): " + e.getMessage());
            System.exit(3);
            return;
        }
        AtomicReference<TcpServer> appRef = new AtomicReference<>();
        ApplicationHandler v2 = new ApplicationHandler(cfg.selfId(), () -> {
            TcpServer s = appRef.get();
            return s == null ? null : s.stats();
        }, new MultiPaxosService(node));
        NodeConfig nc = NodeConfig.builder().nodeId(cfg.selfId()).host(bind).port(cfg.self().appPort())
                .workerThreads(64).queueCapacity(64).maxConnections(128).build();
        TcpServer app = new TcpServer(nc, new ProtocolRouter(new CommandHandler(), v2));
        appRef.set(app);
        try {
            node.start(bind);
            app.start();
        } catch (IOException e) {
            System.err.println("Error: no se pudo escuchar en " + bind + " (app " + cfg.self().appPort() + ", rpc "
                    + cfg.self().rpcPort() + "): " + e.getMessage());
            app.close();
            node.close();
            System.exit(1);
            return;
        }
        // Cierre ordenado con Ctrl+C o SIGTERM.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            app.close();
            node.close();
        }, "mpx-shutdown"));
        MultiPaxosNode.Status s = node.status();
        System.out.println("MULTIPAXOS " + cfg.selfId() + " listo app=" + bind + ":" + app.port() + " rpc=" + bind + ":"
                + node.rpcPort() + " data=" + dataDir.toAbsolutePath().normalize() + " promised=" + s.promised()
                + " decided=" + s.decided() + (lab ? " lab-faults=on" : ""));
        System.out.flush();
        app.awaitStopped();
    }

    private static String arg(String[] args, int i) {
        if (i >= args.length) {
            throw new IllegalArgumentException("falta el valor de " + args[i - 1]);
        }
        return args[i];
    }
}
