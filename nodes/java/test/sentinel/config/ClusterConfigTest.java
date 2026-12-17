package sentinel.config;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import sentinel.interop.InteropTest;
import sentinel.testkit.Check;
import sentinel.testkit.Procs;
import sentinel.testkit.TestRunner;

/** CFG-01..03: configuración de despliegue común (config/*.conf) y su equivalencia con Python. */
public final class ClusterConfigTest {
    private ClusterConfigTest() {
    }

    static final List<String> EXAMPLES = List.of("cluster.example.conf", "cluster-raft3.example.conf", "cluster-raft4.example.conf", "cluster-raft5.example.conf", "cluster-pbft4.example.conf");
    static final String BASE = "cluster.name=c\ncluster.algo=raft\ncluster.members=n1\nnode.n1.host=127.0.0.1\n"
            + "node.n1.port=9201\nnode.n1.lang=java\nnode.n1.data_dir=data/n1\n";

    public static void register(TestRunner t) {
        t.suite("config");
        t.add("CFG-01", "Los ejemplos de config/ son válidos (3 y 4 nodos, local)", () -> {
            for (String f : EXAMPLES) {
                ClusterConfig.Cluster c = ClusterConfig.loadCluster(Path.of("config", f));
                Check.isTrue(c.members().size() >= 3, f + ": miembros " + c.members().size());
            }
            Check.equal(4, ClusterConfig.loadCluster(Path.of("config", "cluster-pbft4.example.conf")).members().size(), "PBFT 3f+1");
            ClusterConfig.Local l = ClusterConfig.loadLocal(Path.of("config", "local.example.conf"));
            Check.equal("127.0.0.1:9101", l.effectiveHost() + ":" + l.node().port(), "dirección local");
        });

        t.add("CFG-02", "Archivos inválidos se rechazan (repetidas, desconocidas, puertos, algoritmo, lenguaje...)", () -> {
            ClusterConfig.parseCluster(BASE, "ok");
            Map<String, String> bad = Map.of(
                    "clave repetida", BASE + "cluster.algo=pbft\n",
                    "clave desconocida", BASE + "node.n1.color=rojo\n",
                    "puerto inválido", BASE.replace("9201", "70000"),
                    "algoritmo inválido", BASE.replace("=raft", "=paxos2"),
                    "lenguaje inválido", BASE.replace("=java", "=rust"),
                    "falta campo", BASE.replace("node.n1.data_dir=data/n1\n", ""),
                    "timeout inválido", BASE + "timeout.read_ms=0\n",
                    "elección invertida", BASE + "timeout.election_min_ms=900\ntimeout.election_max_ms=800\n",
                    "línea sin igual", BASE + "sin igual\n",
                    "miembros repetidos", BASE.replace("members=n1", "members=n1,n1"));
            for (Map.Entry<String, String> e : bad.entrySet()) {
                Check.throwsType(IllegalArgumentException.class, () -> ClusterConfig.parseCluster(e.getValue(), e.getKey()), e.getKey());
            }
        });

        t.add("CFG-03", "Java y Python producen el mismo volcado canónico de cada ejemplo", 60_000, () -> {
            String py = InteropTest.python();
            if (py == null) {
                throw new TestRunner.Pending("Python 3 no disponible en PATH");
            }
            for (String f : EXAMPLES) {
                Procs.Result r = Procs.run("cfg03-" + f, 30_000, List.of(py, "-m", "nodes.python.config", "dump", "config/" + f));
                Check.isTrue(r.finished() && r.exitCode() == 0, f + ": " + r.output());
                String java = ClusterConfig.loadCluster(Path.of("config", f)).dump();
                Check.equal(java.strip(), r.output().replace("\r\n", "\n").strip(), f);
            }
        });
    }
}
