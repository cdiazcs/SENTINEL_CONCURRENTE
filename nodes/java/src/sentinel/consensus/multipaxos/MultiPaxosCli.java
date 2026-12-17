package sentinel.consensus.multipaxos;

import java.io.IOException;

import sentinel.consensus.raft.RaftCli;

// Cliente de línea de comandos de Multi-Paxos. Solo usa SENTINEL/0.2 (GET_STATUS, SUBMIT_EVENT con
// redirección NOT_LEADER, GET_EVENTS), que es igual para todos los algoritmos, así que reutiliza RaftCli.
//   java -cp build/java sentinel.consensus.multipaxos.MultiPaxosCli --config <cluster.conf> status
//   ... leader | submit --count 5 | events --node p2 | load --events 1000 --clients 8
public final class MultiPaxosCli {
    private MultiPaxosCli() {
    }

    public static void main(String[] args) {
        try {
            System.exit(RaftCli.run(args));
        } catch (IllegalArgumentException | IOException e) {
            System.err.println("Error: " + e.getMessage());
            System.err.println("Uso: java -cp build/java sentinel.consensus.multipaxos.MultiPaxosCli --config <cluster.conf>"
                    + " status | leader | submit [--count n] | events [--node id] | load --events n --clients c");
            System.exit(2);
        }
    }
}
