package sentinel.consensus;

import java.util.List;
import java.util.Map;

import sentinel.event.SyntheticEvent;
import sentinel.protocol.v2.Envelope;
import sentinel.protocol.v2.ProtocolException;

/**
 * Lo que el servidor v0.2 necesita de un algoritmo de consenso (Raft, Multi-Paxos, PBFT o Hashgraph).
 * El servidor no conoce los detalles internos del algoritmo: solo traduce estas respuestas al protocolo.
 */
public interface ConsensusService {
    /** Nombre para STATUS.algo: none, raft, multipaxos, pbft o hashgraph. */
    String algorithm();

    /** Rol para STATUS.role: standalone, follower, candidate, leader o replica. */
    String role();

    /** Líder conocido (null si no hay o no aplica). */
    String leaderId();

    /** Época actual del algoritmo para STATUS.term (término, ballot, vista); -1 si no aplica. */
    long term();

    /** Recibe un evento ya validado. La respuesta dice si quedó pendiente, confirmado o redirigido. */
    SubmitResult submit(SyntheticEvent event, String rid);

    /** Página de eventos confirmados como respuesta EVENTS, o null si el algoritmo todavía no tiene registro. */
    Envelope events(Envelope request, String nodeId, long from, int limit) throws ProtocolException;

    /** Métricas propias del algoritmo (para registros y pruebas; no se agregan a METRICS v0.2). */
    Map<String, Long> metrics();

    // Vista del nodo tomada en un solo instante: rol, término y líder no se mezclan de momentos distintos.
    record Status(String algorithm, String role, String leaderId, long term, Map<String, String> extensions) {
        public Status {
            extensions = Map.copyOf(extensions);
        }
    }

    // Por defecto arma la vista con los métodos sueltos; los algoritmos reales la toman bajo su lock.
    default Status status() {
        return new Status(algorithm(), role(), leaderId(), term(), Map.of());
    }

    // Prueba de que una operación fue decidida por el consenso. El modo standalone nunca la crea.
    // Exige votantes distintos que formen mayoría de la membresía configurada y un término válido.
    record CommitProof(String algorithm, long logIndex, long epoch, List<String> voters, int quorum, int clusterSize) {
        public CommitProof {
            if (algorithm == null || algorithm.equals("none") || logIndex < 1 || epoch < 1) {
                throw new IllegalArgumentException("una confirmación necesita un algoritmo de consenso real, un índice y un término");
            }
            voters = List.copyOf(voters);
            if (clusterSize < 1 || quorum != clusterSize / 2 + 1) {
                throw new IllegalArgumentException("quorum " + quorum + " no es mayoría de " + clusterSize);
            }
            if (java.util.Set.copyOf(voters).size() != voters.size() || voters.size() < quorum || voters.size() > clusterSize) {
                throw new IllegalArgumentException("votantes inválidos para la mayoría: " + voters);
            }
        }
    }

    /** Resultados posibles de submit. */
    sealed interface SubmitResult {
    }

    /** Aceptado pero todavía sin decisión del consenso: se responde ACK_PENDING. */
    record Pending(String eid, String hash) implements SubmitResult {
    }

    /** Decidido por el consenso: es lo ÚNICO que produce ACK_COMMITTED y exige una CommitProof. */
    record Committed(String eid, String hash, CommitProof proof) implements SubmitResult {
        public Committed {
            if (proof == null) {
                throw new IllegalArgumentException("ACK_COMMITTED requiere una decisión del consenso");
            }
        }
    }

    /** Este nodo no es el líder: se responde NOT_LEADER con la dirección del líder si se conoce. */
    record NotLeader(String leaderId, String leaderAddr) implements SubmitResult {
    }

    /** Rechazo con un código de error del protocolo (por ejemplo ERROR_BUSY se maneja aparte). */
    record Rejected(String code, String message) implements SubmitResult {
    }

    // Cola llena: se responde ERROR_BUSY para que el cliente reintente más tarde.
    record Busy(long retryAfterMs) implements SubmitResult {
    }

    /** No hay consenso activo: se responde ERROR NOT_IMPLEMENTED. */
    record NotImplemented(String message) implements SubmitResult {
    }
}
