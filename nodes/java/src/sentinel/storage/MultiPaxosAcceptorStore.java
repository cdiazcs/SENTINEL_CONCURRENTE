package sentinel.storage;

import java.util.Optional;

/**
 * Contrato reservado para Multi-Paxos (Fase IV): lo que un aceptador debe guardar en disco antes de
 * responder. Es independiente de Raft: usa ballots y slots, no términos ni votos.
 * Todavía no tiene implementación.
 */
public interface MultiPaxosAcceptorStore {
    /** Valor aceptado en un slot junto con el ballot con el que se aceptó. */
    record Accepted(long slot, long ballot, byte[] value) {
    }

    /** Mayor ballot prometido (0 si ninguno). */
    long promisedBallot() throws StorageException;

    /** Guarda una promesa; no puede ser menor que la anterior. */
    void savePromise(long ballot) throws StorageException;

    /** Valor aceptado en el slot, si existe. */
    Optional<Accepted> accepted(long slot) throws StorageException;

    /** Guarda un valor aceptado; debe quedar en disco antes de enviar ACCEPTED. */
    void saveAccepted(Accepted accepted) throws StorageException;
}
