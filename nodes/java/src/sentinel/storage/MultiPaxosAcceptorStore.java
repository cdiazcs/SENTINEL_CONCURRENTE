package sentinel.storage;

import java.util.List;
import java.util.Optional;

/**
 * Contrato de Multi-Paxos (Fase IV): lo que un aceptador debe guardar en disco antes de responder.
 * Es independiente de Raft: usa ballots y slots, no términos ni votos.
 * El ballot se guarda en su forma canónica "contador.nodo". Implementación: consensus.multipaxos.PaxosJournal.
 */
public interface MultiPaxosAcceptorStore {
    /** Valor aceptado en un slot junto con el ballot con el que se aceptó. */
    record Accepted(long slot, String ballot, LogEntry value) {
    }

    /** Mayor ballot prometido ("0.-" si ninguno). */
    String promisedBallot();

    /** Guarda una promesa; no puede ser menor que la anterior. Vuelve cuando ya está en disco. */
    void savePromise(String ballot) throws StorageException;

    /** Valor aceptado en el slot, si existe. */
    Optional<Accepted> accepted(long slot);

    /** Guarda valores aceptados con un solo force; deben quedar en disco antes de enviar ACCEPTED. */
    void saveAccepted(List<Accepted> accepted) throws StorageException;
}
