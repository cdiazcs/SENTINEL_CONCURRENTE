package sentinel.statemachine;

import sentinel.event.SyntheticEvent;

/**
 * Evento de usuario ya aplicado. seq es su número entre los eventos (1, 2, 3...) y logIndex su posición en
 * el WAL; son distintos porque el WAL también tiene entradas internas (NO_OP) que no son eventos.
 */
public record CommittedEvent(long seq, long logIndex, String eid, String hash, String rid, SyntheticEvent event) {
}
