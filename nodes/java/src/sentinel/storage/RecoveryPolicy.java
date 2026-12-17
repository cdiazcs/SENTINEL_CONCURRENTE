package sentinel.storage;

// Cómo trata la recuperación un WAL dañado por encima de commitIndex.
public enum RecoveryPolicy {
    // Nodo sin consenso: commitIndex local decide qué se puede descartar (Fase II).
    STANDALONE,
    // Nodo de consenso: una entrada no confirmada localmente pudo ser reconocida por el clúster.
    // Solo se descarta un registro incompleto al final (nunca terminó su force); cualquier otro daño detiene el nodo.
    CONSENSUS
}
