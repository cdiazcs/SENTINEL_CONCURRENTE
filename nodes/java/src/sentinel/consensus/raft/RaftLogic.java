package sentinel.consensus.raft;

import java.util.Arrays;
import java.util.function.LongUnaryOperator;

// Reglas puras de Raft, separadas para probarlas sin red ni disco.
public final class RaftLogic {
    private RaftLogic() {
    }

    // Mayor N > commitIndex replicado en una mayoría (matchIndex incluye al líder) y con log[N].term == currentTerm.
    // Las entradas de términos anteriores no se confirman contando réplicas: quedan confirmadas al confirmar una del término actual.
    public static Long commitCandidate(long lastIndex, long commitIndex, long currentTerm, LongUnaryOperator termAt,
                                       long[] matchIndexes, int quorum) {
        long[] sorted = matchIndexes.clone();
        Arrays.sort(sorted);
        // El valor en esta posición está replicado en al menos quorum miembros.
        long majority = Math.min(lastIndex, sorted[sorted.length - quorum]);
        for (long n = majority; n > commitIndex; n--) {
            long t = termAt.applyAsLong(n);
            if (t == currentTerm) {
                return n;
            }
            if (t < currentTerm) {
                return null;
            }
        }
        return null;
    }

    // Un candidato tiene el log al menos tan actualizado si su último término es mayor, o igual con índice mayor o igual.
    public static boolean upToDate(long candLastTerm, long candLastIndex, long myLastTerm, long myLastIndex) {
        return candLastTerm > myLastTerm || (candLastTerm == myLastTerm && candLastIndex >= myLastIndex);
    }
}
