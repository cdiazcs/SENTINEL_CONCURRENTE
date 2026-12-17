package sentinel.statemachine;

/**
 * Resultado de aplicar una entrada confirmada. Depende solo de la entrada y del estado anterior.
 *
 * <ul>
 *   <li>APPLIED: evento nuevo; eventSeq es su número.</li>
 *   <li>DUPLICATE: mismo eid y mismo hash que uno anterior; eventSeq apunta al original.</li>
 *   <li>EID_CONFLICT: mismo eid con otro contenido; se conserva el original (eventSeq).</li>
 *   <li>RID_CONFLICT: el rid ya se usó para otro eid; la entrada no se aplica.</li>
 *   <li>INTERNAL: comando interno (NO_OP...), no es un evento de usuario.</li>
 *   <li>INVALID: el contenido no es un evento v0.2 válido.</li>
 * </ul>
 */
public record ApplyResult(long logIndex, Outcome outcome, long eventSeq, String opId, String detail) {
    public enum Outcome { APPLIED, DUPLICATE, EID_CONFLICT, RID_CONFLICT, INTERNAL, INVALID }
}
