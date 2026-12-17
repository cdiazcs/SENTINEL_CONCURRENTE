package sentinel.storage;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import sentinel.event.EventCodec;
import sentinel.event.SyntheticEvent;
import sentinel.protocol.v2.Grammar;
import sentinel.protocol.v2.ProtocolException;

/**
 * Entrada del WAL. Separa el dato de aplicación (payload) de los metadatos del consenso (epoch y meta).
 *
 * <ul>
 *   <li>index: posición lógica en el log, 1, 2, 3... (0 = todavía sin asignar).</li>
 *   <li>epoch: época genérica del algoritmo (término de Raft, ballot de Paxos, vista de PBFT); 0 si no aplica.</li>
 *   <li>opId: identificador de la operación; en un EVENT es el eid del evento.</li>
 *   <li>rid: solicitud del cliente que la originó (opcional; solo para detectar rid reutilizados).</li>
 *   <li>meta: bytes opacos propios de cada algoritmo; el almacenamiento no los interpreta.</li>
 *   <li>payload: evento canónico v0.2 (EVENT) o comando interno (NO_OP, COMMAND).</li>
 * </ul>
 */
public record LogEntry(long index, Kind kind, long epoch, String opId, String rid, byte[] meta, byte[] payload) {
    public static final int MAX_META_BYTES = 64 * 1024;
    public static final int MAX_PAYLOAD_BYTES = 256 * 1024;

    /** Tipo de entrada. Los internos nunca se muestran como eventos de usuario. */
    public enum Kind {
        EVENT(1), NO_OP(2), COMMAND(3);

        public final int code;

        Kind(int code) {
            this.code = code;
        }

        public static Kind fromCode(int code) {
            for (Kind k : values()) {
                if (k.code == code) {
                    return k;
                }
            }
            return null;
        }

        public boolean isInternal() {
            return this != EVENT;
        }
    }

    public LogEntry {
        if (index < 0 || epoch < 0) {
            throw new IllegalArgumentException("index y epoch no pueden ser negativos");
        }
        if (kind == null || !Grammar.isId(opId)) {
            throw new IllegalArgumentException("tipo u opId inválido: " + opId);
        }
        if (rid != null && !Grammar.isId(rid)) {
            throw new IllegalArgumentException("rid inválido: " + rid);
        }
        // Copiamos los arreglos para que nadie cambie la entrada desde afuera.
        meta = meta == null ? new byte[0] : meta.clone();
        payload = payload == null ? new byte[0] : payload.clone();
        if (meta.length > MAX_META_BYTES || payload.length > MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("meta o payload exceden el tamaño máximo");
        }
    }

    /** Entrada de evento de aplicación; el opId es el eid del evento. */
    public static LogEntry event(long index, long epoch, SyntheticEvent event, String rid, byte[] meta) {
        return new LogEntry(index, Kind.EVENT, epoch, event.eventId(), rid, meta,
                event.canonical().getBytes(StandardCharsets.UTF_8));
    }

    /** Entrada interna sin efecto en el estado (por ejemplo, la que escribe un líder nuevo de Raft). */
    public static LogEntry noOp(long index, long epoch, String opId) {
        return new LogEntry(index, Kind.NO_OP, epoch, opId, null, null, null);
    }

    public LogEntry withIndex(long newIndex) {
        return new LogEntry(newIndex, kind, epoch, opId, rid, meta, payload);
    }

    @Override
    public byte[] meta() {
        return meta.clone();
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }

    public String payloadText() {
        return new String(payload, StandardCharsets.UTF_8);
    }

    /** Decodifica el evento si es un EVENT válido; lanza ProtocolException si el contenido es inválido. */
    public SyntheticEvent decodeEvent() throws ProtocolException {
        if (kind != Kind.EVENT) {
            throw new IllegalStateException("la entrada " + index + " no es un evento");
        }
        return EventCodec.decode(payloadText());
    }

    int metaLength() {
        return meta.length;
    }

    int payloadLength() {
        return payload.length;
    }

    byte[] rawMeta() {
        return meta;
    }

    byte[] rawPayload() {
        return payload;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof LogEntry e && index == e.index && kind == e.kind && epoch == e.epoch
                && opId.equals(e.opId) && java.util.Objects.equals(rid, e.rid)
                && Arrays.equals(meta, e.meta) && Arrays.equals(payload, e.payload);
    }

    @Override
    public int hashCode() {
        return java.util.Objects.hash(index, kind, epoch, opId, rid, Arrays.hashCode(meta), Arrays.hashCode(payload));
    }

    @Override
    public String toString() {
        return "LogEntry[" + index + " " + kind + " epoch=" + epoch + " op=" + opId + " bytes=" + payload.length + "]";
    }
}
