package sentinel.protocol.v2;

import sentinel.protocol.CommandHandler;
import sentinel.transport.TcpClient;
import sentinel.transport.TransportException;

/**
 * Cliente v0.2 sobre {@link TcpClient}. Una petición en curso por conexión (sin
 * multiplexación): la correlación se comprueba igualmente por rid como defensa.
 *
 * <p><b>Correlación en la sección crítica:</b> escribir, leer, decodificar y comprobar
 * {@code rid} y tipo permitido ocurren dentro del lock de {@link TcpClient}; si la
 * respuesta no corresponde, el socket se descarta antes de liberar el lock. Así se
 * conserva la corrección de la condición de carrera H-01 de la auditoría I-F.
 *
 * <p>Una respuesta ERROR <i>correlacionada</i> (mismo rid) es una respuesta válida y se
 * devuelve al llamador. Un ERROR sin rid o con otro rid es incoherente
 * ({@code UNEXPECTED_RESPONSE}). Si el par responde {@code ERROR UNKNOWN_COMMAND}
 * (v0.1) se informa que no implementa v0.2.
 *
 * <p><b>Reintentos:</b> {@link #call} hace un único intento (escrituras como
 * SUBMIT_EVENT). {@link #callIdempotent} reintenta ante errores de transporte
 * reintentables reenviando el MISMO mensaje (mismo rid), y solo acepta tipos de
 * petición idempotentes.
 */
public final class V2Client implements AutoCloseable {
    public static final String PEER_V1_ONLY = "el par no implementa v0.2 (respondió ERROR UNKNOWN_COMMAND de v0.1)";

    private final TcpClient transport;
    private final String senderId;

    public V2Client(TcpClient transport, String senderId) {
        if (!Grammar.isId(senderId)) {
            throw new IllegalArgumentException("sid inválido: " + senderId);
        }
        this.transport = transport;
        this.senderId = senderId;
    }

    public String senderId() {
        return senderId;
    }

    public TcpClient transport() {
        return transport;
    }

    /** Crea la petición con un rid nuevo. */
    public Envelope newRequest(MessageType type, String... kv) {
        return Envelope.of(type, Envelope.newRequestId(), senderId, kv);
    }

    /** Un solo intento (seguro para escrituras no idempotentes). */
    public Envelope call(Envelope request) throws TransportException, ProtocolException {
        return transport.exchange(encodeRequest(request), validatorFor(request));
    }

    /** Reintentos limitados con el mismo rid; solo para peticiones idempotentes. */
    public Envelope callIdempotent(Envelope request) throws TransportException, ProtocolException {
        if (!request.type().isIdempotent()) {
            throw new IllegalArgumentException(request.type() + " no es idempotente: use call()");
        }
        return transport.exchangeIdempotent(encodeRequest(request), validatorFor(request));
    }

    public Envelope ping() throws TransportException, ProtocolException {
        return callIdempotent(newRequest(MessageType.PING));
    }

    public Envelope status() throws TransportException, ProtocolException {
        return callIdempotent(newRequest(MessageType.GET_STATUS));
    }

    public Envelope metrics() throws TransportException, ProtocolException {
        return callIdempotent(newRequest(MessageType.GET_METRICS));
    }

    private static String encodeRequest(Envelope request) throws ProtocolException {
        if (!request.type().isRequest()) {
            throw new IllegalArgumentException(request.type() + " no es un tipo de petición");
        }
        return ProtocolCodec.encode(request);
    }

    /** Veredicto de correlación de una respuesta (common/PROTOCOL-V02-DRAFT.md §8). */
    public enum Correlation {
        /** Respuesta v0.2 válida, mismo rid y tipo permitido para la petición. */
        OK,
        /** El par respondió "ERROR UNKNOWN_COMMAND": habla v0.1 y no implementa v0.2. */
        PEER_V1_ONLY,
        /** El cuerpo no es v0.2 (otra respuesta v0.1 o basura). */
        NOT_V2,
        /** Cuerpo v0.2 que no supera la validación del protocolo. */
        INVALID,
        /** rid ausente o distinto del de la petición. */
        RID_MISMATCH,
        /** Tipo de respuesta no permitido para el tipo de petición. */
        TYPE_NOT_ALLOWED
    }

    /** Resultado de {@link #correlate}: veredicto, respuesta decodificada (si la hubo) y detalle. */
    public record Verdict(Correlation correlation, Envelope reply, String detail) {}

    /** Función pura: decide si {@code reply} es una respuesta aceptable para {@code request}. */
    public static Verdict correlate(Envelope request, String reply) {
        if (!ProtocolCodec.isV2(reply)) {
            return CommandHandler.UNKNOWN_COMMAND.equals(reply)
                    ? new Verdict(Correlation.PEER_V1_ONLY, null, PEER_V1_ONLY)
                    : new Verdict(Correlation.NOT_V2, null, "respuesta no v0.2: " + Grammar.abbreviate(reply));
        }
        Envelope env;
        try {
            env = ProtocolCodec.decode(reply);
        } catch (ProtocolException e) {
            return new Verdict(Correlation.INVALID, null, "respuesta v0.2 inválida: " + e.getMessage());
        }
        if (!request.requestId().equals(env.requestId())) {
            return new Verdict(Correlation.RID_MISMATCH, env, "rid no correlacionado: se esperaba "
                    + request.requestId() + " y llegó " + env.requestId() + " (" + env.type() + ")");
        }
        if (!request.type().allowedResponses().contains(env.type())) {
            return new Verdict(Correlation.TYPE_NOT_ALLOWED, env,
                    "tipo de respuesta " + env.type() + " no permitido para " + request.type());
        }
        return new Verdict(Correlation.OK, env, "");
    }

    /** Se ejecuta DENTRO del lock de TcpClient (ver {@link TcpClient.ReplyValidator}). */
    static TcpClient.ReplyValidator<Envelope> validatorFor(Envelope request) {
        return reply -> {
            Verdict v = correlate(request, reply);
            if (v.correlation() != Correlation.OK) {
                throw new TcpClient.RejectedReply(v.detail());
            }
            return v.reply();
        };
    }

    @Override
    public void close() {
        transport.close();
    }
}
