package sentinel.protocol.v2;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import sentinel.protocol.MessageHandler;
import sentinel.transport.TcpServer;

/**
 * Lógica de aplicación del protocolo v0.2 en la Fase II-A (nodo independiente, SIN
 * consenso ni almacenamiento):
 *
 * <table>
 *   <tr><th>Petición</th><th>Respuesta en II-A</th></tr>
 *   <tr><td>PING</td><td>PONG</td></tr>
 *   <tr><td>GET_STATUS</td><td>STATUS algo=none role=standalone proto=0.2 uptime_ms</td></tr>
 *   <tr><td>GET_METRICS</td><td>METRICS con contadores reales del servidor TCP y del router</td></tr>
 *   <tr><td>SUBMIT_EVENT</td><td>el evento se VALIDA; luego ERROR code=NOT_IMPLEMENTED</td></tr>
 *   <tr><td>GET_EVENTS</td><td>ERROR code=NOT_IMPLEMENTED (no hay registro de eventos)</td></tr>
 *   <tr><td>un tipo de respuesta</td><td>ERROR code=UNEXPECTED_TYPE</td></tr>
 * </table>
 *
 * <p>Nunca emite ACK_PENDING ni ACK_COMMITTED: ACK_COMMITTED exige una confirmación por
 * consenso que todavía no existe (Fase II-B en adelante). Thread-safe: solo contadores
 * atómicos y datos inmutables.
 */
public final class ApplicationHandler implements MessageHandler {
    private final String nodeId;
    private final Supplier<TcpServer.Stats> stats;
    private final long startNanos = System.nanoTime();
    private final AtomicLong v1Requests = new AtomicLong();
    private final AtomicLong v2Requests = new AtomicLong();
    private final AtomicLong v2Errors = new AtomicLong();

    /**
     * @param nodeId sid con el que responde este nodo (debe cumplir la gramática de id)
     * @param stats  estadísticas del transporte; puede devolver null si aún no hay servidor
     */
    public ApplicationHandler(String nodeId, Supplier<TcpServer.Stats> stats) {
        if (!Grammar.isId(nodeId)) {
            throw new IllegalArgumentException("nodeId no cumple la gramática de identificador: " + nodeId);
        }
        this.nodeId = nodeId;
        this.stats = stats;
    }

    public String nodeId() {
        return nodeId;
    }

    /** El router la llama por cada petición v0.1 (solo para la métrica v1_requests). */
    public void countV1() {
        v1Requests.incrementAndGet();
    }

    public long v2Requests() {
        return v2Requests.get();
    }

    public long v2Errors() {
        return v2Errors.get();
    }

    @Override
    public String handle(String body) {
        v2Requests.incrementAndGet();
        Envelope reply;
        try {
            Envelope req = ProtocolCodec.decode(body);
            reply = dispatch(req);
        } catch (ProtocolException e) {
            reply = ProtocolCodec.errorFor(e, nodeId);
        }
        if (reply.type() == MessageType.ERROR) {
            v2Errors.incrementAndGet();
        }
        try {
            return ProtocolCodec.encode(reply);
        } catch (ProtocolException e) {
            // Solo si una respuesta propia fuese inválida (defecto de programación).
            v2Errors.incrementAndGet();
            return encodeInternal(reply.requestId());
        }
    }

    private Envelope dispatch(Envelope req) throws ProtocolException {
        if (!req.type().isRequest()) {
            return ProtocolCodec.error(req.requestId(), nodeId, ErrorCode.UNEXPECTED_TYPE,
                    req.type() + " es un tipo de respuesta, no de petición");
        }
        return switch (req.type()) {
            case PING -> req.reply(MessageType.PONG, nodeId);
            case GET_STATUS -> req.reply(MessageType.STATUS, nodeId,
                    "algo", "none", "proto", Envelope.VERSION, "role", "standalone",
                    "uptime_ms", Long.toString((System.nanoTime() - startNanos) / 1_000_000L));
            case GET_METRICS -> metrics(req);
            // El evento ya fue validado por ProtocolCodec (un evento inválido produce INVALID_FIELD).
            case SUBMIT_EVENT -> ProtocolCodec.error(req.requestId(), nodeId, ErrorCode.NOT_IMPLEMENTED,
                    "evento válido pero no registrado: sin consenso ni almacenamiento en la Fase II-A");
            case GET_EVENTS -> ProtocolCodec.error(req.requestId(), nodeId, ErrorCode.NOT_IMPLEMENTED,
                    "no existe registro de eventos en la Fase II-A");
            default -> throw new IllegalStateException("tipo de petición sin manejar: " + req.type());
        };
    }

    private Envelope metrics(Envelope req) {
        TcpServer.Stats s = stats == null ? null : stats.get();
        long accepted = 0, open = 0, rl = 0, rq = 0, discarded = 0, completed = 0, queued = 0, busy = 0;
        if (s != null) {
            accepted = s.accepted();
            open = s.open();
            rl = s.rejectedByLimit();
            rq = s.rejectedByQueue();
            discarded = s.discarded();
            completed = s.completed();
            queued = s.queued();
            busy = s.busyWorkers();
        }
        return req.reply(MessageType.METRICS, nodeId,
                "accepted", Long.toString(accepted), "busy", Long.toString(busy),
                "completed", Long.toString(completed), "discarded", Long.toString(discarded),
                "open", Long.toString(open), "queued", Long.toString(queued),
                "rejected_limit", Long.toString(rl), "rejected_queue", Long.toString(rq),
                "v1_requests", Long.toString(v1Requests.get()),
                "v2_errors", Long.toString(v2Errors.get()),
                "v2_requests", Long.toString(v2Requests.get()));
    }

    private String encodeInternal(String rid) {
        try {
            return ProtocolCodec.encode(ProtocolCodec.error(rid, nodeId, ErrorCode.INTERNAL, "respuesta interna inválida"));
        } catch (ProtocolException e) {
            throw new IllegalStateException(e);
        }
    }
}
