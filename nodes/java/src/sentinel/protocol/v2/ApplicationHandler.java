package sentinel.protocol.v2;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import sentinel.consensus.ConsensusService;
import sentinel.consensus.StandaloneService;
import sentinel.event.EventCodec;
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
 * <p>Desde la Fase II las escrituras y lecturas de eventos se delegan en un {@link ConsensusService}.
 * El nodo normal usa {@link StandaloneService}: nunca emite ACK_PENDING ni ACK_COMMITTED, porque
 * ACK_COMMITTED exige una decisión de consenso ({@link ConsensusService.CommitProof}). Thread-safe:
 * solo contadores atómicos y datos inmutables.
 */
public final class ApplicationHandler implements MessageHandler {
    private final String nodeId;
    private final Supplier<TcpServer.Stats> stats;
    private final ConsensusService consensus;
    private final long startNanos = System.nanoTime();
    private final AtomicLong v1Requests = new AtomicLong();
    private final AtomicLong v2Requests = new AtomicLong();
    private final AtomicLong v2Errors = new AtomicLong();

    /**
     * @param nodeId sid con el que responde este nodo (debe cumplir la gramática de id)
     * @param stats  estadísticas del transporte; puede devolver null si aún no hay servidor
     */
    public ApplicationHandler(String nodeId, Supplier<TcpServer.Stats> stats) {
        this(nodeId, stats, new StandaloneService());
    }

    /** Variante con un servicio de consenso (Fase III en adelante). */
    public ApplicationHandler(String nodeId, Supplier<TcpServer.Stats> stats, ConsensusService consensus) {
        if (!Grammar.isId(nodeId)) {
            throw new IllegalArgumentException("nodeId no cumple la gramática de identificador: " + nodeId);
        }
        if (consensus == null) {
            throw new IllegalArgumentException("se requiere un ConsensusService (StandaloneService si no hay consenso)");
        }
        this.nodeId = nodeId;
        this.stats = stats;
        this.consensus = consensus;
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
            case GET_STATUS -> status(req);
            case GET_METRICS -> metrics(req);
            // El evento ya fue validado por ProtocolCodec (un evento inválido produce INVALID_FIELD).
            case SUBMIT_EVENT -> submit(req);
            case GET_EVENTS -> events(req);
            default -> throw new IllegalStateException("tipo de petición sin manejar: " + req.type());
        };
    }

    private Envelope status(Envelope req) {
        // Una sola foto del consenso para no mezclar término, rol y líder de instantes distintos.
        ConsensusService.Status st = consensus.status();
        List<String> kv = new ArrayList<>(List.of("algo", st.algorithm(), "proto", Envelope.VERSION,
                "role", st.role(), "uptime_ms", Long.toString((System.nanoTime() - startNanos) / 1_000_000L)));
        if (st.leaderId() != null) {
            kv.addAll(List.of("leader", st.leaderId()));
        }
        if (st.term() >= 0) {
            kv.addAll(List.of("term", Long.toString(st.term())));
        }
        // Campos de extensión x_ (índices, salud, hash de estado); los clientes que no los conocen los ignoran.
        new java.util.TreeMap<>(st.extensions()).forEach((k, v) -> kv.addAll(List.of(k, v)));
        return req.reply(MessageType.STATUS, nodeId, kv.toArray(String[]::new));
    }

    // Traducimos la decisión del servicio de consenso a la respuesta del protocolo.
    private Envelope submit(Envelope req) throws ProtocolException {
        ConsensusService.SubmitResult r = consensus.submit(EventCodec.decode(req.get("event")), req.requestId());
        return switch (r) {
            case ConsensusService.Pending p -> req.reply(MessageType.ACK_PENDING, nodeId, "eid", p.eid(), "hash", p.hash());
            // ACK_COMMITTED solo sale de aquí y solo con una CommitProof del algoritmo.
            case ConsensusService.Committed c -> req.reply(MessageType.ACK_COMMITTED, nodeId, "eid", c.eid(),
                    "hash", c.hash(), "index", Long.toString(c.proof().logIndex()));
            case ConsensusService.NotLeader n -> notLeader(req, n);
            case ConsensusService.Rejected x -> ProtocolCodec.error(req.requestId(), nodeId, ErrorCode.valueOf(x.code()), x.message());
            case ConsensusService.NotImplemented ni -> ProtocolCodec.error(req.requestId(), nodeId, ErrorCode.NOT_IMPLEMENTED, ni.message());
            case ConsensusService.Busy b -> req.reply(MessageType.ERROR_BUSY, nodeId, "retry_after_ms",
                    Long.toString(Math.min(600_000, Math.max(0, b.retryAfterMs()))));
        };
    }

    private Envelope notLeader(Envelope req, ConsensusService.NotLeader n) {
        List<String> kv = new ArrayList<>();
        if (n.leaderId() != null) {
            kv.addAll(List.of("leader", n.leaderId()));
        }
        if (n.leaderAddr() != null) {
            kv.addAll(List.of("leader_addr", n.leaderAddr()));
        }
        return req.reply(MessageType.NOT_LEADER, nodeId, kv.toArray(String[]::new));
    }

    private Envelope events(Envelope req) throws ProtocolException {
        Envelope page = consensus.events(req, nodeId, req.getLong("from"), (int) req.getLong("limit"));
        if (page == null) {
            return ProtocolCodec.error(req.requestId(), nodeId, ErrorCode.NOT_IMPLEMENTED,
                    "no existe registro de eventos confirmados: este nodo no ejecuta consenso");
        }
        return page;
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
        List<String> kv = new ArrayList<>(List.of(
                "accepted", Long.toString(accepted), "busy", Long.toString(busy),
                "completed", Long.toString(completed), "discarded", Long.toString(discarded),
                "open", Long.toString(open), "queued", Long.toString(queued),
                "rejected_limit", Long.toString(rl), "rejected_queue", Long.toString(rq),
                "v1_requests", Long.toString(v1Requests.get()),
                "v2_errors", Long.toString(v2Errors.get()),
                "v2_requests", Long.toString(v2Requests.get())));
        // Contadores del consenso como extensiones x_ (por ejemplo x_elections); se ignoran si no se conocen.
        new java.util.TreeMap<>(consensus.metrics()).forEach((k, v) -> {
            String key = "x_" + k;
            if (key.matches("[a-z][a-z0-9_]{0,31}")) {
                kv.addAll(List.of(key, Long.toString(v)));
            }
        });
        return req.reply(MessageType.METRICS, nodeId, kv.toArray(String[]::new));
    }

    private String encodeInternal(String rid) {
        try {
            return ProtocolCodec.encode(ProtocolCodec.error(rid, nodeId, ErrorCode.INTERNAL, "respuesta interna inválida"));
        } catch (ProtocolException e) {
            throw new IllegalStateException(e);
        }
    }
}
