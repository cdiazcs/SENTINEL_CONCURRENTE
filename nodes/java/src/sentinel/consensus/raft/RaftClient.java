package sentinel.consensus.raft;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import sentinel.event.EventCodec;
import sentinel.event.SyntheticEvent;
import sentinel.protocol.v2.Envelope;
import sentinel.protocol.v2.MessageType;
import sentinel.protocol.v2.ProtocolException;
import sentinel.protocol.v2.V2Client;
import sentinel.transport.TcpClient;
import sentinel.transport.TransportException;

// Cliente v0.2 para un clúster de consenso. No conoce los detalles de Raft: solo usa GET_STATUS,
// SUBMIT_EVENT, NOT_LEADER y GET_EVENTS. Solo se conecta a las direcciones configuradas del laboratorio.
// No es seguro entre hilos: cada hilo usa su propia instancia.
public final class RaftClient implements AutoCloseable {
    private final List<String> addrs;
    private final String sid;
    private final TcpClient.Options options;
    private final Map<String, V2Client> conns = new HashMap<>();
    private String leaderGuess;

    // Resultado final de un envío lógico (con sus reintentos).
    public record SubmitOutcome(Envelope reply, int attempts, int redirects, String target, String error) {
        public boolean committed() {
            return reply != null && reply.type() == MessageType.ACK_COMMITTED;
        }
    }

    public RaftClient(List<String> addrs, String sid, TcpClient.Options options) {
        if (addrs.isEmpty()) {
            throw new IllegalArgumentException("se necesita al menos una dirección del clúster");
        }
        this.addrs = List.copyOf(addrs);
        this.sid = sid;
        this.options = options;
    }

    public List<String> addrs() {
        return addrs;
    }

    private V2Client conn(String addr) {
        return conns.computeIfAbsent(addr, a -> new V2Client(TcpClient.forTarget(a, options), sid));
    }

    private void drop(String addr) {
        V2Client c = conns.remove(addr);
        if (c != null) {
            c.close();
        }
    }

    // Consulta GET_STATUS de un nodo; null si no responde.
    public Envelope status(String addr) {
        try {
            return conn(addr).status();
        } catch (TransportException | ProtocolException e) {
            drop(addr);
            return null;
        }
    }

    // Descubrimos al líder preguntando a todos; si hay varios, gana el de mayor término.
    public String findLeader() {
        String best = null;
        long bestTerm = -1;
        for (String a : addrs) {
            Envelope s = status(a);
            if (s != null && "leader".equals(s.get("role"))) {
                long term = Long.parseLong(s.get("term"));
                if (term > bestTerm) {
                    bestTerm = term;
                    best = a;
                }
            }
        }
        leaderGuess = best;
        return best;
    }

    // Envía un evento. Un reintento lógico conserva el mismo eid y el mismo rid, así el servidor lo deduplica.
    // Sigue NOT_LEADER solo hacia direcciones configuradas y nunca reintenta más de maxAttempts veces.
    public SubmitOutcome submit(SyntheticEvent event, int maxAttempts, long backoffMs) {
        String rid = Envelope.newRequestId();
        Envelope request = Envelope.of(MessageType.SUBMIT_EVENT, rid, sid, "event", event.canonical());
        String target = leaderGuess != null ? leaderGuess : addrs.get(0);
        Envelope last = null;
        String error = null;
        int redirects = 0;
        int next = 0;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                last = conn(target).call(request);
                error = null;
            } catch (TransportException | ProtocolException e) {
                drop(target);
                last = null;
                error = e.getMessage();
            }
            if (last != null) {
                switch (last.type()) {
                    case ACK_COMMITTED -> {
                        leaderGuess = target;
                        return new SubmitOutcome(last, attempt, redirects, target, null);
                    }
                    case ERROR -> {
                        return new SubmitOutcome(last, attempt, redirects, target, last.get("code") + ": " + last.get("msg"));
                    }
                    case NOT_LEADER -> {
                        String addr = last.get("leader_addr");
                        redirects++;
                        if (addr != null && addrs.contains(addr)) {
                            target = addr;
                            leaderGuess = addr;
                            continue;
                        }
                        if (addr != null) {
                            error = "redirección a una dirección no autorizada: " + addr;
                            return new SubmitOutcome(last, attempt, redirects, target, error);
                        }
                    }
                    default -> {
                        // ACK_PENDING o ERROR_BUSY: todavía sin decisión; reintentamos el mismo evento.
                    }
                }
            }
            // Sin respuesta útil: probamos el siguiente nodo configurado tras una pausa.
            if (last == null || last.type() == MessageType.NOT_LEADER) {
                target = addrs.get(next++ % addrs.size());
            }
            sleep(backoffMs);
        }
        return new SubmitOutcome(last, maxAttempts, redirects, target, error != null ? error : "sin decisión tras " + maxAttempts + " intentos");
    }

    // Recorremos todas las páginas de GET_EVENTS de un nodo (eventos confirmados localmente).
    public List<SyntheticEvent> allEvents(String addr) throws TransportException, ProtocolException {
        List<SyntheticEvent> out = new ArrayList<>();
        long from = 0;
        while (true) {
            V2Client c = conn(addr);
            Envelope r = c.callIdempotent(c.newRequest(MessageType.GET_EVENTS, "from", Long.toString(from), "limit", "100"));
            if (r.type() != MessageType.EVENTS) {
                throw new ProtocolException(sentinel.protocol.v2.ErrorCode.INTERNAL, "respuesta inesperada " + r.type());
            }
            int count = Integer.parseInt(r.get("count"));
            if (count == 0) {
                return out;
            }
            out.addAll(EventCodec.decodeList(r.get("events")));
            from = Long.parseLong(r.get("next"));
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        conns.values().forEach(V2Client::close);
        conns.clear();
    }
}
