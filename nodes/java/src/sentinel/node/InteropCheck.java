package sentinel.node;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import sentinel.event.SyntheticEvent;
import sentinel.protocol.v2.Envelope;
import sentinel.protocol.v2.Grammar;
import sentinel.protocol.v2.MessageType;
import sentinel.protocol.v2.ProtocolCodec;
import sentinel.protocol.v2.V2Client;
import sentinel.transport.TcpClient;

/**
 * Batería de interoperabilidad idéntica a la de nodes/python/client.py y nodes/go/cmd/client:
 * imprime "CHECK nombre PASS|FAIL detalle" y "SUMMARY client=java target=… pass=N fail=M".
 */
final class InteropCheck {
    private InteropCheck() {
    }

    @FunctionalInterface
    private interface Check {
        String run() throws Exception;
    }

    private static void expect(boolean cond, String detail) {
        if (!cond) {
            throw new IllegalStateException(detail);
        }
    }

    private static boolean isError(Envelope r, String code) {
        return r.type() == MessageType.ERROR && code.equals(r.get("code"));
    }

    static int run(String target, TcpClient.Options options, String sid) {
        List<String> names = new ArrayList<>();
        List<Check> checks = new ArrayList<>();
        try (V2Client c = new V2Client(TcpClient.forTarget(target, options), sid)) {
            TcpClient t = c.transport();
            names.add("v1-ping");
            checks.add(() -> { expect("PONG".equals(t.ping()), "sin PONG"); return ""; });
            names.add("v1-echo-ascii");
            checks.add(() -> { t.echo("Hola UNI"); return ""; });
            names.add("v1-echo-unicode");
            checks.add(() -> { t.echo("Ingeniería ñandú 日本 😀"); return ""; });
            names.add("v2-ping");
            checks.add(() -> { expect(c.ping().type() == MessageType.PONG, "sin PONG"); return ""; });
            names.add("v2-status");
            checks.add(() -> {
                Envelope r = c.status();
                expect(r.type() == MessageType.STATUS && "0.2".equals(r.get("proto")), ProtocolCodec.encode(r));
                return "algo=" + r.get("algo") + " role=" + r.get("role") + " sid=" + r.senderId();
            });
            names.add("v2-correlation");
            checks.add(() -> {
                Envelope req = Envelope.of(MessageType.PING, "rid-" + UUID.randomUUID().toString().substring(0, 8), sid);
                Envelope r = c.callIdempotent(req);
                expect(r.requestId().equals(req.requestId()), "rid distinto");
                return "rid=" + r.requestId();
            });
            names.add("v2-submit-valid-not-implemented");
            checks.add(() -> {
                SyntheticEvent ev = event(sid, 0);
                Envelope r = c.call(c.newRequest(MessageType.SUBMIT_EVENT, "event", ev.canonical()));
                expect(isError(r, "NOT_IMPLEMENTED"), ProtocolCodec.encode(r));
                return "eid=" + ev.eventId() + " hash=" + ev.sha256().substring(0, 16);
            });
            names.add("v2-submit-invalid-event");
            checks.add(() -> {
                String rid = Envelope.newRequestId();
                String bad = Grammar.percentEncode("eid=e1 etype=BAD.TYPE schema=1 src=sim ts=1");
                String raw = t.request(ProtocolCodec.VERSION_TOKEN + " type=SUBMIT_EVENT rid=" + rid + " sid=" + sid
                        + " event=" + bad);
                Envelope r = ProtocolCodec.decode(raw);
                expect(isError(r, "INVALID_FIELD") && rid.equals(r.requestId()), raw);
                return "";
            });
            names.add("v2-get-events-not-implemented");
            checks.add(() -> {
                Envelope r = c.callIdempotent(c.newRequest(MessageType.GET_EVENTS, "from", "0", "limit", "10"));
                expect(isError(r, "NOT_IMPLEMENTED"), ProtocolCodec.encode(r));
                return "";
            });
            names.add("v2-no-ack-without-consensus");
            checks.add(() -> {
                for (int i = 0; i < 5; i++) {
                    Envelope r = c.call(c.newRequest(MessageType.SUBMIT_EVENT, "event", event(sid, i).canonical()));
                    expect(r.type() != MessageType.ACK_COMMITTED && r.type() != MessageType.ACK_PENDING,
                            "confirmación sin consenso: " + r.type());
                }
                return "";
            });
            int failed = 0;
            for (int i = 0; i < checks.size(); i++) {
                try {
                    System.out.println("CHECK " + names.get(i) + " PASS " + checks.get(i).run());
                } catch (Exception e) {
                    failed++;
                    System.out.println("CHECK " + names.get(i) + " FAIL " + e.getMessage());
                }
            }
            System.out.println("SUMMARY client=java target=" + target + " pass=" + (checks.size() - failed) + " fail=" + failed);
            return failed == 0 ? 0 : 1;
        }
    }

    /** Evento 100 % sintético: sin biometría, fotos, nombres ni datos personales. */
    private static SyntheticEvent event(String sid, int seq) {
        return SyntheticEvent.of("syn-" + UUID.randomUUID().toString().substring(0, 12), "sim-" + sid,
                System.currentTimeMillis(), "synthetic.detection",
                Map.of("conf", "0.9000", "seq", Integer.toString(seq), "zone", "lab-1"));
    }
}
