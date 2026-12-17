package sentinel.protocol.v2;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import sentinel.event.SyntheticEvent;
import sentinel.transport.FrameCodec;

/**
 * Definición y generación de los test vectors comunes de common/test-vectors/v02-draft/.
 *
 * <p><b>Origen de las expectativas.</b> En los casos INVÁLIDOS, el código de error esperado
 * está escrito a mano aquí (derivado del borrador de protocolo), no lo calcula la
 * implementación Java. En los casos VÁLIDOS, la forma canónica, la trama y el SHA-256 sí los
 * produce la implementación Java; por eso los verifica después un oráculo Python escrito por
 * separado (oracle_v02.py), con su propio codificador y {@code hashlib}.
 *
 * <p>Todos los datos son sintéticos: no hay biometría, fotos, nombres ni datos personales.
 *
 * <pre>
 *   java -cp build/java;build/java-test sentinel.protocol.v2.Vectors [directorio]   (Windows)
 *   java -cp build/java:build/java-test sentinel.protocol.v2.Vectors [directorio]   (Ubuntu)
 * </pre>
 */
public final class Vectors {
    public static final Path DEFAULT_DIR = Path.of("common", "test-vectors", "v02-draft");
    static final String V = "SENTINEL/0.2 ";
    static final HexFormat HEX = HexFormat.of();

    private Vectors() {
    }

    // ------------------------------------------------------------------ eventos

    public static final SyntheticEvent EV_MIN = SyntheticEvent.of("evt-0001", "sim-cam-1", 1_767_225_600_000L,
            "synthetic.detection", null);
    public static final SyntheticEvent EV_PAYLOAD = SyntheticEvent.of("evt-0002", "sim-cam-2", 1_767_225_601_234L,
            "synthetic.detection", Map.of("conf", "0.9000", "zone", "lab-1"));
    public static final SyntheticEvent EV_UNICODE = SyntheticEvent.of("evt-0003", "sim-gen", 1_767_225_602_000L,
            "synthetic.note", Map.of("label", "zona norte – ñ 😀 a=b c%d", "seq", "3"));
    public static final SyntheticEvent EV_TS_ZERO = SyntheticEvent.of("evt-0004", "sim-gen", 0L,
            "synthetic.heartbeat", null);
    public static final SyntheticEvent EV_TS_MAX = SyntheticEvent.of("evt-0005", "sim-gen", 253_402_300_799_999L,
            "synthetic.heartbeat", null);
    public static final SyntheticEvent EV_LONG_IDS = SyntheticEvent.of("e".repeat(64), "S".repeat(64),
            1_767_225_603_000L, "a".repeat(32), Map.of("k", "v"));

    static List<Map.Entry<String, SyntheticEvent>> events() {
        return List.of(Map.entry("ev-min", EV_MIN), Map.entry("ev-payload", EV_PAYLOAD),
                Map.entry("ev-unicode", EV_UNICODE), Map.entry("ev-ts-zero", EV_TS_ZERO),
                Map.entry("ev-ts-max", EV_TS_MAX), Map.entry("ev-long-ids", EV_LONG_IDS));
    }

    /** {id, canónico (texto), código esperado}. */
    static List<String[]> invalidEvents() {
        StringBuilder big = new StringBuilder(); // payload de ~9 KB: el evento supera 8192 bytes
        for (int i = 0; i < 9; i++) {
            big.append(i == 0 ? "" : "%20").append('k').append(i).append("%3D").append("x".repeat(1000));
        }
        return List.of(
                new String[] {"evi-order", "eid=evt-9 etype=synthetic.x schema=1 ts=1 src=sim", "NON_CANONICAL"},
                new String[] {"evi-dup", "eid=evt-9 eid=evt-8 etype=synthetic.x schema=1 src=sim ts=1", "DUPLICATE_FIELD"},
                new String[] {"evi-unknown", "eid=evt-9 etype=synthetic.x foo=1 schema=1 src=sim ts=1", "UNKNOWN_FIELD"},
                new String[] {"evi-missing-ts", "eid=evt-9 etype=synthetic.x schema=1 src=sim", "MISSING_FIELD"},
                new String[] {"evi-schema-2", "eid=evt-9 etype=synthetic.x schema=2 src=sim ts=1", "INVALID_FIELD"},
                new String[] {"evi-schema-01", "eid=evt-9 etype=synthetic.x schema=01 src=sim ts=1", "INVALID_FIELD"},
                new String[] {"evi-ts-neg", "eid=evt-9 etype=synthetic.x schema=1 src=sim ts=-1", "INVALID_FIELD"},
                new String[] {"evi-ts-big", "eid=evt-9 etype=synthetic.x schema=1 src=sim ts=253402300800000", "INVALID_FIELD"},
                new String[] {"evi-ts-float", "eid=evt-9 etype=synthetic.x schema=1 src=sim ts=1.5", "INVALID_FIELD"},
                new String[] {"evi-etype-upper", "eid=evt-9 etype=Synthetic schema=1 src=sim ts=1", "INVALID_FIELD"},
                new String[] {"evi-eid-bad", "eid=.evt etype=synthetic.x schema=1 src=sim ts=1", "INVALID_FIELD"},
                new String[] {"evi-payload-order", "eid=evt-9 etype=synthetic.x payload=b%3D1%20a%3D2 schema=1 src=sim ts=1", "INVALID_FIELD"},
                new String[] {"evi-payload-dup", "eid=evt-9 etype=synthetic.x payload=a%3D1%20a%3D2 schema=1 src=sim ts=1", "INVALID_FIELD"},
                new String[] {"evi-payload-key", "eid=evt-9 etype=synthetic.x payload=A%3D1 schema=1 src=sim ts=1", "INVALID_FIELD"},
                new String[] {"evi-payload-raw", "eid=evt-9 etype=synthetic.x payload=a%3Db%2Bc schema=1 src=sim ts=1", "INVALID_FIELD"},
                new String[] {"evi-lower-hex", "eid=evt-9 etype=synthetic.x payload=a%3d1 schema=1 src=sim ts=1", "NON_CANONICAL"},
                new String[] {"evi-double-space", "eid=evt-9  etype=synthetic.x schema=1 src=sim ts=1", "MALFORMED"},
                new String[] {"evi-too-big", "eid=evt-9 etype=synthetic.x payload=" + big + " schema=1 src=sim ts=1", "INVALID_FIELD"});
    }

    // ------------------------------------------------------------------ percent-encoding

    /** Textos válidos: {id, texto}. La forma codificada la calcula Java y la verifica Python. */
    static List<String[]> percentValid() {
        return List.of(
                new String[] {"pct-unreserved", "AZaz09-._~"},
                new String[] {"pct-space", "a b"},
                new String[] {"pct-reserved", "=%& +/?#:;,@!$'()*[]\"<>\\^`{|}"},
                new String[] {"pct-controls", "\t\n\r\u0000\u007F"},
                new String[] {"pct-latin", "ñÑáéíóúü"},
                new String[] {"pct-3byte", "– €"},
                new String[] {"pct-4byte", "😀"},
                new String[] {"pct-mixed", "Hola UNI – 2026 ñ"});
    }

    /** {id, valor en la línea, código esperado}. */
    static List<String[]> percentInvalid() {
        return List.of(
                new String[] {"pcti-empty", "", "MALFORMED"},
                new String[] {"pcti-incomplete-1", "a%4", "MALFORMED"},
                new String[] {"pcti-incomplete-0", "a%", "MALFORMED"},
                new String[] {"pcti-nonhex", "%ZZ", "MALFORMED"},
                new String[] {"pcti-raw-plus", "a+b", "MALFORMED"},
                new String[] {"pcti-raw-eq", "a=b", "MALFORMED"},
                new String[] {"pcti-raw-unicode", "ñ", "MALFORMED"},
                new String[] {"pcti-lowercase", "%c3%b1", "NON_CANONICAL"},
                new String[] {"pcti-mixedcase", "%C3%b1", "NON_CANONICAL"},
                new String[] {"pcti-encoded-unreserved", "%41", "NON_CANONICAL"},
                new String[] {"pcti-encoded-tilde", "%7E", "NON_CANONICAL"},
                new String[] {"pcti-lone-lead", "%C3", "MALFORMED"},
                new String[] {"pcti-overlong", "%C0%80", "MALFORMED"},
                new String[] {"pcti-surrogate", "%ED%A0%80", "MALFORMED"},
                new String[] {"pcti-above-max", "%F4%90%80%80", "MALFORMED"},
                new String[] {"pcti-first-error-wins", "%41%ZZ", "NON_CANONICAL"});
    }

    // ------------------------------------------------------------------ envelopes

    static List<Map.Entry<String, Envelope>> validEnvelopes() {
        String rid = "r-0001";
        List<Map.Entry<String, Envelope>> l = new ArrayList<>();
        l.add(Map.entry("env-ping", Envelope.of(MessageType.PING, rid, "cli-1")));
        l.add(Map.entry("env-ping-uuid", Envelope.of(MessageType.PING, "0f8fad5b-d9cb-469f-a165-70867728950e", "cli-1")));
        l.add(Map.entry("env-ping-ids-64", Envelope.of(MessageType.PING, "R".repeat(64), "c".repeat(64))));
        l.add(Map.entry("env-ping-ext", Envelope.of(MessageType.PING, rid, "cli-1", "x_trace", "t 1/2")));
        l.add(Map.entry("env-pong", Envelope.of(MessageType.PONG, rid, "java-9102")));
        l.add(Map.entry("env-get-status", Envelope.of(MessageType.GET_STATUS, rid, "cli-1")));
        l.add(Map.entry("env-status-min", Envelope.of(MessageType.STATUS, rid, "java-9102",
                "algo", "none", "proto", "0.2", "role", "standalone", "uptime_ms", "1234")));
        l.add(Map.entry("env-status-full", Envelope.of(MessageType.STATUS, rid, "n1",
                "algo", "raft", "leader", "n2", "proto", "0.2", "role", "follower", "term", "7", "uptime_ms", "0")));
        l.add(Map.entry("env-get-metrics", Envelope.of(MessageType.GET_METRICS, rid, "cli-1")));
        l.add(Map.entry("env-metrics", Envelope.of(MessageType.METRICS, rid, "java-9102",
                "accepted", "10", "busy", "1", "completed", "8", "discarded", "0", "open", "2", "queued", "0",
                "rejected_limit", "0", "rejected_queue", "0", "v1_requests", "3", "v2_errors", "1",
                "v2_requests", "9223372036854775807")));
        l.add(Map.entry("env-submit", Envelope.of(MessageType.SUBMIT_EVENT, rid, "cli-1", "event", EV_PAYLOAD.canonical())));
        l.add(Map.entry("env-submit-unicode", Envelope.of(MessageType.SUBMIT_EVENT, rid, "cli-1", "event", EV_UNICODE.canonical())));
        l.add(Map.entry("env-get-events", Envelope.of(MessageType.GET_EVENTS, rid, "cli-1", "from", "0", "limit", "100")));
        l.add(Map.entry("env-events-empty", Envelope.of(MessageType.EVENTS, rid, "n1", "count", "0", "next", "0")));
        l.add(Map.entry("env-events-2", Envelope.of(MessageType.EVENTS, rid, "n1", "count", "2",
                "events", EV_MIN.canonical() + "\n" + EV_PAYLOAD.canonical(), "next", "2")));
        l.add(Map.entry("env-ack-pending", Envelope.of(MessageType.ACK_PENDING, rid, "n1",
                "eid", EV_PAYLOAD.eventId(), "hash", EV_PAYLOAD.sha256())));
        l.add(Map.entry("env-ack-committed", Envelope.of(MessageType.ACK_COMMITTED, rid, "n1",
                "eid", EV_PAYLOAD.eventId(), "hash", EV_PAYLOAD.sha256(), "index", "1")));
        l.add(Map.entry("env-not-leader", Envelope.of(MessageType.NOT_LEADER, rid, "n2",
                "leader", "n1", "leader_addr", "127.0.0.1:9102")));
        l.add(Map.entry("env-not-leader-unknown", Envelope.of(MessageType.NOT_LEADER, rid, "n2")));
        l.add(Map.entry("env-error-unicode", Envelope.of(MessageType.ERROR, rid, "n1",
                "code", "NOT_IMPLEMENTED", "msg", "evento válido – ñ 😀 a=b&c%d+e/f")));
        l.add(Map.entry("env-error-no-rid", Envelope.of(MessageType.ERROR, null, "n1", "code", "MALFORMED")));
        l.add(Map.entry("env-error-busy", Envelope.of(MessageType.ERROR_BUSY, rid, "n1", "retry_after_ms", "250")));
        l.add(Map.entry("env-error-busy-min", Envelope.of(MessageType.ERROR_BUSY, rid, "n1")));
        // Exactamente 65536 bytes de cuerpo: el máximo permitido por la trama.
        String prefix = V + "type=PING rid=r-0001 sid=cli-1 x_pad=";
        l.add(Map.entry("env-max-65536", Envelope.of(MessageType.PING, rid, "cli-1",
                "x_pad", "a".repeat(65_536 - prefix.length()))));
        return l;
    }

    /** {id, cuerpo (texto), código esperado, rid recuperable o "-"}. */
    static List<String[]> invalidEnvelopes() {
        String ev = "eid=evt-9 etype=synthetic.x schema=2 src=sim ts=1";
        List<String[]> l = new ArrayList<>(List.of(
                // --- Etapa A: versión
                new String[] {"envi-version-only", "SENTINEL/0.2", "MALFORMED", "-"},
                new String[] {"envi-version-trailing-sp", "SENTINEL/0.2 ", "MALFORMED", "-"},
                new String[] {"envi-version-0.3", "SENTINEL/0.3 type=PING rid=r1 sid=c1", "UNSUPPORTED_VERSION", "r1"},
                new String[] {"envi-version-1.0", "SENTINEL/1.0 type=PING rid=r1 sid=c1", "UNSUPPORTED_VERSION", "r1"},
                new String[] {"envi-version-garbage", "SENTINEL/0.2x type=PING rid=r1 sid=c1", "MALFORMED", "r1"},
                new String[] {"envi-version-empty", "SENTINEL/ type=PING rid=r1 sid=c1", "MALFORMED", "r1"},
                new String[] {"envi-version-lower", "SENTINEL/v0.2 type=PING rid=r1 sid=c1", "MALFORMED", "r1"},
                // --- Etapa A: tokens
                new String[] {"envi-double-space", "SENTINEL/0.2  type=PING rid=r1 sid=c1", "MALFORMED", "r1"},
                new String[] {"envi-trailing-space", V + "type=PING rid=r1 sid=c1 ", "MALFORMED", "r1"},
                new String[] {"envi-tab", V + "type=PING\trid=r1 sid=c1", "MALFORMED", "-"},
                new String[] {"envi-no-equals", V + "type=PING rid=r1 sid=c1 junk", "MALFORMED", "r1"},
                new String[] {"envi-key-upper", V + "Type=PING rid=r1 sid=c1", "MALFORMED", "r1"},
                new String[] {"envi-key-33", V + "type=PING rid=r1 sid=c1 x_" + "a".repeat(31) + "=1", "MALFORMED", "r1"},
                new String[] {"envi-empty-value", V + "type=PING rid=r1 sid=c1 x_a=", "MALFORMED", "r1"},
                new String[] {"envi-raw-plus", V + "type=ERROR rid=r1 sid=c1 code=INTERNAL msg=a+b", "MALFORMED", "r1"},
                new String[] {"envi-raw-unicode", V + "type=ERROR rid=r1 sid=c1 code=INTERNAL msg=ñ", "MALFORMED", "r1"},
                new String[] {"envi-pct-incomplete", V + "type=ERROR rid=r1 sid=c1 code=INTERNAL msg=a%4", "MALFORMED", "r1"},
                new String[] {"envi-pct-lower", V + "type=ERROR rid=r1 sid=c1 code=INTERNAL msg=%c3%b1", "NON_CANONICAL", "r1"},
                new String[] {"envi-pct-unreserved", V + "type=ERROR rid=r1 sid=c1 code=INTERNAL msg=%41", "NON_CANONICAL", "r1"},
                new String[] {"envi-bad-utf8", V + "type=ERROR rid=r1 sid=c1 code=INTERNAL msg=%C3%28", "MALFORMED", "r1"},
                // --- Etapa B
                new String[] {"envi-dup-rid", V + "type=PING rid=r1 rid=r2 sid=c1", "DUPLICATE_FIELD", "-"},
                new String[] {"envi-dup-field", V + "type=PING rid=r1 sid=c1 x_a=1 x_a=2", "DUPLICATE_FIELD", "r1"},
                new String[] {"envi-dup-before-order", V + "type=PING sid=c1 rid=r1 sid=c2", "DUPLICATE_FIELD", "r1"},
                new String[] {"envi-type-not-first", V + "rid=r1 type=PING sid=c1", "MALFORMED", "r1"},
                new String[] {"envi-sid-before-rid", V + "type=PING sid=c1 rid=r1", "NON_CANONICAL", "r1"},
                new String[] {"envi-header-late", V + "type=PING rid=r1 x_a=1 sid=c1", "NON_CANONICAL", "r1"},
                new String[] {"envi-not-ascending", V + "type=GET_EVENTS rid=r1 sid=c1 limit=1 from=0", "NON_CANONICAL", "r1"},
                // --- Etapa C
                new String[] {"envi-unknown-type", V + "type=FOO rid=r1 sid=c1", "UNKNOWN_TYPE", "r1"},
                new String[] {"envi-type-lower", V + "type=ping rid=r1 sid=c1", "UNKNOWN_TYPE", "r1"},
                new String[] {"envi-missing-rid", V + "type=PING sid=c1", "MISSING_FIELD", "-"},
                new String[] {"envi-missing-sid", V + "type=PING rid=r1", "MISSING_FIELD", "r1"},
                new String[] {"envi-rid-bad-start", V + "type=PING rid=-r1 sid=c1", "INVALID_FIELD", "-"},
                new String[] {"envi-rid-65", V + "type=PING rid=" + "r".repeat(65) + " sid=c1", "INVALID_FIELD", "-"},
                new String[] {"envi-rid-encoded", V + "type=PING rid=r%201 sid=c1", "INVALID_FIELD", "-"},
                new String[] {"envi-sid-bad", V + "type=PING rid=r1 sid=_c1", "INVALID_FIELD", "r1"},
                new String[] {"envi-unknown-field", V + "type=PING rid=r1 sid=c1 foo=1", "UNKNOWN_FIELD", "r1"},
                new String[] {"envi-unknown-before-missing", V + "type=GET_EVENTS rid=r1 sid=c1 foo=1 from=0", "UNKNOWN_FIELD", "r1"},
                new String[] {"envi-missing-limit", V + "type=GET_EVENTS rid=r1 sid=c1 from=0", "MISSING_FIELD", "r1"},
                new String[] {"envi-missing-before-invalid", V + "type=GET_EVENTS rid=r1 sid=c1 from=01", "MISSING_FIELD", "r1"},
                new String[] {"envi-num-leading-zero", V + "type=GET_EVENTS rid=r1 sid=c1 from=01 limit=1", "INVALID_FIELD", "r1"},
                new String[] {"envi-num-negative", V + "type=GET_EVENTS rid=r1 sid=c1 from=-1 limit=1", "INVALID_FIELD", "r1"},
                new String[] {"envi-num-plus", V + "type=GET_EVENTS rid=r1 sid=c1 from=%2B1 limit=1", "INVALID_FIELD", "r1"},
                new String[] {"envi-num-exp", V + "type=GET_EVENTS rid=r1 sid=c1 from=1e3 limit=1", "INVALID_FIELD", "r1"},
                new String[] {"envi-num-overflow", V + "type=GET_EVENTS rid=r1 sid=c1 from=9223372036854775808 limit=1", "INVALID_FIELD", "r1"},
                new String[] {"envi-num-unicode-digit", V + "type=GET_EVENTS rid=r1 sid=c1 from=%D9%A1 limit=1", "INVALID_FIELD", "r1"},
                new String[] {"envi-limit-0", V + "type=GET_EVENTS rid=r1 sid=c1 from=0 limit=0", "INVALID_FIELD", "r1"},
                new String[] {"envi-limit-101", V + "type=GET_EVENTS rid=r1 sid=c1 from=0 limit=101", "INVALID_FIELD", "r1"},
                new String[] {"envi-first-invalid-wins", V + "type=GET_EVENTS rid=r1 sid=c1 from=x limit=0", "INVALID_FIELD", "r1"},
                new String[] {"envi-proto", V + "type=STATUS rid=r1 sid=n1 algo=none proto=0.3 role=standalone uptime_ms=1", "INVALID_FIELD", "r1"},
                new String[] {"envi-algo", V + "type=STATUS rid=r1 sid=n1 algo=paxos proto=0.2 role=standalone uptime_ms=1", "INVALID_FIELD", "r1"},
                new String[] {"envi-error-code", V + "type=ERROR rid=r1 sid=n1 code=FOO", "INVALID_FIELD", "r1"},
                new String[] {"envi-hash-upper", V + "type=ACK_PENDING rid=r1 sid=n1 eid=evt-1 hash=" + "A".repeat(64), "INVALID_FIELD", "r1"},
                new String[] {"envi-index-0", V + "type=ACK_COMMITTED rid=r1 sid=n1 eid=evt-1 hash=" + "a".repeat(64) + " index=0", "INVALID_FIELD", "r1"},
                new String[] {"envi-addr-port", V + "type=NOT_LEADER rid=r1 sid=n1 leader_addr=127.0.0.1%3A70000", "INVALID_FIELD", "r1"},
                new String[] {"envi-events-count", V + "type=EVENTS rid=r1 sid=n1 count=1 next=0", "INVALID_FIELD", "r1"},
                new String[] {"envi-submit-bad-event", V + "type=SUBMIT_EVENT rid=r1 sid=c1 event=" + pct(ev), "INVALID_FIELD", "r1"},
                new String[] {"envi-submit-event-raw", V + "type=SUBMIT_EVENT rid=r1 sid=c1 event=eid", "INVALID_FIELD", "r1"},
                new String[] {"envi-error-msg-513", V + "type=ERROR rid=r1 sid=n1 code=INTERNAL msg=" + "m".repeat(513), "INVALID_FIELD", "r1"}));
        String big = V + "type=PING rid=r1 sid=c1 x_pad=";
        l.add(new String[] {"envi-too-large-65537", big + "a".repeat(65_537 - big.length()), "TOO_LARGE", "r1"});
        return l;
    }

    // ------------------------------------------------------------------ correlación

    /** {id, petición, respuesta, veredicto esperado}. */
    static List<String[]> correlation() {
        String ping = V + "type=PING rid=r-0001 sid=cli-1";
        String getStatus = V + "type=GET_STATUS rid=r-0002 sid=cli-1";
        String submit;
        try {
            submit = ProtocolCodec.encode(Envelope.of(MessageType.SUBMIT_EVENT, "r-0003", "cli-1", "event", EV_MIN.canonical()));
        } catch (ProtocolException e) {
            throw new IllegalStateException(e);
        }
        String hash = EV_MIN.sha256();
        return List.of(
                new String[] {"cor-pong-ok", ping, V + "type=PONG rid=r-0001 sid=n1", "OK"},
                new String[] {"cor-error-ok", ping, V + "type=ERROR rid=r-0001 sid=n1 code=INTERNAL", "OK"},
                new String[] {"cor-busy-ok", ping, V + "type=ERROR_BUSY rid=r-0001 sid=n1", "OK"},
                new String[] {"cor-pong-other-rid", ping, V + "type=PONG rid=r-0009 sid=n1", "RID_MISMATCH"},
                new String[] {"cor-rid-case", ping, V + "type=PONG rid=R-0001 sid=n1", "RID_MISMATCH"},
                new String[] {"cor-error-no-rid", ping, V + "type=ERROR sid=n1 code=MALFORMED", "RID_MISMATCH"},
                new String[] {"cor-wrong-type", ping, V + "type=STATUS rid=r-0001 sid=n1 algo=none proto=0.2 role=standalone uptime_ms=1", "TYPE_NOT_ALLOWED"},
                new String[] {"cor-request-as-reply", ping, V + "type=PING rid=r-0001 sid=n1", "TYPE_NOT_ALLOWED"},
                new String[] {"cor-status-not-leader", getStatus, V + "type=NOT_LEADER rid=r-0002 sid=n1", "TYPE_NOT_ALLOWED"},
                new String[] {"cor-status-ok", getStatus, V + "type=STATUS rid=r-0002 sid=n1 algo=none proto=0.2 role=standalone uptime_ms=5", "OK"},
                new String[] {"cor-submit-not-leader", submit, V + "type=NOT_LEADER rid=r-0003 sid=n2 leader=n1", "OK"},
                new String[] {"cor-submit-ack-pending", submit, V + "type=ACK_PENDING rid=r-0003 sid=n1 eid=evt-0001 hash=" + hash, "OK"},
                new String[] {"cor-submit-pong", submit, V + "type=PONG rid=r-0003 sid=n1", "TYPE_NOT_ALLOWED"},
                new String[] {"cor-v1-unknown", ping, "ERROR UNKNOWN_COMMAND", "PEER_V1_ONLY"},
                new String[] {"cor-v1-pong", ping, "PONG", "NOT_V2"},
                new String[] {"cor-invalid-v2", ping, V + "type=PONG rid=r-0001 sid=n1 foo=1", "INVALID"},
                new String[] {"cor-v03", ping, "SENTINEL/0.3 type=PONG rid=r-0001 sid=n1", "INVALID"});
    }

    // ------------------------------------------------------------------ escritura

    static String pct(String s) {
        try {
            return Grammar.percentEncode(s);
        } catch (ProtocolException e) {
            throw new IllegalArgumentException(e);
        }
    }

    static String hex(String s) {
        return HEX.formatHex(s.getBytes(StandardCharsets.UTF_8));
    }

    static String fieldsColumn(Map<String, String> fields) {
        if (fields.isEmpty()) {
            return "-";
        }
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> e : fields.entrySet()) {
            if (sb.length() > 0) {
                sb.append(',');
            }
            sb.append(e.getKey()).append(':').append(hex(e.getValue()));
        }
        return sb.toString();
    }

    static String frameHex(String body) {
        try {
            return HEX.formatHex(FrameCodec.encode(FrameCodec.encodeUtf8(body)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Contenido de cada archivo, por nombre. Determinista: misma entrada, mismos bytes. */
    public static Map<String, String> render() throws ProtocolException {
        Map<String, String> files = new TreeMap<>();
        String note = "# Generado por sentinel.protocol.v2.Vectors (Java). Borrador v0.2: sujeto a revisión del equipo.\n"
                + "# Columnas separadas por TAB. Datos 100% sintéticos.\n";

        StringBuilder sb = new StringBuilder(note);
        sb.append("# id\ttexto_utf8_hex\tcodificado\n");
        for (String[] r : percentValid()) {
            sb.append(r[0]).append('\t').append(hex(r[1])).append('\t').append(Grammar.percentEncode(r[1])).append('\n');
        }
        files.put("percent-valid.tsv", sb.toString());

        sb = new StringBuilder(note);
        sb.append("# id\tvalor_en_la_linea_hex\tcodigo_esperado\n");
        for (String[] r : percentInvalid()) {
            sb.append(r[0]).append('\t').append(r[1].isEmpty() ? "-" : hex(r[1])).append('\t').append(r[2]).append('\n');
        }
        files.put("percent-invalid.tsv", sb.toString());

        sb = new StringBuilder(note);
        sb.append("# id\tcuerpo\ttrama_hex\ttype\trid\tsid\tcampos (clave:valor_utf8_hex,... o -)\n");
        for (Map.Entry<String, Envelope> e : validEnvelopes()) {
            Envelope env = e.getValue();
            String body = ProtocolCodec.encode(env);
            sb.append(e.getKey()).append('\t').append(body).append('\t').append(frameHex(body)).append('\t')
                    .append(env.type().wireName()).append('\t').append(env.requestId() == null ? "-" : env.requestId())
                    .append('\t').append(env.senderId()).append('\t').append(fieldsColumn(env.fields())).append('\n');
        }
        files.put("envelope-valid.tsv", sb.toString());

        sb = new StringBuilder(note);
        sb.append("# id\tcuerpo_utf8_hex\tcodigo_esperado\trid_recuperable (o -)\n");
        for (String[] r : invalidEnvelopes()) {
            sb.append(r[0]).append('\t').append(hex(r[1])).append('\t').append(r[2]).append('\t').append(r[3]).append('\n');
        }
        files.put("envelope-invalid.tsv", sb.toString());

        sb = new StringBuilder(note);
        sb.append("# id\tcanonico\tsha256\teid\tsrc\tts\tetype\tschema\tpayload (clave:valor_utf8_hex,... o -)\n");
        for (Map.Entry<String, SyntheticEvent> e : events()) {
            SyntheticEvent ev = e.getValue();
            sb.append(e.getKey()).append('\t').append(ev.canonical()).append('\t').append(ev.sha256()).append('\t')
                    .append(ev.eventId()).append('\t').append(ev.sourceId()).append('\t').append(ev.timestampMs())
                    .append('\t').append(ev.eventType()).append('\t').append(ev.schemaVersion()).append('\t')
                    .append(fieldsColumn(ev.payload())).append('\n');
        }
        files.put("event-valid.tsv", sb.toString());

        sb = new StringBuilder(note);
        sb.append("# id\tcanonico_utf8_hex\tcodigo_esperado\n");
        for (String[] r : invalidEvents()) {
            sb.append(r[0]).append('\t').append(hex(r[1])).append('\t').append(r[2]).append('\n');
        }
        files.put("event-invalid.tsv", sb.toString());

        sb = new StringBuilder(note);
        sb.append("# id\tpeticion\trespuesta\tveredicto_esperado\n");
        for (String[] r : correlation()) {
            sb.append(r[0]).append('\t').append(r[1]).append('\t').append(r[2]).append('\t').append(r[3]).append('\n');
        }
        files.put("correlation.tsv", sb.toString());
        return files;
    }

    public static void main(String[] args) throws Exception {
        Path dir = args.length > 0 ? Path.of(args[0]) : DEFAULT_DIR;
        Files.createDirectories(dir);
        for (Map.Entry<String, String> f : render().entrySet()) {
            Files.writeString(dir.resolve(f.getKey()), f.getValue(), StandardCharsets.UTF_8);
            System.out.println("escrito " + dir.resolve(f.getKey()) + " (" + f.getValue().lines().count() + " líneas)");
        }
    }
}
