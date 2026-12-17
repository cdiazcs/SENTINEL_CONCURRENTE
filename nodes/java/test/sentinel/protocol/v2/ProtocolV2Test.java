package sentinel.protocol.v2;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import sentinel.event.EventCodec;
import sentinel.event.EventHasher;
import sentinel.event.SyntheticEvent;
import sentinel.protocol.CommandHandler;
import sentinel.protocol.ProtocolRouter;
import sentinel.testkit.Check;
import sentinel.testkit.TestRunner;

/**
 * Pruebas de unidad del protocolo v0.2 (sin red): P-01..P-18, P-24 y P-25.
 * Los textos esperados están escritos literalmente aquí, no se derivan del codificador.
 */
public final class ProtocolV2Test {
    private ProtocolV2Test() {
    }

    static final String V = "SENTINEL/0.2 ";

    /** Afirma que decodificar {@code body} falla con {@code code}; devuelve la excepción. */
    static ProtocolException rejects(String body, ErrorCode code) {
        try {
            Envelope e = ProtocolCodec.decode(body);
            throw new AssertionError("se esperaba " + code + " y se aceptó: " + e);
        } catch (ProtocolException e) {
            Check.equal(code, e.code(), "código para «" + abbreviate(body) + "» (" + e.getMessage() + ")");
            return e;
        }
    }

    static String abbreviate(String s) {
        return s.length() > 90 ? s.substring(0, 90) + "..." : s;
    }

    static ApplicationHandler app() {
        return new ApplicationHandler("java-test", () -> null);
    }

    public static void register(TestRunner t) {
        t.suite("protocolo-v2");

        t.add("P-01", "Envelope: serialización exacta (texto y bytes)", () -> {
            Envelope ping = Envelope.of(MessageType.PING, "r-0001", "cli-1");
            Check.equal("SENTINEL/0.2 type=PING rid=r-0001 sid=cli-1", ProtocolCodec.encode(ping), "PING");
            Envelope q = Envelope.of(MessageType.GET_EVENTS, "r-2", "cli-1", "limit", "10", "from", "0");
            Check.equal("SENTINEL/0.2 type=GET_EVENTS rid=r-2 sid=cli-1 from=0 limit=10", ProtocolCodec.encode(q), "GET_EVENTS");
            Envelope err = ProtocolCodec.error(null, "n1", ErrorCode.MALFORMED, "a b");
            Check.equal("SENTINEL/0.2 type=ERROR sid=n1 code=MALFORMED msg=a%20b", ProtocolCodec.encode(err), "ERROR sin rid");
        });

        t.add("P-02", "Envelope: deserialización de campos y valores", () -> {
            Envelope e = ProtocolCodec.decode(V + "type=STATUS rid=r9 sid=n1 algo=raft leader=n2 proto=0.2 role=follower term=7 uptime_ms=15");
            Check.equal(MessageType.STATUS, e.type(), "type");
            Check.equal("r9", e.requestId(), "rid");
            Check.equal("n1", e.senderId(), "sid");
            Check.equal(Map.of("algo", "raft", "leader", "n2", "proto", "0.2", "role", "follower", "term", "7",
                    "uptime_ms", "15"), Map.copyOf(e.fields()), "campos");
            Check.equal(7L, e.getLong("term"), "term numérico");
        });

        t.add("P-03", "Envelope: round-trip encode(decode(x)) = x para todos los tipos", () -> {
            int n = 0;
            for (Map.Entry<String, Envelope> v : Vectors.validEnvelopes()) {
                String body = ProtocolCodec.encode(v.getValue());
                Envelope back = ProtocolCodec.decode(body);
                Check.equal(v.getValue(), back, "decode(encode) " + v.getKey());
                Check.equal(body, ProtocolCodec.encode(back), "encode(decode) " + v.getKey());
                n++;
            }
            boolean[] seen = new boolean[MessageType.values().length];
            for (Map.Entry<String, Envelope> v : Vectors.validEnvelopes()) {
                seen[v.getValue().type().ordinal()] = true;
            }
            for (MessageType mt : MessageType.values()) {
                Check.isTrue(seen[mt.ordinal()], "sin caso de round-trip para " + mt);
            }
            Check.isTrue(n >= MessageType.values().length, "casos: " + n);
        });

        t.add("P-04", "Orden canónico: type, rid, sid y luego claves ascendentes; otro orden = NON_CANONICAL", () -> {
            TreeMap<String, String> f = new TreeMap<>();
            f.put("uptime_ms", "1");
            f.put("algo", "none");
            f.put("role", "standalone");
            f.put("proto", "0.2");
            String body = ProtocolCodec.encode(new Envelope(MessageType.STATUS, "r1", "n1", f));
            Check.equal(V + "type=STATUS rid=r1 sid=n1 algo=none proto=0.2 role=standalone uptime_ms=1", body,
                    "orden canónico independiente del orden de inserción");
            rejects(V + "type=STATUS rid=r1 sid=n1 proto=0.2 algo=none role=standalone uptime_ms=1", ErrorCode.NON_CANONICAL);
            rejects(V + "type=PING sid=c1 rid=r1", ErrorCode.NON_CANONICAL);
            rejects(V + "type=PING rid=r1 x_a=1 sid=c1", ErrorCode.NON_CANONICAL);
            rejects(V + "rid=r1 type=PING sid=c1", ErrorCode.MALFORMED);
        });

        t.add("P-05", "UTF-8 y Unicode: percent-encoding sobre bytes (2, 3 y 4 bytes)", () -> {
            Check.equal("%C3%B1", Grammar.percentEncode("ñ"), "ñ (2 bytes)");
            Check.equal("%E2%80%93", Grammar.percentEncode("–"), "– (3 bytes)");
            Check.equal("%F0%9F%98%80", Grammar.percentEncode("😀"), "emoji (4 bytes, par sustituto en Java)");
            String text = "Hola UNI – ñ 😀";
            Envelope e = Envelope.of(MessageType.ERROR, "r1", "n1", "code", "INTERNAL", "msg", text);
            String body = ProtocolCodec.encode(e);
            Check.equal(V + "type=ERROR rid=r1 sid=n1 code=INTERNAL msg=Hola%20UNI%20%E2%80%93%20%C3%B1%20%F0%9F%98%80",
                    body, "cuerpo");
            Check.isTrue(body.chars().allMatch(c -> c < 0x80), "un cuerpo canónico es ASCII puro");
            Check.equal(text, ProtocolCodec.decode(body).get("msg"), "Unicode recuperado");
            Check.throwsType(ProtocolException.class, () -> Grammar.percentEncode("a\uD800b"),
                    "surrogate suelto no es UTF-8 válido");
            rejects(V + "type=ERROR rid=r1 sid=n1 code=INTERNAL msg=%ED%A0%80", ErrorCode.MALFORMED);
            rejects(V + "type=ERROR rid=r1 sid=n1 code=INTERNAL msg=%C0%80", ErrorCode.MALFORMED);
        });

        t.add("P-06", "Caracteres reservados y espacios se codifican; los no reservados no", () -> {
            Check.equal("AZaz09-._~", Grammar.percentEncode("AZaz09-._~"), "no reservados intactos");
            Check.equal("%3D%25%26%20%2B%2F%3F%23%3A", Grammar.percentEncode("=%& +/?#:"), "reservados");
            Check.equal("%09%0A%0D%00", Grammar.percentEncode("\t\n\r\u0000"), "controles");
            String tricky = "k=v rid=x sid=y %41 SENTINEL/0.2";
            Envelope e = Envelope.of(MessageType.PING, "r1", "c1", "x_note", tricky);
            Envelope back = ProtocolCodec.decode(ProtocolCodec.encode(e));
            Check.equal(tricky, back.get("x_note"), "un valor con '=', espacios y 'rid=' no se confunde con campos");
            Check.equal("r1", back.requestId(), "rid intacto");
            rejects(V + "type=ERROR rid=r1 sid=n1 code=INTERNAL msg=a+b", ErrorCode.MALFORMED);
            rejects(V + "type=ERROR rid=r1 sid=n1 code=INTERNAL msg=a=b", ErrorCode.MALFORMED);
        });

        t.add("P-07", "Percent-encoding inválido: incompleto, no-hex, minúsculas, no reservado codificado", () -> {
            for (String[] r : Vectors.percentInvalid()) {
                try {
                    Grammar.percentDecode(r[1]);
                    throw new AssertionError(r[0] + ": se aceptó «" + r[1] + "»");
                } catch (ProtocolException e) {
                    Check.equal(ErrorCode.valueOf(r[2]), e.code(), r[0]);
                }
            }
        });

        t.add("P-08", "Claves duplicadas: DUPLICATE_FIELD antes que cualquier regla de orden o semántica", () -> {
            rejects(V + "type=PING rid=r1 sid=c1 x_a=1 x_a=2", ErrorCode.DUPLICATE_FIELD);
            ProtocolException e = rejects(V + "type=PING rid=r1 rid=r2 sid=c1", ErrorCode.DUPLICATE_FIELD);
            Check.equal(null, e.requestId(), "rid ambiguo: no se correlaciona");
            rejects(V + "type=PING sid=c1 rid=r1 sid=c2", ErrorCode.DUPLICATE_FIELD);
            rejects(V + "type=PING type=PONG rid=r1 sid=c1", ErrorCode.DUPLICATE_FIELD);
            Check.throwsType(IllegalArgumentException.class,
                    () -> Envelope.of(MessageType.PING, "r1", "c1", "x_a", "1", "x_a", "2"), "Envelope.of rechaza duplicados");
        });

        t.add("P-09", "Campos obligatorios ausentes: MISSING_FIELD (rid, sid y campos del tipo)", () -> {
            rejects(V + "type=PING sid=c1", ErrorCode.MISSING_FIELD);
            rejects(V + "type=PING rid=r1", ErrorCode.MISSING_FIELD);
            rejects(V + "type=GET_EVENTS rid=r1 sid=c1 from=0", ErrorCode.MISSING_FIELD);
            rejects(V + "type=SUBMIT_EVENT rid=r1 sid=c1", ErrorCode.MISSING_FIELD);
            rejects(V + "type=ERROR rid=r1 sid=n1", ErrorCode.MISSING_FIELD);
            Check.equal(MessageType.ERROR, ProtocolCodec.decode(V + "type=ERROR sid=n1 code=MALFORMED").type(),
                    "ERROR es el único tipo que admite omitir rid");
        });

        t.add("P-10", "Campos desconocidos: UNKNOWN_FIELD; extensiones x_ se conservan sin interpretarse", () -> {
            ProtocolException e = rejects(V + "type=PING rid=r1 sid=c1 foo=1", ErrorCode.UNKNOWN_FIELD);
            Check.equal("r1", e.requestId(), "el ERROR se correlaciona");
            rejects(V + "type=GET_EVENTS rid=r1 sid=c1 foo=1 from=0", ErrorCode.UNKNOWN_FIELD);
            Envelope x = ProtocolCodec.decode(V + "type=PING rid=r1 sid=c1 x_trace=abc");
            Check.equal("abc", x.get("x_trace"), "extensión conservada");
            Check.equal(V + "type=PONG rid=r1 sid=java-test",
                    app().handle(V + "type=PING rid=r1 sid=c1 x_trace=abc"), "la extensión no cambia la respuesta");
        });

        t.add("P-11", "Versión incompatible: UNSUPPORTED_VERSION; prefijo mal formado: MALFORMED", () -> {
            ProtocolException e = rejects("SENTINEL/0.3 type=PING rid=r1 sid=c1", ErrorCode.UNSUPPORTED_VERSION);
            Check.equal("r1", e.requestId(), "rid recuperado para el ERROR");
            rejects("SENTINEL/1.0 type=PING rid=r1 sid=c1", ErrorCode.UNSUPPORTED_VERSION);
            rejects("SENTINEL/10.20 type=PING rid=r1 sid=c1", ErrorCode.UNSUPPORTED_VERSION);
            rejects("SENTINEL/0.2x type=PING rid=r1 sid=c1", ErrorCode.MALFORMED);
            rejects("SENTINEL/ type=PING rid=r1 sid=c1", ErrorCode.MALFORMED);
            rejects("SENTINEL/0.2", ErrorCode.MALFORMED);
            rejects("SENTINEL/0.2 ", ErrorCode.MALFORMED);
            Check.isTrue(!ProtocolCodec.isV2("PING") && !ProtocolCodec.isV2("ECHO SENTINEL/0.2")
                    && !ProtocolCodec.isV2("sentinel/0.2 type=PING") && !ProtocolCodec.isV2("{\"cmd\":\"PING\"}"),
                    "solo el prefijo exacto 'SENTINEL/' enruta a v0.2");
        });

        t.add("P-12", "Tipo desconocido: UNKNOWN_TYPE (sensible a mayúsculas)", () -> {
            rejects(V + "type=FOO rid=r1 sid=c1", ErrorCode.UNKNOWN_TYPE);
            rejects(V + "type=ping rid=r1 sid=c1", ErrorCode.UNKNOWN_TYPE);
            rejects(V + "type=PING%20 rid=r1 sid=c1", ErrorCode.UNKNOWN_TYPE);
            Check.equal(V + "type=ERROR rid=r1 sid=java-test code=UNEXPECTED_TYPE msg=PONG%20es%20un%20tipo%20de%20respuesta%2C%20no%20de%20petici%C3%B3n",
                    app().handle(V + "type=PONG rid=r1 sid=c1"), "un tipo de respuesta enviado como petición");
        });

        t.add("P-13", "request_id inválido: INVALID_FIELD sin correlación; límites 1..64", () -> {
            ProtocolException e = rejects(V + "type=PING rid=-r1 sid=c1", ErrorCode.INVALID_FIELD);
            Check.equal(null, e.requestId(), "un rid inválido no se usa para correlacionar");
            rejects(V + "type=PING rid=" + "r".repeat(65) + " sid=c1", ErrorCode.INVALID_FIELD);
            rejects(V + "type=PING rid=r%201 sid=c1", ErrorCode.INVALID_FIELD);
            rejects(V + "type=PING rid=%C3%B1 sid=c1", ErrorCode.INVALID_FIELD);
            Check.equal("R".repeat(64), ProtocolCodec.decode(V + "type=PING rid=" + "R".repeat(64) + " sid=c1").requestId(), "64 caracteres");
            String uuid = Envelope.newRequestId();
            Check.isTrue(Grammar.isId(uuid) && uuid.length() == 36, "newRequestId es un UUID válido como id: " + uuid);
            Check.throwsType(IllegalArgumentException.class, () -> Envelope.of(MessageType.PING, null, "c1"), "PING sin rid");
            String resp = app().handle(V + "type=PING rid=-r1 sid=c1");
            Check.isTrue(resp.startsWith(V + "type=ERROR sid=java-test code=INVALID_FIELD"), "ERROR sin rid: " + resp);
        });

        t.add("P-14", "sender_id inválido: INVALID_FIELD; el sid es declarado, no autenticado", () -> {
            rejects(V + "type=PING rid=r1 sid=_c1", ErrorCode.INVALID_FIELD);
            rejects(V + "type=PING rid=r1 sid=" + "s".repeat(65), ErrorCode.INVALID_FIELD);
            rejects(V + "type=PING rid=r1 sid=a%2Fb", ErrorCode.INVALID_FIELD);
            // Cualquiera puede declarar cualquier sid válido: el servidor solo lo usa para trazabilidad.
            Check.equal(V + "type=PONG rid=r1 sid=java-test", app().handle(V + "type=PING rid=r1 sid=java-test"),
                    "un cliente puede declarar el mismo sid que el servidor; no hay autenticación");
            Check.throwsType(IllegalArgumentException.class, () -> new ApplicationHandler("nodo con espacios", () -> null),
                    "un nodo no puede arrancar con un sid inválido");
        });

        t.add("P-15", "Longitud máxima: cuerpo de exactamente 65536 bytes se codifica y decodifica", () -> {
            Envelope max = null;
            for (Map.Entry<String, Envelope> v : Vectors.validEnvelopes()) {
                if (v.getKey().equals("env-max-65536")) {
                    max = v.getValue();
                }
            }
            String body = ProtocolCodec.encode(max);
            Check.equal(65_536, Grammar.utf8Length(body), "bytes del cuerpo");
            Check.equal(max, ProtocolCodec.decode(body), "round-trip");
            // Con multibyte: el límite es en BYTES, no en caracteres.
            String pre = V + "type=PING rid=r1 sid=c1 x_pad=";
            int room = 65_536 - pre.length();
            String ok = "%C3%B1".repeat(room / 6) + "a".repeat(room % 6);
            Check.equal(65_536, Grammar.utf8Length(pre + ok), "bytes");
            ProtocolCodec.decode(pre + ok);
        });

        t.add("P-16", "Longitud superior al máximo: TOO_LARGE al codificar y al decodificar (bytes, no caracteres)", () -> {
            String pre = V + "type=PING rid=r1 sid=c1 x_pad=";
            String body = pre + "a".repeat(65_537 - pre.length());
            ProtocolException e = rejects(body, ErrorCode.TOO_LARGE);
            Check.equal("r1", e.requestId(), "rid recuperado");
            // 21 846 'ñ' = 43 692 caracteres en Java pero 131 076 bytes una vez codificados.
            Envelope big = Envelope.of(MessageType.ERROR, "r1", "n1", "code", "INTERNAL", "x_big", "ñ".repeat(21_846));
            ProtocolException enc = Check.throwsType(ProtocolException.class, () -> ProtocolCodec.encode(big), "encode");
            Check.equal(ErrorCode.TOO_LARGE, enc.code(), "código");
            String msg = ProtocolCodec.error("r1", "n1", ErrorCode.INTERNAL, "é".repeat(400)).get("msg");
            Check.equal(512, Grammar.utf8Length(msg), "msg de ERROR truncado a 512 bytes sin partir un carácter");
        });

        t.add("P-17", "Eventos: validación de campos, límites y forma canónica estricta", () -> {
            SyntheticEvent e = Vectors.EV_PAYLOAD;
            Check.equal("eid=evt-0002 etype=synthetic.detection payload=conf%3D0.9000%20zone%3Dlab-1 schema=1 src=sim-cam-2 ts=1767225601234",
                    e.canonical(), "forma canónica");
            Check.equal(e, EventCodec.decode(e.canonical()), "round-trip");
            for (String[] r : Vectors.invalidEvents()) {
                try {
                    EventCodec.decode(r[1]);
                    throw new AssertionError(r[0] + ": se aceptó");
                } catch (ProtocolException ex) {
                    Check.equal(ErrorCode.valueOf(r[2]), ex.code(), r[0] + " (" + ex.getMessage() + ")");
                }
            }
            Check.throwsType(IllegalArgumentException.class,
                    () -> SyntheticEvent.of("evt-1", "sim", -1, "synthetic.x", null), "ts negativo");
            Check.throwsType(IllegalArgumentException.class,
                    () -> SyntheticEvent.of("evt-1", "sim", 1, "Synthetic", null), "etype con mayúscula");
            Check.throwsType(IllegalArgumentException.class,
                    () -> SyntheticEvent.of("evt-1", "sim", 1, "synthetic.x", Map.of("k", "")), "valor de payload vacío");
            Check.throwsType(IllegalArgumentException.class,
                    () -> SyntheticEvent.of("evt-1", "sim", 1, "synthetic.x", Map.of("k", "x".repeat(1025))), "valor > 1024 bytes");
            Check.throwsType(IllegalArgumentException.class,
                    () -> new SyntheticEvent("evt-1", "sim", 1, "synthetic.x", 2, null), "schema 2");
            // Igualdad = misma forma canónica (el orden de inserción del payload no importa).
            SyntheticEvent a = SyntheticEvent.of("evt-1", "sim", 1, "synthetic.x", Map.of("a", "1", "b", "2"));
            TreeMap<String, String> rev = new TreeMap<>(java.util.Comparator.reverseOrder());
            rev.put("a", "1");
            rev.put("b", "2");
            SyntheticEvent b = SyntheticEvent.of("evt-1", "sim", 1, "synthetic.x", rev);
            Check.equal(a, b, "igualdad");
            Check.equal(a.canonical(), b.canonical(), "misma forma canónica");
        });

        t.add("P-18", "Hash SHA-256 determinista con separación de dominio", () -> {
            SyntheticEvent e = Vectors.EV_MIN;
            String canon = "eid=evt-0001 etype=synthetic.detection schema=1 src=sim-cam-1 ts=1767225600000";
            Check.equal(canon, e.canonical(), "canónico");
            // Valor verificado de forma independiente con hashlib (oracle_v02.py) y sha256sum.
            Check.equal("34ab3db67641eaddb7a9b7b3c6d3464b25bf493a30addc9bf25db876c1574d25", e.sha256(), "hash");
            Check.equal(e.sha256(), EventHasher.sha256HexOfCanonical(canon), "mismo hash desde el texto");
            Check.equal(e.sha256(), EventCodec.decode(canon).sha256(), "estable tras decodificar");
            SyntheticEvent other = SyntheticEvent.of("evt-0001", "sim-cam-1", 1_767_225_600_001L, "synthetic.detection", null);
            Check.isTrue(!other.sha256().equals(e.sha256()), "un milisegundo de diferencia cambia el hash");
            Check.isTrue(!e.sha256().equals(sha256Plain(canon)), "el prefijo de dominio cambia el hash");
        });

        t.add("P-24", "SUBMIT_EVENT: valida el evento y responde NOT_IMPLEMENTED (no hay confirmación falsa)", () -> {
            ApplicationHandler h = app();
            String req = ProtocolCodec.encode(Envelope.of(MessageType.SUBMIT_EVENT, "r-77", "cli-1", "event", Vectors.EV_PAYLOAD.canonical()));
            Envelope resp = ProtocolCodec.decode(h.handle(req));
            Check.equal(MessageType.ERROR, resp.type(), "tipo");
            Check.equal("NOT_IMPLEMENTED", resp.get("code"), "código");
            Check.equal("r-77", resp.requestId(), "correlación");
            String bad = V + "type=SUBMIT_EVENT rid=r-78 sid=cli-1 event=" + Vectors.pct("eid=evt-9 etype=synthetic.x schema=2 src=sim ts=1");
            Envelope r2 = ProtocolCodec.decode(h.handle(bad));
            Check.equal("INVALID_FIELD", r2.get("code"), "evento inválido se rechaza antes de NOT_IMPLEMENTED");
            Envelope r3 = ProtocolCodec.decode(h.handle(ProtocolCodec.encode(
                    Envelope.of(MessageType.GET_EVENTS, "r-79", "cli-1", "from", "0", "limit", "10"))));
            Check.equal("NOT_IMPLEMENTED", r3.get("code"), "GET_EVENTS sin registro: NOT_IMPLEMENTED, no una lista vacía");
        });

        t.add("P-25", "Sin consenso no hay ACK: ninguna petición produce ACK_PENDING ni ACK_COMMITTED", () -> {
            ApplicationHandler h = app();
            ProtocolRouter router = new ProtocolRouter(new CommandHandler(), h);
            List<String> requests = new java.util.ArrayList<>();
            for (SyntheticEvent ev : List.of(Vectors.EV_MIN, Vectors.EV_PAYLOAD, Vectors.EV_UNICODE, Vectors.EV_LONG_IDS)) {
                for (int i = 0; i < 3; i++) { // reenvíos del mismo evento con el mismo y con otro rid
                    requests.add(ProtocolCodec.encode(Envelope.of(MessageType.SUBMIT_EVENT, i == 2 ? "r-x" : "r-" + i,
                            "cli-1", "event", ev.canonical())));
                }
            }
            for (Map.Entry<String, Envelope> v : Vectors.validEnvelopes()) {
                requests.add(ProtocolCodec.encode(v.getValue()));
            }
            for (String[] r : Vectors.invalidEnvelopes()) {
                requests.add(r[1]);
            }
            int acks = 0;
            for (String req : requests) {
                String resp = router.handle(req);
                Envelope env = ProtocolCodec.decode(resp);
                if (env.type() == MessageType.ACK_COMMITTED || env.type() == MessageType.ACK_PENDING) {
                    acks++;
                }
            }
            Check.equal(0, acks, "respuestas ACK_* en " + requests.size() + " peticiones");
            V2Client c = new V2Client(new sentinel.transport.TcpClient("127.0.0.1", 1), "cli-1");
            Check.throwsType(IllegalArgumentException.class,
                    () -> c.callIdempotent(c.newRequest(MessageType.SUBMIT_EVENT, "event", Vectors.EV_MIN.canonical())),
                    "una escritura no puede usar la ruta con reintentos");
            c.close();
        });
    }

    static String sha256Plain(String s) throws Exception {
        return java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
                .digest(s.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }
}
