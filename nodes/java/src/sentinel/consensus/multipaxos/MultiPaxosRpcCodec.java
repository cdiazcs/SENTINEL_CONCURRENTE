package sentinel.consensus.multipaxos;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import sentinel.protocol.v2.Grammar;
import sentinel.storage.LogCodec;
import sentinel.storage.LogEntry;
import sentinel.transport.FrameCodec;

// RPC internos de Multi-Paxos (MPX/1), separados del protocolo de aplicación SENTINEL/0.2.
//   MPX/1 PREPARE b= from= slot=                 fase 1a: pide promesa para todos los slots >= slot
//   MPX/1 PROMISE b= from= ok= promised= known= more= next=   fase 1b, con líneas A (aceptado) y D (decidido)
//   MPX/1 ACCEPT b= from= commit=                fase 2a, con líneas A (proponer) y D (aprender)
//   MPX/1 ACCEPTED b= from= ok= promised= known= digest=      fase 2b
//   MPX/1 LAB block=a,b|- crash=-|after-promise|after-accept|before-decide   (solo laboratorio)
//   MPX/1 OK      MPX/1 ERR <motivo>
// Líneas: "A <slot> <ballot> <entrada>" en PROMISE, "A <slot> <entrada>" en ACCEPT y "D <slot> <entrada>";
// la entrada es el registro binario del WAL (con CRC32C) en Base64.
public final class MultiPaxosRpcCodec {
    public static final String PREFIX = "MPX/1";
    public static final int MAX_BODY = FrameCodec.MAX_BODY_BYTES;
    static final int HEADER_RESERVE = 512;
    static final Set<String> CRASH_POINTS = Set.of("-", "after-promise", "after-accept", "before-decide");

    private MultiPaxosRpcCodec() {
    }

    // Valor de un slot: aceptado (con su ballot) o decidido.
    public record SlotValue(long slot, boolean decided, Ballot ballot, LogEntry entry) {
    }

    public record Parsed(String type, Map<String, String> fields, List<SlotValue> values) {
        String get(String k) {
            return fields.get(k);
        }

        long num(String k) {
            long v = Grammar.parseUnsigned(fields.get(k), 0, Long.MAX_VALUE);
            if (v < 0) {
                throw new IllegalArgumentException("número inválido en " + k);
            }
            return v;
        }

        Ballot ballot(String k) {
            return Ballot.parse(fields.get(k));
        }
    }

    public static boolean isPaxos(String body) {
        return body.startsWith(PREFIX + " ");
    }

    // Hash del valor: SHA-256 del registro binario con el slot como índice.
    public static String valueHash(long slot, LogEntry e) {
        ByteBuffer b = LogCodec.encode(e.withIndex(slot));
        MessageDigest md = sha();
        md.update(b);
        return HexFormat.of().formatHex(md.digest());
    }

    // Resumen de los valores aceptados en un ACCEPT: el líder lo compara con la respuesta.
    public static String digest(List<SlotValue> accepted) {
        MessageDigest md = sha();
        for (SlotValue v : accepted) {
            if (!v.decided()) {
                md.update((v.slot() + " " + valueHash(v.slot(), v.entry()) + "\n").getBytes(StandardCharsets.US_ASCII));
            }
        }
        return HexFormat.of().formatHex(md.digest());
    }

    public static String prepare(Ballot b, String from, long slot) {
        return PREFIX + " PREPARE b=" + b.wire() + " from=" + from + " slot=" + slot;
    }

    public static String promise(Ballot b, String from, boolean ok, Ballot promised, long known, boolean more, long next,
                                 List<SlotValue> values) {
        StringBuilder sb = new StringBuilder(PREFIX + " PROMISE b=" + b.wire() + " from=" + from + " ok=" + (ok ? 1 : 0)
                + " promised=" + promised.wire() + " known=" + known + " more=" + (more ? 1 : 0) + " next=" + next);
        appendValues(sb, values, true);
        return sb.toString();
    }

    public static String accept(Ballot b, String from, long commit, List<SlotValue> values) {
        StringBuilder sb = new StringBuilder(PREFIX + " ACCEPT b=" + b.wire() + " from=" + from + " commit=" + commit);
        appendValues(sb, values, false);
        return sb.toString();
    }

    public static String accepted(Ballot b, String from, boolean ok, Ballot promised, long known, String digest) {
        return PREFIX + " ACCEPTED b=" + b.wire() + " from=" + from + " ok=" + (ok ? 1 : 0) + " promised="
                + promised.wire() + " known=" + known + " digest=" + digest;
    }

    public static String lab(Set<String> blocked, String crash) {
        return PREFIX + " LAB block=" + (blocked.isEmpty() ? "-" : String.join(",", new java.util.TreeSet<>(blocked)))
                + " crash=" + crash;
    }

    public static String ok() {
        return PREFIX + " OK";
    }

    public static String error(String reason) {
        return PREFIX + " ERR " + reason;
    }

    // Bytes que ocupa un valor dentro de un mensaje (para no pasar de 65536 bytes por trama).
    public static int encodedSize(SlotValue v) {
        int raw = LogCodec.encode(v.entry().withIndex(v.slot())).remaining();
        return 4 * ((raw + 2) / 3) + 64;
    }

    private static void appendValues(StringBuilder sb, List<SlotValue> values, boolean withBallot) {
        for (SlotValue v : values) {
            sb.append('\n').append(v.decided() ? "D " : "A ").append(v.slot()).append(' ');
            if (!v.decided() && withBallot) {
                sb.append(v.ballot().wire()).append(' ');
            }
            sb.append(Base64.getEncoder().encodeToString(LogCodec.encode(v.entry().withIndex(v.slot())).array()));
        }
        if (sb.length() > MAX_BODY) {
            throw new IllegalArgumentException("mensaje MPX/1 supera " + MAX_BODY + " bytes: " + sb.length());
        }
    }

    // Valida la estructura: claves exactas por tipo, sin repetidas, y cada entrada con su CRC.
    public static Parsed parse(String body) {
        String[] lines = body.split("\n", -1);
        String[] tok = lines[0].split(" ", -1);
        if (tok.length < 2 || !tok[0].equals(PREFIX)) {
            throw new IllegalArgumentException("no es un RPC MPX/1");
        }
        String type = tok[1];
        if (type.equals("OK") || type.equals("ERR")) {
            return new Parsed(type, Map.of(), List.of());
        }
        Set<String> keys = switch (type) {
            case "PREPARE" -> Set.of("b", "from", "slot");
            case "PROMISE" -> Set.of("b", "from", "ok", "promised", "known", "more", "next");
            case "ACCEPT" -> Set.of("b", "from", "commit");
            case "ACCEPTED" -> Set.of("b", "from", "ok", "promised", "known", "digest");
            case "LAB" -> Set.of("block", "crash");
            default -> throw new IllegalArgumentException("tipo MPX/1 desconocido: " + type);
        };
        Map<String, String> f = new HashMap<>();
        for (int i = 2; i < tok.length; i++) {
            int eq = tok[i].indexOf('=');
            if (eq <= 0 || f.put(tok[i].substring(0, eq), tok[i].substring(eq + 1)) != null) {
                throw new IllegalArgumentException("campo inválido o repetido: " + tok[i]);
            }
        }
        if (!f.keySet().equals(keys)) {
            throw new IllegalArgumentException("campos de " + type + " incorrectos: " + f.keySet());
        }
        if (f.containsKey("from") && !Grammar.isId(f.get("from"))) {
            throw new IllegalArgumentException("emisor inválido");
        }
        boolean withValues = type.equals("PROMISE") || type.equals("ACCEPT");
        if (!withValues && lines.length > 1) {
            throw new IllegalArgumentException(type + " no lleva líneas");
        }
        List<SlotValue> values = new ArrayList<>();
        for (int i = 1; i < lines.length; i++) {
            values.add(parseValue(lines[i], type.equals("PROMISE")));
        }
        return new Parsed(type, Map.copyOf(f), List.copyOf(values));
    }

    private static SlotValue parseValue(String line, boolean withBallot) {
        String[] t = line.split(" ", -1);
        boolean decided = t.length > 0 && t[0].equals("D");
        int expected = decided || !withBallot ? 3 : 4;
        if (t.length != expected || !(t[0].equals("A") || t[0].equals("D"))) {
            throw new IllegalArgumentException("línea de valor inválida");
        }
        long slot = Grammar.parseUnsigned(t[1], 1, Long.MAX_VALUE);
        if (slot < 1) {
            throw new IllegalArgumentException("slot inválido");
        }
        Ballot b = decided || !withBallot ? null : Ballot.parse(t[2]);
        byte[] raw;
        try {
            raw = Base64.getDecoder().decode(t[t.length - 1].getBytes(StandardCharsets.US_ASCII));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("entrada no es Base64 válido");
        }
        // Verificamos el CRC de la entrada y que su índice sea el slot anunciado.
        LogCodec.Decoded d = LogCodec.decode(raw, slot);
        if (d.entry() == null) {
            throw new IllegalArgumentException("entrada inválida en el slot " + slot + ": " + d.detail());
        }
        return new SlotValue(slot, decided, b, d.entry());
    }

    private static MessageDigest sha() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
