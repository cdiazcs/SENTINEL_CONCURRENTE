package sentinel.consensus.raft;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import sentinel.consensus.raft.messages.AppendEntries;
import sentinel.consensus.raft.messages.AppendEntriesResponse;
import sentinel.consensus.raft.messages.RequestVote;
import sentinel.consensus.raft.messages.RequestVoteResponse;
import sentinel.protocol.v2.Grammar;
import sentinel.storage.LogCodec;
import sentinel.storage.LogEntry;
import sentinel.transport.FrameCodec;

// Formato de los RPC internos de Raft (versión RAFT/1), separado del protocolo de aplicación SENTINEL/0.2.
// Primera línea: "RAFT/1 <TIPO> clave=valor ...". En AE, cada línea siguiente es un registro del WAL
// en Base64 (el mismo formato binario con CRC32C), así el seguidor verifica la integridad de cada entrada.
//   RAFT/1 RV term= cand= lli= llt=            RAFT/1 RVR term= granted=0|1 from=
//   RAFT/1 AE term= leader= prev= pterm= commit= n=   RAFT/1 AER term= ok=0|1 match= hint= from=
//   RAFT/1 LAB block=a,b|-   (solo laboratorio)  RAFT/1 OK   RAFT/1 ERR <motivo>
public final class RaftRpcCodec {
    public static final String PREFIX = "RAFT/1";
    public static final int MAX_BODY = FrameCodec.MAX_BODY_BYTES;
    // Espacio reservado para la primera línea de un AE.
    static final int AE_HEADER_RESERVE = 256;

    private RaftRpcCodec() {
    }

    // Mensaje ya decodificado: tipo, campos y (en AE) las entradas.
    public record Parsed(String type, Map<String, String> fields, List<String> lines) {
        long num(String k) {
            return Long.parseLong(fields.get(k));
        }
    }

    public static boolean isRaft(String body) {
        return body.startsWith(PREFIX + " ");
    }

    public static String encode(RequestVote m) {
        return PREFIX + " RV term=" + m.term() + " cand=" + m.candidateId() + " lli=" + m.lastLogIndex() + " llt=" + m.lastLogTerm();
    }

    public static String encode(RequestVoteResponse m) {
        return PREFIX + " RVR term=" + m.term() + " granted=" + (m.voteGranted() ? 1 : 0) + " from=" + m.from();
    }

    public static String encode(AppendEntriesResponse m) {
        return PREFIX + " AER term=" + m.term() + " ok=" + (m.success() ? 1 : 0) + " match=" + m.matchIndex()
                + " hint=" + m.conflictIndex() + " from=" + m.from();
    }

    public static String encode(AppendEntries m) {
        StringBuilder sb = new StringBuilder(PREFIX + " AE term=" + m.term() + " leader=" + m.leaderId() + " prev="
                + m.prevLogIndex() + " pterm=" + m.prevLogTerm() + " commit=" + m.leaderCommit() + " n=" + m.entries().size());
        for (LogEntry e : m.entries()) {
            sb.append('\n').append(Base64.getEncoder().encodeToString(LogCodec.encode(e).array()));
        }
        if (sb.length() > MAX_BODY) {
            throw new IllegalArgumentException("AppendEntries supera " + MAX_BODY + " bytes: " + sb.length());
        }
        return sb.toString();
    }

    // Bytes que ocupa una entrada dentro de un AE (Base64 más el salto de línea).
    public static int encodedSize(LogEntry e) {
        int raw = LogCodec.encode(e).remaining();
        return 4 * ((raw + 2) / 3) + 1;
    }

    // Cuántas entradas de la lista caben en una trama sin pasar de 65536 bytes.
    public static int fitting(List<LogEntry> entries) {
        int used = AE_HEADER_RESERVE;
        int n = 0;
        for (LogEntry e : entries) {
            int size = encodedSize(e);
            if (used + size > MAX_BODY) {
                break;
            }
            used += size;
            n++;
        }
        return n;
    }

    public static String lab(Set<String> blocked) {
        return PREFIX + " LAB block=" + (blocked.isEmpty() ? "-" : String.join(",", new java.util.TreeSet<>(blocked)));
    }

    public static String ok() {
        return PREFIX + " OK";
    }

    public static String error(String reason) {
        return PREFIX + " ERR " + reason;
    }

    // Lee y valida la estructura: claves exactas por tipo, sin repetidas, números sin signo e ids válidos.
    public static Parsed parse(String body) {
        String[] lines = body.split("\n", -1);
        String[] tok = lines[0].split(" ", -1);
        if (tok.length < 2 || !tok[0].equals(PREFIX)) {
            throw new IllegalArgumentException("no es un RPC RAFT/1");
        }
        String type = tok[1];
        if (type.equals("OK") || type.equals("ERR")) {
            return new Parsed(type, Map.of(), List.of());
        }
        Set<String> keys = switch (type) {
            case "RV" -> Set.of("term", "cand", "lli", "llt");
            case "RVR" -> Set.of("term", "granted", "from");
            case "AE" -> Set.of("term", "leader", "prev", "pterm", "commit", "n");
            case "AER" -> Set.of("term", "ok", "match", "hint", "from");
            case "LAB" -> Set.of("block");
            default -> throw new IllegalArgumentException("tipo RAFT desconocido: " + type);
        };
        Map<String, String> f = new HashMap<>();
        for (int i = 2; i < tok.length; i++) {
            int eq = tok[i].indexOf('=');
            if (eq <= 0 || f.put(tok[i].substring(0, eq), tok[i].substring(eq + 1)) != null) {
                throw new IllegalArgumentException("campo inválido o repetido: " + tok[i]);
            }
        }
        if (!f.keySet().equals(keys)) {
            throw new IllegalArgumentException(type + " requiere exactamente " + keys + " y llegó " + f.keySet());
        }
        for (Map.Entry<String, String> e : f.entrySet()) {
            String k = e.getKey();
            String v = e.getValue();
            boolean ok = switch (k) {
                case "cand", "from", "leader" -> Grammar.isId(v);
                case "granted", "ok" -> v.equals("0") || v.equals("1");
                case "block" -> v.equals("-") || List.of(v.split(",", -1)).stream().allMatch(Grammar::isId);
                default -> Grammar.parseUnsigned(v, 0, Long.MAX_VALUE) >= 0;
            };
            if (!ok) {
                throw new IllegalArgumentException("valor inválido " + k + "=" + v);
            }
        }
        List<String> rest = List.of(lines).subList(1, lines.length);
        if (type.equals("AE") ? rest.size() != Long.parseLong(f.get("n")) : !rest.isEmpty()) {
            throw new IllegalArgumentException("número de líneas de " + type + " incoherente");
        }
        return new Parsed(type, f, rest);
    }

    public static RequestVote requestVote(Parsed p) {
        return new RequestVote(p.num("term"), p.fields().get("cand"), p.num("lli"), p.num("llt"));
    }

    public static RequestVoteResponse voteResponse(Parsed p) {
        return new RequestVoteResponse(p.num("term"), p.fields().get("granted").equals("1"), p.fields().get("from"));
    }

    public static AppendEntriesResponse appendResponse(Parsed p) {
        return new AppendEntriesResponse(p.num("term"), p.fields().get("ok").equals("1"), p.num("match"), p.num("hint"),
                p.fields().get("from"));
    }

    // Decodifica las entradas verificando CRC, índices consecutivos desde prev+1 y términos no mayores que term.
    public static AppendEntries appendEntries(Parsed p) {
        long term = p.num("term");
        long prev = p.num("prev");
        long pterm = p.num("pterm");
        if (pterm > term || (prev == 0 && pterm != 0)) {
            throw new IllegalArgumentException("prevLogTerm incoherente");
        }
        List<LogEntry> entries = new ArrayList<>(p.lines().size());
        long lastTerm = pterm;
        for (int i = 0; i < p.lines().size(); i++) {
            byte[] raw;
            try {
                raw = Base64.getDecoder().decode(p.lines().get(i).getBytes(StandardCharsets.US_ASCII));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("entrada " + i + " no es Base64 válido");
            }
            LogCodec.Decoded d = LogCodec.decode(raw, prev + 1 + i);
            if (d.problem() != null) {
                throw new IllegalArgumentException("entrada " + (prev + 1 + i) + " inválida: " + d.detail());
            }
            // Los términos del log nunca bajan y no pueden superar el término del líder.
            if (d.entry().epoch() < lastTerm || d.entry().epoch() > term || d.entry().epoch() < 1) {
                throw new IllegalArgumentException("término de la entrada " + d.entry().index() + " incoherente");
            }
            lastTerm = d.entry().epoch();
            entries.add(d.entry());
        }
        return new AppendEntries(term, p.fields().get("leader"), prev, pterm, entries, p.num("commit"));
    }

    public static Set<String> labBlock(Parsed p) {
        String v = p.fields().get("block");
        return v.equals("-") ? Set.of() : Set.of(v.split(","));
    }
}
