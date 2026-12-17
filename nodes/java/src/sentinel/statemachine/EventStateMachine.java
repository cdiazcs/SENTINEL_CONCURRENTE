package sentinel.statemachine;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import sentinel.event.EventCodec;
import sentinel.event.SyntheticEvent;
import sentinel.protocol.v2.Envelope;
import sentinel.protocol.v2.Grammar;
import sentinel.protocol.v2.MessageType;
import sentinel.protocol.v2.ProtocolCodec;
import sentinel.protocol.v2.ProtocolException;
import sentinel.storage.DurableLog;
import sentinel.storage.LogEntry;
import sentinel.storage.NodeStorage;
import sentinel.storage.StorageException;

/**
 * Máquina de estado determinista de eventos. Solo recibe entradas YA confirmadas y en orden.
 *
 * <p>El resultado de cada entrada depende únicamente de la entrada y del estado anterior: no usa el
 * reloj, el orden de los hilos ni valores aleatorios. Dos réplicas que aplican el mismo prefijo llegan al
 * mismo estado y al mismo {@link #stateHash()}.
 *
 * <p>Concurrencia: un ReentrantReadWriteLock. apply toma el candado de escritura; las consultas
 * (páginas, contadores, hash) usan el de lectura y pueden ejecutarse en paralelo.
 */
public final class EventStateMachine {
    public static final int MAX_PAGE = 100;

    private final ReentrantReadWriteLock rw = new ReentrantReadWriteLock();
    // Un solo hilo puede recorrer el log confirmado a la vez: así ningún índice se aplica dos veces.
    private final java.util.concurrent.locks.ReentrantLock applier = new java.util.concurrent.locks.ReentrantLock();
    private final List<CommittedEvent> events = new ArrayList<>();
    private final DeduplicationIndex dedup = new DeduplicationIndex();
    private final StateHasher hasher = new StateHasher();
    // Hash del historial de eventos aplicados (seq, eid, hash), sin índices ni épocas: comparable entre algoritmos.
    private final StateHasher history = StateHasher.history();
    private long lastApplied;
    private long duplicates;
    private long eidConflicts;
    private long ridConflicts;
    private long internal;
    private long invalid;

    /** Contadores del estado (una foto consistente tomada bajo el candado de lectura). */
    public record Stats(long lastApplied, long events, long duplicates, long eidConflicts, long ridConflicts,
                        long internal, long invalid, String stateHash) {
    }

    /** Página de eventos: los que tienen seq en (from, from+limit]; next es el from de la página siguiente. */
    public record Page(List<CommittedEvent> events, long next) {
    }

    /** Aplica la siguiente entrada confirmada; su índice debe ser exactamente lastApplied + 1. */
    public ApplyResult apply(LogEntry entry) {
        rw.writeLock().lock();
        try {
            if (entry.index() != lastApplied + 1) {
                throw new IllegalStateException("se esperaba aplicar la entrada " + (lastApplied + 1) + " y llegó " + entry.index());
            }
            ApplyResult r;
            String hash = null;
            if (entry.kind().isInternal()) {
                // Los comandos internos avanzan el índice pero no son eventos de usuario.
                internal++;
                r = new ApplyResult(entry.index(), ApplyResult.Outcome.INTERNAL, 0, entry.opId(), entry.kind().name());
            } else {
                SyntheticEvent ev = null;
                try {
                    ev = entry.decodeEvent();
                } catch (ProtocolException | RuntimeException e) {
                    invalid++;
                    r = new ApplyResult(entry.index(), ApplyResult.Outcome.INVALID, 0, entry.opId(), e.getMessage());
                    hasher.add(r, null);
                    lastApplied = entry.index();
                    return r;
                }
                hash = ev.sha256();
                r = applyEvent(entry, ev, hash);
            }
            hasher.add(r, hash);
            lastApplied = entry.index();
            return r;
        } finally {
            rw.writeLock().unlock();
        }
    }

    private ApplyResult applyEvent(LogEntry entry, SyntheticEvent ev, String hash) {
        // Primero el rid: si ya pertenece a otro eid, la entrada no se aplica, aunque sea un reintento.
        String ridOwner = dedup.eidForRid(entry.rid());
        if (ridOwner != null && !ridOwner.equals(ev.eventId())) {
            ridConflicts++;
            return new ApplyResult(entry.index(), ApplyResult.Outcome.RID_CONFLICT, 0, ev.eventId(),
                    "el rid " + entry.rid() + " ya se usó para el eid " + ridOwner);
        }
        CommittedEvent original = dedup.byEid(ev.eventId());
        if (original != null) {
            if (original.hash().equals(hash)) {
                // Mismo eid y mismo contenido: es un reintento; devolvemos la referencia al original.
                duplicates++;
                dedup.rememberRid(entry.rid(), ev.eventId());
                return new ApplyResult(entry.index(), ApplyResult.Outcome.DUPLICATE, original.seq(), ev.eventId(),
                        "duplicado de la entrada " + original.logIndex());
            }
            // Mismo eid con otro contenido: gana siempre el primero que quedó confirmado.
            eidConflicts++;
            return new ApplyResult(entry.index(), ApplyResult.Outcome.EID_CONFLICT, original.seq(), ev.eventId(),
                    "el eid ya existe con otro hash en la entrada " + original.logIndex());
        }
        CommittedEvent ce = new CommittedEvent(events.size() + 1L, entry.index(), ev.eventId(), hash, entry.rid(), ev);
        events.add(ce);
        dedup.record(ce);
        history.addLine(ce.seq() + " " + ce.eid() + " " + hash + "\n");
        return new ApplyResult(entry.index(), ApplyResult.Outcome.APPLIED, ce.seq(), ev.eventId(), "");
    }

    /** Aplica en orden todo lo confirmado que falte. Nunca pasa de commitIndex: lo pendiente no se aplica. */
    public List<ApplyResult> applyCommitted(NodeStorage storage) throws StorageException {
        applier.lock();
        try {
            long commit = storage.commitIndex();
            List<ApplyResult> out = new ArrayList<>();
            DurableLog log = storage.log();
            long next = lastApplied() + 1;
            while (next <= commit) {
                long to = Math.min(commit, next + 1023);
                for (LogEntry e : log.readRange(next, to)) {
                    out.add(apply(e));
                }
                next = to + 1;
                storage.markApplied(to);
            }
            return out;
        } finally {
            applier.unlock();
        }
    }

    public long lastApplied() {
        rw.readLock().lock();
        try {
            return lastApplied;
        } finally {
            rw.readLock().unlock();
        }
    }

    public String stateHash() {
        rw.readLock().lock();
        try {
            return hasher.hex();
        } finally {
            rw.readLock().unlock();
        }
    }

    // Hash canónico del historial confirmado; Go (PBFT) calcula el mismo con la misma regla.
    public String historyHash() {
        rw.readLock().lock();
        try {
            return history.hex();
        } finally {
            rw.readLock().unlock();
        }
    }

    public Stats stats() {
        rw.readLock().lock();
        try {
            return new Stats(lastApplied, events.size(), duplicates, eidConflicts, ridConflicts, internal, invalid, hasher.hex());
        } finally {
            rw.readLock().unlock();
        }
    }

    /** Evento por eid (null si no está confirmado). */
    public CommittedEvent byEid(String eid) {
        rw.readLock().lock();
        try {
            return dedup.byEid(eid);
        } finally {
            rw.readLock().unlock();
        }
    }

    /** Eventos con seq en (from, from+limit]. from = 0 empieza desde el primero. */
    public Page page(long from, int limit) {
        if (from < 0 || limit < 1 || limit > MAX_PAGE) {
            throw new IllegalArgumentException("from >= 0 y limit en 1.." + MAX_PAGE);
        }
        rw.readLock().lock();
        try {
            int start = (int) Math.min(from, events.size());
            int end = (int) Math.min((long) start + limit, events.size());
            List<CommittedEvent> list = List.copyOf(events.subList(start, end));
            return new Page(list, list.isEmpty() ? from : list.get(list.size() - 1).seq());
        } finally {
            rw.readLock().unlock();
        }
    }

    /**
     * Respuesta EVENTS para una petición GET_EVENTS que nunca supera 65536 bytes: si la página no cabe se
     * quitan eventos del final y next apunta al último que sí entró. Siempre cabe al menos un evento.
     */
    public Envelope eventsReply(Envelope request, String nodeId, long from, int limit) throws ProtocolException {
        return eventsReply(request, nodeId, from, limit, new String[0]);
    }

    // Igual que la anterior, con campos de extensión x_ adicionales (por ejemplo el alcance de la lectura).
    public Envelope eventsReply(Envelope request, String nodeId, long from, int limit, String... extra)
            throws ProtocolException {
        List<CommittedEvent> page = new ArrayList<>(page(from, limit).events());
        while (true) {
            Envelope reply = eventsEnvelope(request, nodeId, from, page, extra);
            try {
                // encode valida el mensaje completo y falla con TOO_LARGE si pasa de 65536 bytes.
                String body = ProtocolCodec.encode(reply);
                if (Grammar.utf8Length(body) <= ProtocolCodec.MAX_BODY_BYTES) {
                    return reply;
                }
            } catch (ProtocolException e) {
                if (e.code() != sentinel.protocol.v2.ErrorCode.TOO_LARGE) {
                    throw e;
                }
            }
            if (page.size() <= 1) {
                throw new IllegalStateException("un solo evento no cabe en una trama");
            }
            page.remove(page.size() - 1);
        }
    }

    private static Envelope eventsEnvelope(Envelope request, String nodeId, long from, List<CommittedEvent> page,
                                           String[] extra) {
        long next = page.isEmpty() ? from : page.get(page.size() - 1).seq();
        List<String> kv = new ArrayList<>(List.of("count", Integer.toString(page.size()), "next", Long.toString(next)));
        if (!page.isEmpty()) {
            List<SyntheticEvent> evs = new ArrayList<>(page.size());
            for (CommittedEvent c : page) {
                evs.add(c.event());
            }
            kv.addAll(List.of("events", EventCodec.joinList(evs)));
        }
        kv.addAll(List.of(extra));
        return request.reply(MessageType.EVENTS, nodeId, kv.toArray(String[]::new));
    }
}
