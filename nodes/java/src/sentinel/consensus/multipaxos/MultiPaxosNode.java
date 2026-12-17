package sentinel.consensus.multipaxos;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import sentinel.consensus.ConsensusService;
import sentinel.consensus.multipaxos.MultiPaxosRpcCodec.Parsed;
import sentinel.consensus.multipaxos.MultiPaxosRpcCodec.SlotValue;
import sentinel.event.SyntheticEvent;
import sentinel.statemachine.ApplyResult;
import sentinel.statemachine.CommittedEvent;
import sentinel.statemachine.EventStateMachine;
import sentinel.storage.LogEntry;
import sentinel.storage.MultiPaxosAcceptorStore.Accepted;
import sentinel.storage.NodeStorage;
import sentinel.storage.RecoveryPolicy;
import sentinel.storage.StorageException;
import sentinel.storage.StorageFaults;
import sentinel.util.Log;

// Nodo Multi-Paxos: cada proceso es proponente, aceptador y aprendiz.
// - Aceptador: promesa y valores aceptados en PaxosJournal, forzados a disco antes de responder.
// - Proponente: fase 1 (PREPARE/PROMISE) al asumir el liderazgo para todos los slots no decididos,
//   y luego solo fase 2 (ACCEPT/ACCEPTED) por slot mientras nadie prometa un ballot mayor.
// - Aprendiz: un slot se decide con ACCEPTED de una mayoría con el mismo ballot y hash; el WAL de
//   NodeStorage guarda solo el prefijo continuo de slots decididos y la máquina de estado lo aplica en orden.
public final class MultiPaxosNode implements AutoCloseable {
    static final int MAX_QUEUE = 4096;
    static final int MAX_BATCH = 256;
    static final int PROMISE_BUDGET = MultiPaxosRpcCodec.MAX_BODY - MultiPaxosRpcCodec.HEADER_RESERVE;

    public enum Role {
        FOLLOWER("follower"), CANDIDATE("candidate"), LEADER("leader");

        final String wire;

        Role(String wire) {
            this.wire = wire;
        }

        public String wire() {
            return wire;
        }
    }

    // Foto del nodo tomada bajo el lock.
    public record Status(String nodeId, Role role, String leaderId, Ballot promised, Ballot ballot, long decided,
                         long lastSlot, long applied, long events, String stateHash, String historyHash, String failure,
                         int pending) {
        public boolean healthy() {
            return failure == null;
        }
    }

    // Propuesta del líder para un slot: valor, hash y aceptadores que la aceptaron con el ballot actual.
    static final class Proposal {
        final long slot;
        final LogEntry entry;
        final String hash;
        final Set<String> acks = new TreeSet<>();
        boolean decided;

        Proposal(long slot, LogEntry entry) {
            this.slot = slot;
            this.entry = entry.withIndex(slot);
            this.hash = MultiPaxosRpcCodec.valueHash(slot, entry);
        }
    }

    // Valor decidido a la espera de entrar al prefijo continuo; voters es null si se aprendió de otro nodo.
    record Decided(LogEntry entry, String hash, Ballot ballot, List<String> voters) {
    }

    static final class Waiter {
        final SyntheticEvent event;
        final String rid;
        final String hash;
        final CompletableFuture<ConsensusService.SubmitResult> future = new CompletableFuture<>();

        Waiter(SyntheticEvent event, String rid) {
            this.event = event;
            this.rid = rid;
            this.hash = event.sha256();
        }
    }

    // Avance de cada peer visto por el líder.
    static final class PeerState {
        long known;
        long lastOkNanos = System.nanoTime();
        long lastSendNanos;
    }

    // Lo que hace el proceso en un punto de falla del laboratorio (por defecto termina sin cierre ordenado).
    public interface CrashHook {
        void crash(String point, String detail);
    }

    // Caída real del proceso: dejamos una línea ASCII en el registro y terminamos sin cierre ordenado.
    static void haltProcess(String point, String detail) {
        System.out.println("LAB-CRASH point=" + point + " " + detail);
        System.out.flush();
        System.err.flush();
        Runtime.getRuntime().halt(137);
    }

    private final Log log;
    private final MultiPaxosConfig cfg;
    private final NodeStorage storage;
    private final PaxosJournal journal;
    private final EventStateMachine sm = new EventStateMachine();
    private final MultiPaxosTransport transport;
    private final boolean labFaults;
    private volatile CrashHook crashHook = MultiPaxosNode::haltProcess;
    private volatile String crashPoint = "-";

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition sendCond = lock.newCondition();
    private final Condition queuedCond = lock.newCondition();
    private final Condition learnCond = lock.newCondition();
    // Un solo aprendiz escribe el WAL y aplica a la vez.
    private final ReentrantLock learnLock = new ReentrantLock();

    private Role role = Role.FOLLOWER;
    private Ballot ballot = Ballot.ZERO;
    private Ballot maxSeen = Ballot.ZERO;
    private String leaderId;
    private long leaseDeadline;
    private long nextSlot;
    private final TreeMap<Long, Proposal> proposals = new TreeMap<>();
    private final TreeMap<Long, Decided> decidedBuffer = new TreeMap<>();
    private final Map<String, PeerState> peers = new LinkedHashMap<>();
    private final ArrayDeque<Waiter> queue = new ArrayDeque<>();
    private final Map<Long, Waiter> waitersBySlot = new HashMap<>();
    private final Map<String, Waiter> waitersByKey = new HashMap<>();
    private final Map<Long, Decided> recentDecisions = new LinkedHashMap<>(16, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, Decided> e) {
            return size() > 8192;
        }
    };
    private volatile String failure;
    private volatile boolean running;
    private boolean electing;
    private final Map<String, Long> counters = new LinkedHashMap<>();
    private final List<Thread> threads = new ArrayList<>();
    private ExecutorService rpcExec;

    private MultiPaxosNode(MultiPaxosConfig cfg, NodeStorage storage, PaxosJournal journal, boolean labFaults) {
        this.cfg = cfg;
        this.storage = storage;
        this.journal = journal;
        this.labFaults = labFaults;
        this.log = Log.get("mpx-" + cfg.selfId());
        this.transport = new MultiPaxosTransport(cfg);
        this.maxSeen = journal.promised();
        for (MultiPaxosConfig.Peer p : cfg.others()) {
            peers.put(p.id(), new PeerState());
        }
        for (String k : List.of("elections", "leader_changes", "prepare_sent", "promise_received", "promise_rejected",
                "accept_sent", "accepted_received", "accept_rejected", "digest_mismatch", "decisions", "learned",
                "recovered_values", "noops_proposed", "submits", "acks_committed", "acks_pending", "busy", "step_downs")) {
            counters.put(k, 0L);
        }
    }

    // Abre el almacenamiento propio del nodo y recupera promesa, aceptados, WAL decidido y máquina de estado.
    public static MultiPaxosNode open(MultiPaxosConfig cfg, Path dataDir, StorageFaults faults, boolean labFaults)
            throws StorageException {
        NodeStorage storage = NodeStorage.open(dataDir, cfg.selfId(), RecoveryPolicy.CONSENSUS, faults);
        PaxosJournal journal = null;
        try {
            Path meta = storage.dir().resolve("metadata");
            // No reutilizamos archivos de otro algoritmo de consenso.
            if (storage.raftState().exists()) {
                throw new StorageException(StorageException.Kind.NODE_MISMATCH,
                        "el directorio " + storage.dir() + " pertenece a un nodo Raft");
            }
            boolean fresh = storage.recoveryReport().freshNode() && storage.lastLogIndex() == 0;
            if (!fresh && !PaxosJournal.exists(meta)) {
                // Sin la promesa y lo aceptado, este aceptador podría contradecir lo que ya prometió.
                throw new StorageException(StorageException.Kind.MISSING_METADATA,
                        "falta metadata/paxos.journal en un nodo con datos: no puede participar de forma segura");
            }
            // Solo se escriben en el WAL slots decididos: lo que quedó tras commitIndex también lo está.
            if (storage.lastLogIndex() > storage.commitIndex()) {
                storage.markCommitted(storage.lastLogIndex());
            }
            journal = PaxosJournal.open(meta, cfg.cluster(), cfg.selfId(), storage.commitIndex());
            MultiPaxosNode node = new MultiPaxosNode(cfg, storage, journal, labFaults);
            node.sm.applyCommitted(storage);
            return node;
        } catch (StorageException | RuntimeException e) {
            if (journal != null) {
                journal.close();
            }
            try {
                storage.close();
            } catch (StorageException ignored) {
                // El error original es el que importa.
            }
            throw e;
        }
    }

    public MultiPaxosConfig config() {
        return cfg;
    }

    public EventStateMachine stateMachine() {
        return sm;
    }

    public int rpcPort() {
        return transport.port();
    }

    void setCrashHook(CrashHook h) {
        crashHook = h;
    }

    // Solo pruebas: acceso al almacenamiento y al journal, y vencimiento inmediato del plazo del líder.
    NodeStorage storage() {
        return storage;
    }

    PaxosJournal journal() {
        return journal;
    }

    void forceElection() {
        lock.lock();
        try {
            leaseDeadline = System.nanoTime();
        } finally {
            lock.unlock();
        }
    }

    public void start(String bindHost) throws IOException {
        lock.lock();
        try {
            running = true;
            resetLeaseLocked();
        } finally {
            lock.unlock();
        }
        transport.start(bindHost, this::handleRpc);
        rpcExec = Executors.newFixedThreadPool(Math.max(1, cfg.others().size()), r -> daemon(r, "mpx-rpc-" + cfg.selfId()));
        spawn("mpx-ticker-" + cfg.selfId(), this::tickerLoop);
        spawn("mpx-proposer-" + cfg.selfId(), this::proposerLoop);
        spawn("mpx-learner-" + cfg.selfId(), this::learnerLoop);
        for (MultiPaxosConfig.Peer p : cfg.others()) {
            spawn("mpx-send-" + cfg.selfId() + "-" + p.id(), () -> senderLoop(p.id()));
        }
        log.info("iniciado promised=" + journal.promised() + " decididos=" + storage.commitIndex() + " aceptados="
                + journal.snapshot().size() + " rpc=" + bindHost + ":" + transport.port());
    }

    private void spawn(String name, Runnable body) {
        Thread t = daemon(body, name);
        threads.add(t);
        t.start();
    }

    private static Thread daemon(Runnable r, String name) {
        Thread t = new Thread(r, name);
        t.setDaemon(true);
        return t;
    }

    private long prefix() {
        return storage.commitIndex();
    }

    // ------------------------------------------------------------------ liderazgo y fase 1

    private void resetLeaseLocked() {
        long ms = ThreadLocalRandom.current().nextLong(cfg.leaseMinMs(), cfg.leaseMaxMs() + 1);
        leaseDeadline = System.nanoTime() + ms * 1_000_000L;
    }

    private void tickerLoop() {
        while (running) {
            boolean elect = false;
            lock.lock();
            try {
                long now = System.nanoTime();
                if (failure == null && role != Role.LEADER && !electing && now - leaseDeadline >= 0) {
                    electing = true;
                    elect = true;
                } else if (failure == null && role == Role.LEADER) {
                    checkQuorumLocked(now);
                }
            } finally {
                lock.unlock();
            }
            if (elect) {
                try {
                    runPhase1();
                } finally {
                    lock.lock();
                    try {
                        electing = false;
                        resetLeaseLocked();
                    } finally {
                        lock.unlock();
                    }
                }
            }
            sleep(10);
        }
    }

    // Un líder que no escucha a una mayoría durante un plazo completo deja de serlo.
    private void checkQuorumLocked(long now) {
        int alive = 1;
        for (PeerState p : peers.values()) {
            if (now - p.lastOkNanos <= cfg.leaseMaxMs() * 1_000_000L) {
                alive++;
            }
        }
        if (alive < cfg.quorum()) {
            log.warn("LEADER sin mayoría alcanzable con ballot " + ballot + "; deja de liderar");
            stepDownLocked(null);
        }
    }

    // Preparamos una nueva propuesta: ballot nuevo, guardado antes de enviarlo, y PREPARE a todos.
    private void runPhase1() {
        Ballot b;
        lock.lock();
        try {
            if (failure != null || !running) {
                return;
            }
            b = Ballot.nextAbove(maxSeen, journal.counter(), cfg.selfId());
            try {
                journal.saveCounter(b.counter());
            } catch (StorageException e) {
                enterFailedLocked("no se pudo guardar el contador de ballots: " + e.getMessage());
                return;
            }
            role = Role.CANDIDATE;
            ballot = b;
            leaderId = null;
            inc("elections");
        } finally {
            lock.unlock();
        }
        // El propio nodo también es aceptador: primero se promete a sí mismo.
        List<List<SlotValue>> promises = new ArrayList<>();
        try {
            if (!journal.promiseIfAtLeast(b)) {
                abandonCandidacy(b, journal.promised());
                return;
            }
            // La promesa propia tambien participa en la prueba de caida.
            if (labFaults && crashPoint.equals("after-promise")) {
                crashHook.crash("after-promise", "ballot=" + b);
            }
        } catch (StorageException e) {
            lockedFail("no se pudo guardar la promesa: " + e.getMessage());
            return;
        }
        long from;
        // El prefijo y lo aceptado se leen juntos: el aprendiz no puede moverlos a la vez.
        learnLock.lock();
        try {
            from = prefix() + 1;
            promises.add(localPromiseValues(from));
        } finally {
            learnLock.unlock();
        }
        log.info("fase 1 con ballot " + b + " desde el slot " + from);
        List<Future<Object>> fs = new ArrayList<>();
        for (MultiPaxosConfig.Peer p : cfg.others()) {
            fs.add(rpcExec.submit(() -> collectPromise(p.id(), b, from)));
        }
        long deadline = System.nanoTime() + cfg.leaseMaxMs() * 1_000_000L;
        Ballot higher = null;
        for (Future<Object> f : fs) {
            long left = deadline - System.nanoTime();
            if (promises.size() >= cfg.quorum() && left <= 0) {
                break;
            }
            try {
                Object r = f.get(Math.max(1, left), TimeUnit.NANOSECONDS);
                if (r instanceof Ballot nack) {
                    higher = nack;
                } else if (r instanceof List<?> vals) {
                    @SuppressWarnings("unchecked")
                    List<SlotValue> v = (List<SlotValue>) vals;
                    promises.add(v);
                }
            } catch (TimeoutException | ExecutionException e) {
                // Un aceptador caído o lento no cuenta como promesa.
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (promises.size() >= cfg.quorum()) {
                break;
            }
        }
        if (higher != null && promises.size() < cfg.quorum()) {
            abandonCandidacy(b, higher);
            return;
        }
        if (promises.size() < cfg.quorum()) {
            lock.lock();
            try {
                if (role == Role.CANDIDATE && ballot.equals(b)) {
                    role = Role.FOLLOWER;
                }
            } finally {
                lock.unlock();
            }
            log.info("fase 1 con ballot " + b + " sin mayoría (" + promises.size() + "/" + cfg.quorum() + ")");
            return;
        }
        becomeLeader(b, from, promises);
    }

    // Pide la promesa a un peer, página por página; devuelve los valores o el ballot mayor que lo impidió.
    private Object collectPromise(String peer, Ballot b, long from) {
        List<SlotValue> out = new ArrayList<>();
        long slot = from;
        for (int page = 0; page < 100_000 && running; page++) {
            inc2("prepare_sent");
            String reply = transport.prepare(peer, MultiPaxosRpcCodec.prepare(b, cfg.selfId(), slot));
            if (reply == null) {
                return null;
            }
            Parsed p;
            try {
                p = MultiPaxosRpcCodec.parse(reply);
            } catch (IllegalArgumentException e) {
                return null;
            }
            if (!p.type().equals("PROMISE") || !peer.equals(p.get("from")) || !p.ballot("b").equals(b)) {
                return null;
            }
            if (p.num("ok") != 1) {
                inc2("promise_rejected");
                return p.ballot("promised");
            }
            out.addAll(p.values());
            if (p.num("more") == 0) {
                inc2("promise_received");
                return out;
            }
            long next = p.num("next");
            if (next <= slot) {
                return null;
            }
            slot = next;
        }
        return null;
    }

    // Valores propios para la fase 1: lo aceptado desde el slot indicado.
    private List<SlotValue> localPromiseValues(long from) {
        List<SlotValue> out = new ArrayList<>();
        for (Accepted a : journal.acceptedFrom(from, Integer.MAX_VALUE)) {
            out.add(new SlotValue(a.slot(), false, Ballot.parse(a.ballot()), a.value()));
        }
        return out;
    }

    private void abandonCandidacy(Ballot b, Ballot higher) {
        lock.lock();
        try {
            noteBallotLocked(higher);
            if (ballot.equals(b) && role == Role.CANDIDATE) {
                role = Role.FOLLOWER;
            }
        } finally {
            lock.unlock();
        }
        log.info("fase 1 con ballot " + b + " rechazada: ya hay una promesa " + higher);
    }

    // Con una mayoría de promesas recuperamos cada slot: lo decidido se aprende, lo aceptado con el mayor
    // ballot se vuelve a proponer y solo los huecos sin valor se llenan con NO_OP.
    private void becomeLeader(Ballot b, long from, List<List<SlotValue>> promises) {
        TreeMap<Long, SlotValue> decided = new TreeMap<>();
        TreeMap<Long, SlotValue> best = new TreeMap<>();
        for (List<SlotValue> vals : promises) {
            for (SlotValue v : vals) {
                if (v.slot() < from) {
                    continue;
                }
                if (v.decided()) {
                    decided.putIfAbsent(v.slot(), v);
                } else {
                    SlotValue cur = best.get(v.slot());
                    if (cur == null || v.ballot().greaterThan(cur.ballot())) {
                        best.put(v.slot(), v);
                    }
                }
            }
        }
        long max = from - 1;
        if (!decided.isEmpty()) {
            max = Math.max(max, decided.lastKey());
        }
        if (!best.isEmpty()) {
            max = Math.max(max, best.lastKey());
        }
        List<Proposal> recovered = new ArrayList<>();
        int noops = 0;
        long localPrefix = prefix();
        for (long s = from; s <= max; s++) {
            // Lo ya decidido aquí o en otro nodo no se vuelve a proponer.
            if (decided.containsKey(s) || s <= localPrefix) {
                continue;
            }
            SlotValue v = best.get(s);
            if (v != null) {
                recovered.add(new Proposal(s, v.entry()));
            } else {
                recovered.add(new Proposal(s, LogEntry.noOp(s, b.counter(), "noop-" + s + "-" + b.counter() + "-" + cfg.selfId())));
                noops++;
            }
        }
        lock.lock();
        try {
            if (role != Role.CANDIDATE || !ballot.equals(b) || failure != null) {
                return;
            }
            // Los slots ya decididos en otro nodo se aprenden sin volver a proponerlos.
            for (SlotValue v : decided.values()) {
                if (v.slot() <= prefix()) {
                    continue;
                }
                decidedBuffer.putIfAbsent(v.slot(), new Decided(v.entry().withIndex(v.slot()),
                        MultiPaxosRpcCodec.valueHash(v.slot(), v.entry()), null, null));
            }
            role = Role.LEADER;
            leaderId = cfg.selfId();
            nextSlot = Math.max(max, prefix()) + 1;
            proposals.clear();
            for (Proposal p : recovered) {
                if (p.slot > prefix() && !decidedBuffer.containsKey(p.slot)) {
                    proposals.put(p.slot, p);
                }
            }
            for (PeerState ps : peers.values()) {
                ps.lastOkNanos = System.nanoTime();
                ps.known = prefix();
            }
            inc("leader_changes");
            inc("recovered_values", recovered.size() - noops);
            inc("noops_proposed", noops);
            inc("learned", decided.size());
            log.info("LEADER con ballot " + b + ": " + (recovered.size() - noops) + " valores recuperados, " + noops
                    + " NO_OP, " + decided.size() + " decididos aprendidos, siguiente slot " + nextSlot);
        } finally {
            lock.unlock();
        }
        // El líder también acepta lo que propone (en su journal) antes de contarse.
        if (!recovered.isEmpty()) {
            selfAccept(b, recovered);
        }
        lock.lock();
        try {
            sendCond.signalAll();
            learnCond.signalAll();
        } finally {
            lock.unlock();
        }
    }

    private void stepDownLocked(String newLeader) {
        if (role == Role.LEADER) {
            inc("step_downs");
        }
        role = Role.FOLLOWER;
        leaderId = newLeader;
        abandonWaitersLocked(newLeader);
        proposals.clear();
        resetLeaseLocked();
    }

    // Las solicitudes sin decisión quedan pendientes: el cliente reintenta con el mismo eid y rid.
    private void abandonWaitersLocked(String newLeader) {
        for (Waiter w : waitersBySlot.values()) {
            w.future.complete(new ConsensusService.Pending(w.event.eventId(), w.hash));
        }
        waitersBySlot.clear();
        MultiPaxosConfig.Peer l = newLeader == null ? null : cfg.member(newLeader);
        for (Waiter w : queue) {
            w.future.complete(new ConsensusService.NotLeader(newLeader, l == null ? null : l.appAddr()));
        }
        queue.clear();
        waitersByKey.clear();
    }

    // Conocer un ballot mayor: lo recordamos y, si lideramos con uno menor, dejamos de hacerlo.
    private void noteBallotLocked(Ballot b) {
        if (b.greaterThan(maxSeen)) {
            maxSeen = b;
        }
        if ((role == Role.LEADER || role == Role.CANDIDATE) && b.greaterThan(ballot)) {
            log.info("ballot " + b + " mayor que el propio " + ballot + "; pasa a follower");
            stepDownLocked(null);
        }
    }

    // ------------------------------------------------------------------ fallo crítico

    private void enterFailedLocked(String reason) {
        if (failure != null) {
            return;
        }
        failure = reason;
        log.error("NODO NO OPERATIVO: " + reason);
        stepDownLocked(null);
        leaderId = null;
        sendCond.signalAll();
        queuedCond.signalAll();
        learnCond.signalAll();
    }

    private void lockedFail(String reason) {
        lock.lock();
        try {
            enterFailedLocked(reason);
        } finally {
            lock.unlock();
        }
    }

    // ------------------------------------------------------------------ clientes y fase 2 (líder)

    public ConsensusService.SubmitResult submit(SyntheticEvent event, String rid, long waitMs) {
        Waiter w;
        lock.lock();
        try {
            inc("submits");
            if (!running || failure != null) {
                return new ConsensusService.Rejected("INTERNAL", "nodo no operativo: almacenamiento con fallo o detenido");
            }
            if (role != Role.LEADER) {
                MultiPaxosConfig.Peer l = leaderId == null || leaderId.equals(cfg.selfId()) ? null : cfg.member(leaderId);
                return new ConsensusService.NotLeader(l == null ? null : leaderId, l == null ? null : l.appAddr());
            }
            Waiter same = waitersByKey.get(key(event.eventId(), rid));
            if (same != null && same.hash.equals(event.sha256())) {
                // Mismo eid, hash y rid en curso: esperamos la misma decisión.
                w = same;
            } else {
                if (queue.size() + proposals.size() >= MAX_QUEUE) {
                    inc("busy");
                    return new ConsensusService.Busy(cfg.heartbeatMs());
                }
                w = new Waiter(event, rid);
                queue.add(w);
                waitersByKey.putIfAbsent(key(event.eventId(), rid), w);
                queuedCond.signalAll();
            }
        } finally {
            lock.unlock();
        }
        try {
            ConsensusService.SubmitResult r = w.future.get(waitMs, TimeUnit.MILLISECONDS);
            count(r);
            return r;
        } catch (TimeoutException e) {
            count(null);
            return new ConsensusService.Pending(event.eventId(), w.hash);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ConsensusService.Pending(event.eventId(), w.hash);
        } catch (ExecutionException e) {
            return new ConsensusService.Rejected("INTERNAL", String.valueOf(e.getCause()));
        }
    }

    private void count(ConsensusService.SubmitResult r) {
        lock.lock();
        try {
            if (r instanceof ConsensusService.Committed) {
                inc("acks_committed");
            } else if (r == null || r instanceof ConsensusService.Pending) {
                inc("acks_pending");
            }
        } finally {
            lock.unlock();
        }
    }

    private static String key(String eid, String rid) {
        return eid + "\n" + rid;
    }

    // Asigna slots a las solicitudes en cola, por lotes, y el líder las acepta en su propio journal.
    private void proposerLoop() {
        while (running) {
            Ballot b;
            List<Proposal> batch = new ArrayList<>();
            lock.lock();
            try {
                if (queue.isEmpty() || role != Role.LEADER || failure != null) {
                    queuedCond.await(100, TimeUnit.MILLISECONDS);
                    continue;
                }
                b = ballot;
                while (!queue.isEmpty() && batch.size() < MAX_BATCH) {
                    Waiter w = queue.poll();
                    long slot = nextSlot++;
                    Proposal p = new Proposal(slot, LogEntry.event(slot, b.counter(), w.event, w.rid, null));
                    proposals.put(slot, p);
                    waitersBySlot.put(slot, w);
                    batch.add(p);
                }
            } catch (InterruptedException e) {
                return;
            } finally {
                lock.unlock();
            }
            selfAccept(b, batch);
        }
    }

    // El líder actúa como aceptador de sus propias propuestas (con un solo force por lote).
    private void selfAccept(Ballot b, List<Proposal> batch) {
        List<Accepted> acc = new ArrayList<>();
        for (Proposal p : batch) {
            acc.add(new Accepted(p.slot, b.wire(), p.entry));
        }
        boolean ok;
        try {
            ok = journal.acceptIfAllowed(b, acc);
        } catch (StorageException e) {
            lockedFail("no se pudo guardar en el journal: " + e.getMessage());
            return;
        }
        lock.lock();
        try {
            if (!ok) {
                noteBallotLocked(journal.promised());
                return;
            }
            if (role != Role.LEADER || !ballot.equals(b)) {
                return;
            }
            for (Proposal p : batch) {
                Proposal cur = proposals.get(p.slot);
                if (cur == p) {
                    ackLocked(cur, cfg.selfId(), b);
                }
            }
            sendCond.signalAll();
        } finally {
            lock.unlock();
        }
    }

    // Un voto cuenta solo si es de un miembro y no se había contado: devuelve true al alcanzar la mayoría.
    static boolean addVote(Proposal p, String acceptor, MultiPaxosConfig cfg) {
        if (p.decided || cfg.member(acceptor) == null || !p.acks.add(acceptor)) {
            return false;
        }
        return p.acks.size() >= cfg.quorum();
    }

    // Contamos un ACCEPTED; con una mayoría de aceptadores distintos el slot queda elegido.
    private void ackLocked(Proposal p, String acceptor, Ballot b) {
        if (addVote(p, acceptor, cfg)) {
            p.decided = true;
            inc("decisions");
            if (labFaults && crashPoint.equals("before-decide")) {
                log.warn("LAB caída antes de comunicar la decisión del slot " + p.slot);
                crashHook.crash("before-decide", "slot=" + p.slot + " ballot=" + b);
            }
            decidedBuffer.put(p.slot, new Decided(p.entry, p.hash, b, List.copyOf(p.acks)));
            learnCond.signalAll();
        }
    }

    // Emisor hacia un peer: valores sin aceptar (A) y decididos que le faltan (D); si no hay nada, latido.
    private void senderLoop(String peer) {
        while (running) {
            Ballot b;
            long commit;
            long known;
            List<SlotValue> accepts = new ArrayList<>();
            lock.lock();
            try {
                PeerState ps = peers.get(peer);
                long now = System.nanoTime();
                boolean pendingForPeer = false;
                if (role == Role.LEADER && failure == null) {
                    for (Proposal p : proposals.values()) {
                        if (!p.decided && !p.acks.contains(peer)) {
                            pendingForPeer = true;
                            break;
                        }
                    }
                }
                boolean heartbeatDue = now - ps.lastSendNanos >= cfg.heartbeatMs() * 1_000_000L;
                if (role != Role.LEADER || failure != null
                        || (!pendingForPeer && ps.known >= prefix() && !heartbeatDue)) {
                    sendCond.await(role == Role.LEADER ? Math.max(1, cfg.heartbeatMs() / 2) : 50, TimeUnit.MILLISECONDS);
                    continue;
                }
                b = ballot;
                commit = prefix();
                known = ps.known;
                int budget = PROMISE_BUDGET;
                for (Proposal p : proposals.values()) {
                    if (p.decided || p.acks.contains(peer)) {
                        continue;
                    }
                    SlotValue v = new SlotValue(p.slot, false, b, p.entry);
                    int size = MultiPaxosRpcCodec.encodedSize(v);
                    if (size > budget) {
                        break;
                    }
                    budget -= size;
                    accepts.add(v);
                }
                ps.lastSendNanos = now;
            } catch (InterruptedException e) {
                return;
            } finally {
                lock.unlock();
            }
            // Los decididos que le faltan al peer se leen del WAL fuera del lock.
            List<SlotValue> values = new ArrayList<>(accepts);
            int used = 0;
            for (SlotValue v : accepts) {
                used += MultiPaxosRpcCodec.encodedSize(v);
            }
            if (known < commit) {
                try {
                    long to = Math.min(commit, known + 512);
                    for (LogEntry e : storage.log().readRange(known + 1, to)) {
                        SlotValue v = new SlotValue(e.index(), true, null, e);
                        int size = MultiPaxosRpcCodec.encodedSize(v);
                        if (used + size > PROMISE_BUDGET) {
                            break;
                        }
                        used += size;
                        values.add(v);
                    }
                } catch (StorageException e) {
                    lockedFail("no se pudo leer el WAL: " + e.getMessage());
                    continue;
                }
            }
            inc2("accept_sent");
            String reply = transport.accept(peer, MultiPaxosRpcCodec.accept(b, cfg.selfId(), commit, values));
            handleAccepted(peer, b, accepts, reply);
        }
    }

    private void handleAccepted(String peer, Ballot b, List<SlotValue> sent, String reply) {
        if (reply == null) {
            sleep(Math.min(50, cfg.heartbeatMs()));
            return;
        }
        Parsed p;
        try {
            p = MultiPaxosRpcCodec.parse(reply);
            if (!p.type().equals("ACCEPTED") || !peer.equals(p.get("from")) || !p.ballot("b").equals(b)) {
                return;
            }
        } catch (IllegalArgumentException e) {
            return;
        }
        lock.lock();
        try {
            PeerState ps = peers.get(peer);
            if (p.num("ok") != 1) {
                inc("accept_rejected");
                noteBallotLocked(p.ballot("promised"));
                return;
            }
            inc("accepted_received");
            ps.lastOkNanos = System.nanoTime();
            ps.known = p.num("known");
            // El resumen confirma que el aceptador guardó exactamente los valores que propusimos.
            if (!p.get("digest").equals(MultiPaxosRpcCodec.digest(sent))) {
                inc("digest_mismatch");
                return;
            }
            if (role != Role.LEADER || !ballot.equals(b)) {
                return;
            }
            for (SlotValue v : sent) {
                Proposal cur = proposals.get(v.slot());
                if (cur != null && cur.entry.equals(v.entry().withIndex(v.slot()))) {
                    ackLocked(cur, peer, b);
                }
            }
        } finally {
            lock.unlock();
        }
    }

    // ------------------------------------------------------------------ aprendiz

    private void learnerLoop() {
        while (running) {
            lock.lock();
            try {
                if (failure != null || !decidedBuffer.containsKey(prefix() + 1)) {
                    learnCond.await(100, TimeUnit.MILLISECONDS);
                    continue;
                }
            } catch (InterruptedException e) {
                return;
            } finally {
                lock.unlock();
            }
            drain();
        }
    }

    // Aplicamos las operaciones en orden: solo el prefijo continuo de slots decididos entra al WAL.
    private void drain() {
        learnLock.lock();
        try {
            while (running && failure == null) {
                List<LogEntry> run = new ArrayList<>();
                List<Decided> ds = new ArrayList<>();
                lock.lock();
                try {
                    long s = prefix() + 1;
                    Decided d;
                    while (run.size() < 1024 && (d = decidedBuffer.get(s)) != null) {
                        run.add(d.entry().withIndex(s));
                        ds.add(d);
                        s++;
                    }
                } finally {
                    lock.unlock();
                }
                if (run.isEmpty()) {
                    return;
                }
                List<ApplyResult> results;
                long last = run.get(run.size() - 1).index();
                try {
                    storage.append(run);
                    storage.markCommitted(last);
                    results = sm.applyCommitted(storage);
                } catch (StorageException e) {
                    lockedFail("no se pudo guardar o aplicar lo decidido: " + e.getMessage());
                    return;
                }
                journal.forgetUpTo(last);
                lock.lock();
                try {
                    for (int i = 0; i < run.size(); i++) {
                        long slot = run.get(i).index();
                        decidedBuffer.remove(slot);
                        proposals.remove(slot);
                        recentDecisions.put(slot, ds.get(i));
                    }
                    for (ApplyResult r : results) {
                        Waiter w = waitersBySlot.remove(r.logIndex());
                        if (w != null) {
                            completeLocked(w, r);
                        }
                    }
                    sendCond.signalAll();
                } finally {
                    lock.unlock();
                }
            }
        } finally {
            learnLock.unlock();
        }
    }

    // Respondemos según el resultado real de la aplicación.
    private void completeLocked(Waiter w, ApplyResult r) {
        waitersByKey.remove(key(w.event.eventId(), w.rid), w);
        String eid = w.event.eventId();
        if (!r.opId().equals(eid)) {
            w.future.complete(new ConsensusService.Pending(eid, w.hash));
            return;
        }
        switch (r.outcome()) {
            case APPLIED -> w.future.complete(committed(w, r.logIndex(), r.logIndex()));
            case DUPLICATE -> {
                CommittedEvent original = sm.byEid(eid);
                w.future.complete(committed(w, r.logIndex(), original == null ? r.logIndex() : original.logIndex()));
            }
            case EID_CONFLICT -> w.future.complete(new ConsensusService.Rejected("INVALID_FIELD",
                    "el eid ya está confirmado con otro contenido; se conserva el original"));
            case RID_CONFLICT -> w.future.complete(new ConsensusService.Rejected("INVALID_FIELD",
                    "el rid ya se usó para otro evento confirmado"));
            default -> w.future.complete(new ConsensusService.Rejected("INTERNAL", "entrada no aplicable: " + r.detail()));
        }
    }

    // La prueba de confirmación es la mayoría de aceptadores que aceptó el slot con el ballot del líder.
    private ConsensusService.SubmitResult committed(Waiter w, long slot, long index) {
        Decided d = recentDecisions.get(slot);
        if (d == null || d.voters() == null) {
            return new ConsensusService.Pending(w.event.eventId(), w.hash);
        }
        ConsensusService.CommitProof proof = new ConsensusService.CommitProof("multipaxos", index, d.ballot().counter(),
                d.voters(), cfg.quorum(), cfg.members().size());
        return new ConsensusService.Committed(w.event.eventId(), w.hash, proof);
    }

    // ------------------------------------------------------------------ aceptador (RPC entrantes)

    public String handleRpc(String body) {
        Parsed p;
        try {
            p = MultiPaxosRpcCodec.parse(body);
        } catch (IllegalArgumentException e) {
            return MultiPaxosRpcCodec.error("mensaje-invalido");
        }
        try {
            return switch (p.type()) {
                case "PREPARE" -> onPrepare(p);
                case "ACCEPT" -> onAccept(p);
                case "LAB" -> onLab(p);
                default -> MultiPaxosRpcCodec.error("tipo-inesperado");
            };
        } catch (IllegalArgumentException e) {
            return MultiPaxosRpcCodec.error("mensaje-invalido");
        }
    }

    // Verificamos que el emisor sea miembro y que el ballot sea suyo.
    private String checkSender(Parsed p, Ballot b) {
        String from = p.get("from");
        if (cfg.member(from) == null || from.equals(cfg.selfId())) {
            return "emisor-desconocido";
        }
        if (!b.node().equals(from)) {
            return "ballot-ajeno";
        }
        if (transport.isBlocked(from)) {
            return "bloqueado";
        }
        if (failure != null || !running) {
            return "no-operativo";
        }
        return null;
    }

    private String onPrepare(Parsed p) {
        Ballot b = p.ballot("b");
        String bad = checkSender(p, b);
        if (bad != null) {
            return MultiPaxosRpcCodec.error(bad);
        }
        long from = Math.max(1, p.num("slot"));
        boolean ok;
        try {
            // Guardamos la promesa antes de responder.
            ok = journal.promiseIfAtLeast(b);
        } catch (StorageException e) {
            lockedFail("no se pudo guardar la promesa: " + e.getMessage());
            return MultiPaxosRpcCodec.error("no-operativo");
        }
        if (ok && labFaults && crashPoint.equals("after-promise")) {
            log.warn("LAB caída después de guardar la promesa " + b);
            crashHook.crash("after-promise", "ballot=" + b);
        }
        lock.lock();
        try {
            noteBallotLocked(ok ? b : journal.promised());
            if (ok && role == Role.FOLLOWER) {
                // Damos tiempo al candidato antes de intentar liderar.
                leaderId = null;
                resetLeaseLocked();
            }
        } finally {
            lock.unlock();
        }
        Ballot promised = journal.promised();
        if (!ok) {
            return MultiPaxosRpcCodec.promise(b, cfg.selfId(), false, promised, prefix(), false, from, List.of());
        }
        // Leemos con el aprendiz detenido: ningún slot pasa del journal al WAL mientras armamos la respuesta.
        learnLock.lock();
        try {
            return promiseValues(b, promised, from);
        } finally {
            learnLock.unlock();
        }
    }

    private String promiseValues(Ballot b, Ballot promised, long from) {
        long known = prefix();
        // Devolvemos lo decidido (D) y lo aceptado con su ballot (A) desde el slot pedido, por páginas.
        List<SlotValue> vals = new ArrayList<>();
        int used = 0;
        long next = from;
        boolean more = false;
        try {
            if (from <= known) {
                long to = Math.min(known, from + 1023);
                for (LogEntry e : storage.log().readRange(from, to)) {
                    SlotValue v = new SlotValue(e.index(), true, null, e);
                    int size = MultiPaxosRpcCodec.encodedSize(v);
                    if (used + size > PROMISE_BUDGET) {
                        more = true;
                        break;
                    }
                    used += size;
                    vals.add(v);
                    next = e.index() + 1;
                }
                if (!more && next <= known) {
                    more = true;
                }
            }
        } catch (StorageException e) {
            lockedFail("no se pudo leer el WAL: " + e.getMessage());
            return MultiPaxosRpcCodec.error("no-operativo");
        }
        if (!more) {
            for (Accepted a : journal.acceptedFrom(Math.max(next, known + 1), Integer.MAX_VALUE)) {
                SlotValue v = new SlotValue(a.slot(), false, Ballot.parse(a.ballot()), a.value());
                int size = MultiPaxosRpcCodec.encodedSize(v);
                if (used + size > PROMISE_BUDGET) {
                    more = true;
                    break;
                }
                used += size;
                vals.add(v);
                next = a.slot() + 1;
            }
        }
        return MultiPaxosRpcCodec.promise(b, cfg.selfId(), true, promised, known, more, next, vals);
    }

    private String onAccept(Parsed p) {
        Ballot b = p.ballot("b");
        String bad = checkSender(p, b);
        if (bad != null) {
            return MultiPaxosRpcCodec.error(bad);
        }
        List<Accepted> acc = new ArrayList<>();
        List<SlotValue> sentA = new ArrayList<>();
        List<SlotValue> learned = new ArrayList<>();
        for (SlotValue v : p.values()) {
            if (v.decided()) {
                learned.add(v);
            } else {
                acc.add(new Accepted(v.slot(), b.wire(), v.entry().withIndex(v.slot())));
                sentA.add(v);
            }
        }
        boolean ok;
        try {
            // Guardamos ballot y valores aceptados antes de responder ACCEPTED.
            ok = journal.acceptIfAllowed(b, acc);
        } catch (StorageException e) {
            lockedFail("no se pudo guardar lo aceptado: " + e.getMessage());
            return MultiPaxosRpcCodec.error("no-operativo");
        }
        if (ok && !acc.isEmpty() && labFaults && crashPoint.equals("after-accept")) {
            log.warn("LAB caída después de guardar " + acc.size() + " valores aceptados");
            crashHook.crash("after-accept", "ballot=" + b + " values=" + acc.size());
        }
        lock.lock();
        try {
            if (ok) {
                noteBallotLocked(b);
                if (role == Role.FOLLOWER) {
                    leaderId = b.node();
                    resetLeaseLocked();
                }
                // Los valores que el líder ya sabe decididos se aprenden; si chocan con otro decidido, es un fallo grave.
                long pre = prefix();
                for (SlotValue v : learned) {
                    if (v.slot() <= pre) {
                        continue;
                    }
                    String h = MultiPaxosRpcCodec.valueHash(v.slot(), v.entry());
                    Decided prev = decidedBuffer.get(v.slot());
                    if (prev != null && !prev.hash().equals(h)) {
                        enterFailedLocked("dos valores decididos distintos para el slot " + v.slot());
                        break;
                    }
                    if (prev == null) {
                        decidedBuffer.put(v.slot(), new Decided(v.entry().withIndex(v.slot()), h, b, null));
                        inc("learned");
                    }
                }
            } else {
                noteBallotLocked(journal.promised());
            }
        } finally {
            lock.unlock();
        }
        if (ok && !learned.isEmpty()) {
            drain();
        }
        return MultiPaxosRpcCodec.accepted(b, cfg.selfId(), ok, journal.promised(), prefix(),
                MultiPaxosRpcCodec.digest(sentA));
    }

    private String onLab(Parsed p) {
        if (!labFaults) {
            return MultiPaxosRpcCodec.error("laboratorio-desactivado");
        }
        String block = p.get("block");
        String crash = p.get("crash");
        if (!MultiPaxosRpcCodec.CRASH_POINTS.contains(crash)) {
            return MultiPaxosRpcCodec.error("punto-de-caida-desconocido");
        }
        Set<String> peersBlocked = block.equals("-") ? Set.of() : Set.of(block.split(","));
        block(peersBlocked);
        crashPoint = crash;
        log.warn("LAB punto de caída: " + crash);
        return MultiPaxosRpcCodec.ok();
    }

    // Inyección de fallos del laboratorio: dejamos de hablar con estos peers.
    void block(Set<String> peersBlocked) {
        transport.block(peersBlocked);
        log.warn("LAB bloqueo de red con " + (peersBlocked.isEmpty() ? "nadie" : peersBlocked));
    }

    // ------------------------------------------------------------------ consultas

    public Status status() {
        lock.lock();
        try {
            EventStateMachine.Stats st = sm.stats();
            long last = Math.max(Math.max(prefix(), journal.highestAccepted()), nextSlot - 1);
            String leader = role == Role.LEADER ? cfg.selfId() : leaderId;
            return new Status(cfg.selfId(), role, leader, journal.promised(), ballot, prefix(), last, st.lastApplied(),
                    st.events(), st.stateHash(), sm.historyHash(), failure, queue.size() + waitersBySlot.size());
        } finally {
            lock.unlock();
        }
    }

    public Map<String, Long> metrics() {
        lock.lock();
        try {
            Map<String, Long> m = new LinkedHashMap<>(counters);
            m.put("pending_requests", (long) (queue.size() + waitersBySlot.size()));
            m.put("rpc_sent", transport.sent.get());
            m.put("rpc_failed", transport.failed.get());
            m.put("bytes_sent", transport.bytesSent.get());
            m.put("journal_forces", journal.forces());
            m.put("journal_bytes", journal.sizeBytes());
            m.put("wal_bytes", storage.log().sizeBytes());
            return m;
        } finally {
            lock.unlock();
        }
    }

    private void inc(String k) {
        inc(k, 1);
    }

    private void inc(String k, long d) {
        counters.merge(k, d, Long::sum);
    }

    // Contador desde un hilo sin el lock tomado.
    private void inc2(String k) {
        lock.lock();
        try {
            inc(k);
        } finally {
            lock.unlock();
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
        lock.lock();
        try {
            if (!running && threads.isEmpty()) {
                closeStorage();
                return;
            }
            running = false;
            abandonWaitersLocked(null);
            sendCond.signalAll();
            queuedCond.signalAll();
            learnCond.signalAll();
        } finally {
            lock.unlock();
        }
        transport.close();
        if (rpcExec != null) {
            rpcExec.shutdownNow();
        }
        for (Thread t : threads) {
            t.interrupt();
            try {
                t.join(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        threads.clear();
        // Esperamos a un aprendiz que esté escribiendo antes de cerrar el almacenamiento.
        learnLock.lock();
        try {
            closeStorage();
        } finally {
            learnLock.unlock();
        }
    }

    private void closeStorage() {
        journal.close();
        try {
            storage.close();
        } catch (StorageException e) {
            log.warn("cierre del almacenamiento: " + e.getMessage());
        }
    }
}
