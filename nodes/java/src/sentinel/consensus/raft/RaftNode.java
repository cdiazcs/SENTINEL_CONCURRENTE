package sentinel.consensus.raft;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import sentinel.consensus.ConsensusService;
import sentinel.consensus.raft.messages.AppendEntries;
import sentinel.consensus.raft.messages.AppendEntriesResponse;
import sentinel.consensus.raft.messages.RequestVote;
import sentinel.consensus.raft.messages.RequestVoteResponse;
import sentinel.event.SyntheticEvent;
import sentinel.statemachine.ApplyResult;
import sentinel.statemachine.CommittedEvent;
import sentinel.statemachine.EventStateMachine;
import sentinel.storage.LogEntry;
import sentinel.storage.NodeStorage;
import sentinel.storage.RaftHardStateStore;
import sentinel.storage.RecoveryPolicy;
import sentinel.storage.StorageException;
import sentinel.storage.StorageFaults;
import sentinel.util.Log;

// Nodo Raft con membresía fija. Todo el estado de consenso se protege con un único lock:
// las transiciones (votar, cambiar de término, anexar, confirmar) quedan serializadas y son fáciles de razonar.
// La red nunca se usa con el lock tomado: los hilos replicadores y de votación envían fuera del lock
// y luego vuelven a tomarlo para procesar la respuesta, descartándola si el término o el rol cambiaron.
// Hilos: ticker (temporizador de elección), appender (anexa lotes del cliente), applier (único aplicador)
// y un replicador por peer (una sola petición en curso por seguidor).
public final class RaftNode implements AutoCloseable {
    static final int MAX_QUEUE = 1024;
    static final int MAX_BATCH = 128;
    static final int MAX_ENTRIES_PER_RPC = 256;

    private final Log log;
    private final RaftConfig cfg;
    private final NodeStorage storage;
    private final EventStateMachine sm = new EventStateMachine();
    private final RaftTransport transport;
    private final boolean labFaults;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition replicateCond = lock.newCondition();
    private final Condition queuedCond = lock.newCondition();
    private final Condition commitCond = lock.newCondition();

    // Estado protegido por lock.
    private long currentTerm;
    private String votedFor;
    private RaftRole role = RaftRole.FOLLOWER;
    private String leaderId;
    private long[] terms = new long[1024];
    private long lastIndex;
    private long electionDeadline;
    private final Set<String> votes = new TreeSet<>();
    private final Map<String, PeerProgress> progress = new LinkedHashMap<>();
    private final ArrayDeque<Waiter> queue = new ArrayDeque<>();
    private final Map<Long, Waiter> waitersByIndex = new HashMap<>();
    // Solicitudes en curso por (eid, rid): solo se agrupan reintentos idénticos.
    private final Map<String, Waiter> waitersByEid = new HashMap<>();
    private Decision lastDecision;
    private volatile String failure;
    private volatile boolean running;
    private final Map<String, Long> counters = new LinkedHashMap<>();

    private final List<Thread> threads = new ArrayList<>();
    private ExecutorService voteExec;

    // Decisión del líder: hasta qué índice confirmó, en qué término y qué miembros tenían la entrada.
    record Decision(long index, long term, List<String> voters) {
    }

    // Solicitud de un cliente esperando su decisión.
    static final class Waiter {
        final SyntheticEvent event;
        final String rid;
        final String hash;
        final CompletableFuture<ConsensusService.SubmitResult> future = new CompletableFuture<>();
        long index;

        Waiter(SyntheticEvent event, String rid) {
            this.event = event;
            this.rid = rid;
            this.hash = event.sha256();
        }
    }

    private RaftNode(RaftConfig cfg, NodeStorage storage, RaftHardStateStore.HardState hs, boolean labFaults)
            throws StorageException {
        this.cfg = cfg;
        this.storage = storage;
        this.labFaults = labFaults;
        this.log = Log.get("raft-" + cfg.selfId());
        this.transport = new RaftTransport(cfg);
        this.currentTerm = hs.currentTerm();
        this.votedFor = hs.votedFor();
        // Cargamos el término de cada entrada del WAL para comparar logs sin leer el disco.
        long last = storage.lastLogIndex();
        for (long from = 1; from <= last; from += 4096) {
            for (LogEntry e : storage.log().readRange(from, Math.min(last, from + 4095))) {
                pushTerm(e.epoch());
            }
        }
        for (RaftConfig.Peer p : cfg.others()) {
            progress.put(p.id(), new PeerProgress(p.id()));
        }
        for (String k : List.of("elections", "leader_terms", "votes_granted", "ae_received", "ae_rejected",
                "entries_appended", "entries_truncated", "commits", "submits", "acks_committed", "acks_pending",
                "busy", "step_downs")) {
            counters.put(k, 0L);
        }
    }

    // Abre el almacenamiento del nodo en modo consenso y recupera término, voto, WAL y máquina de estado.
    public static RaftNode open(RaftConfig cfg, Path dataDir, StorageFaults faults, boolean labFaults)
            throws StorageException {
        NodeStorage storage = NodeStorage.open(dataDir, cfg.selfId(), RecoveryPolicy.CONSENSUS, faults);
        try {
            // No reutilizamos el directorio de un nodo Multi-Paxos.
            if (java.nio.file.Files.exists(storage.dir().resolve("metadata").resolve("paxos.journal"))) {
                throw new StorageException(StorageException.Kind.NODE_MISMATCH,
                        "el directorio " + storage.dir() + " pertenece a un nodo Multi-Paxos");
            }
            boolean fresh = storage.recoveryReport().freshNode() && storage.lastLogIndex() == 0;
            RaftHardStateStore.HardState hs = storage.raftState().openForRaft(fresh);
            RaftNode node = new RaftNode(cfg, storage, hs, labFaults);
            // Reconstruimos la máquina de estado aplicando solo lo confirmado.
            node.sm.applyCommitted(storage);
            return node;
        } catch (StorageException | RuntimeException e) {
            try {
                storage.close();
            } catch (StorageException ignored) {
                // El error original es el que importa.
            }
            throw e;
        }
    }

    public RaftConfig config() {
        return cfg;
    }

    public EventStateMachine stateMachine() {
        return sm;
    }

    public NodeStorage storage() {
        return storage;
    }

    public int rpcPort() {
        return transport.port();
    }

    // Arrancamos como follower: servidor RPC, temporizador de elección, aplicador y replicadores.
    public void start(String bindHost) throws IOException {
        lock.lock();
        try {
            running = true;
            resetElectionTimerLocked();
        } finally {
            lock.unlock();
        }
        transport.start(bindHost, this::handleRpc);
        voteExec = Executors.newFixedThreadPool(Math.max(1, cfg.others().size()), r -> daemon(r, "raft-vote-" + cfg.selfId()));
        spawn("raft-ticker-" + cfg.selfId(), this::tickerLoop);
        spawn("raft-appender-" + cfg.selfId(), this::appenderLoop);
        spawn("raft-applier-" + cfg.selfId(), this::applierLoop);
        for (RaftConfig.Peer p : cfg.others()) {
            spawn("raft-repl-" + cfg.selfId() + "-" + p.id(), () -> replicatorLoop(p.id()));
        }
        log.info("iniciado como follower term=" + currentTerm + " last=" + lastIndex + " commit=" + storage.commitIndex()
                + " rpc=" + bindHost + ":" + transport.port());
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

    // ------------------------------------------------------------------ términos del log en memoria

    private void pushTerm(long term) {
        if (lastIndex + 1 >= terms.length) {
            terms = Arrays.copyOf(terms, terms.length * 2);
        }
        terms[(int) ++lastIndex] = term;
    }

    long termAt(long index) {
        return index <= 0 || index > lastIndex ? 0 : terms[(int) index];
    }

    private long lastTerm() {
        return termAt(lastIndex);
    }

    // ------------------------------------------------------------------ temporizadores

    private void resetElectionTimerLocked() {
        long ms = ThreadLocalRandom.current().nextLong(cfg.electionMinMs(), cfg.electionMaxMs() + 1);
        electionDeadline = System.nanoTime() + ms * 1_000_000L;
    }

    private void tickerLoop() {
        while (running) {
            RequestVote rv = null;
            lock.lock();
            try {
                long now = System.nanoTime();
                if (failure == null && role != RaftRole.LEADER && now - electionDeadline >= 0) {
                    rv = startElectionLocked();
                } else if (failure == null && role == RaftRole.LEADER) {
                    checkQuorumLocked(now);
                }
            } finally {
                lock.unlock();
            }
            if (rv != null) {
                sendVotes(rv);
            }
            sleep(10);
        }
    }

    // Si el líder no recibe respuestas de una mayoría durante una elección completa, deja de ser líder.
    private void checkQuorumLocked(long now) {
        int alive = 1;
        for (PeerProgress p : progress.values()) {
            if (now - p.lastAckNanos <= cfg.electionMaxMs() * 1_000_000L) {
                alive++;
            }
        }
        if (alive < cfg.quorum()) {
            log.warn("LEADER sin mayoría alcanzable en term=" + currentTerm + "; pasa a follower");
            becomeFollowerLocked(null);
        }
    }

    // ------------------------------------------------------------------ elección

    // Iniciamos una nueva elección: término + 1 y voto por uno mismo, guardados antes de pedir votos.
    private RequestVote startElectionLocked() {
        long newTerm = currentTerm + 1;
        if (!persistHardStateLocked(newTerm, cfg.selfId())) {
            return null;
        }
        role = RaftRole.CANDIDATE;
        leaderId = null;
        votes.clear();
        votes.add(cfg.selfId());
        inc("elections");
        resetElectionTimerLocked();
        log.info("CANDIDATE term=" + newTerm + " last=" + lastIndex + " lastTerm=" + lastTerm());
        if (votes.size() >= cfg.quorum()) {
            becomeLeaderLocked();
            return null;
        }
        return new RequestVote(newTerm, cfg.selfId(), lastIndex, lastTerm());
    }

    // Enviamos la petición de voto a las demás réplicas en paralelo.
    private void sendVotes(RequestVote rv) {
        for (RaftConfig.Peer p : cfg.others()) {
            try {
                voteExec.execute(() -> onVoteResponse(p.id(), rv, transport.requestVote(p.id(), rv)));
            } catch (java.util.concurrent.RejectedExecutionException e) {
                return;
            }
        }
    }

    // Contamos un voto solo si es de esta elección y de un miembro distinto.
    void onVoteResponse(String peer, RequestVote rv, RequestVoteResponse resp) {
        if (resp == null || !peer.equals(resp.from())) {
            return;
        }
        lock.lock();
        try {
            if (!running || failure != null) {
                return;
            }
            if (resp.term() > currentTerm) {
                stepDownLocked(resp.term(), null);
                return;
            }
            // Ignoramos respuestas atrasadas de elecciones anteriores.
            if (role != RaftRole.CANDIDATE || currentTerm != rv.term() || resp.term() != rv.term()) {
                return;
            }
            if (resp.voteGranted() && progress.containsKey(peer)) {
                votes.add(peer);
                // Verificamos que exista una mayoría de votos.
                if (votes.size() >= cfg.quorum()) {
                    becomeLeaderLocked();
                }
            }
        } finally {
            lock.unlock();
        }
    }

    RequestVoteResponse onRequestVote(RequestVote rv) {
        lock.lock();
        try {
            if (failure != null || !running) {
                return null;
            }
            if (!progress.containsKey(rv.candidateId())) {
                return new RequestVoteResponse(currentTerm, false, cfg.selfId());
            }
            if (rv.term() < currentTerm) {
                return new RequestVoteResponse(currentTerm, false, cfg.selfId());
            }
            if (rv.term() > currentTerm) {
                stepDownLocked(rv.term(), null);
                if (failure != null) {
                    return null;
                }
            }
            // Primero comparamos el término de la última entrada y luego el índice.
            boolean upToDate = RaftLogic.upToDate(rv.lastLogTerm(), rv.lastLogIndex(), lastTerm(), lastIndex);
            boolean canVote = votedFor == null || votedFor.equals(rv.candidateId());
            if (canVote && upToDate) {
                // Guardamos el voto antes de responder.
                if (!persistHardStateLocked(currentTerm, rv.candidateId())) {
                    return null;
                }
                resetElectionTimerLocked();
                inc("votes_granted");
                return new RequestVoteResponse(currentTerm, true, cfg.selfId());
            }
            return new RequestVoteResponse(currentTerm, false, cfg.selfId());
        } finally {
            lock.unlock();
        }
    }

    private void becomeLeaderLocked() {
        role = RaftRole.LEADER;
        leaderId = cfg.selfId();
        long now = System.nanoTime();
        for (PeerProgress p : progress.values()) {
            p.reset(lastIndex, now);
        }
        inc("leader_terms");
        log.info("LEADER term=" + currentTerm + " votos=" + votes + " last=" + lastIndex);
        // Un líder nuevo anexa un NO_OP de su término para poder confirmar lo anterior.
        try {
            appendLocalLocked(List.of(LogEntry.noOp(0, currentTerm, "noop-" + currentTerm + "-" + cfg.selfId())));
        } catch (StorageException e) {
            return;
        }
        advanceCommitLocked();
        replicateCond.signalAll();
        queuedCond.signalAll();
    }

    // Un término mayor obliga a volver a follower; el término nuevo se guarda antes de seguir.
    private void stepDownLocked(long newTerm, String newLeader) {
        if (newTerm > currentTerm && !persistHardStateLocked(newTerm, null)) {
            return;
        }
        becomeFollowerLocked(newLeader);
    }

    private void becomeFollowerLocked(String newLeader) {
        if (role == RaftRole.LEADER) {
            inc("step_downs");
            log.info("deja de ser LEADER en term=" + currentTerm);
            abandonWaitersLocked(newLeader);
        }
        role = RaftRole.FOLLOWER;
        leaderId = newLeader;
        resetElectionTimerLocked();
        replicateCond.signalAll();
    }

    // Las solicitudes en curso quedan sin decisión conocida: ACK_PENDING (el cliente puede reintentar con el mismo eid).
    private void abandonWaitersLocked(String newLeader) {
        for (Waiter w : waitersByIndex.values()) {
            w.future.complete(new ConsensusService.Pending(w.event.eventId(), w.hash));
        }
        waitersByIndex.clear();
        RaftConfig.Peer l = newLeader == null ? null : cfg.member(newLeader);
        for (Waiter w : queue) {
            w.future.complete(new ConsensusService.NotLeader(newLeader, l == null ? null : l.appAddr()));
        }
        queue.clear();
        waitersByEid.clear();
    }

    private boolean persistHardStateLocked(long term, String voted) {
        try {
            storage.raftState().persist(term, voted);
            currentTerm = term;
            votedFor = voted;
            return true;
        } catch (StorageException e) {
            enterFailedLocked("no se pudo guardar raft.meta: " + e.getMessage());
            return false;
        }
    }

    // ------------------------------------------------------------------ fallo crítico de almacenamiento

    // El nodo deja de votar, liderar y confirmar hasta que se reinicie con una recuperación segura.
    private void enterFailedLocked(String reason) {
        if (failure != null) {
            return;
        }
        failure = reason;
        log.error("NODO NO OPERATIVO: " + reason);
        if (role == RaftRole.LEADER) {
            abandonWaitersLocked(null);
        }
        for (Waiter w : queue) {
            w.future.complete(new ConsensusService.Rejected("INTERNAL", "almacenamiento no operativo"));
        }
        queue.clear();
        role = RaftRole.FOLLOWER;
        leaderId = null;
        replicateCond.signalAll();
        queuedCond.signalAll();
        commitCond.signalAll();
    }

    // ------------------------------------------------------------------ log local

    // Guardamos la entrada antes de confirmar la operación (append con force).
    private List<LogEntry> appendLocalLocked(List<LogEntry> entries) throws StorageException {
        try {
            List<LogEntry> stored = storage.append(entries);
            for (LogEntry e : stored) {
                pushTerm(e.epoch());
            }
            inc("entries_appended", stored.size());
            return stored;
        } catch (StorageException e) {
            enterFailedLocked("falló el WAL: " + e.getMessage());
            throw e;
        }
    }

    // ------------------------------------------------------------------ AppendEntries (seguidor)

    AppendEntriesResponse onAppendEntries(AppendEntries ae) {
        lock.lock();
        try {
            if (failure != null || !running) {
                return null;
            }
            inc("ae_received");
            if (!progress.containsKey(ae.leaderId()) || ae.term() < currentTerm) {
                inc("ae_rejected");
                return new AppendEntriesResponse(currentTerm, false, 0, 0, cfg.selfId());
            }
            if (ae.term() > currentTerm || role != RaftRole.FOLLOWER || !ae.leaderId().equals(leaderId)) {
                if (role == RaftRole.LEADER && ae.term() == currentTerm) {
                    log.error("dos líderes en el término " + currentTerm + ": " + ae.leaderId());
                    return new AppendEntriesResponse(currentTerm, false, 0, 0, cfg.selfId());
                }
                stepDownLocked(ae.term(), ae.leaderId());
                if (failure != null) {
                    return null;
                }
            }
            resetElectionTimerLocked();
            // Verificamos que el prefijo coincida con el del líder.
            if (ae.prevLogIndex() > lastIndex) {
                inc("ae_rejected");
                return new AppendEntriesResponse(currentTerm, false, 0, lastIndex + 1, cfg.selfId());
            }
            if (ae.prevLogIndex() > 0 && termAt(ae.prevLogIndex()) != ae.prevLogTerm()) {
                long conflictTerm = termAt(ae.prevLogIndex());
                long hint = ae.prevLogIndex();
                while (hint > 1 && termAt(hint - 1) == conflictTerm) {
                    hint--;
                }
                inc("ae_rejected");
                return new AppendEntriesResponse(currentTerm, false, 0, hint, cfg.selfId());
            }
            List<LogEntry> entries = ae.entries();
            int start = 0;
            for (; start < entries.size(); start++) {
                LogEntry e = entries.get(start);
                if (e.index() > lastIndex) {
                    break;
                }
                if (termAt(e.index()) != e.epoch()) {
                    // Nunca borramos algo confirmado: un líder legítimo no puede pedirlo.
                    if (e.index() <= storage.commitIndex()) {
                        log.error("AppendEntries intenta reemplazar la entrada confirmada " + e.index() + "; se rechaza");
                        inc("ae_rejected");
                        return new AppendEntriesResponse(currentTerm, false, 0, storage.commitIndex() + 1, cfg.selfId());
                    }
                    // Eliminamos solo el sufijo en conflicto, que no está confirmado.
                    try {
                        storage.truncateSuffix(e.index());
                    } catch (StorageException ex) {
                        enterFailedLocked("falló el truncamiento: " + ex.getMessage());
                        return null;
                    }
                    inc("entries_truncated", lastIndex - e.index() + 1);
                    lastIndex = e.index() - 1;
                    break;
                }
            }
            if (start < entries.size()) {
                try {
                    appendLocalLocked(entries.subList(start, entries.size()));
                } catch (StorageException ex) {
                    return null;
                }
            }
            long lastNew = ae.prevLogIndex() + entries.size();
            // Confirmamos solo hasta donde esta petición validó el prefijo.
            long newCommit = Math.min(ae.leaderCommit(), lastNew);
            if (newCommit > storage.commitIndex()) {
                if (!commitLocked(newCommit)) {
                    return null;
                }
            }
            return new AppendEntriesResponse(currentTerm, true, lastNew, 0, cfg.selfId());
        } finally {
            lock.unlock();
        }
    }

    private boolean commitLocked(long index) {
        try {
            storage.markCommitted(index);
            inc("commits");
            commitCond.signalAll();
            return true;
        } catch (StorageException e) {
            enterFailedLocked("no se pudo persistir commitIndex: " + e.getMessage());
            return false;
        }
    }

    // ------------------------------------------------------------------ replicación (líder)

    private void replicatorLoop(String peer) {
        while (running) {
            AppendEntries ae = null;
            long from = 0;
            long to = -1;
            lock.lock();
            try {
                PeerProgress p = progress.get(peer);
                long now = System.nanoTime();
                boolean leader = role == RaftRole.LEADER && failure == null;
                boolean due = now - p.nextHeartbeatNanos >= 0;
                boolean work = (p.nextIndex <= lastIndex || p.lastSentCommit < storage.commitIndex()) && !p.backoff;
                if (!leader || !(due || work)) {
                    long waitNs = leader ? Math.max(1_000_000L, p.nextHeartbeatNanos - now) : 100_000_000L;
                    replicateCond.awaitNanos(Math.min(waitNs, cfg.heartbeatMs() * 1_000_000L));
                    continue;
                }
                from = p.nextIndex;
                to = Math.min(lastIndex, from + MAX_ENTRIES_PER_RPC - 1);
                ae = new AppendEntries(currentTerm, cfg.selfId(), from - 1, termAt(from - 1), List.of(),
                        storage.commitIndex());
            } catch (InterruptedException e) {
                return;
            } finally {
                lock.unlock();
            }
            // Leemos las entradas fuera del lock y limitamos el lote al tamaño de una trama.
            if (to >= from) {
                try {
                    List<LogEntry> batch = storage.log().readRange(from, to);
                    int n = RaftRpcCodec.fitting(batch);
                    if (n == 0) {
                        log.error("la entrada " + from + " no cabe en una trama RPC");
                        sleep(cfg.heartbeatMs());
                        continue;
                    }
                    ae = new AppendEntries(ae.term(), ae.leaderId(), ae.prevLogIndex(), ae.prevLogTerm(),
                            batch.subList(0, n), ae.leaderCommit());
                } catch (StorageException e) {
                    lock.lock();
                    try {
                        // INVALID solo ocurre si el log cambió porque dejamos de ser líder; otro error es grave.
                        if (e.kind() != StorageException.Kind.INVALID) {
                            enterFailedLocked("no se pudo leer el WAL: " + e.getMessage());
                        }
                    } finally {
                        lock.unlock();
                    }
                    continue;
                }
            }
            // Replicamos las entradas pendientes (o un heartbeat vacío).
            AppendEntriesResponse resp = transport.appendEntries(peer, ae);
            lock.lock();
            try {
                PeerProgress p = progress.get(peer);
                long now = System.nanoTime();
                p.nextHeartbeatNanos = now + cfg.heartbeatMs() * 1_000_000L;
                // Si el peer no respondió, esperamos al próximo heartbeat antes de reintentar.
                p.backoff = resp == null;
                if (resp != null) {
                    p.lastSentCommit = Math.max(p.lastSentCommit, Math.min(ae.leaderCommit(), ae.prevLogIndex() + ae.entries().size()));
                }
                handleAppendResponse(peer, ae, resp);
            } finally {
                lock.unlock();
            }
        }
    }

    // Procesa la respuesta de un seguidor; las respuestas viejas o incoherentes no cambian nada.
    void handleAppendResponse(String peer, AppendEntries ae, AppendEntriesResponse resp) {
        lock.lock();
        try {
            if (resp == null || !peer.equals(resp.from()) || failure != null) {
                return;
            }
            if (resp.term() > currentTerm) {
                stepDownLocked(resp.term(), null);
                return;
            }
            if (role != RaftRole.LEADER || currentTerm != ae.term() || resp.term() != ae.term()) {
                return;
            }
            PeerProgress p = progress.get(peer);
            p.lastAckNanos = System.nanoTime();
            if (resp.success()) {
                long match = ae.prevLogIndex() + ae.entries().size();
                // Solo aceptamos un matchIndex que corresponde exactamente a lo enviado.
                if (resp.matchIndex() != match || match > lastIndex) {
                    return;
                }
                if (match > p.matchIndex) {
                    p.matchIndex = match;
                }
                p.nextIndex = Math.max(p.nextIndex, match + 1);
                advanceCommitLocked();
                if (p.nextIndex <= lastIndex) {
                    p.nextHeartbeatNanos = System.nanoTime();
                }
            } else {
                // Retrocedemos nextIndex ante un conflicto, sin bajar de matchIndex + 1.
                long hint = resp.conflictIndex() >= 1 ? resp.conflictIndex() : ae.prevLogIndex();
                p.nextIndex = Math.max(p.matchIndex + 1, Math.min(ae.prevLogIndex(), hint));
                p.nextHeartbeatNanos = System.nanoTime();
            }
            replicateCond.signalAll();
        } finally {
            lock.unlock();
        }
    }

    // Confirmamos la entrada cuando existe una mayoría y es del término actual (regla de Raft).
    private void advanceCommitLocked() {
        long commit = storage.commitIndex();
        Long n = RaftLogic.commitCandidate(lastIndex, commit, currentTerm, this::termAt, matchIndexes(), cfg.quorum());
        if (n == null) {
            return;
        }
        List<String> voters = new ArrayList<>();
        voters.add(cfg.selfId());
        for (PeerProgress p : progress.values()) {
            if (p.matchIndex >= n) {
                voters.add(p.peerId);
            }
        }
        voters.sort(null);
        if (commitLocked(n)) {
            lastDecision = new Decision(n, currentTerm, List.copyOf(voters));
            replicateCond.signalAll();
        }
    }

    private long[] matchIndexes() {
        long[] m = new long[progress.size() + 1];
        int i = 0;
        m[i++] = lastIndex;
        for (PeerProgress p : progress.values()) {
            m[i++] = p.matchIndex;
        }
        return m;
    }

    // ------------------------------------------------------------------ clientes

    // Recibe un evento: solo el líder lo anexa; espera la decisión como máximo waitMs.
    public ConsensusService.SubmitResult submit(SyntheticEvent event, String rid, long waitMs) {
        Waiter w;
        lock.lock();
        try {
            inc("submits");
            if (!running || failure != null) {
                return new ConsensusService.Rejected("INTERNAL", "nodo no operativo: almacenamiento con fallo o detenido");
            }
            if (role != RaftRole.LEADER) {
                RaftConfig.Peer l = leaderId == null ? null : cfg.member(leaderId);
                return new ConsensusService.NotLeader(leaderId, l == null ? null : l.appAddr());
            }
            Waiter same = waitersByEid.get(inFlightKey(event.eventId(), rid));
            if (same != null && same.hash.equals(event.sha256())) {
                // Mismo eid, mismo hash y mismo rid ya en curso: esperamos la misma decisión.
                // Con otro rid no se agrupa: la entrada va al log y la máquina de estado decide (DUPLICATE o RID_CONFLICT).
                w = same;
            } else {
                if (queue.size() + waitersByIndex.size() >= MAX_QUEUE) {
                    inc("busy");
                    return new ConsensusService.Busy(cfg.heartbeatMs());
                }
                w = new Waiter(event, rid);
                queue.add(w);
                waitersByEid.putIfAbsent(inFlightKey(event.eventId(), rid), w);
                queuedCond.signalAll();
            }
        } finally {
            lock.unlock();
        }
        try {
            ConsensusService.SubmitResult r = w.future.get(waitMs, TimeUnit.MILLISECONDS);
            countResult(r);
            return r;
        } catch (TimeoutException e) {
            countResult(null);
            return new ConsensusService.Pending(event.eventId(), w.hash);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ConsensusService.Pending(event.eventId(), w.hash);
        } catch (ExecutionException e) {
            return new ConsensusService.Rejected("INTERNAL", String.valueOf(e.getCause()));
        }
    }

    private void countResult(ConsensusService.SubmitResult r) {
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

    // Anexa por lotes las solicitudes en cola: un solo force para varias entradas.
    private void appenderLoop() {
        while (running) {
            lock.lock();
            try {
                if (queue.isEmpty() || role != RaftRole.LEADER || failure != null) {
                    queuedCond.await(100, TimeUnit.MILLISECONDS);
                    continue;
                }
                List<Waiter> batch = new ArrayList<>();
                List<LogEntry> entries = new ArrayList<>();
                while (!queue.isEmpty() && batch.size() < MAX_BATCH) {
                    Waiter w = queue.poll();
                    batch.add(w);
                    entries.add(LogEntry.event(0, currentTerm, w.event, w.rid, null));
                }
                List<LogEntry> stored;
                try {
                    stored = appendLocalLocked(entries);
                } catch (StorageException e) {
                    for (Waiter w : batch) {
                        w.future.complete(new ConsensusService.Rejected("INTERNAL", "no se pudo guardar en el WAL"));
                    }
                    continue;
                }
                for (int i = 0; i < batch.size(); i++) {
                    batch.get(i).index = stored.get(i).index();
                    waitersByIndex.put(stored.get(i).index(), batch.get(i));
                }
                advanceCommitLocked();
                replicateCond.signalAll();
            } catch (InterruptedException e) {
                return;
            } finally {
                lock.unlock();
            }
        }
    }

    // Aplicamos las operaciones en orden; un único hilo aplica el log confirmado.
    private void applierLoop() {
        while (running) {
            lock.lock();
            try {
                if (failure != null || storage.commitIndex() <= sm.lastApplied()) {
                    commitCond.await(100, TimeUnit.MILLISECONDS);
                    continue;
                }
            } catch (InterruptedException e) {
                return;
            } finally {
                lock.unlock();
            }
            List<ApplyResult> results;
            try {
                results = sm.applyCommitted(storage);
            } catch (StorageException e) {
                lock.lock();
                try {
                    enterFailedLocked("no se pudo aplicar: " + e.getMessage());
                } finally {
                    lock.unlock();
                }
                continue;
            }
            lock.lock();
            try {
                for (ApplyResult r : results) {
                    Waiter w = waitersByIndex.remove(r.logIndex());
                    if (w != null) {
                        completeLocked(w, r);
                    }
                }
            } finally {
                lock.unlock();
            }
        }
    }

    private static String inFlightKey(String eid, String rid) {
        return eid + "\n" + rid;
    }

    // Respondemos al cliente según el resultado real de la aplicación, no solo por estar en el log.
    private void completeLocked(Waiter w, ApplyResult r) {
        waitersByEid.remove(inFlightKey(w.event.eventId(), w.rid), w);
        String eid = w.event.eventId();
        if (!r.opId().equals(eid)) {
            w.future.complete(new ConsensusService.Pending(eid, w.hash));
            return;
        }
        switch (r.outcome()) {
            case APPLIED -> w.future.complete(committed(w, r.logIndex()));
            case DUPLICATE -> {
                CommittedEvent original = sm.byEid(eid);
                w.future.complete(committed(w, original == null ? r.logIndex() : original.logIndex()));
            }
            case EID_CONFLICT -> w.future.complete(new ConsensusService.Rejected("INVALID_FIELD",
                    "el eid ya está confirmado con otro contenido; se conserva el original"));
            case RID_CONFLICT -> w.future.complete(new ConsensusService.Rejected("INVALID_FIELD",
                    "el rid ya se usó para otro evento confirmado"));
            default -> w.future.complete(new ConsensusService.Rejected("INTERNAL", "entrada no aplicable: " + r.detail()));
        }
    }

    private ConsensusService.SubmitResult committed(Waiter w, long index) {
        Decision d = lastDecision;
        if (d == null || d.index() < index) {
            return new ConsensusService.Pending(w.event.eventId(), w.hash);
        }
        ConsensusService.CommitProof proof = new ConsensusService.CommitProof("raft", index, d.term(), d.voters(),
                cfg.quorum(), cfg.members().size());
        return new ConsensusService.Committed(w.event.eventId(), w.hash, proof);
    }

    // ------------------------------------------------------------------ RPC entrantes

    // Atiende un RPC de otro nodo. Lo llama el servidor TCP desde sus hilos.
    public String handleRpc(String body) {
        RaftRpcCodec.Parsed p;
        try {
            p = RaftRpcCodec.parse(body);
            switch (p.type()) {
                case "RV" -> {
                    RequestVote rv = RaftRpcCodec.requestVote(p);
                    if (transport.isBlocked(rv.candidateId())) {
                        return RaftRpcCodec.error("bloqueado");
                    }
                    RequestVoteResponse r = onRequestVote(rv);
                    return r == null ? RaftRpcCodec.error("no-operativo") : RaftRpcCodec.encode(r);
                }
                case "AE" -> {
                    AppendEntries ae = RaftRpcCodec.appendEntries(p);
                    if (transport.isBlocked(ae.leaderId())) {
                        return RaftRpcCodec.error("bloqueado");
                    }
                    AppendEntriesResponse r = onAppendEntries(ae);
                    return r == null ? RaftRpcCodec.error("no-operativo") : RaftRpcCodec.encode(r);
                }
                case "LAB" -> {
                    if (!labFaults) {
                        return RaftRpcCodec.error("laboratorio-desactivado");
                    }
                    block(RaftRpcCodec.labBlock(p));
                    return RaftRpcCodec.ok();
                }
                default -> {
                    return RaftRpcCodec.error("tipo-inesperado");
                }
            }
        } catch (IllegalArgumentException e) {
            return RaftRpcCodec.error("mensaje-invalido");
        }
    }

    // Inyección de fallos del laboratorio: dejamos de hablar con estos peers (simula una partición).
    void block(Set<String> peers) {
        transport.block(peers);
        log.warn("LAB bloqueo de red con " + (peers.isEmpty() ? "nadie" : peers));
    }

    // Solo pruebas: fuerza el vencimiento del temporizador de elección.
    void forceElectionTimeout() {
        lock.lock();
        try {
            electionDeadline = System.nanoTime();
        } finally {
            lock.unlock();
        }
    }

    // ------------------------------------------------------------------ consultas

    public RaftStatus status() {
        lock.lock();
        try {
            EventStateMachine.Stats st = sm.stats();
            return new RaftStatus(cfg.selfId(), role, currentTerm, leaderId, votedFor, lastIndex, lastTerm(),
                    storage.commitIndex(), st.lastApplied(), failure, st.stateHash(), st.events());
        } finally {
            lock.unlock();
        }
    }

    public Map<String, Long> metrics() {
        lock.lock();
        try {
            Map<String, Long> m = new LinkedHashMap<>(counters);
            m.put("rpc_sent", transport.sent.get());
            m.put("rpc_failed", transport.failed.get());
            return m;
        } finally {
            lock.unlock();
        }
    }

    // Último índice confirmado que se usó como decisión del líder (para pruebas).
    Decision lastDecision() {
        lock.lock();
        try {
            return lastDecision;
        } finally {
            lock.unlock();
        }
    }

    long matchIndexOf(String peer) {
        lock.lock();
        try {
            return progress.get(peer).matchIndex;
        } finally {
            lock.unlock();
        }
    }

    long nextIndexOf(String peer) {
        lock.lock();
        try {
            return progress.get(peer).nextIndex;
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

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // Cierre ordenado: detenemos hilos, servidor RPC y almacenamiento.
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
            replicateCond.signalAll();
            queuedCond.signalAll();
            commitCond.signalAll();
        } finally {
            lock.unlock();
        }
        transport.close();
        if (voteExec != null) {
            voteExec.shutdownNow();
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
        closeStorage();
    }

    private void closeStorage() {
        try {
            storage.close();
        } catch (StorageException e) {
            log.warn("cierre del almacenamiento: " + e.getMessage());
        }
    }
}
