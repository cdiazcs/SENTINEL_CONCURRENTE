package pbft

import (
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"sentinel-concurrent/nodes/go/protocol"
	"sentinel-concurrent/nodes/go/transport"
)

type key struct{ v, n int64 }

// CommitRec es un lote confirmado con su certificado de 2f+1 COMMIT.
type CommitRec struct {
	View   int64
	Digest string
	Cert   Cert
	Body   string
}

type prepCert struct {
	View   int64
	Digest string
	Cert   Cert
}

type pendingReq struct {
	req   Request
	since time.Time
}

// Counters son métricas propias de PBFT.
type Counters struct {
	PrePrepareSent, PrepareSent, CommitSent, CheckpointSent, ViewChangeSent, NewViewSent atomic.Int64
	BadSignature, Rejected, Equivocations, ViewChanges, StableCheckpoints, Executed      atomic.Int64
	RequestsExecuted, Fetched, RPCSent, RPCFailed, BytesSent, Dropped, ForwardedReqs     atomic.Int64
}

// Node es una réplica PBFT.
type Node struct {
	cfg *Config
	kr  *Keyring
	wal *WAL
	sm  *StateMachine
	C   Counters

	mu          sync.Mutex
	view        int64
	normal      bool
	vcStart     time.Time
	vcAttempts  int
	h           int64
	hDigest     string
	hCert       Cert
	nextSeq     int64
	lastExec    int64
	maxSeen     int64
	lastProg    time.Time
	needFetch   bool
	pp          map[key]*Msg
	prepares    map[key]map[string]*Msg
	commits     map[key]map[string]*Msg
	sentCommit  map[key]bool
	prepared    map[int64]prepCert
	committed   map[int64]*CommitRec
	batches     map[string]string
	ckpts       map[int64]map[string]Cert
	ownCkpt     map[int64]string
	vcs         map[int64]map[string]*Msg
	vcInfo      map[int64]map[string]*VCInfo
	nvSent      map[int64]bool
	nvMsg       map[int64]*Msg
	lastRetx    time.Time
	expectO     map[int64]string
	futurePP    []*Msg
	queue       []Request
	queued      map[string]bool
	inflight    map[string]bool
	pending     map[string]*pendingReq
	timerStart  time.Time
	waiters     map[string][]chan Result
	failure     string
	blocked     map[string]bool
	byz         string
	crashPoint  string
	peers       map[string]*peer
	wake        chan struct{}
	stop        chan struct{}
	stopOnce    sync.Once
	wg          sync.WaitGroup
	viewReports map[string]int64
}

type peer struct {
	id   string
	ch   chan string
	cli  *transport.Client
	down time.Time
}

// Open recupera la réplica desde su WAL.
func Open(cfg *Config, kr *Keyring) (*Node, error) {
	wal, recs, err := OpenWAL(cfg.DataDir, cfg.Cluster, cfg.Self)
	if err != nil {
		return nil, err
	}
	n := &Node{cfg: cfg, kr: kr, wal: wal, sm: NewStateMachine(), normal: true, nextSeq: 1,
		pp: map[key]*Msg{}, prepares: map[key]map[string]*Msg{}, commits: map[key]map[string]*Msg{},
		sentCommit: map[key]bool{}, prepared: map[int64]prepCert{}, committed: map[int64]*CommitRec{},
		batches: map[string]string{}, ckpts: map[int64]map[string]Cert{}, ownCkpt: map[int64]string{},
		vcs: map[int64]map[string]*Msg{}, vcInfo: map[int64]map[string]*VCInfo{}, nvSent: map[int64]bool{}, nvMsg: map[int64]*Msg{},
		expectO: map[int64]string{}, queued: map[string]bool{}, inflight: map[string]bool{}, pending: map[string]*pendingReq{},
		waiters: map[string][]chan Result{}, blocked: map[string]bool{}, peers: map[string]*peer{},
		wake: make(chan struct{}, 1), stop: make(chan struct{}), lastProg: time.Now(), viewReports: map[string]int64{},
		byz: cfg.ByzantineMod}
	if err := n.replay(recs); err != nil {
		wal.Close()
		return nil, err
	}
	n.mu.Lock()
	n.executeReady()
	n.gc()
	err = n.compact()
	n.mu.Unlock()
	if err != nil {
		wal.Close()
		return nil, err
	}
	return n, nil
}

// replay reconstruye el estado; los registros ya se verificaron antes de guardarse.
func (n *Node) replay(recs []string) error {
	for _, r := range recs {
		head, rest, _ := strings.Cut(r, "\n")
		f := strings.Split(head, " ")
		switch f[0] {
		case "VIEW":
			v, _ := strconv.ParseInt(f[1], 10, 64)
			if v >= n.view {
				n.view, n.normal = v, false
			}
		case "NV":
			m, err := DecodeMsg(rest)
			if err != nil {
				return fmt.Errorf("%w: NEW_VIEW guardado inválido", ErrCorrupted)
			}
			nv, err := ParseNV(m.Body)
			if err != nil {
				return fmt.Errorf("%w: NEW_VIEW guardado inválido", ErrCorrupted)
			}
			if m.View >= n.view {
				n.view, n.normal, n.expectO = m.View, true, nv.Plan.O
				n.nvMsg[m.View] = m
				n.nvSent[m.View] = m.Sender == n.cfg.Self
				if nv.Plan.MaxS+1 > n.nextSeq {
					n.nextSeq = nv.Plan.MaxS + 1
				}
			}
		case "NORMAL":
			v, _ := strconv.ParseInt(f[1], 10, 64)
			if v >= n.view {
				n.view, n.normal, n.expectO = v, true, map[int64]string{}
				n.nvSent[v] = len(f) > 2 && f[2] == "true"
				if rest != "" {
					for _, l := range strings.Split(rest, "\n") {
						a, b, _ := strings.Cut(l, " ")
						s, _ := strconv.ParseInt(a, 10, 64)
						n.expectO[s] = b
					}
				}
			}
		case "VC":
			m, err := DecodeMsg(rest)
			if err != nil {
				return fmt.Errorf("%w: VIEW_CHANGE guardado inválido", ErrCorrupted)
			}
			n.putVC(m, nil)
		case "PP":
			m, err := DecodeMsg(rest)
			if err != nil {
				return fmt.Errorf("%w: PRE_PREPARE guardado inválido", ErrCorrupted)
			}
			k := key{m.View, m.Seq}
			n.pp[k] = m
			n.batches[m.Digest] = m.Body
			if m.Sender == n.cfg.Self && m.Seq+1 > n.nextSeq {
				n.nextSeq = m.Seq + 1
			} else if m.Sender != n.cfg.Self {
				n.addVote(n.prepares, k, n.signed(TPrepare, m.View, m.Seq, m.Digest, ""))
			}
		case "PR":
			if len(f) != 5 {
				return fmt.Errorf("%w: PR inválido", ErrCorrupted)
			}
			seq, _ := strconv.ParseInt(f[1], 10, 64)
			view, _ := strconv.ParseInt(f[2], 10, 64)
			cert, err := DecodeCert(f[4])
			if err != nil {
				return fmt.Errorf("%w: PR inválido", ErrCorrupted)
			}
			if cur, ok := n.prepared[seq]; !ok || view >= cur.View {
				n.prepared[seq] = prepCert{View: view, Digest: f[3], Cert: cert}
			}
			k := key{view, seq}
			n.sentCommit[k] = true
			n.addVote(n.commits, k, n.signed(TCommit, view, seq, f[3], ""))
		case "CM":
			if len(f) != 5 {
				return fmt.Errorf("%w: CM inválido", ErrCorrupted)
			}
			seq, _ := strconv.ParseInt(f[1], 10, 64)
			view, _ := strconv.ParseInt(f[2], 10, 64)
			cert, err := DecodeCert(f[4])
			if err != nil || Digest(rest) != f[3] {
				return fmt.Errorf("%w: CM inválido", ErrCorrupted)
			}
			n.committed[seq] = &CommitRec{View: view, Digest: f[3], Cert: cert, Body: rest}
			n.batches[f[3]] = rest
		case "CP":
			seq, _ := strconv.ParseInt(f[1], 10, 64)
			cert, err := DecodeCert(f[3])
			if err != nil {
				return fmt.Errorf("%w: CP inválido", ErrCorrupted)
			}
			if seq > n.h {
				n.h, n.hDigest, n.hCert = seq, f[2], cert
			}
		default:
			return fmt.Errorf("%w: registro desconocido %q", ErrCorrupted, f[0])
		}
	}
	if n.nextSeq <= n.h {
		n.nextSeq = n.h + 1
	}
	return nil
}

// compact reescribe el WAL con lo necesario: lotes confirmados, último checkpoint, vista y votos vivos.
func (n *Node) compact() error {
	var recs []string
	seqs := make([]int64, 0, len(n.committed))
	for s := range n.committed {
		seqs = append(seqs, s)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	for _, s := range seqs {
		recs = append(recs, cmRecord(s, n.committed[s]))
	}
	if n.h > 0 {
		recs = append(recs, "CP "+strconv.FormatInt(n.h, 10)+" "+n.hDigest+" "+n.hCert.Encode())
	}
	if v := n.vcs[n.view]; v != nil && v[n.cfg.Self] != nil {
		recs = append(recs, "VC\n"+v[n.cfg.Self].Encode())
	}
	recs = append(recs, "VIEW "+strconv.FormatInt(n.view, 10))
	if n.normal {
		if nv := n.nvMsg[n.view]; nv != nil {
			recs = append(recs, "NV\n"+nv.Encode())
		} else {
			recs = append(recs, normalRecord(n.view, n.expectO, n.nvSent[n.view]))
		}
	}
	keys := make([]key, 0, len(n.pp))
	for k := range n.pp {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].v != keys[j].v {
			return keys[i].v < keys[j].v
		}
		return keys[i].n < keys[j].n
	})
	for _, k := range keys {
		recs = append(recs, "PP\n"+n.pp[k].Encode())
	}
	pseqs := make([]int64, 0, len(n.prepared))
	for s := range n.prepared {
		pseqs = append(pseqs, s)
	}
	sort.Slice(pseqs, func(i, j int) bool { return pseqs[i] < pseqs[j] })
	for _, s := range pseqs {
		p := n.prepared[s]
		recs = append(recs, prRecord(s, p))
	}
	return n.wal.Rewrite(recs)
}

// normalRecord conserva la vista normal y el plan O vigente.
func normalRecord(v int64, o map[int64]string, sent bool) string {
	s := "NORMAL " + strconv.FormatInt(v, 10) + " " + strconv.FormatBool(sent)
	seqs := make([]int64, 0, len(o))
	for k := range o {
		seqs = append(seqs, k)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	for _, k := range seqs {
		s += "\n" + strconv.FormatInt(k, 10) + " " + o[k]
	}
	return s
}

func cmRecord(seq int64, c *CommitRec) string {
	return "CM " + strconv.FormatInt(seq, 10) + " " + strconv.FormatInt(c.View, 10) + " " + c.Digest + " " +
		c.Cert.Encode() + "\n" + c.Body
}

func prRecord(seq int64, p prepCert) string {
	return "PR " + strconv.FormatInt(seq, 10) + " " + strconv.FormatInt(p.View, 10) + " " + p.Digest + " " + p.Cert.Encode()
}

// Start lanza los hilos de envío, el proponente, los temporizadores y la sincronización.
func (n *Node) Start() {
	for _, id := range n.cfg.Others() {
		cli := transport.NewClient(n.cfg.RPCAddr(id))
		cli.ConnectTimeout = minDur(n.cfg.ConnectTO, 500*time.Millisecond)
		cli.ReadTimeout = minDur(n.cfg.ReadTO, 3*time.Second)
		cli.Attempts, cli.Backoff = 2, 10*time.Millisecond
		p := &peer{id: id, ch: make(chan string, n.cfg.SendQueue), cli: cli}
		n.peers[id] = p
		n.wg.Add(1)
		go n.sender(p)
	}
	n.wg.Add(3)
	go n.proposer()
	go n.ticker()
	go n.syncer()
	n.mu.Lock()
	// Si arrancamos en medio de un cambio de vista, reenviamos nuestro VIEW_CHANGE.
	if !n.normal {
		n.vcStart = time.Now()
		if m := n.vcs[n.view][n.cfg.Self]; m != nil {
			n.broadcast(m.Encode())
		} else {
			n.startViewChange(n.view)
		}
	}
	n.mu.Unlock()
}

// Close detiene los hilos y cierra el WAL.
func (n *Node) Close() {
	n.stopOnce.Do(func() {
		close(n.stop)
		for _, p := range n.peers {
			p.cli.Close()
		}
		n.wg.Wait()
		n.wal.Close()
	})
}

func minDur(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func (n *Node) sender(p *peer) {
	defer n.wg.Done()
	ok := func(r string) error {
		if r != "OK" {
			return errors.New(r)
		}
		return nil
	}
	for {
		select {
		case <-n.stop:
			return
		case line := <-p.ch:
			// Tras un fallo descartamos durante un instante para no bloquear la cola.
			if time.Now().Before(p.down) {
				n.C.RPCFailed.Add(1)
				continue
			}
			if _, err := p.cli.ExchangeIdempotent(line, ok); err != nil {
				n.C.RPCFailed.Add(1)
				var te *transport.TransportError
				if errors.As(err, &te) && te.Kind != transport.KindUnexpectedResponse {
					p.down = time.Now().Add(200 * time.Millisecond)
				}
				continue
			}
			n.C.RPCSent.Add(1)
			n.C.BytesSent.Add(int64(len(line)))
		}
	}
}

// broadcast encola un mensaje para todas las demás réplicas (nunca bloquea con el candado tomado).
func (n *Node) broadcast(line string) {
	for _, id := range n.cfg.Others() {
		n.sendTo(id, line)
	}
}

func (n *Node) sendTo(id, line string) {
	p := n.peers[id]
	if p == nil || n.blocked[id] {
		return
	}
	select {
	case p.ch <- line:
	default:
		n.C.Dropped.Add(1)
	}
}

// signed crea y firma un mensaje propio; en el modo bizantino bad-sig la firma se corrompe.
func (n *Node) signed(typ string, view, seq int64, digest, body string) *Msg {
	if body != "" {
		digest = Digest(body)
	}
	m := &Msg{Type: typ, Cluster: n.cfg.Cluster, View: view, Seq: seq, Digest: digest, Sender: n.cfg.Self, Body: body}
	m.Sig = n.kr.Sign(m.SignedBytes())
	if n.byz == "bad-sig" {
		m.Sig[0] ^= 0xFF
	}
	return m
}

func (n *Node) addVote(votes map[key]map[string]*Msg, k key, m *Msg) {
	if votes[k] == nil {
		votes[k] = map[string]*Msg{}
	}
	if _, ok := votes[k][m.Sender]; !ok {
		votes[k][m.Sender] = m
	}
}

func (n *Node) persist(recs ...string) bool {
	if n.failure != "" {
		return false
	}
	if err := n.wal.Append(recs...); err != nil {
		// Sin disco no votamos más: la réplica queda fuera de servicio.
		n.failure = "WAL: " + err.Error()
		return false
	}
	return true
}

func (n *Node) crash(point, detail string) {
	if n.crashPoint == point {
		fmt.Println("LAB-CRASH point=" + point + " " + detail)
		os.Stdout.Sync()
		os.Exit(137)
	}
}

func (n *Node) inWindow(seq int64) bool { return seq > n.h && seq <= n.h+n.cfg.Window }

// ---------------------------------------------------------------- mensajes entrantes

// HandleRPC atiende el puerto interno.
func (n *Node) HandleRPC(body string) string {
	switch {
	case strings.HasPrefix(body, "PBFT/1 "):
		return n.onWire(body)
	case strings.HasPrefix(body, "FETCH "):
		return n.serveFetch(body)
	case strings.HasPrefix(body, "GETVC "):
		return n.serveVC(body)
	case strings.HasPrefix(body, "BATCH "):
		return n.serveBatch(body)
	case strings.HasPrefix(body, "LAB "):
		return n.lab(body)
	}
	return "ERR comando desconocido"
}

func (n *Node) onWire(body string) string {
	m, err := DecodeMsg(body)
	if err != nil {
		n.C.Rejected.Add(1)
		return "ERR " + err.Error()
	}
	if m.Cluster != n.cfg.Cluster || !n.cfg.IsMember(m.Sender) || m.Sender == n.cfg.Self {
		n.C.Rejected.Add(1)
		return "ERR emisor no autorizado"
	}
	n.mu.Lock()
	blocked := n.blocked[m.Sender]
	n.mu.Unlock()
	if blocked {
		return "ERR bloqueado"
	}
	// Verificamos las firmas de las réplicas antes de tomar el candado.
	if !n.kr.Verify(m.Sender, m.SignedBytes(), m.Sig) {
		n.C.BadSignature.Add(1)
		return "ERR firma inválida"
	}
	switch m.Type {
	case TViewChange:
		info, err := ParseVC(n.cfg, n.kr, m)
		if err != nil {
			n.C.Rejected.Add(1)
			return "ERR " + err.Error()
		}
		n.mu.Lock()
		n.onViewChange(m, info)
		n.mu.Unlock()
		return "OK"
	case TNewView:
		return n.onNewView(m)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if m.Seq > n.maxSeen && m.Type != TRequest {
		n.maxSeen = m.Seq
	}
	switch m.Type {
	case TRequest:
		n.onForwarded(m)
	case TPrePrepare:
		n.onPrePrepare(m)
	case TPrepare:
		n.onPrepare(m)
	case TCommit:
		n.onCommit(m)
	case TCheckpoint:
		n.onCheckpoint(m)
	}
	return "OK"
}

func (n *Node) onForwarded(m *Msg) {
	reqs, err := DecodeBatch(m.Body)
	if err != nil || len(reqs) != 1 {
		n.C.Rejected.Add(1)
		return
	}
	r := reqs[0]
	k := r.Key()
	if c, _ := n.sm.Lookup(r.Event.EID, r.RID); c != nil && c.Hash == r.Event.SHA256() {
		return
	}
	// Una solicitud conocida arranca el temporizador aunque no tengamos cliente esperando.
	if n.pending[k] == nil && len(n.pending) < n.cfg.MaxPending {
		n.pending[k] = &pendingReq{req: r, since: time.Now()}
		if len(n.pending) == 1 {
			n.timerStart = time.Now()
		}
	}
	if n.normal && n.cfg.Primary(n.view) == n.cfg.Self {
		n.enqueue(r)
	}
}

func (n *Node) onPrePrepare(m *Msg) {
	if m.Sender != n.cfg.Primary(m.View) || m.Body == "" {
		n.C.Rejected.Add(1)
		return
	}
	if m.View > n.view || (m.View == n.view && !n.normal) {
		// Llega antes del NEW_VIEW: lo guardamos para procesarlo después.
		if len(n.futurePP) < 4096 {
			n.futurePP = append(n.futurePP, m)
		}
		return
	}
	if m.View < n.view || !n.inWindow(m.Seq) {
		n.C.Rejected.Add(1)
		return
	}
	if _, err := DecodeBatch(m.Body); err != nil {
		n.C.Rejected.Add(1)
		return
	}
	if d, ok := n.expectO[m.Seq]; ok && d != m.Digest {
		n.C.Equivocations.Add(1)
		return
	}
	k := key{m.View, m.Seq}
	if old := n.pp[k]; old != nil {
		if old.Digest != m.Digest {
			// Dos PRE_PREPARE distintos para la misma vista y secuencia: el primario es bizantino.
			n.C.Equivocations.Add(1)
		}
		return
	}
	if c := n.committed[m.Seq]; c != nil && c.Digest != m.Digest {
		n.C.Equivocations.Add(1)
		return
	}
	// Guardamos el PRE_PREPARE antes de enviar nuestro PREPARE.
	if !n.persist("PP\n" + m.Encode()) {
		return
	}
	n.pp[k] = m
	n.batches[m.Digest] = m.Body
	n.crash("after-pre-prepare", "seq="+strconv.FormatInt(m.Seq, 10))
	digest := m.Digest
	if n.byz == "wrong-digest" {
		digest = Digest("wrong " + digest)
	}
	p := n.signed(TPrepare, m.View, m.Seq, digest, "")
	n.addVote(n.prepares, k, p)
	n.broadcast(p.Encode())
	n.C.PrepareSent.Add(1)
	n.checkPrepared(k)
}

func (n *Node) onPrepare(m *Msg) {
	if m.Sender == n.cfg.Primary(m.View) || m.View < n.view || m.Seq <= n.h || m.Seq > n.h+2*n.cfg.Window {
		n.C.Rejected.Add(1)
		return
	}
	k := key{m.View, m.Seq}
	n.addVote(n.prepares, k, m)
	if m.View == n.view && n.normal {
		n.checkPrepared(k)
	}
}

func (n *Node) onCommit(m *Msg) {
	if m.View < n.view || m.Seq <= n.h || m.Seq > n.h+2*n.cfg.Window {
		return
	}
	k := key{m.View, m.Seq}
	n.addVote(n.commits, k, m)
	if m.View == n.view && n.normal {
		n.checkCommitted(k)
	}
}

// checkPrepared: PRE_PREPARE más 2f PREPARE coincidentes de respaldos distintos.
func (n *Node) checkPrepared(k key) {
	pp := n.pp[k]
	if pp == nil || n.sentCommit[k] || n.failure != "" {
		return
	}
	cert := Cert{pp.Sender: pp.Sig}
	for id, m := range n.prepares[k] {
		if m.Digest == pp.Digest && id != pp.Sender {
			cert[id] = m.Sig
		}
	}
	if len(cert)-1 < 2*n.cfg.F {
		return
	}
	pc := prepCert{View: k.v, Digest: pp.Digest, Cert: cert}
	// Guardamos el certificado preparado antes de enviar COMMIT.
	if !n.persist(prRecord(k.n, pc)) {
		return
	}
	if cur, ok := n.prepared[k.n]; !ok || k.v >= cur.View {
		n.prepared[k.n] = pc
	}
	n.sentCommit[k] = true
	n.crash("after-prepare", "seq="+strconv.FormatInt(k.n, 10))
	digest := pp.Digest
	if n.byz == "wrong-digest" {
		digest = Digest("wrong " + digest)
	}
	c := n.signed(TCommit, k.v, k.n, digest, "")
	n.addVote(n.commits, k, c)
	n.broadcast(c.Encode())
	n.C.CommitSent.Add(1)
	n.checkCommitted(k)
}

// checkCommitted: preparado y 2f+1 COMMIT coincidentes (incluido el propio).
func (n *Node) checkCommitted(k key) {
	pp := n.pp[k]
	if pp == nil || !n.sentCommit[k] || n.committed[k.n] != nil {
		return
	}
	cert := Cert{}
	for id, m := range n.commits[k] {
		if m.Digest == pp.Digest {
			cert[id] = m.Sig
		}
	}
	if len(cert) < n.cfg.Quorum() {
		return
	}
	rec := &CommitRec{View: k.v, Digest: pp.Digest, Cert: cert, Body: pp.Body}
	if !n.persist(cmRecord(k.n, rec)) {
		return
	}
	n.committed[k.n] = rec
	n.crash("after-commit", "seq="+strconv.FormatInt(k.n, 10))
	n.executeReady()
}

// executeReady aplica en orden de secuencia todos los lotes confirmados contiguos.
func (n *Node) executeReady() {
	for {
		rec := n.committed[n.lastExec+1]
		if rec == nil {
			return
		}
		reqs, err := DecodeBatch(rec.Body)
		if err != nil {
			n.failure = "lote confirmado inválido"
			return
		}
		seq := n.lastExec + 1
		results := n.sm.ApplyBatch(seq, reqs)
		n.lastExec = seq
		n.lastProg = time.Now()
		n.C.Executed.Add(1)
		n.C.RequestsExecuted.Add(int64(len(reqs)))
		for i, r := range reqs {
			k := r.Key()
			delete(n.pending, k)
			delete(n.inflight, k)
			for _, ch := range n.waiters[k] {
				ch <- results[i]
			}
			delete(n.waiters, k)
		}
		// El temporizador mide progreso: se reinicia si quedan solicitudes esperando.
		if len(n.pending) > 0 {
			n.timerStart = time.Now()
		}
		if seq%n.cfg.Checkpoint == 0 {
			n.makeCheckpoint(seq)
		}
	}
}

func (n *Node) makeCheckpoint(seq int64) {
	d := n.sm.Stats().StateHash
	n.ownCkpt[seq] = d
	m := n.signed(TCheckpoint, 0, seq, d, "")
	if n.ckpts[seq] == nil {
		n.ckpts[seq] = map[string]Cert{}
	}
	if n.ckpts[seq][d] == nil {
		n.ckpts[seq][d] = Cert{}
	}
	n.ckpts[seq][d][n.cfg.Self] = m.Sig
	n.broadcast(m.Encode())
	n.C.CheckpointSent.Add(1)
	n.checkStable(seq)
}

func (n *Node) onCheckpoint(m *Msg) {
	if m.View != 0 || m.Seq <= n.h || m.Seq%n.cfg.Checkpoint != 0 {
		return
	}
	if n.ckpts[m.Seq] == nil {
		n.ckpts[m.Seq] = map[string]Cert{}
	}
	if n.ckpts[m.Seq][m.Digest] == nil {
		n.ckpts[m.Seq][m.Digest] = Cert{}
	}
	n.ckpts[m.Seq][m.Digest][m.Sender] = m.Sig
	n.checkStable(m.Seq)
}

// checkStable: 2f+1 CHECKPOINT iguales vuelven estable el checkpoint y permiten limpiar.
func (n *Node) checkStable(seq int64) {
	if seq <= n.h {
		return
	}
	for d, cert := range n.ckpts[seq] {
		if len(cert) < n.cfg.Quorum() {
			continue
		}
		if seq > n.lastExec {
			// La mayoría ya pasó este punto: nos falta estado.
			n.needFetch = true
			return
		}
		if n.ownCkpt[seq] != d {
			n.failure = "el estado local diverge del checkpoint estable " + strconv.FormatInt(seq, 10)
			return
		}
		c := Cert{}
		for id, s := range cert {
			c[id] = s
		}
		if !n.persist("CP " + strconv.FormatInt(seq, 10) + " " + d + " " + c.Encode()) {
			return
		}
		n.h, n.hDigest, n.hCert = seq, d, c
		n.C.StableCheckpoints.Add(1)
		n.gc()
		return
	}
}

// gc descarta votos y checkpoints que ya no se necesitan; los lotes confirmados se conservan.
func (n *Node) gc() {
	for k := range n.pp {
		if k.n <= n.h {
			delete(n.pp, k)
		}
	}
	for k := range n.prepares {
		if k.n <= n.h || k.v < n.view-1 {
			delete(n.prepares, k)
		}
	}
	for k := range n.commits {
		if k.n <= n.h || k.v < n.view-1 {
			delete(n.commits, k)
		}
	}
	for k := range n.sentCommit {
		if k.n <= n.h {
			delete(n.sentCommit, k)
		}
	}
	for s := range n.prepared {
		if s <= n.h {
			delete(n.prepared, s)
		}
	}
	for s := range n.ckpts {
		if s < n.h {
			delete(n.ckpts, s)
		}
	}
	for s := range n.ownCkpt {
		if s < n.h {
			delete(n.ownCkpt, s)
		}
	}
	for v := range n.vcs {
		if v < n.view {
			delete(n.vcs, v)
			delete(n.vcInfo, v)
		}
	}
}

// ---------------------------------------------------------------- primario

func (n *Node) enqueue(r Request) {
	k := r.Key()
	// No proponemos dos veces una solicitud en curso o ya ejecutada.
	if n.queued[k] || n.inflight[k] || len(n.queue) >= n.cfg.MaxPending {
		return
	}
	if c, _ := n.sm.Lookup(r.Event.EID, r.RID); c != nil && c.Hash == r.Event.SHA256() {
		return
	}
	n.queued[k] = true
	n.queue = append(n.queue, r)
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

func (n *Node) proposer() {
	defer n.wg.Done()
	t := time.NewTicker(5 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-n.wake:
		case <-t.C:
		}
		n.mu.Lock()
		for n.proposeOne() {
		}
		n.mu.Unlock()
	}
}

// proposeOne arma un lote y envía PRE_PREPARE si somos el primario y hay ventana.
func (n *Node) proposeOne() bool {
	if !n.normal || n.cfg.Primary(n.view) != n.cfg.Self || len(n.queue) == 0 || n.failure != "" {
		return false
	}
	if n.nextSeq > n.h+n.cfg.Window {
		return false
	}
	var batch []Request
	size := 0
	for len(n.queue) > 0 && len(batch) < n.cfg.BatchMax {
		r := n.queue[0]
		l := len(r.RID) + 1 + len(r.Event.Canonical()) + 1
		if len(batch) > 0 && size+l > n.cfg.BatchBytes {
			break
		}
		n.queue = n.queue[1:]
		delete(n.queued, r.Key())
		n.inflight[r.Key()] = true
		batch = append(batch, r)
		size += l
	}
	if n.byz == "silent" {
		// Primario bizantino que descarta las solicitudes.
		return true
	}
	seq := n.nextSeq
	n.nextSeq++
	m := n.signed(TPrePrepare, n.view, seq, "", EncodeBatch(batch))
	if !n.persist("PP\n" + m.Encode()) {
		return false
	}
	k := key{n.view, seq}
	n.pp[k] = m
	n.batches[m.Digest] = m.Body
	if n.byz == "equivocate" {
		// Primario bizantino: a la mitad de las réplicas les envía otro lote.
		// Primario bizantino: cada respaldo recibe un lote distinto para la misma secuencia.
		alts := []*Msg{m, n.signed(TPrePrepare, n.view, seq, "", NoopBody),
			n.signed(TPrePrepare, n.view, seq, "", m.Body+"\n"+m.Body)}
		for i, id := range n.cfg.Others() {
			n.sendTo(id, alts[i%len(alts)].Encode())
		}
	} else {
		n.broadcast(m.Encode())
	}
	n.C.PrePrepareSent.Add(1)
	n.checkPrepared(k)
	return true
}

// ---------------------------------------------------------------- cambio de vista

func (n *Node) ticker() {
	defer n.wg.Done()
	t := time.NewTicker(20 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
		}
		n.mu.Lock()
		now := time.Now()
		if n.failure == "" && now.Sub(n.lastRetx) > 400*time.Millisecond {
			n.lastRetx = now
			n.retransmit()
		}
		if n.failure == "" {
			if n.normal && len(n.pending) > 0 && !n.timerStart.IsZero() && now.Sub(n.timerStart) > n.cfg.ViewTimeout {
				// El primario no avanzó a tiempo: pedimos una vista nueva.
				n.startViewChange(n.view + 1)
			} else if !n.normal {
				wait := n.cfg.NewViewTO << uint(min(n.vcAttempts, 5))
				if now.Sub(n.vcStart) > wait {
					n.startViewChange(n.view + 1)
				}
			}
		}
		n.mu.Unlock()
	}
}

// retransmit reenvía lo propio de las secuencias sin confirmar: los mensajes perdidos se recuperan.
func (n *Node) retransmit() {
	if !n.normal {
		if m := n.vcs[n.view][n.cfg.Self]; m != nil {
			n.broadcast(m.Encode())
		}
		return
	}
	for k, pp := range n.pp {
		if k.v != n.view || n.committed[k.n] != nil {
			continue
		}
		if pp.Sender == n.cfg.Self {
			n.broadcast(pp.Encode())
		} else if p := n.prepares[k][n.cfg.Self]; p != nil {
			n.broadcast(p.Encode())
		}
		if c := n.commits[k][n.cfg.Self]; c != nil && n.sentCommit[k] {
			n.broadcast(c.Encode())
		}
	}
}

// startViewChange deja de aceptar mensajes de la vista actual y difunde VIEW_CHANGE.
func (n *Node) startViewChange(v int64) {
	if v < n.view || (v == n.view && !n.normal && n.vcs[v][n.cfg.Self] != nil) {
		return
	}
	n.vcAttempts++
	n.view, n.normal, n.vcStart = v, false, time.Now()
	n.C.ViewChanges.Add(1)
	var p []PEntry
	for s, pc := range n.prepared {
		if s > n.h && s <= n.h+n.cfg.Window {
			p = append(p, PEntry{Seq: s, View: pc.View, Digest: pc.Digest, Cert: pc.Cert})
		}
	}
	hd := n.hDigest
	if hd == "" {
		hd = NoopDigest
	}
	m := n.signed(TViewChange, v, n.h, "", EncodeVC(n.h, hd, n.hCert, p))
	// Guardamos la vista nueva y nuestro VIEW_CHANGE antes de difundirlo.
	if !n.persist("VIEW "+strconv.FormatInt(v, 10), "VC\n"+m.Encode()) {
		return
	}
	info, err := ParseVC(n.cfg, n.kr, m)
	if err != nil && n.byz != "bad-sig" {
		n.failure = "VIEW_CHANGE propio inválido: " + err.Error()
		return
	}
	n.putVC(m, info)
	n.broadcast(m.Encode())
	n.C.ViewChangeSent.Add(1)
	n.tryNewView(v)
}

func (n *Node) putVC(m *Msg, info *VCInfo) {
	if n.vcs[m.View] == nil {
		n.vcs[m.View] = map[string]*Msg{}
		n.vcInfo[m.View] = map[string]*VCInfo{}
	}
	n.vcs[m.View][m.Sender] = m
	if info != nil {
		n.vcInfo[m.View][m.Sender] = info
	}
}

func (n *Node) onViewChange(m *Msg, info *VCInfo) {
	if m.View == n.view && n.normal && n.nvMsg[m.View] != nil {
		// El emisor no recibió el NEW_VIEW: se lo reenviamos (está firmado por el primario).
		n.sendTo(m.Sender, n.nvMsg[m.View].Encode())
		return
	}
	if m.View < n.view || (m.View == n.view && n.normal) {
		return
	}
	n.putVC(m, info)
	// Regla de vida: si f+1 réplicas piden vistas mayores, nos unimos a la menor de ellas.
	if m.View > n.view {
		senders := map[string]bool{}
		minV := int64(-1)
		for v, set := range n.vcs {
			if v > n.view {
				for s := range set {
					senders[s] = true
				}
				if minV < 0 || v < minV {
					minV = v
				}
			}
		}
		if len(senders) >= n.cfg.F+1 && minV >= 0 && (n.vcs[minV][n.cfg.Self] == nil) {
			n.startViewChange(minV)
			return
		}
	}
	if m.View == n.view && !n.normal {
		n.tryNewView(m.View)
	}
}

// tryNewView: el primario de la vista nueva junta 2f+1 VIEW_CHANGE y difunde NEW_VIEW.
func (n *Node) tryNewView(v int64) {
	if n.cfg.Primary(v) != n.cfg.Self || n.nvSent[v] || n.normal || v != n.view {
		return
	}
	infos := n.vcInfo[v]
	if len(infos) < n.cfg.Quorum() || infos[n.cfg.Self] == nil {
		return
	}
	ids := make([]string, 0, len(infos))
	for id := range infos {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	// Usamos el propio y los primeros por id hasta completar 2f+1.
	chosen := []string{n.cfg.Self}
	for _, id := range ids {
		if id != n.cfg.Self && len(chosen) < n.cfg.Quorum() {
			chosen = append(chosen, id)
		}
	}
	list := make([]*VCInfo, 0, len(chosen))
	digests := map[string]string{}
	for _, id := range chosen {
		list = append(list, infos[id])
		digests[id] = n.vcs[v][id].Digest
	}
	plan := ComputeNewView(list)
	var missing []string
	for _, d := range plan.O {
		if _, ok := n.batches[d]; !ok && d != NoopDigest {
			missing = append(missing, d)
		}
	}
	if len(missing) > 0 {
		// Pedimos los lotes que faltan y reintentamos después.
		go n.fetchBatches(missing, v)
		return
	}
	nv := n.signed(TNewView, v, 0, "", EncodeNV(plan, digests))
	if !n.persist("NV\n" + nv.Encode()) {
		return
	}
	n.nvSent[v] = true
	n.nvMsg[v] = nv
	n.broadcast(nv.Encode())
	n.C.NewViewSent.Add(1)
	n.enterView(v, plan, list)
	// Volvemos a proponer O como PRE_PREPARE de la vista nueva.
	for s := plan.MinS + 1; s <= plan.MaxS; s++ {
		d := plan.O[s]
		body := NoopBody
		if d != NoopDigest {
			body = n.batches[d]
		}
		m := n.signed(TPrePrepare, v, s, "", body)
		if !n.persist("PP\n" + m.Encode()) {
			return
		}
		k := key{v, s}
		n.pp[k] = m
		n.broadcast(m.Encode())
		n.C.PrePrepareSent.Add(1)
	}
	for s := plan.MinS + 1; s <= plan.MaxS; s++ {
		n.checkPrepared(key{v, s})
	}
	if plan.MaxS+1 > n.nextSeq {
		n.nextSeq = plan.MaxS + 1
	}
	if n.nextSeq <= n.lastExec {
		n.nextSeq = n.lastExec + 1
	}
}

func (n *Node) fetchBatches(digests []string, v int64) {
	for _, d := range digests {
		for _, id := range n.cfg.Others() {
			body, ok := n.askBatch(id, d)
			if ok {
				n.mu.Lock()
				n.batches[d] = body
				n.mu.Unlock()
				break
			}
		}
	}
	n.mu.Lock()
	n.tryNewView(v)
	n.mu.Unlock()
}

func (n *Node) askBatch(id, d string) (string, bool) {
	cli := transport.NewClient(n.cfg.RPCAddr(id))
	cli.ConnectTimeout, cli.ReadTimeout = 500*time.Millisecond, 2*time.Second
	defer cli.Close()
	r, err := cli.Exchange("BATCH d="+d, nil)
	if err != nil || !strings.HasPrefix(r, "OK ") {
		return "", false
	}
	b, err := base64.StdEncoding.DecodeString(r[3:])
	if err != nil || Digest(string(b)) != d {
		return "", false
	}
	return string(b), true
}

// enterView instala la vista nueva y reenvía al primario las solicitudes pendientes.
func (n *Node) enterView(v int64, plan NewViewPlan, vcs []*VCInfo) {
	n.view, n.normal, n.vcAttempts = v, true, 0
	n.expectO = plan.O
	if plan.MinS > n.h {
		for _, info := range vcs {
			if info.H == plan.MinS {
				n.h, n.hDigest, n.hCert = info.H, info.HDigest, info.HCert
				break
			}
		}
	}
	if plan.MinS > n.lastExec {
		n.needFetch = true
	}
	if n.nextSeq <= plan.MaxS {
		n.nextSeq = plan.MaxS + 1
	}
	n.gc()
	n.queue, n.queued, n.inflight = nil, map[string]bool{}, map[string]bool{}
	primary := n.cfg.Primary(v)
	for _, p := range n.pending {
		if primary == n.cfg.Self {
			n.enqueue(p.req)
		} else if len(n.pending) <= 256 {
			n.sendTo(primary, n.signed(TRequest, v, 0, "", EncodeBatch([]Request{p.req})).Encode())
		}
	}
	if len(n.pending) > 0 {
		n.timerStart = time.Now()
	}
	// Procesamos los PRE_PREPARE que llegaron antes del NEW_VIEW.
	future := n.futurePP
	n.futurePP = nil
	for _, m := range future {
		if m.View >= v {
			n.onPrePrepare(m)
		}
	}
	for k := range n.prepares {
		if k.v == v {
			n.checkPrepared(k)
		}
	}
	for k := range n.commits {
		if k.v == v {
			n.checkCommitted(k)
		}
	}
}

// onNewView verifica el NEW_VIEW contra los VIEW_CHANGE firmados y recalcula O.
func (n *Node) onNewView(m *Msg) string {
	if m.Sender != n.cfg.Primary(m.View) || m.Body == "" {
		n.C.Rejected.Add(1)
		return "ERR NEW_VIEW de quien no es primario"
	}
	nv, err := ParseNV(m.Body)
	if err != nil || len(nv.VC) < n.cfg.Quorum() {
		n.C.Rejected.Add(1)
		return "ERR NEW_VIEW inválido"
	}
	n.mu.Lock()
	if m.View < n.view || (m.View == n.view && n.normal) {
		n.mu.Unlock()
		return "OK"
	}
	known := map[string]*Msg{}
	for id := range nv.VC {
		if vc := n.vcs[m.View][id]; vc != nil {
			known[id] = vc
		}
	}
	n.mu.Unlock()
	var infos []*VCInfo
	var got []*Msg
	for id, d := range nv.VC {
		vc := known[id]
		if vc == nil || vc.Digest != d {
			vc = n.askVC(m.Sender, m.View, id)
		}
		if vc == nil || vc.Digest != d || vc.Sender != id || vc.View != m.View || vc.Cluster != n.cfg.Cluster ||
			!n.kr.Verify(id, vc.SignedBytes(), vc.Sig) {
			n.C.Rejected.Add(1)
			return "ERR falta un VIEW_CHANGE válido de " + id
		}
		info, err := ParseVC(n.cfg, n.kr, vc)
		if err != nil {
			n.C.Rejected.Add(1)
			return "ERR " + err.Error()
		}
		infos = append(infos, info)
		got = append(got, vc)
	}
	plan := ComputeNewView(infos)
	if !SamePlan(plan, nv.Plan) {
		// El primario propuso un O que no sale de los VIEW_CHANGE: lo rechazamos.
		n.C.Equivocations.Add(1)
		return "ERR O no coincide con los VIEW_CHANGE"
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if m.View < n.view || (m.View == n.view && n.normal) {
		return "OK"
	}
	if !n.persist("NV\n" + m.Encode()) {
		return "ERR disco"
	}
	for i, vc := range got {
		n.putVC(vc, infos[i])
	}
	n.nvMsg[m.View] = m
	if m.View > n.view {
		n.view = m.View
	}
	n.enterView(m.View, plan, infos)
	return "OK"
}

func (n *Node) askVC(from string, v int64, id string) *Msg {
	cli := transport.NewClient(n.cfg.RPCAddr(from))
	cli.ConnectTimeout, cli.ReadTimeout = 500*time.Millisecond, 2*time.Second
	defer cli.Close()
	r, err := cli.Exchange("GETVC v="+strconv.FormatInt(v, 10)+" s="+id, nil)
	if err != nil || !strings.HasPrefix(r, "PBFT/1 ") {
		return nil
	}
	m, err := DecodeMsg(r)
	if err != nil {
		return nil
	}
	return m
}

func (n *Node) serveVC(body string) string {
	var v int64
	var id string
	for _, f := range strings.Fields(body)[1:] {
		if strings.HasPrefix(f, "v=") {
			v, _ = strconv.ParseInt(f[2:], 10, 64)
		} else if strings.HasPrefix(f, "s=") {
			id = f[2:]
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if m := n.vcs[v][id]; m != nil {
		return m.Encode()
	}
	return "NONE"
}

func (n *Node) serveBatch(body string) string {
	d := strings.TrimPrefix(body, "BATCH d=")
	n.mu.Lock()
	b, ok := n.batches[d]
	n.mu.Unlock()
	if !ok {
		return "NONE"
	}
	return "OK " + base64.StdEncoding.EncodeToString([]byte(b))
}

// ---------------------------------------------------------------- recuperación

// serveFetch entrega lotes confirmados con su certificado: el que los pide los verifica.
func (n *Node) serveFetch(body string) string {
	from := int64(1)
	for _, f := range strings.Fields(body)[1:] {
		if strings.HasPrefix(f, "from=") {
			from, _ = strconv.ParseInt(f[5:], 10, 64)
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	normal := "0"
	if n.normal {
		normal = "1"
	}
	var sb strings.Builder
	sb.WriteString("OK view=" + strconv.FormatInt(n.view, 10) + " normal=" + normal + " exec=" + strconv.FormatInt(n.lastExec, 10))
	for s := from; s <= n.lastExec && s > 0; s++ {
		c := n.committed[s]
		if c == nil {
			break
		}
		line := "\nE " + strconv.FormatInt(s, 10) + " " + strconv.FormatInt(c.View, 10) + " " + c.Digest + " " +
			c.Cert.Encode() + " " + base64.StdEncoding.EncodeToString([]byte(c.Body))
		if sb.Len()+len(line) > MaxFrame-1024 {
			break
		}
		sb.WriteString(line)
	}
	return sb.String()
}

func (n *Node) syncer() {
	defer n.wg.Done()
	t := time.NewTicker(150 * time.Millisecond)
	defer t.Stop()
	last := time.Time{}
	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
		}
		n.mu.Lock()
		lag := n.needFetch || (n.maxSeen > n.lastExec && time.Since(n.lastProg) > 400*time.Millisecond)
		n.mu.Unlock()
		if lag || time.Since(last) > 2*time.Second {
			last = time.Now()
			n.fetchRound()
		}
	}
}

// fetchRound pide lo confirmado a cada par y adopta una vista solo si f+1 réplicas la informan.
func (n *Node) fetchRound() {
	type report struct {
		view   int64
		normal bool
	}
	var reports []report
	for _, id := range n.cfg.Others() {
		n.mu.Lock()
		from := n.lastExec + 1
		blocked := n.blocked[id]
		n.mu.Unlock()
		if blocked {
			continue
		}
		cli := transport.NewClient(n.cfg.RPCAddr(id))
		cli.ConnectTimeout, cli.ReadTimeout = 300*time.Millisecond, 2*time.Second
		r, err := cli.Exchange("FETCH from="+strconv.FormatInt(from, 10), nil)
		cli.Close()
		if err != nil || !strings.HasPrefix(r, "OK ") {
			continue
		}
		lines := strings.Split(r, "\n")
		rep := report{}
		for _, f := range strings.Fields(lines[0])[1:] {
			switch {
			case strings.HasPrefix(f, "view="):
				rep.view, _ = strconv.ParseInt(f[5:], 10, 64)
			case f == "normal=1":
				rep.normal = true
			}
		}
		reports = append(reports, rep)
		n.applyFetched(lines[1:])
	}
	// Adoptamos la vista normal más alta que al menos f+1 réplicas confirman.
	var views []int64
	for _, r := range reports {
		if r.normal {
			views = append(views, r.view)
		}
	}
	sort.Slice(views, func(i, j int) bool { return views[i] > views[j] })
	if len(views) >= n.cfg.F+1 {
		v := views[n.cfg.F]
		n.mu.Lock()
		if v > n.view || (v == n.view && !n.normal && n.lastExec >= n.maxSeen) {
			if n.persist(normalRecord(v, nil, false)) {
				n.view = v
				n.enterView(v, NewViewPlan{O: map[int64]string{}, MinS: n.h, MaxS: n.h}, nil)
			}
		}
		n.mu.Unlock()
	}
	n.mu.Lock()
	n.needFetch = false
	n.mu.Unlock()
}

func (n *Node) applyFetched(lines []string) {
	type entry struct {
		seq int64
		rec *CommitRec
	}
	var ok []entry
	for _, l := range lines {
		f := strings.Split(l, " ")
		if len(f) != 6 || f[0] != "E" {
			return
		}
		seq, ok1 := protocol.ParseUnsigned(f[1], 1, 1<<62)
		view, ok2 := protocol.ParseUnsigned(f[2], 0, 1<<62)
		b, err := base64.StdEncoding.DecodeString(f[5])
		if !ok1 || !ok2 || err != nil || Digest(string(b)) != f[3] {
			n.C.Rejected.Add(1)
			return
		}
		cert, err := DecodeCert(f[4])
		if err != nil {
			return
		}
		// Verificamos 2f+1 COMMIT firmados antes de aceptar el lote.
		if err := VerifyCert(n.cfg, n.kr, TCommit, view, seq, f[3], cert, n.cfg.Quorum()); err != nil {
			n.C.Rejected.Add(1)
			return
		}
		if _, err := DecodeBatch(string(b)); err != nil {
			return
		}
		ok = append(ok, entry{seq, &CommitRec{View: view, Digest: f[3], Cert: cert, Body: string(b)}})
	}
	if len(ok) == 0 {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	var recs []string
	var add []entry
	for _, e := range ok {
		if cur := n.committed[e.seq]; cur != nil {
			if cur.Digest != e.rec.Digest {
				n.failure = "dos lotes confirmados distintos para la secuencia " + strconv.FormatInt(e.seq, 10)
				return
			}
			continue
		}
		recs = append(recs, cmRecord(e.seq, e.rec))
		add = append(add, e)
	}
	if len(recs) == 0 || !n.persist(recs...) {
		return
	}
	for _, e := range add {
		n.committed[e.seq] = e.rec
		n.batches[e.rec.Digest] = e.rec.Body
		n.C.Fetched.Add(1)
	}
	n.executeReady()
}

// ---------------------------------------------------------------- clientes

// SubmitResult es lo que el servicio traduce a SENTINEL/0.2.
type SubmitResult struct {
	Kind string
	Res  Result
	Code protocol.ErrorCode
	Msg  string
}

// Submit registra la solicitud y espera su ejecución hasta SubmitWait.
func (n *Node) Submit(ev *protocol.Event, rid string) SubmitResult {
	hash := ev.SHA256()
	if c, owner := n.sm.Lookup(ev.EID, rid); owner != "" && owner != ev.EID {
		return SubmitResult{Kind: "error", Code: protocol.InvalidField, Msg: "el rid ya se usó para otro eid"}
	} else if c != nil {
		if c.Hash == hash {
			// Ya confirmado: respondemos con el índice original, sin duplicar.
			return SubmitResult{Kind: "committed", Res: Result{Outcome: Duplicate, Index: c.Seq, BatchSeq: c.BatchSeq, EID: c.EID, Hash: c.Hash}}
		}
		return SubmitResult{Kind: "error", Code: protocol.InvalidField, Msg: "el eid ya existe con otro contenido"}
	}
	req := Request{RID: rid, Event: ev}
	k := req.Key()
	ch := make(chan Result, 1)
	n.mu.Lock()
	if n.failure != "" {
		n.mu.Unlock()
		return SubmitResult{Kind: "error", Code: protocol.Internal, Msg: "réplica fuera de servicio: " + n.failure}
	}
	// Repetimos la consulta con el candado: la ejecución también ocurre bajo él.
	if c, _ := n.sm.Lookup(ev.EID, rid); c != nil {
		n.mu.Unlock()
		return n.Submit(ev, rid)
	}
	if len(n.pending) >= n.cfg.MaxPending && n.pending[k] == nil {
		n.mu.Unlock()
		return SubmitResult{Kind: "busy"}
	}
	n.waiters[k] = append(n.waiters[k], ch)
	if n.pending[k] == nil {
		n.pending[k] = &pendingReq{req: req, since: time.Now()}
		if len(n.pending) == 1 {
			n.timerStart = time.Now()
		}
		if n.normal && n.cfg.Primary(n.view) == n.cfg.Self {
			n.enqueue(req)
		}
		// Como el cliente de PBFT, difundimos la solicitud: todas las réplicas vigilan al primario.
		n.forward(req)
	}
	n.mu.Unlock()
	select {
	case r := <-ch:
		switch r.Outcome {
		case Applied, Duplicate:
			return SubmitResult{Kind: "committed", Res: r}
		case EIDConflict:
			return SubmitResult{Kind: "error", Code: protocol.InvalidField, Msg: "el eid ya existe con otro contenido"}
		default:
			return SubmitResult{Kind: "error", Code: protocol.InvalidField, Msg: "el rid ya se usó para otro eid"}
		}
	case <-time.After(n.cfg.SubmitWait):
		n.mu.Lock()
		list := n.waiters[k]
		for i, c := range list {
			if c == ch {
				n.waiters[k] = append(list[:i], list[i+1:]...)
				break
			}
		}
		n.mu.Unlock()
		return SubmitResult{Kind: "pending", Res: Result{EID: ev.EID, Hash: hash}}
	}
}

func (n *Node) forward(r Request) {
	m := n.signed(TRequest, n.view, 0, "", EncodeBatch([]Request{r}))
	n.broadcast(m.Encode())
	n.C.ForwardedReqs.Add(1)
}

// Proof devuelve vista, resumen y certificado del lote confirmado seq.
func (n *Node) Proof(seq int64) (int64, string, string, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	c := n.committed[seq]
	if c == nil {
		return 0, "", "", false
	}
	return c.View, c.Digest, c.Cert.Encode(), true
}

// SignReply firma una respuesta para el cliente.
func (n *Node) SignReply(view, seq, index int64, eid, hash string) string {
	sig := n.kr.Sign(ReplyBytes(n.cfg.Cluster, n.cfg.Self, view, seq, index, eid, hash))
	if n.byz == "bad-sig" {
		sig[0] ^= 0xFF
	}
	return base64.StdEncoding.EncodeToString(sig)
}

// Status es una foto consistente de la réplica.
type Status struct {
	View                       int64
	Normal                     bool
	Primary                    string
	H, LastExec, NextSeq, Last int64
	Pending, Queue             int
	Failure, Byz               string
	SM                         SMStats
}

// Status toma la foto bajo el candado.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	last := n.lastExec
	for k := range n.pp {
		if k.n > last {
			last = k.n
		}
	}
	return Status{View: n.view, Normal: n.normal, Primary: n.cfg.Primary(n.view), H: n.h, LastExec: n.lastExec,
		NextSeq: n.nextSeq, Last: last, Pending: len(n.pending), Queue: len(n.queue), Failure: n.failure,
		Byz: n.byz, SM: n.sm.Stats()}
}

// Page delega en la máquina de estado.
func (n *Node) Page(from int64, limit int) ([]*Committed, int64) { return n.sm.Page(from, limit) }

// WALStats devuelve fsyncs y bytes del WAL.
func (n *Node) WALStats() (int64, int64) { return n.wal.Stats() }

// ---------------------------------------------------------------- laboratorio

// lab solo existe con --lab-faults: bloqueos, modo bizantino y puntos de caída.
func (n *Node) lab(body string) string {
	if !n.cfg.LabFaults {
		return "ERR laboratorio desactivado"
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, f := range strings.Fields(body)[1:] {
		k, v, _ := strings.Cut(f, "=")
		switch k {
		case "block":
			n.blocked = map[string]bool{}
			if v != "-" {
				for _, id := range strings.Split(v, ",") {
					n.blocked[id] = true
				}
			}
		case "byz":
			if !labModes[v] {
				return "ERR modo desconocido"
			}
			if v == "-" {
				v = ""
			}
			n.byz = v
		case "crash":
			if v != "-" && v != "after-pre-prepare" && v != "after-prepare" && v != "after-commit" {
				return "ERR punto desconocido"
			}
			if v == "-" {
				v = ""
			}
			n.crashPoint = v
		default:
			return "ERR opción desconocida"
		}
	}
	return "OK"
}

var labModes = map[string]bool{"-": true, "silent": true, "equivocate": true, "bad-sig": true,
	"wrong-digest": true, "fake-reply": true}

func (n *Node) labByz() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.byz
}

// ValidByzMode valida el modo bizantino de arranque.
func ValidByzMode(m string) bool { return m == "" || labModes[m] }
