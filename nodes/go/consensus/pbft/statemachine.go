package pbft

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"sync"

	"sentinel-concurrent/nodes/go/protocol"
)

// Resultados de aplicar una solicitud, iguales a los de la máquina de estado Java.
const (
	Applied     = "APPLIED"
	Duplicate   = "DUPLICATE"
	EIDConflict = "EID_CONFLICT"
	RIDConflict = "RID_CONFLICT"
)

// Committed es un evento ya aplicado.
type Committed struct {
	Seq      int64
	BatchSeq int64
	EID      string
	Hash     string
	RID      string
	Event    *protocol.Event
}

// Result es la salida determinista de una solicitud.
type Result struct {
	Outcome  string
	Index    int64
	BatchSeq int64
	EID      string
	Hash     string
}

// chain es un hash encadenado: h = SHA-256(h_anterior || línea).
type chain struct{ cur [32]byte }

func newChain(domain string) chain { return chain{cur: sha256.Sum256([]byte(domain))} }

func (c *chain) add(line string) {
	h := sha256.New()
	h.Write(c.cur[:])
	h.Write([]byte(line))
	copy(c.cur[:], h.Sum(nil))
}

func (c *chain) hex() string { return hex.EncodeToString(c.cur[:]) }

// StateMachine deduplica por eid y rid y guarda el historial confirmado.
type StateMachine struct {
	mu        sync.RWMutex
	events    []*Committed
	byEID     map[string]*Committed
	ridOwner  map[string]string
	lastBatch int64
	state     chain
	history   chain
	dups      int64
	eidConf   int64
	ridConf   int64
	noops     int64
}

// NewStateMachine crea una máquina vacía.
func NewStateMachine() *StateMachine {
	return &StateMachine{byEID: map[string]*Committed{}, ridOwner: map[string]string{},
		state: newChain("SENTINEL-PBFT-STATE/1"), history: newChain("SENTINEL-HISTORY/1")}
}

// ApplyBatch aplica un lote confirmado; seq debe ser exactamente el siguiente.
func (sm *StateMachine) ApplyBatch(seq int64, reqs []Request) []Result {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if seq != sm.lastBatch+1 {
		panic("lote fuera de orden: " + strconv.FormatInt(seq, 10))
	}
	sm.lastBatch = seq
	if len(reqs) == 0 {
		sm.noops++
		sm.state.add(strconv.FormatInt(seq, 10) + " NOOP\n")
		return nil
	}
	out := make([]Result, 0, len(reqs))
	for _, r := range reqs {
		res := sm.applyOne(seq, r)
		sm.state.add(strconv.FormatInt(seq, 10) + " " + res.Outcome + " " + r.RID + " " + res.EID + " " + res.Hash +
			" " + strconv.FormatInt(res.Index, 10) + "\n")
		out = append(out, res)
	}
	return out
}

func (sm *StateMachine) applyOne(seq int64, r Request) Result {
	ev := r.Event
	hash := ev.SHA256()
	res := Result{EID: ev.EID, Hash: hash, BatchSeq: seq}
	// Primero el rid: si pertenece a otro eid no se aplica.
	if owner, ok := sm.ridOwner[r.RID]; ok && owner != ev.EID {
		sm.ridConf++
		res.Outcome = RIDConflict
		return res
	}
	if orig, ok := sm.byEID[ev.EID]; ok {
		res.Index, res.BatchSeq = orig.Seq, orig.BatchSeq
		if orig.Hash == hash {
			sm.dups++
			sm.ridOwner[r.RID] = ev.EID
			res.Outcome = Duplicate
		} else {
			sm.eidConf++
			res.Outcome = EIDConflict
		}
		return res
	}
	c := &Committed{Seq: int64(len(sm.events)) + 1, BatchSeq: seq, EID: ev.EID, Hash: hash, RID: r.RID, Event: ev}
	sm.events = append(sm.events, c)
	sm.byEID[ev.EID] = c
	sm.ridOwner[r.RID] = ev.EID
	// Misma regla que EventStateMachine.historyHash() en Java.
	sm.history.add(strconv.FormatInt(c.Seq, 10) + " " + c.EID + " " + hash + "\n")
	res.Outcome, res.Index = Applied, c.Seq
	return res
}

// Lookup informa si el eid ya está confirmado y si el rid pertenece a otro eid.
func (sm *StateMachine) Lookup(eid, rid string) (*Committed, string) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.byEID[eid], sm.ridOwner[rid]
}

// Page devuelve eventos con seq en (from, from+limit].
func (sm *StateMachine) Page(from int64, limit int) ([]*Committed, int64) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	start := from
	if start > int64(len(sm.events)) {
		start = int64(len(sm.events))
	}
	end := start + int64(limit)
	if end > int64(len(sm.events)) {
		end = int64(len(sm.events))
	}
	page := append([]*Committed(nil), sm.events[start:end]...)
	next := from
	if len(page) > 0 {
		next = page[len(page)-1].Seq
	}
	return page, next
}

// SMStats es una foto consistente.
type SMStats struct {
	LastBatch, Events, Duplicates, EIDConflicts, RIDConflicts, Noops int64
	StateHash, HistoryHash                                           string
}

// Stats devuelve los contadores y los hashes.
func (sm *StateMachine) Stats() SMStats {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return SMStats{LastBatch: sm.lastBatch, Events: int64(len(sm.events)), Duplicates: sm.dups,
		EIDConflicts: sm.eidConf, RIDConflicts: sm.ridConf, Noops: sm.noops,
		StateHash: sm.state.hex(), HistoryHash: sm.history.hex()}
}
