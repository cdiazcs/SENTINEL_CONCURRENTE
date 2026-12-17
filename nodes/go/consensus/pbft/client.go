package pbft

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	v2 "sentinel-concurrent/nodes/go/client"
	"sentinel-concurrent/nodes/go/protocol"
	"sentinel-concurrent/nodes/go/transport"
)

// Ack es una confirmación ya verificada.
type Ack struct {
	Replica string
	EID     string
	Hash    string
	Index   int64
	Seq     int64
	View    int64
}

// CheckAck verifica una respuesta: firma de la réplica y certificado de 2f+1 COMMIT del lote.
func CheckAck(cfg *Config, kr *Keyring, replica string, env *protocol.Envelope) (Ack, error) {
	if env.Type != "ACK_COMMITTED" {
		return Ack{}, errors.New("no es ACK_COMMITTED: " + env.Type)
	}
	if env.SID != replica {
		return Ack{}, errors.New("la respuesta dice venir de otra réplica")
	}
	f := env.Fields
	a := Ack{Replica: replica, EID: f["eid"], Hash: f["hash"]}
	var ok1, ok2, ok3 bool
	a.Index, ok1 = protocol.ParseUnsigned(f["index"], 1, 1<<62)
	a.Seq, ok2 = protocol.ParseUnsigned(f["x_seq"], 1, 1<<62)
	a.View, ok3 = protocol.ParseUnsigned(f["x_view"], 0, 1<<62)
	if !ok1 || !ok2 || !ok3 {
		return Ack{}, errors.New("faltan x_seq, x_view o index")
	}
	sig, err := base64.StdEncoding.DecodeString(f["x_sig"])
	if err != nil || !kr.Verify(replica, ReplyBytes(cfg.Cluster, replica, a.View, a.Seq, a.Index, a.EID, a.Hash), sig) {
		return Ack{}, errors.New("firma de la respuesta inválida")
	}
	cert, err := DecodeCert(f["x_cert"])
	if err != nil {
		return Ack{}, err
	}
	if !isHex64(f["x_digest"]) {
		return Ack{}, errors.New("x_digest inválido")
	}
	if err := VerifyCert(cfg, kr, TCommit, a.View, a.Seq, f["x_digest"], cert, cfg.Quorum()); err != nil {
		return Ack{}, fmt.Errorf("certificado de commit inválido: %v", err)
	}
	return a, nil
}

// Verifier envía la misma solicitud a todas las réplicas y exige f+1 respuestas válidas coincidentes.
type Verifier struct {
	Cfg     *Config
	Keys    *Keyring
	SID     string
	Timeout time.Duration
	clients map[string]*v2.V2Client
	mu      sync.Mutex
}

// NewVerifier prepara una conexión por réplica.
func NewVerifier(cfg *Config, kr *Keyring, sid string, timeout time.Duration) *Verifier {
	v := &Verifier{Cfg: cfg, Keys: kr, SID: sid, Timeout: timeout, clients: map[string]*v2.V2Client{}}
	for _, id := range cfg.IDs() {
		t := transport.NewClient(cfg.AppAddr(id))
		t.ConnectTimeout, t.ReadTimeout = 1*time.Second, timeout
		c, _ := v2.New(t, sid)
		v.clients[id] = c
	}
	return v
}

// Close cierra las conexiones.
func (v *Verifier) Close() {
	for _, c := range v.clients {
		c.Close()
	}
}

// VerifyResult resume las respuestas de una solicitud.
type VerifyResult struct {
	Ack      Ack
	Matching []string
	Invalid  map[string]string
}

// Submit reintenta con el mismo rid hasta juntar f+1 confirmaciones válidas iguales o agotar el plazo.
func (v *Verifier) Submit(ev *protocol.Event, rid string, deadline time.Duration) (VerifyResult, error) {
	res := VerifyResult{Invalid: map[string]string{}}
	valid := map[string]Ack{}
	end := time.Now().Add(deadline)
	for time.Now().Before(end) {
		var wg sync.WaitGroup
		var mu sync.Mutex
		for id, c := range v.clients {
			if _, done := valid[id]; done {
				continue
			}
			wg.Add(1)
			go func(id string, c *v2.V2Client) {
				defer wg.Done()
				req := protocol.MustEnvelope("SUBMIT_EVENT", rid, v.SID, map[string]string{"event": ev.Canonical()})
				env, err := c.Call(req)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					res.Invalid[id] = err.Error()
					return
				}
				if env.Type == "ACK_PENDING" || env.Type == "ERROR_BUSY" {
					return
				}
				if env.Type == "ERROR" {
					res.Invalid[id] = "ERROR " + env.Fields["code"] + ": " + env.Fields["msg"]
					return
				}
				a, err := CheckAck(v.Cfg, v.Keys, id, env)
				if err != nil {
					res.Invalid[id] = err.Error()
					return
				}
				if a.EID != ev.EID || a.Hash != ev.SHA256() {
					res.Invalid[id] = "confirma otro evento"
					return
				}
				valid[id] = a
				delete(res.Invalid, id)
			}(id, c)
		}
		wg.Wait()
		// Agrupamos por (índice, seq): f+1 iguales incluyen al menos una réplica correcta.
		groups := map[string][]string{}
		for id, a := range valid {
			k := strconv.FormatInt(a.Index, 10) + "/" + strconv.FormatInt(a.Seq, 10)
			groups[k] = append(groups[k], id)
		}
		for _, ids := range groups {
			if len(ids) >= v.Cfg.F+1 {
				res.Ack = valid[ids[0]]
				res.Matching = ids
				return res, nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return res, fmt.Errorf("no se juntaron %d confirmaciones válidas iguales (válidas=%d, inválidas=%v)",
		v.Cfg.F+1, len(valid), res.Invalid)
}
