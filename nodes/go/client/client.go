// Package client es el cliente v0.2 en Go, independiente del algoritmo de consenso.
// SUBMIT_EVENT nunca se reintenta automáticamente tras un fallo de transporte (resultado desconocido);
// solo se reenvía ante NOT_LEADER (no ejecutada), con el mismo eid y un rid nuevo.
package client

import (
	"errors"
	"fmt"

	"sentinel-concurrent/nodes/go/protocol"
	"sentinel-concurrent/nodes/go/transport"
)

// ErrUnknownOutcome indica que una escritura pudo ejecutarse o no.
var ErrUnknownOutcome = errors.New("resultado desconocido de la escritura")

// V2Client correlaciona cada respuesta por rid y tipo dentro de la sección crítica del transporte.
type V2Client struct {
	T   *transport.Client
	SID string
}

// New crea un cliente; sid debe cumplir la gramática ID.
func New(t *transport.Client, sid string) (*V2Client, error) {
	if !protocol.IsID(sid) {
		return nil, fmt.Errorf("sid inválido: %q", sid)
	}
	return &V2Client{T: t, SID: sid}, nil
}

// NewRequest crea una petición con rid nuevo.
func (c *V2Client) NewRequest(t string, fields map[string]string) *protocol.Envelope {
	return protocol.MustEnvelope(t, protocol.NewRequestID(), c.SID, fields)
}

func validator(req *protocol.Envelope, out **protocol.Envelope) func(string) error {
	return func(reply string) error {
		verdict, env, detail := protocol.Correlate(req, reply)
		if verdict != protocol.OK {
			return &transport.RejectedReply{Msg: verdict + ": " + detail}
		}
		*out = env
		return nil
	}
}

// Call hace un único intento; en escrituras un fallo de transporte se informa como ErrUnknownOutcome.
func (c *V2Client) Call(req *protocol.Envelope) (*protocol.Envelope, error) {
	if !protocol.IsRequest(req.Type) {
		return nil, fmt.Errorf("%s no es un tipo de petición", req.Type)
	}
	body, perr := protocol.Encode(req)
	if perr != nil {
		return nil, perr
	}
	var env *protocol.Envelope
	if _, err := c.T.Exchange(body, validator(req, &env)); err != nil {
		var te *transport.TransportError
		if protocol.IsWrite(req.Type) && errors.As(err, &te) &&
			(te.Kind == transport.KindTimeout || te.Kind == transport.KindClosed || te.Kind == transport.KindIO) {
			return nil, fmt.Errorf("%w: %s rid=%s: %v", ErrUnknownOutcome, req.Type, req.RID, err)
		}
		return nil, err
	}
	return env, nil
}

// CallIdempotent reintenta con el mismo rid; solo para peticiones idempotentes.
func (c *V2Client) CallIdempotent(req *protocol.Envelope) (*protocol.Envelope, error) {
	if !protocol.IsIdempotent(req.Type) {
		return nil, fmt.Errorf("%s no es idempotente: use Call", req.Type)
	}
	body, perr := protocol.Encode(req)
	if perr != nil {
		return nil, perr
	}
	var env *protocol.Envelope
	if _, err := c.T.ExchangeIdempotent(body, validator(req, &env)); err != nil {
		return nil, err
	}
	return env, nil
}

// Ping envía PING v0.2.
func (c *V2Client) Ping() (*protocol.Envelope, error) {
	return c.CallIdempotent(c.NewRequest("PING", nil))
}

// Status envía GET_STATUS.
func (c *V2Client) Status() (*protocol.Envelope, error) {
	return c.CallIdempotent(c.NewRequest("GET_STATUS", nil))
}

// Metrics envía GET_METRICS.
func (c *V2Client) Metrics() (*protocol.Envelope, error) {
	return c.CallIdempotent(c.NewRequest("GET_METRICS", nil))
}

// GetEvents pide una página de eventos confirmados.
func (c *V2Client) GetEvents(from int64, limit int) (*protocol.Envelope, error) {
	return c.CallIdempotent(c.NewRequest("GET_EVENTS", map[string]string{
		"from": fmt.Sprint(from), "limit": fmt.Sprint(limit)}))
}

// SubmitEvent envía un evento y sigue NOT_LEADER con leader_addr hasta maxRedirects veces.
func (c *V2Client) SubmitEvent(ev *protocol.Event, maxRedirects int) (*protocol.Envelope, error) {
	cur := c
	var owned []*V2Client
	defer func() {
		for _, o := range owned {
			o.Close()
		}
	}()
	var reply *protocol.Envelope
	for i := 0; i <= maxRedirects; i++ {
		r, err := cur.Call(cur.NewRequest("SUBMIT_EVENT", map[string]string{"event": ev.Canonical()}))
		if err != nil {
			return nil, err
		}
		reply = r
		addr, ok := r.Fields["leader_addr"]
		if r.Type != "NOT_LEADER" || !ok {
			return r, nil
		}
		t := transport.NewClient(addr)
		t.ConnectTimeout, t.ReadTimeout, t.Attempts = c.T.ConnectTimeout, c.T.ReadTimeout, c.T.Attempts
		next := &V2Client{T: t, SID: c.SID}
		owned = append(owned, next)
		cur = next
	}
	return reply, nil
}

// Close cierra la conexión.
func (c *V2Client) Close() { _ = c.T.Close() }
