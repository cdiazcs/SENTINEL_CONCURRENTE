// Package app contiene la lógica de aplicación v0.1 + v0.2 de un nodo independiente (sin consenso ni almacenamiento).
// Mismo comportamiento que ApplicationHandler.java y nodes/python/app.py: SUBMIT_EVENT valida el evento y responde
// ERROR NOT_IMPLEMENTED; GET_EVENTS responde NOT_IMPLEMENTED; nunca se emite ACK_PENDING ni ACK_COMMITTED.
package app

import (
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"sentinel-concurrent/nodes/go/protocol"
	"sentinel-concurrent/nodes/go/transport"
)

// HandleV1 implementa PING/ECHO de common/PROTOCOL.md.
func HandleV1(body string) string {
	if body == "PING" {
		return "PONG"
	}
	if strings.HasPrefix(body, "ECHO ") {
		return body
	}
	return "ERROR UNKNOWN_COMMAND"
}

// Handler enruta v0.1 y v0.2 en el mismo puerto; es seguro entre goroutines (contadores atómicos).
type Handler struct {
	NodeID string
	V1Only bool
	Stats  func() transport.Stats

	start      time.Time
	v1Requests atomic.Int64
	v2Requests atomic.Int64
	v2Errors   atomic.Int64
}

// NewHandler valida el id del nodo (gramática ID del protocolo).
func NewHandler(nodeID string, v1Only bool, stats func() transport.Stats) (*Handler, bool) {
	if !protocol.IsID(nodeID) {
		return nil, false
	}
	return &Handler{NodeID: nodeID, V1Only: v1Only, Stats: stats, start: time.Now()}, true
}

// Handle procesa un cuerpo y devuelve la respuesta.
func (h *Handler) Handle(body string) string {
	if !h.V1Only && protocol.IsV2(body) {
		return h.handleV2(body)
	}
	h.v1Requests.Add(1)
	return HandleV1(body)
}

func (h *Handler) handleV2(body string) string {
	h.v2Requests.Add(1)
	var reply *protocol.Envelope
	req, err := protocol.Decode(body)
	if err != nil {
		reply = protocol.ErrorFor(err, h.NodeID)
	} else {
		reply = h.dispatch(req)
	}
	if reply.Type == "ERROR" {
		h.v2Errors.Add(1)
	}
	out, eerr := protocol.Encode(reply)
	if eerr != nil {
		h.v2Errors.Add(1)
		out, _ = protocol.Encode(protocol.NewError(reply.RID, h.NodeID, protocol.Internal, "respuesta interna inválida"))
	}
	return out
}

func (h *Handler) dispatch(req *protocol.Envelope) *protocol.Envelope {
	if !protocol.IsRequest(req.Type) {
		return protocol.NewError(req.RID, h.NodeID, protocol.UnexpectedType, req.Type+" es un tipo de respuesta, no de petición")
	}
	switch req.Type {
	case "PING":
		return req.Reply("PONG", h.NodeID, nil)
	case "GET_STATUS":
		uptime := time.Since(h.start).Milliseconds()
		return req.Reply("STATUS", h.NodeID, map[string]string{
			"algo": "none", "proto": protocol.Version, "role": "standalone", "uptime_ms": strconv.FormatInt(uptime, 10)})
	case "GET_METRICS":
		return req.Reply("METRICS", h.NodeID, h.metrics())
	case "SUBMIT_EVENT":
		return protocol.NewError(req.RID, h.NodeID, protocol.NotImplemented,
			"evento válido pero no registrado: sin consenso ni almacenamiento en la Fase I")
	case "GET_EVENTS":
		return protocol.NewError(req.RID, h.NodeID, protocol.NotImplemented, "no existe registro de eventos en la Fase I")
	}
	return protocol.NewError(req.RID, h.NodeID, protocol.Internal, "petición sin manejar")
}

func (h *Handler) metrics() map[string]string {
	var s transport.Stats
	if h.Stats != nil {
		s = h.Stats()
	}
	f := func(v int64) string { return strconv.FormatInt(v, 10) }
	return map[string]string{
		"accepted": f(s.Accepted), "busy": f(s.Busy), "completed": f(s.Completed), "discarded": f(s.Discarded),
		"open": f(s.Open), "queued": f(s.Queued), "rejected_limit": f(s.RejectedLimit),
		"rejected_queue": f(s.RejectedQueue), "v1_requests": f(h.v1Requests.Load()),
		"v2_errors": f(h.v2Errors.Load()), "v2_requests": f(h.v2Requests.Load()),
	}
}
