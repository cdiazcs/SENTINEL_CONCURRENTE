package pbft

import (
	"strconv"
	"sync/atomic"
	"time"

	"sentinel-concurrent/nodes/go/app"
	"sentinel-concurrent/nodes/go/protocol"
	"sentinel-concurrent/nodes/go/transport"
)

// Service traduce SENTINEL/0.2 a la réplica PBFT; v0.1 (PING/ECHO) sigue igual.
type Service struct {
	node        *Node
	cfg         *Config
	Stats       func() transport.Stats
	start       time.Time
	v1Requests  atomic.Int64
	v2Requests  atomic.Int64
	v2Errors    atomic.Int64
	acksCommit  atomic.Int64
	acksPending atomic.Int64
}

// NewService crea el adaptador del puerto de aplicación.
func NewService(n *Node) *Service {
	return &Service{node: n, cfg: n.cfg, start: time.Now()}
}

// Handle atiende un cuerpo v0.1 o v0.2.
func (s *Service) Handle(body string) string {
	if !protocol.IsV2(body) {
		s.v1Requests.Add(1)
		return app.HandleV1(body)
	}
	s.v2Requests.Add(1)
	var reply *protocol.Envelope
	req, err := protocol.Decode(body)
	if err != nil {
		reply = protocol.ErrorFor(err, s.cfg.Self)
	} else {
		reply = s.dispatch(req)
	}
	if reply.Type == "ERROR" {
		s.v2Errors.Add(1)
	}
	out, eerr := protocol.Encode(reply)
	if eerr != nil {
		s.v2Errors.Add(1)
		out, _ = protocol.Encode(protocol.NewError(reply.RID, s.cfg.Self, protocol.Internal, "respuesta interna inválida"))
	}
	return out
}

func i64(v int64) string { return strconv.FormatInt(v, 10) }

func (s *Service) dispatch(req *protocol.Envelope) *protocol.Envelope {
	if !protocol.IsRequest(req.Type) {
		return protocol.NewError(req.RID, s.cfg.Self, protocol.UnexpectedType, req.Type+" es un tipo de respuesta, no de petición")
	}
	switch req.Type {
	case "PING":
		return req.Reply("PONG", s.cfg.Self, nil)
	case "GET_STATUS":
		return req.Reply("STATUS", s.cfg.Self, s.status())
	case "GET_METRICS":
		return req.Reply("METRICS", s.cfg.Self, s.metrics())
	case "SUBMIT_EVENT":
		return s.submit(req)
	case "GET_EVENTS":
		return s.events(req)
	}
	return protocol.NewError(req.RID, s.cfg.Self, protocol.Internal, "petición sin manejar")
}

func (s *Service) status() map[string]string {
	st := s.node.Status()
	role, mode := "replica", "normal"
	if st.Normal && st.Primary == s.cfg.Self {
		role = "leader"
	}
	if !st.Normal {
		mode = "view-change"
	}
	health := "ok"
	if st.Failure != "" {
		health = "failed"
	}
	f := map[string]string{
		"algo": "pbft", "proto": protocol.Version, "role": role, "term": i64(st.View),
		"uptime_ms": i64(time.Since(s.start).Milliseconds()),
		"x_view":    i64(st.View), "x_status": mode, "x_primary": st.Primary,
		"x_commit": i64(st.LastExec), "x_applied": i64(st.LastExec), "x_last": i64(st.Last),
		"x_stable": i64(st.H), "x_events": i64(st.SM.Events), "x_hash": st.SM.StateHash,
		"x_history": st.SM.HistoryHash, "x_quorum": strconv.Itoa(s.cfg.Quorum()), "x_f": strconv.Itoa(s.cfg.F),
		"x_members": strconv.Itoa(s.cfg.N), "x_pending": strconv.Itoa(st.Pending), "x_health": health,
	}
	if st.Normal {
		// Durante el cambio de vista no anunciamos primario.
		f["leader"] = st.Primary
	}
	if st.Byz != "" {
		f["x_lab_byz"] = st.Byz
	}
	return f
}

func (s *Service) metrics() map[string]string {
	var t transport.Stats
	if s.Stats != nil {
		t = s.Stats()
	}
	c := &s.node.C
	syncs, bytes := s.node.WALStats()
	return map[string]string{
		"accepted": i64(t.Accepted), "busy": i64(t.Busy), "completed": i64(t.Completed), "discarded": i64(t.Discarded),
		"open": i64(t.Open), "queued": i64(t.Queued), "rejected_limit": i64(t.RejectedLimit),
		"rejected_queue": i64(t.RejectedQueue), "v1_requests": i64(s.v1Requests.Load()),
		"v2_errors": i64(s.v2Errors.Load()), "v2_requests": i64(s.v2Requests.Load()),
		"x_pre_prepare_sent": i64(c.PrePrepareSent.Load()), "x_prepare_sent": i64(c.PrepareSent.Load()),
		"x_commit_sent": i64(c.CommitSent.Load()), "x_checkpoint_sent": i64(c.CheckpointSent.Load()),
		"x_view_change_sent": i64(c.ViewChangeSent.Load()), "x_new_view_sent": i64(c.NewViewSent.Load()),
		"x_bad_signature": i64(c.BadSignature.Load()), "x_rejected_msgs": i64(c.Rejected.Load()),
		"x_equivocations": i64(c.Equivocations.Load()), "x_view_changes": i64(c.ViewChanges.Load()),
		"x_stable_checkpoints": i64(c.StableCheckpoints.Load()), "x_batches_executed": i64(c.Executed.Load()),
		"x_requests_executed": i64(c.RequestsExecuted.Load()), "x_fetched_batches": i64(c.Fetched.Load()),
		"x_rpc_sent": i64(c.RPCSent.Load()), "x_rpc_failed": i64(c.RPCFailed.Load()), "x_bytes_sent": i64(c.BytesSent.Load()),
		"x_dropped_msgs": i64(c.Dropped.Load()), "x_forwarded": i64(c.ForwardedReqs.Load()),
		"x_acks_committed": i64(s.acksCommit.Load()), "x_acks_pending": i64(s.acksPending.Load()),
		"x_wal_syncs": i64(syncs), "x_wal_bytes": i64(bytes),
	}
}

func (s *Service) submit(req *protocol.Envelope) *protocol.Envelope {
	ev, perr := protocol.DecodeEvent(req.Fields["event"])
	if perr != nil {
		return protocol.ErrorFor(perr, s.cfg.Self)
	}
	if s.node.labByz() == "fake-reply" {
		// Réplica bizantina de laboratorio: confirma sin consenso; el cliente verificador debe rechazarlo.
		return req.Reply("ACK_COMMITTED", s.cfg.Self, map[string]string{"eid": ev.EID, "hash": ev.SHA256(),
			"index": "999999", "x_seq": "999999", "x_view": "0", "x_sig": s.node.SignReply(0, 999999, 999999, ev.EID, ev.SHA256())})
	}
	r := s.node.Submit(ev, req.RID)
	switch r.Kind {
	case "committed":
		view, digest, cert, ok := s.node.Proof(r.Res.BatchSeq)
		if !ok {
			return protocol.NewError(req.RID, s.cfg.Self, protocol.Internal, "sin certificado del lote")
		}
		s.acksCommit.Add(1)
		// ACK_COMMITTED solo con un lote confirmado por 2f+1 COMMIT firmados.
		return req.Reply("ACK_COMMITTED", s.cfg.Self, map[string]string{
			"eid": r.Res.EID, "hash": r.Res.Hash, "index": i64(r.Res.Index),
			"x_seq": i64(r.Res.BatchSeq), "x_view": i64(view), "x_digest": digest, "x_cert": cert,
			"x_sig": s.node.SignReply(view, r.Res.BatchSeq, r.Res.Index, r.Res.EID, r.Res.Hash)})
	case "pending":
		s.acksPending.Add(1)
		return req.Reply("ACK_PENDING", s.cfg.Self, map[string]string{"eid": r.Res.EID, "hash": r.Res.Hash})
	case "busy":
		return req.Reply("ERROR_BUSY", s.cfg.Self, map[string]string{"retry_after_ms": "100"})
	}
	return protocol.NewError(req.RID, s.cfg.Self, r.Code, r.Msg)
}

func (s *Service) events(req *protocol.Envelope) *protocol.Envelope {
	from, _ := strconv.ParseInt(req.Fields["from"], 10, 64)
	limit, _ := strconv.Atoi(req.Fields["limit"])
	page, next := s.node.Page(from, limit)
	st := s.node.Status()
	f := map[string]string{"count": strconv.Itoa(len(page)), "next": i64(next), "x_scope": "local-committed",
		"x_applied": i64(st.LastExec), "x_events": i64(st.SM.Events)}
	if len(page) > 0 {
		evs := make([]*protocol.Event, len(page))
		for i, c := range page {
			evs[i] = c.Event
		}
		f["events"] = protocol.JoinEventList(evs)
	}
	reply := req.Reply("EVENTS", s.cfg.Self, f)
	// Si la página no cabe en una trama, la achicamos.
	if _, err := protocol.Encode(reply); err != nil && limit > 1 && len(page) > 1 {
		r2 := protocol.MustEnvelope("GET_EVENTS", req.RID, req.SID, map[string]string{"from": req.Fields["from"], "limit": strconv.Itoa(len(page) / 2)})
		return s.events(r2)
	}
	return reply
}
