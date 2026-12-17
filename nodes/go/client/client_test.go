package client

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sentinel-concurrent/nodes/go/protocol"
	"sentinel-concurrent/nodes/go/transport"
)

func serve(t *testing.T, h transport.Handler) string {
	t.Helper()
	s := transport.NewServer("127.0.0.1:0", h)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	t.Cleanup(func() { s.Close() })
	return s.ListenAddr().String()
}

func reply(body string, build func(req *protocol.Envelope) *protocol.Envelope) string {
	req, err := protocol.Decode(body)
	if err != nil {
		out, _ := protocol.Encode(protocol.ErrorFor(err, "fake"))
		return out
	}
	out, _ := protocol.Encode(build(req))
	return out
}

func testEvent(t *testing.T) *protocol.Event {
	ev, err := protocol.NewEvent("evt-redirect", "sim-1", 1, "synthetic.detection", nil)
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestNotLeaderIsFollowedWithSameEventID(t *testing.T) {
	var leaderEID atomic.Value
	leader := serve(t, func(body string) string {
		return reply(body, func(req *protocol.Envelope) *protocol.Envelope {
			ev, _ := protocol.DecodeEvent(req.Fields["event"])
			leaderEID.Store(ev.EID)
			return req.Reply("ACK_PENDING", "leader", map[string]string{"eid": ev.EID, "hash": ev.SHA256()})
		})
	})
	follower := serve(t, func(body string) string {
		return reply(body, func(req *protocol.Envelope) *protocol.Envelope {
			return req.Reply("NOT_LEADER", "follower", map[string]string{"leader": "leader", "leader_addr": leader})
		})
	})
	c, _ := New(transport.NewClient(follower), "cli")
	defer c.Close()
	// Sin lista autorizada no se sigue la redirección.
	r, err := c.SubmitEvent(testEvent(t), 2)
	if err != nil || r.Type != "NOT_LEADER" {
		t.Fatalf("sin Allowed: %+v %v", r, err)
	}
	c.Allowed = []string{follower, leader}
	r, err = c.SubmitEvent(testEvent(t), 2)
	if err != nil {
		t.Fatal(err)
	}
	if r.Type != "ACK_PENDING" || leaderEID.Load() != "evt-redirect" {
		t.Fatalf("%+v", r)
	}
}

func TestRedirectKeepsRIDAndRejectsUnknownAndCircular(t *testing.T) {
	var rids []string
	var mu sync.Mutex
	var a, b string
	a = serve(t, func(body string) string {
		return reply(body, func(req *protocol.Envelope) *protocol.Envelope {
			mu.Lock()
			rids = append(rids, req.RID)
			mu.Unlock()
			return req.Reply("NOT_LEADER", "a", map[string]string{"leader": "b", "leader_addr": b})
		})
	})
	b = serve(t, func(body string) string {
		return reply(body, func(req *protocol.Envelope) *protocol.Envelope {
			mu.Lock()
			rids = append(rids, req.RID)
			mu.Unlock()
			return req.Reply("NOT_LEADER", "b", map[string]string{"leader": "a", "leader_addr": a})
		})
	})
	c, _ := New(transport.NewClient(a), "cli")
	defer c.Close()
	c.Allowed = []string{a, b}
	if _, err := c.SubmitEvent(testEvent(t), 5); !errors.Is(err, ErrRedirectRefused) {
		t.Fatalf("circular: se esperaba ErrRedirectRefused, obtuvo %v", err)
	}
	mu.Lock()
	got := append([]string(nil), rids...)
	mu.Unlock()
	if len(got) != 2 || got[0] != got[1] {
		t.Fatalf("el rid debe mantenerse: %v", got)
	}
	c.Allowed = []string{a}
	if _, err := c.SubmitEvent(testEvent(t), 5); !errors.Is(err, ErrRedirectRefused) {
		t.Fatalf("desconocida: se esperaba ErrRedirectRefused, obtuvo %v", err)
	}
	c.Allowed = []string{a, b, "127.0.0.1:1"}
	if _, err := c.SubmitEvent(testEvent(t), 0); !errors.Is(err, ErrRedirectRefused) {
		t.Fatalf("límite: se esperaba ErrRedirectRefused, obtuvo %v", err)
	}
}

func TestWriteFailureIsUnknownOutcome(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var got atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			if _, err := transport.ReadFrame(conn); err == nil {
				got.Add(1)
			}
			conn.Close()
		}
	}()
	c, _ := New(transport.NewClient(ln.Addr().String()), "cli")
	defer c.Close()
	_, err = c.SubmitEvent(testEvent(t), 0)
	if !errors.Is(err, ErrUnknownOutcome) {
		t.Fatalf("se esperaba ErrUnknownOutcome, obtuvo %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	if got.Load() != 1 {
		t.Fatalf("la escritura se envió %d veces", got.Load())
	}
}

func TestMismatchedRIDIsRejected(t *testing.T) {
	addr := serve(t, func(body string) string {
		return reply(body, func(req *protocol.Envelope) *protocol.Envelope {
			return protocol.MustEnvelope("PONG", "otro-rid", "fake", nil)
		})
	})
	c, _ := New(transport.NewClient(addr), "cli")
	defer c.Close()
	c.T.Attempts = 1
	_, err := c.Ping()
	var te *transport.TransportError
	if !errors.As(err, &te) || te.Kind != transport.KindUnexpectedResponse {
		t.Fatalf("se esperaba UNEXPECTED_RESPONSE, obtuvo %v", err)
	}
}
