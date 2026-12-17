package app

import (
	"strings"
	"testing"

	"sentinel-concurrent/nodes/go/protocol"
	"sentinel-concurrent/nodes/go/transport"
)

func newTestHandler(t *testing.T, v1Only bool) *Handler {
	t.Helper()
	h, ok := NewHandler("go-test", v1Only, func() transport.Stats { return transport.Stats{Accepted: 3, Open: 1} })
	if !ok {
		t.Fatal("NewHandler rechazó un id válido")
	}
	return h
}

func decode(t *testing.T, body string) *protocol.Envelope {
	t.Helper()
	env, err := protocol.Decode(body)
	if err != nil {
		t.Fatalf("respuesta inválida %q: %v", body, err)
	}
	return env
}

func TestV1Unchanged(t *testing.T) {
	h := newTestHandler(t, false)
	for in, want := range map[string]string{"PING": "PONG", "ECHO a b": "ECHO a b", "ping": "ERROR UNKNOWN_COMMAND",
		"ECHO": "ERROR UNKNOWN_COMMAND", "sentinel/0.2 type=PING": "ERROR UNKNOWN_COMMAND"} {
		if got := h.Handle(in); got != want {
			t.Errorf("%q -> %q, se esperaba %q", in, got, want)
		}
	}
}

func TestV2Responses(t *testing.T) {
	h := newTestHandler(t, false)
	if r := decode(t, h.Handle("SENTINEL/0.2 type=PING rid=r1 sid=c")); r.Type != "PONG" || r.RID != "r1" {
		t.Fatalf("%+v", r)
	}
	st := decode(t, h.Handle("SENTINEL/0.2 type=GET_STATUS rid=r2 sid=c"))
	if st.Type != "STATUS" || st.Fields["algo"] != "none" || st.Fields["role"] != "standalone" {
		t.Fatalf("%+v", st)
	}
	m := decode(t, h.Handle("SENTINEL/0.2 type=GET_METRICS rid=r3 sid=c"))
	if m.Type != "METRICS" || m.Fields["accepted"] != "3" || m.Fields["v2_requests"] != "3" {
		t.Fatalf("%+v", m)
	}
	if r := decode(t, h.Handle("SENTINEL/0.2 type=PONG rid=r4 sid=c")); r.Fields["code"] != "UNEXPECTED_TYPE" {
		t.Fatalf("%+v", r)
	}
	if r := decode(t, h.Handle("SENTINEL/0.2 type=GET_EVENTS rid=r5 sid=c from=0 limit=10")); r.Fields["code"] != "NOT_IMPLEMENTED" {
		t.Fatalf("%+v", r)
	}
}

func TestSubmitNeverAcknowledgesWithoutConsensus(t *testing.T) {
	h := newTestHandler(t, false)
	ev, _ := protocol.NewEvent("evt-1", "sim-1", 1, "synthetic.detection", nil)
	for i := 0; i < 20; i++ {
		req := protocol.MustEnvelope("SUBMIT_EVENT", protocol.NewRequestID(), "c", map[string]string{"event": ev.Canonical()})
		body, _ := protocol.Encode(req)
		r := decode(t, h.Handle(body))
		if r.Type != "ERROR" || r.Fields["code"] != "NOT_IMPLEMENTED" || r.RID != req.RID {
			t.Fatalf("%+v", r)
		}
	}
	bad, _ := protocol.PercentEncode("eid=e1 etype=BAD schema=1 src=s ts=1")
	r := decode(t, h.Handle("SENTINEL/0.2 type=SUBMIT_EVENT rid=r9 sid=c event="+bad))
	if r.Fields["code"] != "INVALID_FIELD" || r.RID != "r9" {
		t.Fatalf("%+v", r)
	}
}

func TestInvalidMessagesGetCorrelatedErrors(t *testing.T) {
	h := newTestHandler(t, false)
	cases := map[string]string{
		"SENTINEL/0.2 type=PING rid=r1 sid=a sid=b": "DUPLICATE_FIELD",
		"SENTINEL/0.2 type=PING rid=r1 sid=%61":     "NON_CANONICAL",
		"SENTINEL/0.2 type=PING rid=r1 sid=%4":      "MALFORMED",
		"SENTINEL/0.3 type=PING rid=r1 sid=a":       "UNSUPPORTED_VERSION",
	}
	for in, want := range cases {
		r := decode(t, h.Handle(in))
		if r.Fields["code"] != want || r.RID != "r1" {
			t.Errorf("%q -> %+v, se esperaba %s", in, r, want)
		}
	}
}

func TestV1OnlyMode(t *testing.T) {
	h := newTestHandler(t, true)
	if got := h.Handle("SENTINEL/0.2 type=PING rid=r1 sid=c"); got != "ERROR UNKNOWN_COMMAND" {
		t.Fatalf("%q", got)
	}
	if !strings.HasPrefix(newTestHandler(t, false).Handle("SENTINEL/0.2 type=PING rid=r1 sid=c"), "SENTINEL/0.2") {
		t.Fatal("modo normal sin v0.2")
	}
}
