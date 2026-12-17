package protocol

import (
	"strings"
	"testing"
)

func TestRoundTripUnicodePayload(t *testing.T) {
	ev, err := NewEvent("evt-x", "sim-1", 0, "synthetic.detection", map[string]string{"note": "ñandú 日本 😀 a=b%c"})
	if err != nil {
		t.Fatal(err)
	}
	back, derr := DecodeEvent(ev.Canonical())
	if derr != nil || back.Canonical() != ev.Canonical() {
		t.Fatalf("ida y vuelta del evento: %v", derr)
	}
	env := MustEnvelope("SUBMIT_EVENT", "r-1", "c-1", map[string]string{"event": ev.Canonical()})
	body, eerr := Encode(env)
	if eerr != nil {
		t.Fatal(eerr)
	}
	got, gerr := Decode(body)
	if gerr != nil || got.Fields["event"] != ev.Canonical() || got.RID != "r-1" {
		t.Fatalf("ida y vuelta del mensaje: %v %+v", gerr, got)
	}
}

func TestKnownHashMatchesJavaAndPython(t *testing.T) {
	ev, err := NewEvent("evt-0002", "sim-cam-2", 1767225601234, "synthetic.detection",
		map[string]string{"conf": "0.9000", "zone": "lab-1"})
	if err != nil {
		t.Fatal(err)
	}
	if ev.SHA256() != "13476350440dfb582cf2caa43345a5994a0f367fee01ec63bd4872325c3e48ff" {
		t.Fatalf("hash %s", ev.SHA256())
	}
}

func TestTooLargeOnEncode(t *testing.T) {
	env := MustEnvelope("ERROR", "", "n1", map[string]string{"code": "INTERNAL", "x_pad": strings.Repeat("a", 65536)})
	if _, err := Encode(env); err == nil || err.Code != TooLarge {
		t.Fatalf("se esperaba TOO_LARGE, obtuvo %v", err)
	}
}

func TestDuplicateKeyKeepsRecoverableRID(t *testing.T) {
	_, err := Decode("SENTINEL/0.2 type=PING rid=r9 sid=a sid=b")
	if err == nil || err.Code != DuplicateField || err.RequestID != "r9" {
		t.Fatalf("obtuvo %+v", err)
	}
}

func TestInvalidEventInsideMessage(t *testing.T) {
	inner, _ := PercentEncode("eid=e etype=X schema=1 src=s ts=1")
	_, err := Decode("SENTINEL/0.2 type=SUBMIT_EVENT rid=r1 sid=c event=" + inner)
	if err == nil || err.Code != InvalidField || err.RequestID != "r1" {
		t.Fatalf("obtuvo %+v", err)
	}
}

func TestAllowedResponsesAndIdempotence(t *testing.T) {
	if !AllowedResponses("SUBMIT_EVENT")["NOT_LEADER"] || AllowedResponses("PING")["NOT_LEADER"] {
		t.Fatal("NOT_LEADER solo para escrituras")
	}
	if len(AllowedResponses("PONG")) != 0 {
		t.Fatal("un tipo de respuesta no tiene respuestas permitidas")
	}
	if !IsIdempotent("GET_EVENTS") || IsIdempotent("SUBMIT_EVENT") || !IsWrite("SUBMIT_EVENT") {
		t.Fatal("idempotencia incorrecta")
	}
}

func TestTruncateUTF8DoesNotSplitRunes(t *testing.T) {
	s := strings.Repeat("ñ", 300)
	got := TruncateUTF8(s, 512)
	if len(got) != 512 || strings.ContainsRune(got, 0xFFFD) {
		t.Fatalf("longitud %d", len(got))
	}
	if TruncateUTF8("abc", 2) != "ab" {
		t.Fatal("ascii")
	}
}

func TestNewRequestIDIsUUIDv4(t *testing.T) {
	a, b := NewRequestID(), NewRequestID()
	if a == b || len(a) != 36 || a[14] != '4' || !IsID(a) {
		t.Fatalf("rid inválido: %s %s", a, b)
	}
}
