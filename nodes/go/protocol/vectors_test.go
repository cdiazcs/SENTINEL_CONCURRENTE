package protocol

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// vectorsDir apunta a common/test-vectors/v02-draft desde nodes/go/protocol (directorio de go test).
var vectorsDir = filepath.Join("..", "..", "..", "common", "test-vectors", "v02-draft")

func readRows(t *testing.T, name string) [][]string {
	t.Helper()
	f, err := os.Open(filepath.Join(vectorsDir, name))
	if err != nil {
		t.Fatalf("no se pudo abrir %s: %v", name, err)
	}
	defer f.Close()
	var rows [][]string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<22)
	for sc.Scan() {
		line := strings.TrimRight(sc.Text(), "\r")
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		rows = append(rows, strings.Split(line, "\t"))
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return rows
}

func unhex(t *testing.T, h string) string {
	t.Helper()
	if h == "-" {
		return ""
	}
	b, err := hex.DecodeString(h)
	if err != nil {
		t.Fatalf("hex inválido %q: %v", h, err)
	}
	return string(b)
}

func fieldsCol(t *testing.T, col string) map[string]string {
	out := map[string]string{}
	if col == "-" {
		return out
	}
	for _, item := range strings.Split(col, ",") {
		kv := strings.SplitN(item, ":", 2)
		out[kv[0]] = unhex(t, kv[1])
	}
	return out
}

func sameMap(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func code(err *Error) string {
	if err == nil {
		return "<sin error>"
	}
	return string(err.Code)
}

var vectorCount = map[string]int{}

func TestPercentValid(t *testing.T) {
	rows := readRows(t, "percent-valid.tsv")
	for _, r := range rows {
		text := unhex(t, r[1])
		enc, err := PercentEncode(text)
		if err != nil || enc != r[2] {
			t.Errorf("%s: encode=%q err=%v, se esperaba %q", r[0], enc, err, r[2])
		}
		dec, derr := PercentDecode(r[2])
		if derr != nil || dec != text {
			t.Errorf("%s: decode=%q err=%v", r[0], dec, derr)
		}
	}
	vectorCount["percent-valid"] = len(rows)
}

func TestPercentInvalid(t *testing.T) {
	rows := readRows(t, "percent-invalid.tsv")
	for _, r := range rows {
		_, err := PercentDecode(unhex(t, r[1]))
		if code(err) != r[2] {
			t.Errorf("%s: código %s, se esperaba %s", r[0], code(err), r[2])
		}
	}
	vectorCount["percent-invalid"] = len(rows)
}

func TestEnvelopeValid(t *testing.T) {
	rows := readRows(t, "envelope-valid.tsv")
	for _, r := range rows {
		body, frameHex, typ, rid, sid := r[1], r[2], r[3], r[4], r[5]
		if rid == "-" {
			rid = ""
		}
		fields := fieldsCol(t, r[6])
		env, err := Decode(body)
		if err != nil {
			t.Errorf("%s: decode falló: %v", r[0], err)
			continue
		}
		if env.Type != typ || env.RID != rid || env.SID != sid || !sameMap(env.Fields, fields) {
			t.Errorf("%s: decodificación distinta: %+v", r[0], env)
		}
		built, berr := NewEnvelope(typ, rid, sid, fields)
		if berr != nil {
			t.Errorf("%s: NewEnvelope: %v", r[0], berr)
			continue
		}
		enc, eerr := Encode(built)
		if eerr != nil || enc != body {
			t.Errorf("%s: codificación distinta (err=%v)", r[0], eerr)
		}
		frame := make([]byte, 4+len(body))
		binary.BigEndian.PutUint32(frame, uint32(len(body)))
		copy(frame[4:], body)
		if hex.EncodeToString(frame) != frameHex {
			t.Errorf("%s: trama distinta", r[0])
		}
	}
	vectorCount["envelope-valid"] = len(rows)
}

func TestEnvelopeInvalid(t *testing.T) {
	rows := readRows(t, "envelope-invalid.tsv")
	for _, r := range rows {
		body := unhex(t, r[1])
		wantRID := r[3]
		if wantRID == "-" {
			wantRID = ""
		}
		_, err := Decode(body)
		if code(err) != r[2] {
			t.Errorf("%s: código %s, se esperaba %s", r[0], code(err), r[2])
			continue
		}
		if err.RequestID != wantRID {
			t.Errorf("%s: rid recuperable %q, se esperaba %q", r[0], err.RequestID, wantRID)
		}
	}
	vectorCount["envelope-invalid"] = len(rows)
}

func TestEventValid(t *testing.T) {
	rows := readRows(t, "event-valid.tsv")
	for _, r := range rows {
		canon, sha := r[1], r[2]
		ev, err := DecodeEvent(canon)
		if err != nil {
			t.Errorf("%s: %v", r[0], err)
			continue
		}
		ts, _ := strconv.ParseInt(r[5], 10, 64)
		schema, _ := strconv.Atoi(r[7])
		payload := fieldsCol(t, r[8])
		if ev.EID != r[3] || ev.Src != r[4] || ev.TS != ts || ev.EType != r[6] || ev.Schema != schema || !sameMap(ev.Payload, payload) {
			t.Errorf("%s: campos distintos: %+v", r[0], ev)
		}
		built, berr := NewEvent(r[3], r[4], ts, r[6], payload)
		if berr != nil || built.Canonical() != canon {
			t.Errorf("%s: forma canónica distinta (err=%v)", r[0], berr)
			continue
		}
		if built.SHA256() != sha {
			t.Errorf("%s: sha256 %s, se esperaba %s", r[0], built.SHA256(), sha)
		}
	}
	vectorCount["event-valid"] = len(rows)
}

func TestEventInvalid(t *testing.T) {
	rows := readRows(t, "event-invalid.tsv")
	for _, r := range rows {
		_, err := DecodeEvent(unhex(t, r[1]))
		if code(err) != r[2] {
			t.Errorf("%s: código %s, se esperaba %s", r[0], code(err), r[2])
		}
	}
	vectorCount["event-invalid"] = len(rows)
}

func TestCorrelation(t *testing.T) {
	rows := readRows(t, "correlation.tsv")
	for _, r := range rows {
		reqEnv, err := Decode(r[1])
		if err != nil {
			t.Errorf("%s: petición inválida: %v", r[0], err)
			continue
		}
		verdict, _, _ := Correlate(reqEnv, r[2])
		if verdict != r[3] {
			t.Errorf("%s: veredicto %s, se esperaba %s", r[0], verdict, r[3])
		}
	}
	vectorCount["correlation"] = len(rows)
}

// TestVectorTotal se ejecuta al final (orden de declaración) y exige los 148 casos del oráculo.
func TestVectorTotal(t *testing.T) {
	total := 0
	for _, n := range vectorCount {
		total += n
	}
	if len(vectorCount) == 7 && total != 148 {
		t.Fatalf("se esperaban 148 casos, hay %d (%v)", total, vectorCount)
	}
	t.Logf("vectores v0.2 verificados en Go: %d %v", total, vectorCount)
}
