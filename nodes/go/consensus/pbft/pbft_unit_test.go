package pbft

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"sentinel-concurrent/nodes/go/config"
	"sentinel-concurrent/nodes/go/protocol"
)

func unitSetup(t *testing.T) (*Config, map[string]*Keyring) {
	t.Helper()
	dir := t.TempDir()
	ids := []string{"p1", "p2", "p3", "p4"}
	if err := GenerateKeys(dir, ids, false); err != nil {
		t.Fatal(err)
	}
	var members []config.Member
	for i, id := range ids {
		members = append(members, config.Member{ID: id, Host: "127.0.0.1", Port: 30000 + i, Lang: "go", DataDir: dir})
	}
	cl := &config.Cluster{Name: "unit", Algo: "pbft", Members: members, Timeouts: config.TimeoutDefaults}
	cfg, err := FromCluster(cl, "p1")
	if err != nil {
		t.Fatal(err)
	}
	krs := map[string]*Keyring{}
	for _, id := range ids {
		if krs[id], err = LoadKeyring(dir, id, ids); err != nil {
			t.Fatal(err)
		}
	}
	return cfg, krs
}

func sign(kr *Keyring, cfg *Config, typ string, v, n int64, d string) []byte {
	return kr.Sign(MsgBytes(cfg.Cluster, typ, v, n, d, kr.Self))
}

func TestPB01_KeysPerReplica(t *testing.T) {
	dir := t.TempDir()
	ids := []string{"p1", "p2", "p3", "p4"}
	if err := GenerateKeys(dir, ids, false); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, id := range ids {
		b, _ := os.ReadFile(filepath.Join(dir, id+".key"))
		if seen[string(b)] {
			t.Fatal("dos réplicas comparten clave privada")
		}
		seen[string(b)] = true
	}
	if err := GenerateKeys(dir, ids, false); err == nil {
		t.Fatal("regeneró claves existentes sin -force")
	}
	// Una privada que no corresponde a su pública se rechaza.
	k2, _ := os.ReadFile(filepath.Join(dir, "p2.key"))
	os.WriteFile(filepath.Join(dir, "p1.key"), k2, 0o600)
	if _, err := LoadKeyring(dir, "p1", ids); err == nil {
		t.Fatal("aceptó una clave privada ajena")
	}
}

func TestPB02_SignatureBindsAllFields(t *testing.T) {
	cfg, krs := unitSetup(t)
	d := Digest("x")
	sig := sign(krs["p2"], cfg, TPrepare, 3, 7, d)
	if !krs["p1"].Verify("p2", MsgBytes(cfg.Cluster, TPrepare, 3, 7, d, "p2"), sig) {
		t.Fatal("firma válida rechazada")
	}
	cases := [][]byte{
		MsgBytes("otro", TPrepare, 3, 7, d, "p2"), MsgBytes(cfg.Cluster, TCommit, 3, 7, d, "p2"),
		MsgBytes(cfg.Cluster, TPrepare, 4, 7, d, "p2"), MsgBytes(cfg.Cluster, TPrepare, 3, 8, d, "p2"),
		MsgBytes(cfg.Cluster, TPrepare, 3, 7, Digest("y"), "p2"), MsgBytes(cfg.Cluster, TPrepare, 3, 7, d, "p3"),
	}
	for i, b := range cases {
		if krs["p1"].Verify("p2", b, sig) || krs["p1"].Verify("p3", b, sig) {
			t.Fatalf("la firma no cubre el campo %d", i)
		}
	}
}

func TestPB03_MessageCodec(t *testing.T) {
	cfg, krs := unitSetup(t)
	body := "rid1 x"
	m := &Msg{Type: TPrePrepare, Cluster: cfg.Cluster, View: 2, Seq: 9, Digest: Digest(body), Sender: "p3", Body: body}
	m.Sig = krs["p3"].Sign(m.SignedBytes())
	back, err := DecodeMsg(m.Encode())
	if err != nil || back.Body != body || back.View != 2 || back.Seq != 9 || !krs["p1"].Verify("p3", back.SignedBytes(), back.Sig) {
		t.Fatalf("ida y vuelta: %v", err)
	}
	// Cuerpo que no corresponde al resumen.
	bad := strings.Replace(m.Encode(), " d="+m.Digest, " d="+Digest("otro"), 1)
	if _, err := DecodeMsg(bad); err == nil {
		t.Fatal("aceptó resumen distinto del cuerpo")
	}
	for _, s := range []string{"", "PBFT/1", "PBFT/2 t=PREPARE", "PBFT/1 t=XX c=a v=1 n=1 d=" + Digest("a") + " s=p1 b=- g=AA=="} {
		if _, err := DecodeMsg(s); err == nil {
			t.Fatalf("aceptó %q", s)
		}
	}
}

func TestPB04_CertificateRules(t *testing.T) {
	cfg, krs := unitSetup(t)
	d := Digest("b")
	c := Cert{}
	for _, id := range []string{"p1", "p2", "p3"} {
		c[id] = sign(krs[id], cfg, TCommit, 0, 1, d)
	}
	if err := VerifyCert(cfg, krs["p4"], TCommit, 0, 1, d, c, 3); err != nil {
		t.Fatal(err)
	}
	delete(c, "p3")
	if err := VerifyCert(cfg, krs["p4"], TCommit, 0, 1, d, c, 3); err == nil {
		t.Fatal("aceptó un certificado con 2f firmas")
	}
	c["p3"] = sign(krs["p3"], cfg, TCommit, 0, 2, d)
	if err := VerifyCert(cfg, krs["p4"], TCommit, 0, 1, d, c, 3); err == nil {
		t.Fatal("aceptó una firma de otra secuencia")
	}
	if _, err := DecodeCert("p1:AA==,p1:AA=="); err == nil {
		t.Fatal("aceptó un firmante repetido")
	}
	c["p9"] = []byte("x")
	if err := VerifyCert(cfg, krs["p4"], TCommit, 0, 1, d, c, 3); err == nil {
		t.Fatal("aceptó un firmante ajeno")
	}
}

func TestPB05_PreparedCertificate(t *testing.T) {
	cfg, krs := unitSetup(t)
	d := Digest("b")
	c := Cert{"p1": sign(krs["p1"], cfg, TPrePrepare, 0, 1, d), "p2": sign(krs["p2"], cfg, TPrepare, 0, 1, d),
		"p3": sign(krs["p3"], cfg, TPrepare, 0, 1, d)}
	if err := VerifyPrepared(cfg, krs["p4"], 0, 1, d, c); err != nil {
		t.Fatal(err)
	}
	delete(c, "p3")
	if err := VerifyPrepared(cfg, krs["p4"], 0, 1, d, c); err == nil {
		t.Fatal("preparado con 1 PREPARE")
	}
	// El PREPARE del primario no cuenta como respaldo.
	c["p1"] = sign(krs["p1"], cfg, TPrepare, 0, 1, d)
	c["p3"] = sign(krs["p3"], cfg, TPrepare, 0, 1, d)
	if err := VerifyPrepared(cfg, krs["p4"], 0, 1, d, c); err == nil {
		t.Fatal("aceptó sin PRE_PREPARE del primario")
	}
}

func TestPB06_NewViewPlan(t *testing.T) {
	a, b := Digest("a"), Digest("b")
	vcs := []*VCInfo{
		{Sender: "p1", H: 16, HDigest: Digest("s16"), P: map[int64]PEntry{17: {Seq: 17, View: 0, Digest: a}, 19: {Seq: 19, View: 0, Digest: a}}},
		{Sender: "p2", H: 0, P: map[int64]PEntry{17: {Seq: 17, View: 1, Digest: b}}},
		{Sender: "p3", H: 16, HDigest: Digest("s16"), P: map[int64]PEntry{}},
	}
	p := ComputeNewView(vcs)
	if p.MinS != 16 || p.MaxS != 19 || p.O[17] != b || p.O[18] != NoopDigest || p.O[19] != a {
		t.Fatalf("plan inesperado: %+v", p)
	}
}

func TestPB07_NewViewTamperDetected(t *testing.T) {
	plan := NewViewPlan{MinS: 0, MaxS: 2, O: map[int64]string{1: Digest("a"), 2: NoopDigest}}
	body := EncodeNV(plan, map[string]string{"p1": Digest("v1"), "p2": Digest("v2"), "p3": Digest("v3")})
	nv, err := ParseNV(body)
	if err != nil || !SamePlan(nv.Plan, plan) || len(nv.VC) != 3 {
		t.Fatalf("NEW_VIEW: %v", err)
	}
	tampered := strings.Replace(body, "O 2 "+NoopDigest, "O 2 "+Digest("z"), 1)
	nv2, _ := ParseNV(tampered)
	if SamePlan(nv2.Plan, plan) {
		t.Fatal("no detectó un O alterado")
	}
	if _, err := ParseNV(strings.Replace(body, "O 2", "O 3", 1)); err == nil {
		t.Fatal("aceptó un O no continuo")
	}
}

func TestPB08_WALCorruption(t *testing.T) {
	dir := t.TempDir()
	w, _, err := OpenWAL(dir, "c", "p1")
	if err != nil {
		t.Fatal(err)
	}
	w.Append("CP 1 a b", "VIEW 2")
	w.Close()
	path := filepath.Join(dir, WALFile)
	data, _ := os.ReadFile(path)
	// Cola incompleta: se descarta solo el último registro.
	os.WriteFile(path, data[:len(data)-3], 0o644)
	w, recs, err := OpenWAL(dir, "c", "p1")
	if err != nil || len(recs) != 1 || !w.TornTail {
		t.Fatalf("cola incompleta: %v %v", err, recs)
	}
	w.Close()
	// CRC incorrecto en medio: archivo dañado.
	bad := append([]byte(nil), data...)
	bad[len(bad)-1] ^= 0xFF
	os.WriteFile(path, bad, 0o644)
	if _, _, err := OpenWAL(dir, "c", "p1"); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("CRC: %v", err)
	}
	// Largo alterado: dañado, no "incompleto".
	bad = append([]byte(nil), data...)
	binary.BigEndian.PutUint32(bad[0:], 3)
	os.WriteFile(path, bad, 0o644)
	if _, _, err := OpenWAL(dir, "c", "p1"); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("largo: %v", err)
	}
	// El WAL de otra réplica se rechaza.
	os.WriteFile(path, data, 0o644)
	if _, _, err := OpenWAL(dir, "c", "p2"); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("otra réplica: %v", err)
	}
}

func mkEv(t *testing.T, eid, n string) *protocol.Event {
	e, err := protocol.NewEvent(eid, "sim", 1700000000000, "synthetic.test", map[string]string{"n": n})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestPB09_StateMachineDedupAndHistory(t *testing.T) {
	sm := NewStateMachine()
	a, b := mkEv(t, "e1", "1"), mkEv(t, "e2", "2")
	r := sm.ApplyBatch(1, []Request{{RID: "r1", Event: a}, {RID: "r2", Event: b}, {RID: "r3", Event: a},
		{RID: "r4", Event: mkEv(t, "e1", "otro")}, {RID: "r1", Event: mkEv(t, "e3", "3")}})
	want := []string{Applied, Applied, Duplicate, EIDConflict, RIDConflict}
	for i, w := range want {
		if r[i].Outcome != w {
			t.Fatalf("solicitud %d: %s, se esperaba %s", i, r[i].Outcome, w)
		}
	}
	if r[2].Index != 1 {
		t.Fatal("el duplicado no devolvió el índice original")
	}
	// Recalculamos el hash del historial con la regla de Java.
	h := sha256.Sum256([]byte("SENTINEL-HISTORY/1"))
	for i, e := range []*protocol.Event{a, b} {
		x := sha256.New()
		x.Write(h[:])
		x.Write([]byte(strconv.Itoa(i+1) + " " + e.EID + " " + e.SHA256() + "\n"))
		copy(h[:], x.Sum(nil))
	}
	if sm.Stats().HistoryHash != hex.EncodeToString(h[:]) {
		t.Fatal("el hash del historial no sigue la regla común")
	}
	sm2 := NewStateMachine()
	sm2.ApplyBatch(1, []Request{{RID: "r1", Event: a}, {RID: "r2", Event: b}, {RID: "r3", Event: a},
		{RID: "r4", Event: mkEv(t, "e1", "otro")}, {RID: "r1", Event: mkEv(t, "e3", "3")}})
	if sm2.Stats().StateHash != sm.Stats().StateHash {
		t.Fatal("la máquina de estado no es determinista")
	}
}

func TestPB10_BatchCodec(t *testing.T) {
	a := mkEv(t, "e1", "1")
	reqs, err := DecodeBatch(EncodeBatch([]Request{{RID: "r1", Event: a}}))
	if err != nil || len(reqs) != 1 || reqs[0].Event.Canonical() != a.Canonical() {
		t.Fatalf("lote: %v", err)
	}
	if r, err := DecodeBatch(NoopBody); err != nil || r != nil {
		t.Fatal("NOOP inválido")
	}
	for _, b := range []string{"sin-evento", "r1 eid=x", " " + a.Canonical()} {
		if _, err := DecodeBatch(b); err == nil {
			t.Fatalf("aceptó %q", b)
		}
	}
}

func TestPB11_ConfigQuorum(t *testing.T) {
	cfg, _ := unitSetup(t)
	if cfg.N != 4 || cfg.F != 1 || cfg.Quorum() != 3 {
		t.Fatalf("n=%d f=%d q=%d", cfg.N, cfg.F, cfg.Quorum())
	}
	if cfg.Primary(0) != "p1" || cfg.Primary(1) != "p2" || cfg.Primary(5) != "p2" {
		t.Fatal("rotación de primario incorrecta")
	}
	cl := &config.Cluster{Name: "x", Algo: "pbft", Members: cfg.Members[:3], Timeouts: config.TimeoutDefaults}
	if _, err := FromCluster(cl, "p1"); err == nil {
		t.Fatal("aceptó 3 réplicas")
	}
	cl = &config.Cluster{Name: "x", Algo: "raft", Members: cfg.Members, Timeouts: config.TimeoutDefaults}
	if _, err := FromCluster(cl, "p1"); err == nil {
		t.Fatal("aceptó algo=raft")
	}
}

func TestPB12_CheckAckRejectsForgery(t *testing.T) {
	cfg, krs := unitSetup(t)
	e := mkEv(t, "e1", "1")
	d := Digest("lote")
	cert := Cert{}
	for _, id := range []string{"p1", "p2", "p3"} {
		cert[id] = sign(krs[id], cfg, TCommit, 0, 5, d)
	}
	mk := func(signer *Keyring, from string, c Cert) *protocol.Envelope {
		sig := signer.Sign(ReplyBytes(cfg.Cluster, from, 0, 5, 1, e.EID, e.SHA256()))
		return protocol.MustEnvelope("ACK_COMMITTED", "r1", from, map[string]string{"eid": e.EID, "hash": e.SHA256(),
			"index": "1", "x_seq": "5", "x_view": "0", "x_digest": d, "x_cert": c.Encode(), "x_sig": b64(sig)})
	}
	if _, err := CheckAck(cfg, krs["p1"], "p2", mk(krs["p2"], "p2", cert)); err != nil {
		t.Fatal(err)
	}
	if _, err := CheckAck(cfg, krs["p1"], "p2", mk(krs["p4"], "p2", cert)); err == nil {
		t.Fatal("aceptó una respuesta firmada por otra réplica")
	}
	small := Cert{"p1": cert["p1"], "p2": cert["p2"]}
	if _, err := CheckAck(cfg, krs["p1"], "p2", mk(krs["p2"], "p2", small)); err == nil {
		t.Fatal("aceptó un certificado con 2f firmas")
	}
	if _, err := CheckAck(cfg, krs["p1"], "p3", mk(krs["p2"], "p2", cert)); err == nil {
		t.Fatal("aceptó una respuesta con sid distinto")
	}
}

func TestPB13_FrameLimits(t *testing.T) {
	cfg, krs := unitSetup(t)
	// Un lote lleno no supera la trama de 65 536 bytes.
	var reqs []Request
	size := 0
	for i := 0; size < cfg.BatchBytes; i++ {
		e := mkEv(t, "e"+strconv.Itoa(i), strings.Repeat("x", 300))
		reqs = append(reqs, Request{RID: "rid-" + strconv.Itoa(i), Event: e})
		size += len(e.Canonical()) + 10
	}
	m := &Msg{Type: TPrePrepare, Cluster: cfg.Cluster, View: 0, Seq: 1, Sender: "p1", Body: EncodeBatch(reqs)}
	m.Digest = Digest(m.Body)
	m.Sig = krs["p1"].Sign(m.SignedBytes())
	if len(m.Encode()) > MaxFrame {
		t.Fatalf("PRE_PREPARE de %d bytes", len(m.Encode()))
	}
	// Un VIEW_CHANGE con la ventana completa tampoco.
	var p []PEntry
	for s := int64(1); s <= cfg.Window; s++ {
		c := Cert{"p1": sign(krs["p1"], cfg, TPrePrepare, 0, s, NoopDigest), "p2": sign(krs["p2"], cfg, TPrepare, 0, s, NoopDigest),
			"p3": sign(krs["p3"], cfg, TPrepare, 0, s, NoopDigest), "p4": sign(krs["p4"], cfg, TPrepare, 0, s, NoopDigest)}
		p = append(p, PEntry{Seq: s, View: 0, Digest: NoopDigest, Cert: c})
	}
	vc := &Msg{Type: TViewChange, Cluster: cfg.Cluster, View: 1, Seq: 0, Sender: "p2", Body: EncodeVC(0, NoopDigest, nil, p)}
	vc.Digest = Digest(vc.Body)
	if len(vc.Encode()) > MaxFrame {
		t.Fatalf("VIEW_CHANGE de %d bytes", len(vc.Encode()))
	}
}

func TestPB14_ViewChangeValidation(t *testing.T) {
	cfg, krs := unitSetup(t)
	d := Digest("b")
	good := Cert{"p1": sign(krs["p1"], cfg, TPrePrepare, 0, 3, d), "p2": sign(krs["p2"], cfg, TPrepare, 0, 3, d),
		"p3": sign(krs["p3"], cfg, TPrepare, 0, 3, d)}
	mk := func(body string) *Msg {
		m := &Msg{Type: TViewChange, Cluster: cfg.Cluster, View: 1, Seq: 0, Sender: "p2", Body: body}
		m.Digest = Digest(body)
		return m
	}
	if _, err := ParseVC(cfg, krs["p1"], mk(EncodeVC(0, NoopDigest, nil, []PEntry{{Seq: 3, View: 0, Digest: d, Cert: good}}))); err != nil {
		t.Fatal(err)
	}
	bad := Cert{"p1": good["p1"], "p2": good["p2"], "p3": sign(krs["p3"], cfg, TPrepare, 0, 3, Digest("otro"))}
	if _, err := ParseVC(cfg, krs["p1"], mk(EncodeVC(0, NoopDigest, nil, []PEntry{{Seq: 3, View: 0, Digest: d, Cert: bad}}))); err == nil {
		t.Fatal("aceptó un certificado preparado falso")
	}
	if _, err := ParseVC(cfg, krs["p1"], mk(EncodeVC(0, NoopDigest, nil, []PEntry{{Seq: cfg.Window + 1, View: 0, Digest: d, Cert: good}}))); err == nil {
		t.Fatal("aceptó una entrada fuera de la ventana")
	}
	// Checkpoint sin 2f+1 firmas.
	ck := Cert{"p1": sign(krs["p1"], cfg, TCheckpoint, 0, 16, d)}
	m := mk(EncodeVC(16, d, ck, nil))
	m.Seq = 16
	if _, err := ParseVC(cfg, krs["p1"], m); err == nil {
		t.Fatal("aceptó un checkpoint sin prueba")
	}
}
