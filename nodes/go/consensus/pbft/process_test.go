package pbft

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"sentinel-concurrent/nodes/go/protocol"
	"sentinel-concurrent/nodes/go/transport"
)

// Todas estas pruebas lanzan 4 procesos pbft independientes con TCP real y directorios separados.

func started(t *testing.T) *cluster {
	if testing.Short() {
		t.Skip("prueba de procesos omitida con -short")
	}
	c := newCluster(t, 4)
	c.startAll("-lab-faults")
	return c
}

func TestPB15_StartupRoles(t *testing.T) {
	c := started(t)
	for i := 0; i < 4; i++ {
		st := c.status(i)
		if st == nil || st["algo"] != "pbft" || st["x_view"] != "0" || st["x_primary"] != "p1" || st["x_quorum"] != "3" || st["x_f"] != "1" {
			t.Fatalf("%s: %v", c.id(i), st)
		}
		want := "replica"
		if i == 0 {
			want = "leader"
		}
		if st["role"] != want {
			t.Fatalf("%s role=%s", c.id(i), st["role"])
		}
	}
}

func TestPB16_CommitAtPrimaryVerified(t *testing.T) {
	c := started(t)
	a := c.submitOK(0, ev(t, "pb16"))
	if a.Index != 1 || a.Seq != 1 || a.View != 0 {
		t.Fatalf("ack inesperado %+v", a)
	}
}

func TestPB17_BackupForwardsToPrimary(t *testing.T) {
	c := started(t)
	c.submitOK(2, ev(t, "pb17"))
	if c.metric(2, "x_forwarded") < 1 || c.metric(2, "x_pre_prepare_sent") != 0 {
		t.Fatal("el respaldo no reenvió al primario o propuso por su cuenta")
	}
}

func TestPB18_ClientNeedsFPlusOneMatching(t *testing.T) {
	c := started(t)
	v := NewVerifier(c.cfg, c.kr, "pb18", 5*time.Second)
	defer v.Close()
	r, err := v.Submit(ev(t, "pb18"), protocol.NewRequestID(), 15*time.Second)
	if err != nil || len(r.Matching) < 2 {
		t.Fatalf("verificación f+1: %v %+v", err, r)
	}
}

func TestPB19_SameOrderOnAllReplicas(t *testing.T) {
	c := started(t)
	for i := 0; i < 100; i++ {
		c.submitOK(i%4, ev(t, "pb19"))
	}
	waitFor(t, "convergencia", 10*time.Second, func() bool { return c.converged(allIdx(4), 100) })
	ref := c.eventsOf(0)
	for i := 1; i < 4; i++ {
		got := c.eventsOf(i)
		if strings.Join(got, ",") != strings.Join(ref, ",") {
			t.Fatalf("%s tiene otro orden", c.id(i))
		}
	}
}

func TestPB20_ThreePhaseMetrics(t *testing.T) {
	c := started(t)
	for i := 0; i < 5; i++ {
		c.submitOK(0, ev(t, "pb20"))
	}
	waitFor(t, "ejecución", 5*time.Second, func() bool { return c.converged(allIdx(4), 5) })
	if c.metric(0, "x_pre_prepare_sent") < 1 || c.metric(0, "x_prepare_sent") != 0 {
		t.Fatal("el primario debe enviar PRE_PREPARE y no PREPARE")
	}
	for i := 1; i < 4; i++ {
		if c.metric(i, "x_prepare_sent") < 1 || c.metric(i, "x_commit_sent") < 1 || c.metric(i, "x_wal_syncs") < 2 {
			t.Fatalf("%s no recorrió las tres fases con WAL", c.id(i))
		}
	}
}

func TestPB21_Deduplication(t *testing.T) {
	c := started(t)
	e := ev(t, "pb21")
	rid := protocol.NewRequestID()
	r1, _ := c.submit(0, e, rid)
	r2, _ := c.submit(1, e, rid)
	if r1.Type != "ACK_COMMITTED" || r2.Type != "ACK_COMMITTED" || r1.Fields["index"] != r2.Fields["index"] {
		t.Fatalf("reintento: %v / %v", r1, r2)
	}
	other, _ := protocol.NewEvent(e.EID, "sim-pbft", e.TS, "synthetic.pbft", map[string]string{"k": "distinto"})
	if r, _ := c.submit(0, other, protocol.NewRequestID()); r.Type != "ERROR" {
		t.Fatalf("mismo eid con otro contenido: %v", r.Type)
	}
	if r, _ := c.submit(0, ev(t, "pb21b"), rid); r.Type != "ERROR" {
		t.Fatalf("rid de otro evento: %v", r.Type)
	}
	waitFor(t, "un solo evento", 5*time.Second, func() bool { return c.converged(allIdx(4), 1) })
}

func TestPB22_StableCheckpoint(t *testing.T) {
	c := started(t)
	for i := 0; i < 40; i++ {
		c.submitOK(0, ev(t, "pb22"))
	}
	waitFor(t, "checkpoint estable", 10*time.Second, func() bool {
		for i := 0; i < 4; i++ {
			st := c.status(i)
			if st == nil || st["x_stable"] == "0" {
				return false
			}
		}
		return true
	})
}

func TestPB23_PrimaryCrashViewChange(t *testing.T) {
	c := started(t)
	c.submitOK(0, ev(t, "pb23"))
	c.kill(0)
	t0 := time.Now()
	r, err := c.submit(1, ev(t, "pb23b"), protocol.NewRequestID())
	for err == nil && r.Type == "ACK_PENDING" && time.Since(t0) < 20*time.Second {
		r, err = c.submit(1, ev(t, "pb23c"), protocol.NewRequestID())
	}
	if err != nil || r.Type != "ACK_COMMITTED" {
		t.Fatalf("sin confirmación tras la caída del primario: %v %v", err, r)
	}
	if _, err := CheckAck(c.cfg, c.kr, "p2", r); err != nil {
		t.Fatal(err)
	}
	t.Logf("cambio de vista y confirmación en %v", time.Since(t0))
	if p := c.primaryOf([]int{1, 2, 3}); p == "" || p == "p1" {
		t.Fatalf("primario tras la caída: %q", p)
	}
}

func TestPB24_BackupCrashContinues(t *testing.T) {
	c := started(t)
	c.kill(3)
	for i := 0; i < 10; i++ {
		c.submitOK(0, ev(t, "pb24"))
	}
	waitFor(t, "3 réplicas iguales", 5*time.Second, func() bool { return c.converged([]int{0, 1, 2}, 10) })
}

func TestPB25_NoCommitWithoutQuorum(t *testing.T) {
	c := started(t)
	c.submitOK(0, ev(t, "pb25"))
	c.kill(2)
	c.kill(3)
	r, err := c.submit(0, ev(t, "pb25b"), protocol.NewRequestID())
	if err != nil || r.Type != "ACK_PENDING" {
		t.Fatalf("con 2 de 4 debía quedar pendiente: %v %v", err, r)
	}
	for _, i := range []int{0, 1} {
		if st := c.status(i); st["x_events"] != "1" {
			t.Fatalf("%s confirmó sin quorum: %v", c.id(i), st["x_events"])
		}
	}
	c.start(2, "-lab-faults")
	c.start(3, "-lab-faults")
	waitFor(t, "confirmación al recuperar quorum", 20*time.Second, func() bool { return c.converged(allIdx(4), 2) })
}

func TestPB26_FullRestartRecovers(t *testing.T) {
	c := started(t)
	for i := 0; i < 30; i++ {
		c.submitOK(0, ev(t, "pb26"))
	}
	waitFor(t, "convergencia", 5*time.Second, func() bool { return c.converged(allIdx(4), 30) })
	before := c.status(0)["x_history"]
	c.stopAll()
	c.startAll("-lab-faults")
	for i := 0; i < 4; i++ {
		st := c.status(i)
		if st["x_events"] != "30" || st["x_history"] != before {
			t.Fatalf("%s tras reiniciar: %v", c.id(i), st)
		}
	}
	c.submitOK(0, ev(t, "pb26b"))
	waitFor(t, "sigue operando", 5*time.Second, func() bool { return c.converged(allIdx(4), 31) })
}

func TestPB27_LaggingReplicaCatchesUp(t *testing.T) {
	c := started(t)
	c.isolate(3)
	for i := 0; i < 60; i++ {
		c.submitOK(0, ev(t, "pb27"))
	}
	if st := c.status(3); st["x_events"] != "0" {
		t.Fatalf("la réplica aislada recibió eventos: %v", st["x_events"])
	}
	c.healAll()
	waitFor(t, "puesta al día", 15*time.Second, func() bool { return c.converged(allIdx(4), 60) })
	if c.metric(3, "x_fetched_batches") < 1 && c.metric(3, "x_batches_executed") < 1 {
		t.Fatal("no recuperó lotes")
	}
}

func TestPB28_RestartedReplicaAdoptsView(t *testing.T) {
	c := started(t)
	c.kill(3)
	c.kill(0)
	// Con p1 y p4 caídos no hay quorum; levantamos p4 y forzamos la vista nueva sin p1.
	c.start(3, "-lab-faults")
	c.submit(1, ev(t, "pb28"), protocol.NewRequestID())
	waitFor(t, "vista nueva", 20*time.Second, func() bool { return c.primaryOf([]int{1, 2, 3}) == "p2" })
	c.start(0, "-lab-faults")
	waitFor(t, "p1 adopta la vista", 15*time.Second, func() bool {
		st := c.status(0)
		return st != nil && st["x_view"] != "0" && st["x_status"] == "normal" && st["role"] == "replica"
	})
	c.submitOK(0, ev(t, "pb28b"))
	waitFor(t, "convergencia", 10*time.Second, func() bool { return c.converged(allIdx(4), 2) })
}

func TestPB29_SilentPrimaryReplaced(t *testing.T) {
	c := started(t)
	if r := c.lab(0, "byz=silent"); r != "OK" {
		t.Fatal(r)
	}
	t0 := time.Now()
	var r *protocol.Envelope
	waitFor(t, "confirmación con primario silencioso", 25*time.Second, func() bool {
		r, _ = c.submit(2, ev(t, "pb29"), protocol.NewRequestID())
		return r != nil && r.Type == "ACK_COMMITTED"
	})
	t.Logf("primario silencioso reemplazado en %v", time.Since(t0))
	if st := c.status(2); st["x_primary"] == "p1" {
		t.Fatal("p1 sigue siendo primario")
	}
}

func TestPB30_EquivocatingPrimary(t *testing.T) {
	c := started(t)
	c.lab(0, "byz=equivocate")
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c.submit(1+i, ev(t, "pb30"), protocol.NewRequestID())
		}(i)
	}
	wg.Wait()
	// Las réplicas correctas nunca ejecutan lotes distintos para la misma secuencia.
	waitFor(t, "réplicas correctas consistentes", 30*time.Second, func() bool {
		return c.converged([]int{1, 2, 3}, -1) && c.primaryOf([]int{1, 2, 3}) != "p1" && c.primaryOf([]int{1, 2, 3}) != ""
	})
	if c.metric(1, "x_equivocations")+c.metric(2, "x_equivocations")+c.metric(3, "x_equivocations") == 0 &&
		c.metric(1, "x_view_changes") == 0 {
		t.Fatal("no se detectó el primario bizantino")
	}
	c.submitOK(1, ev(t, "pb30b"))
	waitFor(t, "historial igual en las correctas", 10*time.Second, func() bool { return c.converged([]int{1, 2, 3}, 4) })
}

func TestPB31_BadSignaturesRejected(t *testing.T) {
	c := started(t)
	c.lab(3, "byz=bad-sig")
	for i := 0; i < 10; i++ {
		c.submitOK(0, ev(t, "pb31"))
	}
	bad := int64(0)
	for i := 0; i < 3; i++ {
		bad += c.metric(i, "x_bad_signature")
	}
	if bad == 0 {
		t.Fatal("nadie rechazó las firmas falsas de p4")
	}
	waitFor(t, "correctas iguales", 5*time.Second, func() bool { return c.converged([]int{0, 1, 2}, 10) })
}

func TestPB32_WrongDigestVotesIgnored(t *testing.T) {
	c := started(t)
	c.lab(3, "byz=wrong-digest")
	for i := 0; i < 10; i++ {
		c.submitOK(0, ev(t, "pb32"))
	}
	waitFor(t, "correctas iguales", 5*time.Second, func() bool { return c.converged([]int{0, 1, 2}, 10) })
}

func TestPB33_FakeReplyDetectedByClient(t *testing.T) {
	c := started(t)
	c.lab(3, "byz=fake-reply")
	r, _ := c.submit(3, ev(t, "pb33x"), protocol.NewRequestID())
	if r.Type != "ACK_COMMITTED" {
		t.Fatalf("el modo fake-reply no respondió: %v", r.Type)
	}
	if _, err := CheckAck(c.cfg, c.kr, "p4", r); err == nil {
		t.Fatal("el cliente aceptó una confirmación sin certificado")
	}
	v := NewVerifier(c.cfg, c.kr, "pb33", 5*time.Second)
	defer v.Close()
	res, err := v.Submit(ev(t, "pb33"), protocol.NewRequestID(), 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range res.Matching {
		if id == "p4" {
			t.Fatal("contó la respuesta falsa de p4")
		}
	}
	if _, ok := res.Invalid["p4"]; !ok {
		t.Fatal("no marcó a p4 como inválida")
	}
}

func rawRPC(c *cluster, i int, body string) string {
	t := transport.NewClient("127.0.0.1:" + strconv.Itoa(c.base+i+RPCOffset))
	t.ConnectTimeout, t.ReadTimeout = 500*time.Millisecond, 2*time.Second
	defer t.Close()
	r, err := t.Exchange(body, nil)
	if err != nil {
		return "ERR " + err.Error()
	}
	return r
}

func TestPB34_ForgedSenderRejected(t *testing.T) {
	c := started(t)
	krP4, err := LoadKeyring(c.keys, "p4", c.cfg.IDs())
	if err != nil {
		t.Fatal(err)
	}
	// p4 firma un PREPARE haciéndose pasar por p2.
	m := &Msg{Type: TPrepare, Cluster: "pbtest", View: 0, Seq: 1, Digest: Digest("x"), Sender: "p2"}
	m.Sig = krP4.Sign(m.SignedBytes())
	if r := rawRPC(c, 0, m.Encode()); !strings.Contains(r, "firma") {
		t.Fatalf("aceptó un emisor falsificado: %s", r)
	}
	if c.metric(0, "x_bad_signature") < 1 {
		t.Fatal("no contó la firma inválida")
	}
}

func TestPB35_ForeignSenderOrClusterRejected(t *testing.T) {
	c := started(t)
	krP4, _ := LoadKeyring(c.keys, "p4", c.cfg.IDs())
	m := &Msg{Type: TPrepare, Cluster: "otro", View: 0, Seq: 1, Digest: Digest("x"), Sender: "p4"}
	m.Sig = krP4.Sign(m.SignedBytes())
	if r := rawRPC(c, 0, m.Encode()); r == "OK" {
		t.Fatal("aceptó un mensaje de otro clúster")
	}
	m.Cluster, m.Sender = "pbtest", "p9"
	if r := rawRPC(c, 0, m.Encode()); r == "OK" {
		t.Fatal("aceptó un emisor ajeno")
	}
}

func TestPB36_StaleViewMessagesIgnored(t *testing.T) {
	c := started(t)
	c.kill(0)
	waitFor(t, "vista 1", 25*time.Second, func() bool {
		c.submit(1, ev(t, "pb36"), protocol.NewRequestID())
		return c.primaryOf([]int{1, 2, 3}) == "p2"
	})
	before := c.metric(1, "x_rejected_msgs")
	krP1, _ := LoadKeyring(c.keys, "p1", c.cfg.IDs())
	// El primario anterior reenvía un PRE_PREPARE de la vista 0.
	m := &Msg{Type: TPrePrepare, Cluster: "pbtest", View: 0, Seq: 30, Sender: "p1", Body: NoopBody}
	m.Digest = Digest(m.Body)
	m.Sig = krP1.Sign(m.SignedBytes())
	rawRPC(c, 1, m.Encode())
	if c.metric(1, "x_rejected_msgs") <= before {
		t.Fatal("no descartó el PRE_PREPARE de una vista vieja")
	}
}

func crashTest(t *testing.T, point string) {
	c := started(t)
	c.submitOK(0, ev(t, "crash"))
	if r := c.lab(2, "crash="+point); r != "OK" {
		t.Fatal(r)
	}
	c.submitOK(0, ev(t, "crash2"))
	waitFor(t, "caída en "+point, 5*time.Second, func() bool { return strings.Contains(c.logOf(2), "LAB-CRASH point="+point) })
	c.kill(2)
	c.start(2, "-lab-faults")
	c.submitOK(0, ev(t, "crash3"))
	waitFor(t, "convergencia tras la caída", 15*time.Second, func() bool { return c.converged(allIdx(4), 3) })
}

func TestPB37_CrashAfterPrePrepare(t *testing.T) { crashTest(t, "after-pre-prepare") }
func TestPB38_CrashAfterPrepare(t *testing.T)    { crashTest(t, "after-prepare") }
func TestPB39_CrashAfterCommit(t *testing.T)     { crashTest(t, "after-commit") }

func TestPB40_CorruptedWALRefusesStart(t *testing.T) {
	c := started(t)
	c.submitOK(0, ev(t, "pb40"))
	c.kill(1)
	path := filepath.Join(c.dir, "p2", WALFile)
	data, _ := os.ReadFile(path)
	data[20] ^= 0xFF
	os.WriteFile(path, data, 0o644)
	p := c.spawn(1, "-lab-faults")
	select {
	case code := <-p.done:
		if code != 3 {
			t.Fatalf("código %d, se esperaba 3", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("arrancó con un WAL dañado")
	}
}

func TestPB41_LabDisabledByDefault(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	c := newCluster(t, 4)
	c.startAll()
	if r := c.lab(0, "byz=silent"); !strings.Contains(r, "desactivado") {
		t.Fatalf("LAB sin -lab-faults: %s", r)
	}
	if r := c.lab(1, "crash=after-prepare"); !strings.Contains(r, "desactivado") {
		t.Fatalf("LAB sin -lab-faults: %s", r)
	}
}

func TestPB42_WrongPrivateKeyRefusesStart(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	c := newCluster(t, 4)
	k2, _ := os.ReadFile(filepath.Join(c.keys, "p2.key"))
	os.WriteFile(filepath.Join(c.keys, "p1.key"), k2, 0o600)
	p := c.spawn(0)
	select {
	case code := <-p.done:
		if code != 3 {
			t.Fatalf("código %d, se esperaba 3", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("arrancó con la clave de otra réplica")
	}
}

func TestPB43_PythonAndJavaClients(t *testing.T) {
	c := started(t)
	root := repoRoot()
	py := os.Getenv("SENTINEL_PYTHON")
	if py == "" {
		py = filepath.Join(root, ".venv", "Scripts", "python.exe")
		if runtime.GOOS != "windows" {
			py = "python3"
		}
		if err := exec.Command(py, "-c", "import sys").Run(); err != nil {
			py = "python"
		}
	}
	cmd := exec.Command(py, "-m", "nodes.python.client", c.addr(0), "submit-synthetic", "--count", "2")
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil || strings.Count(string(out), "type=ACK_COMMITTED") != 2 {
		t.Fatalf("cliente Python: %v %s", err, out)
	}
	java, err := exec.LookPath("java")
	if err != nil {
		t.Skip("java no disponible: PENDING")
	}
	if _, err := os.Stat(filepath.Join(root, "build", "java", "sentinel", "consensus", "raft", "RaftCli.class")); err != nil {
		t.Skip("build/java sin compilar: PENDING")
	}
	cmd = exec.Command(java, "-cp", filepath.Join(root, "build", "java"), "sentinel.consensus.raft.RaftCli", "--config", c.conf, "submit", "--count", "2")
	cmd.Dir = root
	out, err = cmd.CombinedOutput()
	if err != nil || strings.Count(string(out), "ACK_COMMITTED") < 2 {
		t.Fatalf("cliente Java: %v %s", err, out)
	}
	waitFor(t, "4 eventos en las 4 réplicas", 10*time.Second, func() bool { return c.converged(allIdx(4), 4) })
}

func TestPB44_PartitionedPrimaryRejoins(t *testing.T) {
	c := started(t)
	c.submitOK(0, ev(t, "pb44"))
	c.isolate(0)
	waitFor(t, "vista nueva sin p1", 25*time.Second, func() bool {
		r, _ := c.submit(1, ev(t, "pb44b"), protocol.NewRequestID())
		return r != nil && r.Type == "ACK_COMMITTED"
	})
	n := c.status(1)["x_events"]
	if st := c.status(0); st["x_events"] != "1" {
		t.Fatalf("p1 aislado confirmó: %v", st["x_events"])
	}
	c.healAll()
	waitFor(t, "p1 se reincorpora", 20*time.Second, func() bool {
		st := c.status(0)
		return st != nil && st["x_events"] == n && st["role"] == "replica" && st["x_status"] == "normal"
	})
	c.submitOK(0, ev(t, "pb44c"))
	waitFor(t, "convergencia", 10*time.Second, func() bool { return c.converged(allIdx(4), -1) })
}

func TestPB45_LoadThousandEvents(t *testing.T) {
	c := started(t)
	var wg sync.WaitGroup
	var mu sync.Mutex
	failed := 0
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 125; i++ {
				r, err := c.submit(w%4, ev(t, "pb45"), protocol.NewRequestID())
				ok := err == nil && r.Type == "ACK_COMMITTED"
				if ok {
					_, cerr := CheckAck(c.cfg, c.kr, c.id(w%4), r)
					ok = cerr == nil
				}
				if !ok {
					mu.Lock()
					failed++
					mu.Unlock()
				}
			}
		}(w)
	}
	wg.Wait()
	if failed > 0 {
		t.Fatalf("%d solicitudes sin confirmación verificada", failed)
	}
	waitFor(t, "1000 eventos iguales en las 4 réplicas", 15*time.Second, func() bool { return c.converged(allIdx(4), 1000) })
}
