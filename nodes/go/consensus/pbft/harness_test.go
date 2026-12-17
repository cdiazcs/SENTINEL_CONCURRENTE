package pbft

import (
	"encoding/base64"
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	v2 "sentinel-concurrent/nodes/go/client"
	"sentinel-concurrent/nodes/go/config"
	"sentinel-concurrent/nodes/go/protocol"
	"sentinel-concurrent/nodes/go/transport"
)

var pbftBin string

// TestMain compila una sola vez el binario de la réplica (con -trimpath por Smart App Control).
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "pbft-bin")
	if err != nil {
		panic(err)
	}
	pbftBin = filepath.Join(dir, "pbft")
	if runtime.GOOS == "windows" {
		pbftBin += ".exe"
	}
	gobin := filepath.Join(runtime.GOROOT(), "bin", "go")
	if _, err := os.Stat(gobin + exeSuffix()); err != nil {
		gobin = "go"
	}
	out, err := exec.Command(gobin, "build", "-trimpath", "-o", pbftBin, "sentinel-concurrent/nodes/go/cmd/pbft").CombinedOutput()
	if err != nil {
		fmt.Println("no se pudo compilar cmd/pbft:", err, string(out))
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func exeSuffix() string {
	if runtime.GOOS == "windows" {
		return ".exe"
	}
	return ""
}

func repoRoot() string {
	wd, _ := os.Getwd()
	return filepath.Clean(filepath.Join(wd, "..", "..", "..", ".."))
}

// freeBase busca n puertos de aplicación libres cuyos puertos RPC (+1000) también estén libres.
func freeBase(t *testing.T, n int) int {
	for attempt := 0; attempt < 200; attempt++ {
		base := 21000 + rand.Intn(20000)
		ok := true
		var ls []net.Listener
		for i := 0; i < n && ok; i++ {
			for _, p := range []int{base + i, base + i + RPCOffset} {
				l, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(p))
				if err != nil {
					ok = false
					break
				}
				ls = append(ls, l)
			}
		}
		for _, l := range ls {
			l.Close()
		}
		if ok {
			return base
		}
	}
	t.Fatal("no hay puertos libres")
	return 0
}

type proc struct {
	cmd  *exec.Cmd
	log  string
	done chan int
}

type cluster struct {
	t     *testing.T
	dir   string
	conf  string
	keys  string
	n     int
	base  int
	procs []*proc
	ccfg  *config.Cluster
	cfg   *Config
	kr    *Keyring
	mu    sync.Mutex
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{t: t, dir: t.TempDir(), n: n, base: freeBase(t, n)}
	c.procs = make([]*proc, n)
	c.keys = filepath.Join(c.dir, "keys")
	var sb strings.Builder
	ids := make([]string, n)
	for i := range ids {
		ids[i] = "p" + strconv.Itoa(i+1)
	}
	sb.WriteString("cluster.name = pbtest\ncluster.algo = pbft\ncluster.members = " + strings.Join(ids, ", ") + "\n")
	sb.WriteString("timeout.connect_ms = 1000\ntimeout.read_ms = 5000\ntimeout.request_ms = 4000\n")
	sb.WriteString("timeout.election_min_ms = 700\ntimeout.election_max_ms = 1400\n")
	for i, id := range ids {
		fmt.Fprintf(&sb, "node.%s.host = 127.0.0.1\nnode.%s.port = %d\nnode.%s.lang = go\nnode.%s.data_dir = %s\n",
			id, id, c.base+i, id, id, filepath.ToSlash(filepath.Join(c.dir, id)))
	}
	c.conf = filepath.Join(c.dir, "cluster.conf")
	if err := os.WriteFile(c.conf, []byte(sb.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	var err error
	if c.ccfg, err = config.LoadCluster(c.conf); err != nil {
		t.Fatal(err)
	}
	if c.cfg, err = FromCluster(c.ccfg, "p1"); err != nil {
		t.Fatal(err)
	}
	if err := GenerateKeys(c.keys, ids, false); err != nil {
		t.Fatal(err)
	}
	if c.kr, err = LoadKeyring(c.keys, "", ids); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.stopAll)
	return c
}

func (c *cluster) id(i int) string { return "p" + strconv.Itoa(i+1) }

// spawn lanza la réplica i y devuelve el proceso sin esperar a que esté lista.
func (c *cluster) spawn(i int, extra ...string) *proc {
	args := append([]string{"node", "-config", c.conf, "-id", c.id(i), "-keys", c.keys}, extra...)
	cmd := exec.Command(pbftBin, args...)
	logPath := filepath.Join(c.dir, c.id(i)+".log")
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		c.t.Fatal(err)
	}
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		f.Close()
		c.t.Fatal(err)
	}
	p := &proc{cmd: cmd, log: logPath, done: make(chan int, 1)}
	go func() {
		err := cmd.Wait()
		f.Close()
		code := 0
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				code = ee.ExitCode()
			} else {
				code = -1
			}
		}
		p.done <- code
		close(p.done)
	}()
	c.mu.Lock()
	c.procs[i] = p
	c.mu.Unlock()
	return p
}

// start lanza la réplica y espera la línea "PBFT pN listo".
func (c *cluster) start(i int, extra ...string) {
	c.t.Helper()
	p := c.spawn(i, extra...)
	want := "PBFT " + c.id(i) + " listo"
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		b, _ := os.ReadFile(p.log)
		if strings.Contains(string(b), want) {
			return
		}
		select {
		case code := <-p.done:
			c.t.Fatalf("%s terminó con código %d: %s", c.id(i), code, string(b))
		case <-time.After(30 * time.Millisecond):
		}
	}
	c.t.Fatalf("%s no arrancó a tiempo", c.id(i))
}

func (c *cluster) startAll(extra ...string) {
	for i := 0; i < c.n; i++ {
		c.start(i, extra...)
	}
}

// kill termina solo un proceso que lanzó este clúster.
func (c *cluster) kill(i int) {
	c.mu.Lock()
	p := c.procs[i]
	c.procs[i] = nil
	c.mu.Unlock()
	if p == nil {
		return
	}
	_ = p.cmd.Process.Kill()
	<-p.done
}

func (c *cluster) stopAll() {
	for i := 0; i < c.n; i++ {
		c.kill(i)
	}
}

func (c *cluster) logOf(i int) string {
	b, _ := os.ReadFile(filepath.Join(c.dir, c.id(i)+".log"))
	return string(b)
}

func (c *cluster) addr(i int) string { return "127.0.0.1:" + strconv.Itoa(c.base+i) }

func (c *cluster) client(i int) *v2.V2Client {
	t := transport.NewClient(c.addr(i))
	t.ConnectTimeout, t.ReadTimeout = 500*time.Millisecond, 8*time.Second
	cl, _ := v2.New(t, "pbft-test")
	return cl
}

// status devuelve los campos de STATUS o nil si la réplica no responde.
func (c *cluster) status(i int) map[string]string {
	cl := c.client(i)
	defer cl.Close()
	r, err := cl.Status()
	if err != nil || r.Type != "STATUS" {
		return nil
	}
	return r.Fields
}

func (c *cluster) metric(i int, k string) int64 {
	cl := c.client(i)
	defer cl.Close()
	r, err := cl.Metrics()
	if err != nil {
		return -1
	}
	v, _ := strconv.ParseInt(r.Fields[k], 10, 64)
	return v
}

func (c *cluster) submit(i int, ev *protocol.Event, rid string) (*protocol.Envelope, error) {
	cl := c.client(i)
	defer cl.Close()
	return cl.Call(protocol.MustEnvelope("SUBMIT_EVENT", rid, "pbft-test", map[string]string{"event": ev.Canonical()}))
}

// submitOK exige ACK_COMMITTED verificado (firma y certificado).
func (c *cluster) submitOK(i int, ev *protocol.Event) Ack {
	c.t.Helper()
	r, err := c.submit(i, ev, protocol.NewRequestID())
	if err != nil {
		c.t.Fatalf("submit a %s: %v", c.id(i), err)
	}
	a, err := CheckAck(c.cfg, c.kr, c.id(i), r)
	if err != nil {
		c.t.Fatalf("respuesta de %s no verificada: %v (%s %v)", c.id(i), err, r.Type, r.Fields)
	}
	return a
}

func (c *cluster) lab(i int, cmd string) string {
	t := transport.NewClient("127.0.0.1:" + strconv.Itoa(c.base+i+RPCOffset))
	t.ConnectTimeout, t.ReadTimeout = 500*time.Millisecond, 2*time.Second
	defer t.Close()
	r, err := t.Exchange("LAB "+cmd, nil)
	if err != nil {
		return "ERR " + err.Error()
	}
	return r
}

// isolate bloquea en ambos sentidos los RPC entre la réplica i y las demás.
func (c *cluster) isolate(i int) {
	var others []string
	for j := 0; j < c.n; j++ {
		if j != i {
			others = append(others, c.id(j))
			if r := c.lab(j, "block="+c.id(i)); r != "OK" {
				c.t.Fatalf("LAB en %s: %s", c.id(j), r)
			}
		}
	}
	if r := c.lab(i, "block="+strings.Join(others, ",")); r != "OK" {
		c.t.Fatalf("LAB en %s: %s", c.id(i), r)
	}
}

func (c *cluster) healAll() {
	for j := 0; j < c.n; j++ {
		c.lab(j, "block=-")
	}
}

func waitFor(t *testing.T, what string, d time.Duration, cond func() bool) {
	t.Helper()
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no se cumplió a tiempo: %s", what)
}

// primaryOf devuelve el primario que acuerdan al menos 2f+1 réplicas en estado normal.
func (c *cluster) primaryOf(alive []int) string {
	votes := map[string]int{}
	for _, i := range alive {
		if st := c.status(i); st != nil && st["x_status"] == "normal" {
			votes[st["x_primary"]+"@"+st["x_view"]]++
		}
	}
	for k, n := range votes {
		if n >= c.cfg.Quorum() || n == len(alive) && n >= c.cfg.Quorum() {
			return strings.SplitN(k, "@", 2)[0]
		}
	}
	return ""
}

// converged: las réplicas indicadas tienen la misma ejecución, eventos e historial.
func (c *cluster) converged(idx []int, events int64) bool {
	var ref map[string]string
	for _, i := range idx {
		st := c.status(i)
		if st == nil || st["x_health"] != "ok" {
			return false
		}
		if events >= 0 && st["x_events"] != strconv.FormatInt(events, 10) {
			return false
		}
		if ref == nil {
			ref = st
			continue
		}
		if st["x_history"] != ref["x_history"] || st["x_events"] != ref["x_events"] || st["x_hash"] != ref["x_hash"] {
			return false
		}
	}
	return true
}

func allIdx(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

var evCounter struct {
	sync.Mutex
	n int
}

func ev(t *testing.T, tag string) *protocol.Event {
	evCounter.Lock()
	evCounter.n++
	k := evCounter.n
	evCounter.Unlock()
	e, err := protocol.NewEvent(fmt.Sprintf("%s-%d-%d", tag, time.Now().UnixNano()%1e9, k), "sim-pbft", time.Now().UnixMilli(),
		"synthetic.pbft", map[string]string{"k": strconv.Itoa(k)})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// eventsOf lee todos los eid confirmados de una réplica en orden.
func (c *cluster) eventsOf(i int) []string {
	cl := c.client(i)
	defer cl.Close()
	var out []string
	var from int64
	for {
		r, err := cl.GetEvents(from, 100)
		if err != nil || r.Type != "EVENTS" {
			return nil
		}
		if r.Fields["count"] == "0" {
			return out
		}
		evs, _ := protocol.DecodeEventList(r.Fields["events"])
		for _, e := range evs {
			out = append(out, e.EID)
		}
		from, _ = strconv.ParseInt(r.Fields["next"], 10, 64)
	}
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }
