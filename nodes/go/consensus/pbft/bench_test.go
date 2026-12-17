package pbft

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sentinel-concurrent/nodes/go/protocol"
)

// Columnas comunes de benchmark/results-schema.csv.
var benchColumns = []string{"run_id", "timestamp_utc", "algorithm", "language", "os", "nodes", "f", "events", "clients",
	"committed", "pending", "errors", "seconds", "throughput_eps", "latency_mean_ms", "latency_p95_ms", "rpc_messages",
	"rpc_bytes", "storage_bytes", "leader_change_ms", "recovery_ms", "history_hash", "status"}

// appendCSV agrega una fila; lo que no se midió queda como "no medida".
func appendCSV(row map[string]string) {
	path := os.Getenv("BENCH_CSV")
	if path == "" {
		path = filepath.Join(repoRoot(), "data", "benchmarks", "results.csv")
	}
	os.MkdirAll(filepath.Dir(path), 0o755)
	_, err := os.Stat(path)
	f, ferr := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if ferr != nil {
		fmt.Println("no se pudo escribir", path, ferr)
		return
	}
	defer f.Close()
	if os.IsNotExist(err) {
		f.WriteString(strings.Join(benchColumns, ",") + "\n")
	}
	vals := make([]string, len(benchColumns))
	for i, c := range benchColumns {
		v, ok := row[c]
		if !ok {
			v = "no medida"
		}
		vals[i] = strings.NewReplacer(",", ";", "\n", " ").Replace(v)
	}
	f.WriteString(strings.Join(vals, ",") + "\n")
}

func runID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// TestPBBench mide la carga con 4 procesos reales. Solo corre con PBFT_BENCH=1000,10000.
func TestPBBench(t *testing.T) {
	spec := os.Getenv("PBFT_BENCH")
	if spec == "" {
		t.Skip("defina PBFT_BENCH=1000,10000 para ejecutar el benchmark")
	}
	fmt.Println("| eventos | confirmados | pendientes | errores | segundos | eventos/s | latencia media ms | p95 ms | mensajes RPC | bytes RPC | WAL bytes (4 nodos) | eventos p1/p2/p3/p4 | historial | cambio de vista ms | recuperación ms | resultado |")
	fmt.Println("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
	for _, s := range strings.Split(spec, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil {
			t.Fatal(err)
		}
		t.Run(s, func(t *testing.T) { benchOnce(t, n, 8) })
	}
}

func benchOnce(t *testing.T, events, clients int) {
	row := map[string]string{"run_id": runID(), "timestamp_utc": time.Now().UTC().Format(time.RFC3339), "algorithm": "pbft",
		"language": "go", "os": runtime.GOOS, "nodes": "4", "f": "1", "events": strconv.Itoa(events), "clients": strconv.Itoa(clients)}
	fail := func(msg string) {
		row["status"] = "FALLO: " + msg
		appendCSV(row)
		fmt.Printf("| %d | FALLO: %s |\n", events, msg)
		t.Fatal(msg)
	}
	c := newCluster(t, 4)
	c.startAll("-lab-faults")
	var next, committed, pending, errs atomic.Int64
	var mu sync.Mutex
	var lat []float64
	var eids sync.Map
	limit := time.Now().Add(600 * time.Second)
	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < clients; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			target := w % 4
			cl := c.client(target)
			defer func() { cl.Close() }()
			for {
				i := next.Add(1)
				if i > int64(events) || time.Now().After(limit) {
					return
				}
				e := ev(t, "bench")
				rid := protocol.NewRequestID()
				t0 := time.Now()
				done := false
				for attempt := 0; attempt < 30 && !done; attempt++ {
					r, err := cl.Call(protocol.MustEnvelope("SUBMIT_EVENT", rid, "pbft-bench", map[string]string{"event": e.Canonical()}))
					if err != nil {
						cl.Close()
						target = (target + 1) % 4
						cl = c.client(target)
						continue
					}
					switch r.Type {
					case "ACK_COMMITTED":
						// Cada confirmación se verifica: firma de la réplica y 2f+1 COMMIT.
						if _, err := CheckAck(c.cfg, c.kr, c.id(target), r); err != nil {
							errs.Add(1)
						} else {
							committed.Add(1)
							eids.Store(e.EID, true)
							mu.Lock()
							lat = append(lat, float64(time.Since(t0).Microseconds())/1000)
							mu.Unlock()
						}
						done = true
					case "ACK_PENDING", "ERROR_BUSY":
						time.Sleep(50 * time.Millisecond)
					default:
						errs.Add(1)
						done = true
					}
				}
				if !done {
					pending.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()
	secs := time.Since(start).Seconds()
	sort.Float64s(lat)
	mean, p95 := 0.0, 0.0
	for _, l := range lat {
		mean += l
	}
	if len(lat) > 0 {
		mean /= float64(len(lat))
		p95 = lat[int(float64(len(lat)-1)*0.95)]
	}
	row["committed"], row["pending"], row["errors"] = strconv.FormatInt(committed.Load(), 10), strconv.FormatInt(pending.Load(), 10), strconv.FormatInt(errs.Load(), 10)
	row["seconds"], row["throughput_eps"] = fmt.Sprintf("%.2f", secs), fmt.Sprintf("%.1f", float64(committed.Load())/secs)
	row["latency_mean_ms"], row["latency_p95_ms"] = fmt.Sprintf("%.2f", mean), fmt.Sprintf("%.2f", p95)
	if committed.Load() != int64(events) || errs.Load() > 0 {
		fail(fmt.Sprintf("confirmados %d de %d, errores %d", committed.Load(), events, errs.Load()))
	}
	// Mismos eid, mismo orden e historial en las 4 réplicas.
	ok := false
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end) && !ok; time.Sleep(100 * time.Millisecond) {
		ok = c.converged(allIdx(4), int64(events))
	}
	if !ok {
		fail("las réplicas no convergieron")
	}
	ref := c.eventsOf(0)
	if len(ref) != events {
		fail("conteo de eventos distinto")
	}
	for _, id := range ref {
		if _, ok := eids.Load(id); !ok {
			fail("evento inesperado " + id)
		}
	}
	for i := 1; i < 4; i++ {
		if strings.Join(c.eventsOf(i), ",") != strings.Join(ref, ",") {
			fail(c.id(i) + " tiene otro orden")
		}
	}
	var msgs, bytes, wal int64
	for i := 0; i < 4; i++ {
		msgs += c.metric(i, "x_rpc_sent")
		bytes += c.metric(i, "x_bytes_sent")
		wal += c.metric(i, "x_wal_bytes")
	}
	hist := c.status(0)["x_history"]
	row["rpc_messages"], row["rpc_bytes"], row["storage_bytes"], row["history_hash"] = strconv.FormatInt(msgs, 10),
		strconv.FormatInt(bytes, 10), strconv.FormatInt(wal, 10), hist
	// Cambio de vista: matamos al primario y medimos hasta la siguiente confirmación.
	c.kill(0)
	t0 := time.Now()
	changed := false
	for time.Since(t0) < 30*time.Second && !changed {
		r, err := c.submit(1, ev(t, "bench-vc"), protocol.NewRequestID())
		changed = err == nil && r.Type == "ACK_COMMITTED"
	}
	if !changed {
		fail("sin confirmación tras matar al primario")
	}
	changeMs := time.Since(t0).Milliseconds()
	// Recuperación: el primario anterior vuelve y se pone al día.
	t1 := time.Now()
	c.start(0, "-lab-faults")
	ok = false
	for end := time.Now().Add(60 * time.Second); time.Now().Before(end) && !ok; time.Sleep(100 * time.Millisecond) {
		ok = c.converged(allIdx(4), -1)
	}
	if !ok {
		fail("el primario anterior no se recuperó")
	}
	recMs := time.Since(t1).Milliseconds()
	row["leader_change_ms"], row["recovery_ms"], row["status"] = strconv.FormatInt(changeMs, 10), strconv.FormatInt(recMs, 10), "OK"
	appendCSV(row)
	fmt.Printf("| %d | %d | %d | %d | %.2f | %.1f | %.2f | %.2f | %d | %d | %d | %s | %.16s | %d | %d | OK |\n", events,
		committed.Load(), pending.Load(), errs.Load(), secs, float64(committed.Load())/secs, mean, p95, msgs, bytes, wal,
		strings.Repeat(strconv.Itoa(events)+"/", 3)+strconv.Itoa(events), hist, changeMs, recMs)
}
