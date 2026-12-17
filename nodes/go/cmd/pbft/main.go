// Réplica PBFT de SENTINEL-D y herramientas de cliente (solo biblioteca estándar).
//
//	go run ./nodes/go/cmd/pbft keygen -config C -keys data/pbft-keys
//	go run ./nodes/go/cmd/pbft node   -config C -id p1 -keys data/pbft-keys [-data dir] [-lab-faults]
//	go run ./nodes/go/cmd/pbft status|submit|events|load|lab -config C ...
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	v2 "sentinel-concurrent/nodes/go/client"
	"sentinel-concurrent/nodes/go/config"
	"sentinel-concurrent/nodes/go/consensus/pbft"
	"sentinel-concurrent/nodes/go/protocol"
	"sentinel-concurrent/nodes/go/transport"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	var code int
	switch cmd {
	case "node":
		code = runNode(args)
	case "keygen":
		code = runKeygen(args)
	case "status":
		code = runStatus(args)
	case "submit":
		code = runSubmit(args)
	case "submit-event":
		code = runSubmitEvent(args)
	case "verify-stream":
		code = runVerifyStream(args)
	case "events":
		code = runEvents(args)
	case "load":
		code = runLoad(args)
	case "lab":
		code = runLab(args)
	default:
		usage()
		code = 2
	}
	os.Exit(code)
}

func usage() {
	fmt.Fprintln(os.Stderr, "uso: pbft node|keygen|status|submit|submit-event|events|load|lab -config <cluster.conf> [opciones]")
}

func loadCluster(path string) (*config.Cluster, error) {
	if path == "" {
		return nil, errors.New("falta -config")
	}
	return config.LoadCluster(path)
}

func runKeygen(args []string) int {
	fs := flag.NewFlagSet("keygen", flag.ContinueOnError)
	cfgPath := fs.String("config", "", "archivo del clúster")
	keys := fs.String("keys", "data/pbft-keys", "directorio de claves (ignorado por Git)")
	force := fs.Bool("force", false, "regenerar si ya existen")
	if fs.Parse(args) != nil {
		return 2
	}
	c, err := loadCluster(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		return 2
	}
	ids := make([]string, len(c.Members))
	for i, m := range c.Members {
		ids[i] = m.ID
	}
	if err := pbft.GenerateKeys(*keys, ids, *force); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		return 3
	}
	fmt.Printf("claves Ed25519 generadas en %s para %s (una privada por réplica)\n", *keys, strings.Join(ids, ","))
	return 0
}

func runNode(args []string) int {
	fs := flag.NewFlagSet("node", flag.ContinueOnError)
	cfgPath := fs.String("config", "", "archivo del clúster")
	id := fs.String("id", "", "id de esta réplica")
	keys := fs.String("keys", "data/pbft-keys", "directorio de claves")
	data := fs.String("data", "", "directorio de datos (por defecto node.<id>.data_dir)")
	bind := fs.String("bind", "", "IP de escucha (por defecto el host configurado)")
	lab := fs.Bool("lab-faults", false, "habilita la inyección de fallos de laboratorio")
	byz := fs.String("byzantine", "", "modo bizantino de laboratorio (requiere -lab-faults)")
	if fs.Parse(args) != nil {
		return 2
	}
	c, err := loadCluster(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error de configuración:", err)
		return 2
	}
	cfg, err := pbft.FromCluster(c, *id)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error de configuración:", err)
		return 2
	}
	if *byz != "" && (!*lab || !pbft.ValidByzMode(*byz)) {
		fmt.Fprintln(os.Stderr, "Error: -byzantine requiere -lab-faults y un modo válido")
		return 2
	}
	cfg.LabFaults, cfg.ByzantineMod = *lab, *byz
	if *data != "" {
		cfg.DataDir = *data
	}
	if *bind != "" {
		cfg.BindHost = *bind
	}
	kr, err := pbft.LoadKeyring(*keys, cfg.Self, cfg.IDs())
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error de claves:", err)
		return 3
	}
	node, err := pbft.Open(cfg, kr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error de almacenamiento:", err)
		return 3
	}
	me, _ := c.Member(cfg.Self)
	appAddr := net.JoinHostPort(cfg.BindHost, strconv.Itoa(me.Port))
	rpcAddr := net.JoinHostPort(cfg.BindHost, strconv.Itoa(me.Port+pbft.RPCOffset))
	svc := pbft.NewService(node)
	app := transport.NewServer(appAddr, svc.Handle)
	app.MaxConnections = 256
	svc.Stats = app.Stats
	rpc := transport.NewServer(rpcAddr, node.HandleRPC)
	rpc.MaxConnections = 64
	rpc.ReadTimeout = 5 * time.Minute
	if err := rpc.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: no se pudo escuchar en %s -> %v\n", rpcAddr, err)
		node.Close()
		return 1
	}
	if err := app.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: no se pudo escuchar en %s -> %v\n", appAddr, err)
		rpc.Close()
		node.Close()
		return 1
	}
	node.Start()
	go rpc.Serve()
	st := node.Status()
	fmt.Printf("PBFT %s listo app=%s rpc=%s view=%d exec=%d stable=%d lab=%v\n", cfg.Self, appAddr, rpcAddr,
		st.View, st.LastExec, st.H, cfg.LabFaults)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sig
		app.Close()
	}()
	app.Serve()
	app.Close()
	rpc.Close()
	node.Close()
	fmt.Printf("PBFT %s detenido\n", cfg.Self)
	return 0
}

func client(addr string) *v2.V2Client {
	t := transport.NewClient(addr)
	t.ConnectTimeout, t.ReadTimeout = 2*time.Second, 10*time.Second
	c, _ := v2.New(t, "pbft-cli")
	return c
}

func runStatus(args []string) int {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	cfgPath := fs.String("config", "", "archivo del clúster")
	if fs.Parse(args) != nil {
		return 2
	}
	c, err := loadCluster(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		return 2
	}
	for _, m := range c.Members {
		cl := client(m.Addr())
		st, err := cl.Status()
		cl.Close()
		if err != nil {
			fmt.Printf("%s %s inalcanzable: %v\n", m.ID, m.Addr(), err)
			continue
		}
		f := st.Fields
		fmt.Printf("%s role=%s view=%s status=%s primary=%s exec=%s stable=%s events=%s history=%.16s health=%s\n", m.ID,
			f["role"], f["x_view"], f["x_status"], f["x_primary"], f["x_commit"], f["x_stable"], f["x_events"], f["x_history"], f["x_health"])
	}
	return 0
}

func clusterTools(fs *flag.FlagSet, args []string) (*config.Cluster, *pbft.Config, *pbft.Keyring, bool) {
	if fs.Parse(args) != nil {
		return nil, nil, nil, false
	}
	c, err := loadCluster(fs.Lookup("config").Value.String())
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		return nil, nil, nil, false
	}
	cfg, err := pbft.FromCluster(c, c.Members[0].ID)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		return nil, nil, nil, false
	}
	kr, err := pbft.LoadKeyring(fs.Lookup("keys").Value.String(), "", cfg.IDs())
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error de claves públicas:", err)
		return nil, nil, nil, false
	}
	return c, cfg, kr, true
}

func synth(prefix string, i int) *protocol.Event {
	ev, err := protocol.NewEvent(fmt.Sprintf("%s-%06d", prefix, i), "sim-pbft", time.Now().UnixMilli(),
		"synthetic.pbft", map[string]string{"n": strconv.Itoa(i)})
	if err != nil {
		panic(err)
	}
	return ev
}

func runSubmit(args []string) int {
	fs := flag.NewFlagSet("submit", flag.ContinueOnError)
	fs.String("config", "", "archivo del clúster")
	fs.String("keys", "data/pbft-keys", "directorio con las claves públicas")
	count := fs.Int("count", 1, "eventos sintéticos")
	_, cfg, kr, ok := clusterTools(fs, args)
	if !ok {
		return 2
	}
	v := pbft.NewVerifier(cfg, kr, "pbft-cli", 10*time.Second)
	defer v.Close()
	prefix := "pb" + strconv.FormatInt(time.Now().UnixNano()%1e9, 36)
	fails := 0
	for i := 1; i <= *count; i++ {
		ev := synth(prefix, i)
		r, err := v.Submit(ev, protocol.NewRequestID(), 20*time.Second)
		if err != nil {
			fails++
			fmt.Printf("%s NO VERIFICADO: %v\n", ev.EID, err)
			continue
		}
		sort.Strings(r.Matching)
		fmt.Printf("%s ACK_COMMITTED index=%d seq=%d view=%d verificado por %s\n", ev.EID, r.Ack.Index, r.Ack.Seq, r.Ack.View, strings.Join(r.Matching, ","))
	}
	if fails > 0 {
		return 1
	}
	return 0
}

func runEvents(args []string) int {
	fs := flag.NewFlagSet("events", flag.ContinueOnError)
	cfgPath := fs.String("config", "", "archivo del clúster")
	node := fs.String("node", "", "réplica a consultar")
	from := fs.Int64("from", 0, "seq inicial (exclusiva)")
	limit := fs.Int("limit", 100, "1..100")
	if fs.Parse(args) != nil {
		return 2
	}
	c, err := loadCluster(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		return 2
	}
	m, err := c.Member(*node)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		return 2
	}
	cl := client(m.Addr())
	defer cl.Close()
	total, next := 0, *from
	for {
		r, err := cl.GetEvents(next, *limit)
		if err != nil || r.Type != "EVENTS" {
			fmt.Fprintln(os.Stderr, "Error:", err, r)
			return 1
		}
		cnt, _ := strconv.Atoi(r.Fields["count"])
		if cnt == 0 {
			break
		}
		evs, _ := protocol.DecodeEventList(r.Fields["events"])
		for i, ev := range evs {
			total++
			fmt.Printf("%d %s %s\n", next+int64(i)+1, ev.EID, ev.SHA256()[:16])
		}
		next, _ = strconv.ParseInt(r.Fields["next"], 10, 64)
	}
	fmt.Printf("total=%d nodo=%s\n", total, *node)
	return 0
}

func runLab(args []string) int {
	fs := flag.NewFlagSet("lab", flag.ContinueOnError)
	cfgPath := fs.String("config", "", "archivo del clúster")
	id := fs.String("id", "", "réplica")
	if fs.Parse(args) != nil || fs.NArg() == 0 {
		fmt.Fprintln(os.Stderr, "uso: pbft lab -config C -id p1 'block=p2,p3 byz=silent crash=-'")
		return 2
	}
	c, err := loadCluster(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		return 2
	}
	m, err := c.Member(*id)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		return 2
	}
	t := transport.NewClient(net.JoinHostPort(m.Host, strconv.Itoa(m.Port+pbft.RPCOffset)))
	defer t.Close()
	r, err := t.Exchange("LAB "+strings.Join(fs.Args(), " "), nil)
	if err != nil || r != "OK" {
		fmt.Fprintln(os.Stderr, "Error:", err, r)
		return 1
	}
	fmt.Println("OK")
	return 0
}

// runLoad envía eventos con varios clientes al primario y verifica cada confirmación (firma y certificado).
func runLoad(args []string) int {
	fs := flag.NewFlagSet("load", flag.ContinueOnError)
	fs.String("config", "", "archivo del clúster")
	fs.String("keys", "data/pbft-keys", "directorio con las claves públicas")
	events := fs.Int("events", 1000, "eventos")
	clients := fs.Int("clients", 8, "clientes concurrentes")
	limit := fs.Duration("limit", 600*time.Second, "tiempo máximo")
	prefix := fs.String("prefix", "", "prefijo de eid (por defecto aleatorio)")
	c, cfg, kr, ok := clusterTools(fs, args)
	if !ok {
		return 2
	}
	if *prefix == "" {
		*prefix = "ld" + strconv.FormatInt(time.Now().UnixNano()%1e9, 36)
	}
	var next, committed, pending, errs, invalid atomic.Int64
	var lmu sync.Mutex
	var lat []float64
	start := time.Now()
	deadline := start.Add(*limit)
	var wg sync.WaitGroup
	for w := 0; w < *clients; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			conns := map[string]*v2.V2Client{}
			defer func() {
				for _, cl := range conns {
					cl.Close()
				}
			}()
			target := c.Members[w%len(c.Members)].ID
			for {
				i := int(next.Add(1))
				if i > *events || time.Now().After(deadline) {
					return
				}
				ev := synth(*prefix, i)
				rid := protocol.NewRequestID()
				t0 := time.Now()
				done := false
				for attempt := 0; attempt < 20 && !done && time.Now().Before(deadline); attempt++ {
					if conns[target] == nil {
						conns[target] = client(cfg.AppAddr(target))
					}
					req := protocol.MustEnvelope("SUBMIT_EVENT", rid, "pbft-load", map[string]string{"event": ev.Canonical()})
					env, err := conns[target].Call(req)
					if err != nil {
						conns[target].Close()
						delete(conns, target)
						target = cfg.IDs()[(attempt+w+1)%cfg.N]
						time.Sleep(50 * time.Millisecond)
						continue
					}
					switch env.Type {
					case "ACK_COMMITTED":
						if _, err := pbft.CheckAck(cfg, kr, target, env); err != nil {
							invalid.Add(1)
							target = cfg.IDs()[(attempt+w+1)%cfg.N]
							continue
						}
						committed.Add(1)
						lmu.Lock()
						lat = append(lat, float64(time.Since(t0).Microseconds())/1000)
						lmu.Unlock()
						done = true
					case "ACK_PENDING", "ERROR_BUSY":
						time.Sleep(100 * time.Millisecond)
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
	if len(lat) > 0 {
		for _, l := range lat {
			mean += l
		}
		mean /= float64(len(lat))
		p95 = lat[int(float64(len(lat)-1)*0.95)]
	}
	fmt.Printf("load events=%d clients=%d committed=%d pending=%d errors=%d invalid=%d seconds=%.2f throughput=%.1f mean_ms=%.2f p95_ms=%.2f\n",
		*events, *clients, committed.Load(), pending.Load(), errs.Load(), invalid.Load(), secs, float64(committed.Load())/secs, mean, p95)
	if committed.Load() != int64(*events) || invalid.Load() > 0 {
		return 1
	}
	return 0
}

// Verificamos una operación canónica conservando eid y rid de quien la envía.
func runSubmitEvent(args []string) int {
	fs := flag.NewFlagSet("submit-event", flag.ContinueOnError)
	fs.String("config", "", "archivo del clúster")
	fs.String("keys", "data/pbft-keys", "claves públicas autorizadas")
	deadline := fs.Duration("deadline", 3*time.Second, "plazo de verificación")
	_, cfg, kr, ok := clusterTools(fs, args)
	if !ok || *deadline <= 0 || *deadline > 30*time.Second {
		return 2
	}
	body, err := io.ReadAll(io.LimitReader(os.Stdin, 65537))
	if err != nil || len(body) > 65536 {
		return 2
	}
	req, failure := protocol.Decode(strings.TrimSpace(string(body)))
	if failure != nil || req.Type != "SUBMIT_EVENT" {
		return 2
	}
	event, failure := protocol.DecodeEvent(req.Fields["event"])
	if failure != nil {
		return 2
	}
	verifier := pbft.NewVerifier(cfg, kr, req.SID, time.Second)
	defer verifier.Close()
	result, err := verifier.Submit(event, req.RID, *deadline)
	response := map[string]any{"eid": event.EID, "rid": req.RID, "hash": event.SHA256(), "outcome": "unknown", "verified": false}
	if err == nil {
		response["outcome"], response["verified"] = "committed", true
		response["index"], response["matching"] = result.Ack.Index, result.Matching
	} else {
		response["detail"] = "sin f+1 respuestas autenticadas coincidentes dentro del plazo"
	}
	if json.NewEncoder(os.Stdout).Encode(response) != nil {
		return 1
	}
	return 0
}

// Conservamos el verificador entre operaciones locales del benchmark.
func runVerifyStream(args []string) int {
	fs := flag.NewFlagSet("verify-stream", flag.ContinueOnError)
	fs.String("config", "", "archivo del clúster")
	fs.String("keys", "data/pbft-keys", "claves públicas")
	_, cfg, kr, ok := clusterTools(fs, args)
	if !ok {
		return 2
	}
	verifier := pbft.NewVerifier(cfg, kr, "common-bench", time.Second)
	defer verifier.Close()
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 4096), 65536)
	encoder := json.NewEncoder(os.Stdout)
	for scanner.Scan() {
		req, failure := protocol.Decode(scanner.Text())
		if failure != nil || req.Type != "SUBMIT_EVENT" {
			return 2
		}
		event, failure := protocol.DecodeEvent(req.Fields["event"])
		if failure != nil {
			return 2
		}
		result, err := verifier.Submit(event, req.RID, 3*time.Second)
		response := map[string]any{"eid": event.EID, "rid": req.RID, "hash": event.SHA256(), "outcome": "unknown", "verified": false}
		if err == nil {
			response["outcome"], response["verified"] = "committed", true
			response["index"], response["matching"] = result.Ack.Index, result.Matching
		}
		if encoder.Encode(response) != nil {
			return 1
		}
	}
	if scanner.Err() != nil {
		return 2
	}
	return 0
}
