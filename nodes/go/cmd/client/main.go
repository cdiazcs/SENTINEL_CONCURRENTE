// Cliente CLI Go de SENTINEL-D (v0.1 y v0.2) y batería de interoperabilidad.
//
//	go run ./nodes/go/cmd/client -target 127.0.0.1:9102 status
//	go run ./nodes/go/cmd/client -target 127.0.0.1:9101 submit-synthetic -count 3
//	go run ./nodes/go/cmd/client -target 127.0.0.1:9103 interop-check
package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"time"

	"sentinel-concurrent/nodes/go/client"
	"sentinel-concurrent/nodes/go/config"
	"sentinel-concurrent/nodes/go/protocol"
	"sentinel-concurrent/nodes/go/transport"
)

func main() {
	os.Exit(run())
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// syntheticEvent crea un evento 100 % sintético: sin biometría, fotos, nombres ni datos personales.
func syntheticEvent(src string, seq int) *protocol.Event {
	ev, err := protocol.NewEvent("syn-"+randomHex(8), src, time.Now().UnixMilli(), "synthetic.detection",
		map[string]string{"conf": "0.9000", "seq": strconv.Itoa(seq), "zone": "lab-1"})
	if err != nil {
		panic(err)
	}
	return ev
}

func newClient(target, sid string, timeout time.Duration) (*client.V2Client, *transport.Client) {
	t := transport.NewClient(target)
	t.ConnectTimeout, t.ReadTimeout = timeout, timeout
	c, err := client.New(t, sid)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	return c, t
}

type check struct {
	name string
	fn   func() (string, error)
}

func interopCheck(target, sid string, timeout time.Duration) int {
	c, t := newClient(target, sid, timeout)
	defer c.Close()
	expect := func(cond bool, format string, args ...any) error {
		if cond {
			return nil
		}
		return fmt.Errorf(format, args...)
	}
	submit := func(seq int) (*protocol.Envelope, *protocol.Event, error) {
		ev := syntheticEvent("sim-"+sid, seq)
		r, err := c.Call(c.NewRequest("SUBMIT_EVENT", map[string]string{"event": ev.Canonical()}))
		return r, ev, err
	}
	checks := []check{
		{"v1-ping", func() (string, error) {
			r, err := t.Ping()
			if err != nil {
				return "", err
			}
			return "", expect(r == "PONG", "respuesta %q", r)
		}},
		{"v1-echo-ascii", func() (string, error) { _, err := t.Echo("Hola UNI"); return "", err }},
		{"v1-echo-unicode", func() (string, error) { _, err := t.Echo("Ingeniería ñandú 日本 😀"); return "", err }},
		{"v2-ping", func() (string, error) {
			r, err := c.Ping()
			if err != nil {
				return "", err
			}
			return "", expect(r.Type == "PONG", "tipo %s", r.Type)
		}},
		{"v2-status", func() (string, error) {
			r, err := c.Status()
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("algo=%s role=%s sid=%s", r.Fields["algo"], r.Fields["role"], r.SID),
				expect(r.Type == "STATUS" && r.Fields["proto"] == "0.2", "respuesta %+v", r)
		}},
		{"v2-correlation", func() (string, error) {
			req := protocol.MustEnvelope("PING", "rid-"+randomHex(6), sid, nil)
			r, err := c.CallIdempotent(req)
			if err != nil {
				return "", err
			}
			return "rid=" + r.RID, expect(r.RID == req.RID, "rid %s != %s", r.RID, req.RID)
		}},
		{"v2-submit-valid-not-implemented", func() (string, error) {
			r, ev, err := submit(0)
			if err != nil {
				return "", err
			}
			return "eid=" + ev.EID + " hash=" + ev.SHA256()[:16],
				expect(r.Type == "ERROR" && r.Fields["code"] == string(protocol.NotImplemented), "respuesta %+v", r)
		}},
		{"v2-submit-invalid-event", func() (string, error) {
			rid := protocol.NewRequestID()
			bad, _ := protocol.PercentEncode("eid=e1 etype=BAD.TYPE schema=1 src=sim ts=1")
			raw, err := t.Exchange(protocol.VersionToken+" type=SUBMIT_EVENT rid="+rid+" sid="+sid+" event="+bad, nil)
			if err != nil {
				return "", err
			}
			r, derr := protocol.Decode(raw)
			if derr != nil {
				return "", derr
			}
			return "", expect(r.Type == "ERROR" && r.Fields["code"] == string(protocol.InvalidField) && r.RID == rid,
				"respuesta %+v", r)
		}},
		{"v2-get-events-not-implemented", func() (string, error) {
			r, err := c.GetEvents(0, 10)
			if err != nil {
				return "", err
			}
			return "", expect(r.Type == "ERROR" && r.Fields["code"] == string(protocol.NotImplemented), "respuesta %+v", r)
		}},
		{"v2-no-ack-without-consensus", func() (string, error) {
			for i := 0; i < 5; i++ {
				r, _, err := submit(i)
				if err != nil {
					return "", err
				}
				if r.Type == "ACK_COMMITTED" || r.Type == "ACK_PENDING" {
					return "", fmt.Errorf("confirmación sin consenso: %s", r.Type)
				}
			}
			return "", nil
		}},
	}
	failed := 0
	for _, ch := range checks {
		detail, err := ch.fn()
		if err != nil {
			failed++
			fmt.Printf("CHECK %s FAIL %v\n", ch.name, err)
		} else {
			fmt.Printf("CHECK %s PASS %s\n", ch.name, detail)
		}
	}
	fmt.Printf("SUMMARY client=go target=%s pass=%d fail=%d\n", target, len(checks)-failed, failed)
	if failed > 0 {
		return 1
	}
	return 0
}

func run() int {
	target := flag.String("target", "127.0.0.1:9103", "host:puerto")
	sid := flag.String("sid", "go-cli", "emisor declarado v0.2")
	count := flag.Int("count", 1, "peticiones")
	timeout := flag.Duration("timeout", 5*time.Second, "plazo de conexión y lectura")
	cfgFile := flag.String("config", "", "clúster autorizado: NOT_LEADER solo se sigue hacia sus nodos")
	flag.Parse()
	if flag.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "Uso: client -target host:puerto ping|v2-ping|status|metrics|submit-synthetic|get-events|interop-check")
		return 2
	}
	cmd := flag.Arg(0)
	if cmd == "interop-check" {
		return interopCheck(*target, *sid, *timeout)
	}
	c, t := newClient(*target, *sid, *timeout)
	defer c.Close()
	if *cfgFile != "" {
		// Solo autorizamos redirecciones hacia los nodos del clúster configurado.
		cl, err := config.LoadCluster(*cfgFile)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		for _, m := range cl.Members {
			c.Allowed = append(c.Allowed, m.Addr())
		}
	}
	errorsSeen := 0
	for i := 0; i < *count; i++ {
		var r *protocol.Envelope
		var err error
		switch cmd {
		case "ping":
			reply, perr := t.Ping()
			if perr != nil {
				fmt.Println(*target, "FALLO", perr)
				return 1
			}
			fmt.Println(*target, "PING ->", reply)
			continue
		case "v2-ping":
			r, err = c.Ping()
		case "status":
			r, err = c.Status()
		case "metrics":
			r, err = c.Metrics()
		case "get-events":
			r, err = c.GetEvents(0, 10)
		case "submit-synthetic":
			r, err = c.SubmitEvent(syntheticEvent("sim-go", i), 3)
		default:
			fmt.Fprintln(os.Stderr, "comando desconocido:", cmd)
			return 2
		}
		if err != nil {
			if errors.Is(err, client.ErrUnknownOutcome) {
				fmt.Println(*target, "RESULTADO DESCONOCIDO", err)
			} else {
				fmt.Println(*target, "FALLO", err)
			}
			return 1
		}
		body, _ := protocol.Encode(r)
		fmt.Println(*target, cmd, "->", body)
		if r.Type == "ERROR" || r.Type == "ERROR_BUSY" {
			errorsSeen++
		}
	}
	if errorsSeen > 0 {
		return 3
	}
	return 0
}
