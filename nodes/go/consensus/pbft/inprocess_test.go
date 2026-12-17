package pbft

import (
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"sentinel-concurrent/nodes/go/protocol"
	"sentinel-concurrent/nodes/go/transport"
)

// PB-46: 4 réplicas en un solo proceso, unidas por TCP real; sirve para el detector de carreras (-race).
func TestPB46_InProcessRace(t *testing.T) {
	c := newCluster(t, 4)
	nodes := make([]*Node, 4)
	var servers []*transport.Server
	for i := 0; i < 4; i++ {
		cfg, err := FromCluster(c.ccfg, c.id(i))
		if err != nil {
			t.Fatal(err)
		}
		kr, err := LoadKeyring(c.keys, c.id(i), cfg.IDs())
		if err != nil {
			t.Fatal(err)
		}
		cfg.LabFaults = true
		if nodes[i], err = Open(cfg, kr); err != nil {
			t.Fatal(err)
		}
		rpc := transport.NewServer(net.JoinHostPort("127.0.0.1", strconv.Itoa(c.base+i+RPCOffset)), nodes[i].HandleRPC)
		if err := rpc.Start(); err != nil {
			t.Fatal(err)
		}
		go rpc.Serve()
		servers = append(servers, rpc)
	}
	defer func() {
		for _, s := range servers {
			s.Close()
		}
		for _, n := range nodes {
			n.Close()
		}
	}()
	for _, n := range nodes {
		n.Start()
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	bad := 0
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				r := nodes[w%4].Submit(ev(t, "pb46"), protocol.NewRequestID())
				if r.Kind != "committed" {
					mu.Lock()
					bad++
					mu.Unlock()
				}
				_ = nodes[(w+1)%4].Status()
			}
		}(w)
	}
	wg.Wait()
	if bad > 0 {
		t.Fatalf("%d solicitudes sin confirmar", bad)
	}
	// Cerramos el primario y seguimos con las otras tres.
	servers[0].Close()
	nodes[0].Close()
	r := nodes[1].Submit(ev(t, "pb46b"), protocol.NewRequestID())
	for tries := 0; r.Kind != "committed" && tries < 10; tries++ {
		r = nodes[1].Submit(ev(t, "pb46c"), protocol.NewRequestID())
	}
	if r.Kind != "committed" {
		t.Fatalf("sin confirmación tras cerrar el primario: %+v", r)
	}
	waitFor(t, "convergencia", 10*time.Second, func() bool {
		a, b, d := nodes[1].Status(), nodes[2].Status(), nodes[3].Status()
		return a.SM.HistoryHash == b.SM.HistoryHash && b.SM.HistoryHash == d.SM.HistoryHash && a.SM.Events >= 121
	})
}
