// Package pbft implementa PBFT distribuido (Castro y Liskov) sobre los sockets TCP del proyecto.
// Cada réplica es un proceso independiente con su propia clave Ed25519 y su propio WAL.
package pbft

import (
	"fmt"
	"net"
	"strconv"
	"time"

	"sentinel-concurrent/nodes/go/config"
)

// RPCOffset separa el puerto interno del puerto de aplicación, como en Raft y Multi-Paxos.
const RPCOffset = 1000

// Config es la configuración validada de una réplica.
type Config struct {
	Cluster      string
	Self         string
	Members      []config.Member
	N, F         int
	KeysDir      string
	DataDir      string
	BindHost     string
	ConnectTO    time.Duration
	ReadTO       time.Duration
	ViewTimeout  time.Duration
	NewViewTO    time.Duration
	SubmitWait   time.Duration
	BatchMax     int
	BatchBytes   int
	Window       int64
	Checkpoint   int64
	SendQueue    int
	MaxPending   int
	LabFaults    bool
	ByzantineMod string
}

// FromCluster arma la configuración de la réplica id a partir del archivo común.
func FromCluster(c *config.Cluster, id string) (*Config, error) {
	if c.Algo != "pbft" {
		return nil, fmt.Errorf("cluster.algo debe ser pbft (es %s)", c.Algo)
	}
	n := len(c.Members)
	if n < 4 {
		return nil, fmt.Errorf("PBFT necesita al menos 4 réplicas (3f+1 con f>=1), hay %d", n)
	}
	me, err := c.Member(id)
	if err != nil {
		return nil, err
	}
	for _, m := range c.Members {
		if m.Port+RPCOffset > 65535 {
			return nil, fmt.Errorf("node.%s.port: el puerto RPC %d no es válido", m.ID, m.Port+RPCOffset)
		}
	}
	ms := func(k string) time.Duration { return time.Duration(c.Timeouts[k]) * time.Millisecond }
	cfg := &Config{
		Cluster: c.Name, Self: id, Members: c.Members, N: n, F: (n - 1) / 3,
		DataDir: me.DataDir, BindHost: me.Host,
		ConnectTO: ms("connect"), ReadTO: ms("read"),
		// El temporizador de solicitudes usa election_min_ms y la espera del NEW_VIEW election_max_ms.
		ViewTimeout: ms("election_min"), NewViewTO: ms("election_max"),
		SubmitWait: ms("request"),
		BatchMax:   64, BatchBytes: 24000, Window: 32, Checkpoint: 16, SendQueue: 8192, MaxPending: 4096,
	}
	return cfg, nil
}

// Quorum es 2f+1.
func (c *Config) Quorum() int { return 2*c.F + 1 }

// Primary devuelve el primario de una vista: members[v mod n].
func (c *Config) Primary(view int64) string { return c.Members[int(view%int64(c.N))].ID }

// IsMember indica si el id pertenece a la membresía fija.
func (c *Config) IsMember(id string) bool {
	for _, m := range c.Members {
		if m.ID == id {
			return true
		}
	}
	return false
}

// AppAddr es la dirección v0.2 de un miembro.
func (c *Config) AppAddr(id string) string {
	for _, m := range c.Members {
		if m.ID == id {
			return net.JoinHostPort(m.Host, strconv.Itoa(m.Port))
		}
	}
	return ""
}

// RPCAddr es la dirección del puerto interno de un miembro.
func (c *Config) RPCAddr(id string) string {
	for _, m := range c.Members {
		if m.ID == id {
			return net.JoinHostPort(m.Host, strconv.Itoa(m.Port+RPCOffset))
		}
	}
	return ""
}

// Others devuelve los ids de las demás réplicas.
func (c *Config) Others() []string {
	out := make([]string, 0, c.N-1)
	for _, m := range c.Members {
		if m.ID != c.Self {
			out = append(out, m.ID)
		}
	}
	return out
}

// IDs devuelve todos los ids en orden de configuración.
func (c *Config) IDs() []string {
	out := make([]string, 0, c.N)
	for _, m := range c.Members {
		out = append(out, m.ID)
	}
	return out
}
