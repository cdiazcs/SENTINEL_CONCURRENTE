// Package config lee la configuración de despliegue común (config/*.conf) con las mismas reglas que
// nodes/python/config.py y sentinel.config.ClusterConfig (Java): `clave = valor`, '#' comenta, clave repetida o
// desconocida es error. Dump produce la forma canónica que se compara entre los tres lenguajes.
package config

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"sentinel-concurrent/nodes/go/protocol"
)

var algos = []string{"none", "raft", "multipaxos", "pbft", "hashgraph"}
var langs = []string{"python", "java", "go"}

// TimeoutDefaults son los valores por defecto en milisegundos.
var TimeoutDefaults = map[string]int64{"connect": 3000, "read": 10000, "request": 5000, "heartbeat": 150,
	"election_min": 600, "election_max": 1200}

var nodeFields = []string{"host", "port", "lang", "data_dir"}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func validKey(k string) bool {
	if k == "" {
		return false
	}
	for i := 0; i < len(k); i++ {
		c := k[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// ParseLines devuelve las parejas clave/valor del texto.
func ParseLines(text, origin string) (map[string]string, error) {
	text = strings.TrimPrefix(text, "\uFEFF")
	out := map[string]string{}
	for n, raw := range strings.Split(text, "\n") {
		line := strings.TrimSpace(strings.TrimSuffix(raw, "\r"))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		eq := strings.IndexByte(line, '=')
		if eq <= 0 {
			return nil, fmt.Errorf("%s:%d: se esperaba 'clave = valor'", origin, n+1)
		}
		key := strings.TrimSpace(line[:eq])
		value := strings.TrimSpace(line[eq+1:])
		if !validKey(key) {
			return nil, fmt.Errorf("%s:%d: clave inválida: %q", origin, n+1, key)
		}
		if value == "" {
			return nil, fmt.Errorf("%s:%d: valor vacío para %s", origin, n+1, key)
		}
		if _, dup := out[key]; dup {
			return nil, fmt.Errorf("%s:%d: clave repetida: %s", origin, n+1, key)
		}
		out[key] = value
	}
	return out, nil
}

// Member es un nodo del clúster.
type Member struct {
	ID, Host string
	Port     int
	Lang     string
	DataDir  string
}

// Addr devuelve host:puerto.
func (m Member) Addr() string { return m.Host + ":" + strconv.Itoa(m.Port) }

// Cluster es la configuración validada de un clúster.
type Cluster struct {
	Name     string
	Algo     string
	Members  []Member
	Timeouts map[string]int64
}

// Member busca un nodo por id.
func (c *Cluster) Member(id string) (Member, error) {
	for _, m := range c.Members {
		if m.ID == id {
			return m, nil
		}
	}
	return Member{}, fmt.Errorf("nodo no definido en el clúster: %s", id)
}

// Dump es la forma canónica comparable con Python y Java.
func (c *Cluster) Dump() string {
	lines := []string{"cluster.name=" + c.Name, "cluster.algo=" + c.Algo}
	for _, m := range c.Members {
		lines = append(lines, fmt.Sprintf("member=%s host=%s port=%d lang=%s data_dir=%s", m.ID, m.Host, m.Port, m.Lang, m.DataDir))
	}
	names := make([]string, 0, len(c.Timeouts))
	for k := range c.Timeouts {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		lines = append(lines, fmt.Sprintf("timeout.%s_ms=%d", k, c.Timeouts[k]))
	}
	return strings.Join(lines, "\n")
}

func take(kv map[string]string, key string) (string, bool) {
	v, ok := kv[key]
	delete(kv, key)
	return v, ok
}

// ParseCluster valida un archivo de clúster.
func ParseCluster(text, origin string) (*Cluster, error) {
	kv, err := ParseLines(text, origin)
	if err != nil {
		return nil, err
	}
	name, ok1 := take(kv, "cluster.name")
	algo, ok2 := take(kv, "cluster.algo")
	membersRaw, ok3 := take(kv, "cluster.members")
	if !ok1 || !ok2 || !ok3 {
		return nil, fmt.Errorf("%s: faltan cluster.name, cluster.algo o cluster.members", origin)
	}
	if !protocol.IsID(name) {
		return nil, fmt.Errorf("%s: cluster.name inválido: %s", origin, name)
	}
	if !contains(algos, algo) {
		return nil, fmt.Errorf("%s: cluster.algo debe ser uno de %s", origin, strings.Join(algos, ", "))
	}
	var ids []string
	seen := map[string]bool{}
	for _, s := range strings.Split(membersRaw, ",") {
		id := strings.TrimSpace(s)
		if !protocol.IsID(id) || seen[id] {
			return nil, fmt.Errorf("%s: cluster.members debe ser una lista de ids distintos", origin)
		}
		seen[id] = true
		ids = append(ids, id)
	}
	timeouts := map[string]int64{}
	for k, v := range TimeoutDefaults {
		timeouts[k] = v
	}
	for k := range TimeoutDefaults {
		key := "timeout." + k + "_ms"
		if raw, ok := take(kv, key); ok {
			v, valid := protocol.ParseUnsigned(raw, 1, 600000)
			if !valid {
				return nil, fmt.Errorf("%s: %s debe ser un entero 1..600000", origin, key)
			}
			timeouts[k] = v
		}
	}
	if timeouts["election_min"] > timeouts["election_max"] {
		return nil, fmt.Errorf("%s: timeout.election_min_ms > timeout.election_max_ms", origin)
	}
	c := &Cluster{Name: name, Algo: algo, Timeouts: timeouts}
	addrs := map[string]bool{}
	for _, id := range ids {
		vals := map[string]string{}
		for _, f := range nodeFields {
			key := "node." + id + "." + f
			v, ok := take(kv, key)
			if !ok {
				return nil, fmt.Errorf("%s: falta %s", origin, key)
			}
			vals[f] = v
		}
		if !contains(langs, vals["lang"]) {
			return nil, fmt.Errorf("%s: node.%s.lang debe ser uno de %s", origin, id, strings.Join(langs, ", "))
		}
		port, ok := protocol.ParseUnsigned(vals["port"], 1, 65535)
		if !ok {
			return nil, fmt.Errorf("%s: node.%s.port: puerto inválido: %q", origin, id, vals["port"])
		}
		addr := vals["host"] + ":" + strconv.FormatInt(port, 10)
		if addrs[addr] {
			return nil, fmt.Errorf("%s: dirección repetida %s", origin, addr)
		}
		addrs[addr] = true
		c.Members = append(c.Members, Member{ID: id, Host: vals["host"], Port: int(port), Lang: vals["lang"], DataDir: vals["data_dir"]})
	}
	if len(kv) > 0 {
		rest := make([]string, 0, len(kv))
		for k := range kv {
			rest = append(rest, k)
		}
		sort.Strings(rest)
		return nil, fmt.Errorf("%s: claves desconocidas: %s", origin, strings.Join(rest, ", "))
	}
	return c, nil
}

// LoadCluster lee y valida un archivo de clúster.
func LoadCluster(path string) (*Cluster, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseCluster(string(b), path)
}

// Local es la configuración de una laptop: qué nodo del clúster ejecuta.
type Local struct {
	NodeID      string
	BindHost    string
	ClusterFile string
	Cluster     *Cluster
}

// Node devuelve el miembro que ejecuta esta máquina.
func (l *Local) Node() Member {
	m, _ := l.Cluster.Member(l.NodeID)
	return m
}

// Dump es la forma canónica comparable con Python y Java.
func (l *Local) Dump() string {
	me := l.Node()
	bind := l.BindHost
	if bind == "" {
		bind = me.Host
	}
	return fmt.Sprintf("local.node_id=%s\nlocal.bind_host=%s\nlocal.listen=%s:%d\n%s", l.NodeID, bind, bind, me.Port, l.Cluster.Dump())
}

// LoadLocal lee config/local*.conf y el clúster al que apunta (ruta relativa al propio archivo local).
func LoadLocal(path string) (*Local, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	kv, err := ParseLines(string(b), path)
	if err != nil {
		return nil, err
	}
	nodeID, ok1 := take(kv, "local.node_id")
	clusterFile, ok2 := take(kv, "local.cluster_file")
	bind, _ := take(kv, "local.bind_host")
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("%s: faltan local.node_id o local.cluster_file", path)
	}
	if len(kv) > 0 {
		rest := make([]string, 0, len(kv))
		for k := range kv {
			rest = append(rest, k)
		}
		sort.Strings(rest)
		return nil, fmt.Errorf("%s: claves desconocidas: %s", path, strings.Join(rest, ", "))
	}
	resolved := clusterFile
	if !filepath.IsAbs(resolved) {
		resolved = filepath.Join(filepath.Dir(path), clusterFile)
	}
	c, err := LoadCluster(resolved)
	if err != nil {
		return nil, err
	}
	if _, err := c.Member(nodeID); err != nil {
		return nil, err
	}
	return &Local{NodeID: nodeID, BindHost: bind, ClusterFile: resolved, Cluster: c}, nil
}
