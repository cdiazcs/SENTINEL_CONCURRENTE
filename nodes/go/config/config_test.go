package config

import (
	"path/filepath"
	"strings"
	"testing"
)

var configDir = filepath.Join("..", "..", "..", "config")

func TestExampleClustersAreValid(t *testing.T) {
	for _, name := range []string{"cluster.example.conf", "cluster-raft3.example.conf", "cluster-raft4.example.conf", "cluster-raft5.example.conf", "cluster-pbft4.example.conf"} {
		c, err := LoadCluster(filepath.Join(configDir, name))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(c.Members) < 3 {
			t.Fatalf("%s: %d miembros", name, len(c.Members))
		}
	}
	l, err := LoadLocal(filepath.Join(configDir, "local.example.conf"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(l.Dump(), "local.node_id=") {
		t.Fatal(l.Dump())
	}
}

func TestInvalidFilesAreRejected(t *testing.T) {
	base := "cluster.name=c\ncluster.algo=raft\ncluster.members=n1\nnode.n1.host=127.0.0.1\nnode.n1.port=9201\nnode.n1.lang=java\nnode.n1.data_dir=data/n1\n"
	if _, err := ParseCluster(base, "ok"); err != nil {
		t.Fatal(err)
	}
	bad := map[string]string{
		"clave repetida":     base + "cluster.algo=pbft\n",
		"clave desconocida":  base + "node.n1.color=rojo\n",
		"puerto inválido":    strings.Replace(base, "9201", "70000", 1),
		"algoritmo inválido": strings.Replace(base, "raft", "paxos2", 1),
		"lenguaje inválido":  strings.Replace(base, "java", "rust", 1),
		"falta campo":        strings.Replace(base, "node.n1.data_dir=data/n1\n", "", 1),
		"timeout inválido":   base + "timeout.read_ms=0\n",
		"elección invertida": base + "timeout.election_min_ms=900\ntimeout.election_max_ms=800\n",
		"línea sin igual":    base + "sin igual\n",
		"miembros repetidos": strings.Replace(base, "members=n1", "members=n1,n1", 1),
	}
	for name, text := range bad {
		if _, err := ParseCluster(text, name); err == nil {
			t.Errorf("%s: se aceptó un archivo inválido", name)
		}
	}
}
