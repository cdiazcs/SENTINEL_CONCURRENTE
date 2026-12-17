package pbft

import (
	"errors"
	"fmt"
	"testing"
)

func testCluster(t *testing.T) *Cluster {
	t.Helper()
	keys := make(map[string][]byte, 4)
	for i := 0; i < 4; i++ {
		keys[fmt.Sprintf("node-%d", i)] = []byte(fmt.Sprintf("test-only-secret-key-material-%02d", i))
	}
	cluster, err := NewCluster(keys)
	if err != nil {
		t.Fatal(err)
	}
	return cluster
}

func TestSubmitCommitsWithOneUnavailableReplica(t *testing.T) {
	cluster := testCluster(t)
	if err := cluster.SetUnavailable("node-3", true); err != nil {
		t.Fatal(err)
	}

	cert, err := cluster.Submit([]byte("event-1"))
	if err != nil {
		t.Fatal(err)
	}
	if cert.Sequence != 1 || len(cert.PreparedBy) != 2 || len(cert.CommittedBy) != 3 {
		t.Fatalf("unexpected commit certificate: %+v", cert)
	}
}

func TestSubmitFailsWithoutQuorum(t *testing.T) {
	cluster := testCluster(t)
	if err := cluster.SetUnavailable("node-2", true); err != nil {
		t.Fatal(err)
	}
	if err := cluster.SetUnavailable("node-3", true); err != nil {
		t.Fatal(err)
	}

	if _, err := cluster.Submit([]byte("event-1")); !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("Submit error = %v, want ErrNoQuorum", err)
	}
	if err := cluster.SetUnavailable("node-2", false); err != nil {
		t.Fatal(err)
	}
	cert, err := cluster.Submit([]byte("event-1"))
	if err != nil {
		t.Fatalf("Submit after restoring quorum: %v", err)
	}
	if cert.Sequence != 1 {
		t.Fatalf("sequence after an aborted attempt = %d, want 1", cert.Sequence)
	}
}

func TestChangeViewAfterPrimaryFailure(t *testing.T) {
	cluster := testCluster(t)
	if err := cluster.SetUnavailable("node-0", true); err != nil {
		t.Fatal(err)
	}

	view, err := cluster.ChangeView()
	if err != nil {
		t.Fatal(err)
	}
	if view.View != 1 || view.Primary != "node-1" || len(view.Signers) != 3 {
		t.Fatalf("unexpected view-change certificate: %+v", view)
	}
	if _, err := cluster.Submit([]byte("event-after-view-change")); err != nil {
		t.Fatalf("Submit after view change: %v", err)
	}
}

func TestByzantineReplicaCannotFormQuorum(t *testing.T) {
	cluster := testCluster(t)
	for _, id := range []string{"node-2", "node-3"} {
		if err := cluster.SetByzantine(id, true); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := cluster.Submit([]byte("event-1")); !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("Submit error = %v, want ErrNoQuorum", err)
	}
}

func TestMessageAuthenticationCoversDigest(t *testing.T) {
	cluster := testCluster(t)
	msg := cluster.sign(message{
		phase: phasePrepare, view: 2, sequence: 7,
		digest: "expected-digest", sender: "node-0",
	})
	if !cluster.verify(msg) {
		t.Fatal("signed message did not verify")
	}
	msg.digest = "tampered-digest"
	if cluster.verify(msg) {
		t.Fatal("tampered message unexpectedly verified")
	}
}

func TestNewClusterRequiresPBFTReplicaCountAndKeys(t *testing.T) {
	if _, err := NewCluster(map[string][]byte{"node-0": make([]byte, 32)}); err == nil {
		t.Fatal("NewCluster accepted an invalid replica count")
	}
	keys := make(map[string][]byte, 4)
	for i := 0; i < 4; i++ {
		key := make([]byte, 32)
		key[0] = byte(i + 1)
		keys[fmt.Sprintf("node-%d", i)] = key
	}
	keys["node-3"] = make([]byte, 8)
	if _, err := NewCluster(keys); err == nil {
		t.Fatal("NewCluster accepted a short authentication key")
	}
	keys["node-3"] = append([]byte(nil), keys["node-0"]...)
	if _, err := NewCluster(keys); err == nil {
		t.Fatal("NewCluster accepted duplicate authentication keys")
	}
}
