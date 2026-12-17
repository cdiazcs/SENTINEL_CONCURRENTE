package pbft

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"
)

var (
	ErrNoQuorum              = errors.New("PBFT quorum not reached")
	ErrPrimaryUnavailable    = errors.New("current PBFT primary is unavailable")
	ErrNewPrimaryUnavailable = errors.New("next PBFT primary is unavailable")
	ErrUnknownReplica        = errors.New("unknown PBFT replica")
)

type phase uint8

const (
	phasePrePrepare phase = iota + 1
	phasePrepare
	phaseCommit
	phaseViewChange
	phaseNewView
)

type message struct {
	phase     phase
	view      uint64
	sequence  uint64
	digest    string
	sender    string
	signature []byte
}

// Certificate describes a request that reached a PBFT commit quorum.
type Certificate struct {
	View       uint64
	Sequence   uint64
	Digest     string
	PreparedBy []string
	CommittedBy []string
}

// ViewChangeCertificate describes a completed view change between requests.
type ViewChangeCertificate struct {
	PreviousView uint64
	View         uint64
	Primary      string
	Signers      []string
}

// Cluster is an in-process PBFT protocol model. It validates authenticated
// phase messages and quorum rules; it does not provide inter-process transport.
type Cluster struct {
	mu          sync.Mutex
	replicas    []string
	keys        map[string][]byte
	f           int
	view        uint64
	nextSequence uint64
	unavailable map[string]bool
	byzantine   map[string]bool
}

// NewCluster creates a PBFT cluster with 3f+1 replicas and distinct keys.
// Keys are centrally held by this in-process model, not managed for deployment.
func NewCluster(keys map[string][]byte) (*Cluster, error) {
	n := len(keys)
	if n < 4 || (n-1)%3 != 0 {
		return nil, fmt.Errorf("PBFT requires 3f+1 replicas, got %d", n)
	}

	replicas := make([]string, 0, n)
	copiedKeys := make(map[string][]byte, n)
	for id, key := range keys {
		if id == "" {
			return nil, errors.New("PBFT replica ID cannot be empty")
		}
		if len(key) < 32 {
			return nil, fmt.Errorf("PBFT key for replica %q must be at least 32 bytes", id)
		}
		for _, existingKey := range copiedKeys {
			if bytes.Equal(key, existingKey) {
				return nil, errors.New("PBFT replicas must use distinct authentication keys")
			}
		}
		replicas = append(replicas, id)
		copiedKeys[id] = append([]byte(nil), key...)
	}
	sort.Strings(replicas)

	return &Cluster{
		replicas:    replicas,
		keys:        copiedKeys,
		f:           (n - 1) / 3,
		unavailable: make(map[string]bool),
		byzantine:   make(map[string]bool),
	}, nil
}

// SetUnavailable simulates a stopped or unreachable replica.
func (c *Cluster) SetUnavailable(id string, unavailable bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hasReplica(id) {
		return ErrUnknownReplica
	}
	c.unavailable[id] = unavailable
	return nil
}

// SetByzantine simulates a replica that does not issue valid votes.
func (c *Cluster) SetByzantine(id string, byzantine bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hasReplica(id) {
		return ErrUnknownReplica
	}
	c.byzantine[id] = byzantine
	return nil
}

// Submit runs pre-prepare, prepare, and commit for a non-empty request payload.
func (c *Cluster) Submit(payload []byte) (Certificate, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(payload) == 0 {
		return Certificate{}, errors.New("PBFT request payload cannot be empty")
	}
	primary := c.primary(c.view)
	if c.unavailable[primary] || c.byzantine[primary] {
		return Certificate{}, ErrPrimaryUnavailable
	}
	if c.nextSequence == ^uint64(0) {
		return Certificate{}, errors.New("PBFT sequence number exhausted")
	}

	sequence := c.nextSequence + 1
	digest := fmt.Sprintf("%x", sha256.Sum256(payload))
	prePrepare := c.sign(message{
		phase: phasePrePrepare, view: c.view, sequence: sequence,
		digest: digest, sender: primary,
	})
	if !c.verify(prePrepare) {
		return Certificate{}, errors.New("invalid PBFT pre-prepare authentication")
	}

	preparedBy := make([]string, 0, len(c.replicas))
	for _, id := range c.replicas {
		if id == primary || c.unavailable[id] || c.byzantine[id] {
			continue
		}
		vote := c.sign(message{
			phase: phasePrepare, view: c.view, sequence: sequence,
			digest: digest, sender: id,
		})
		if c.validVote(vote, phasePrepare, c.view, sequence, digest) {
			preparedBy = append(preparedBy, id)
		}
	}
	if len(preparedBy) < c.prepareQuorum() {
		return Certificate{}, fmt.Errorf("%w: prepare got %d, need %d", ErrNoQuorum, len(preparedBy), c.prepareQuorum())
	}

	committedBy := make([]string, 0, len(c.replicas))
	for _, id := range c.replicas {
		if c.unavailable[id] || c.byzantine[id] {
			continue
		}
		vote := c.sign(message{
			phase: phaseCommit, view: c.view, sequence: sequence,
			digest: digest, sender: id,
		})
		if c.validVote(vote, phaseCommit, c.view, sequence, digest) {
			committedBy = append(committedBy, id)
		}
	}
	if len(committedBy) < c.quorum() {
		return Certificate{}, fmt.Errorf("%w: commit got %d, need %d", ErrNoQuorum, len(committedBy), c.quorum())
	}

	c.nextSequence = sequence
	return Certificate{
		View:        c.view,
		Sequence:    sequence,
		Digest:      digest,
		PreparedBy:  preparedBy,
		CommittedBy: committedBy,
	}, nil
}

// ChangeView advances one view using a 2f+1 quorum. It is intentionally limited
// to stable points between requests; pending prepared requests are not transferred.
func (c *Cluster) ChangeView() (ViewChangeCertificate, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.view == ^uint64(0) {
		return ViewChangeCertificate{}, errors.New("PBFT view number exhausted")
	}
	nextView := c.view + 1
	nextPrimary := c.primary(nextView)
	if c.unavailable[nextPrimary] || c.byzantine[nextPrimary] {
		return ViewChangeCertificate{}, ErrNewPrimaryUnavailable
	}

	signers := make([]string, 0, len(c.replicas))
	viewChanges := make([]message, 0, len(c.replicas))
	for _, id := range c.replicas {
		if c.unavailable[id] || c.byzantine[id] {
			continue
		}
		vote := c.sign(message{
			phase: phaseViewChange, view: nextView,
			sequence: c.nextSequence, sender: id,
		})
		if c.verify(vote) && vote.phase == phaseViewChange && vote.view == nextView {
			signers = append(signers, id)
			viewChanges = append(viewChanges, vote)
		}
	}
	if len(signers) < c.quorum() {
		return ViewChangeCertificate{}, fmt.Errorf("%w: view-change got %d, need %d", ErrNoQuorum, len(signers), c.quorum())
	}

	proofDigest := digestMessages(viewChanges)
	newView := c.sign(message{
		phase: phaseNewView, view: nextView,
		sequence: c.nextSequence, digest: proofDigest, sender: nextPrimary,
	})
	if !c.verify(newView) || newView.phase != phaseNewView || newView.digest != proofDigest {
		return ViewChangeCertificate{}, errors.New("invalid PBFT new-view authentication")
	}

	previousView := c.view
	c.view = nextView
	return ViewChangeCertificate{
		PreviousView: previousView,
		View:         nextView,
		Primary:      nextPrimary,
		Signers:      signers,
	}, nil
}

func (c *Cluster) primary(view uint64) string {
	return c.replicas[view%uint64(len(c.replicas))]
}

func (c *Cluster) quorum() int {
	return 2*c.f + 1
}

func (c *Cluster) prepareQuorum() int {
	return 2 * c.f
}

func (c *Cluster) hasReplica(id string) bool {
	_, ok := c.keys[id]
	return ok
}

func (c *Cluster) validVote(vote message, expectedPhase phase, view, sequence uint64, digest string) bool {
	return c.verify(vote) &&
		vote.phase == expectedPhase &&
		vote.view == view &&
		vote.sequence == sequence &&
		vote.digest == digest
}

func (c *Cluster) sign(msg message) message {
	mac := hmac.New(sha256.New, c.keys[msg.sender])
	_, _ = mac.Write(canonical(msg))
	msg.signature = mac.Sum(nil)
	return msg
}

func (c *Cluster) verify(msg message) bool {
	key, ok := c.keys[msg.sender]
	if !ok {
		return false
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(canonical(msg))
	return hmac.Equal(msg.signature, mac.Sum(nil))
}

func canonical(msg message) []byte {
	var b bytes.Buffer
	b.WriteByte(byte(msg.phase))
	var numbers [16]byte
	binary.BigEndian.PutUint64(numbers[:8], msg.view)
	binary.BigEndian.PutUint64(numbers[8:], msg.sequence)
	b.Write(numbers[:])
	writeString(&b, msg.digest)
	writeString(&b, msg.sender)
	return b.Bytes()
}

func writeString(b *bytes.Buffer, value string) {
	var length [4]byte
	binary.BigEndian.PutUint32(length[:], uint32(len(value)))
	b.Write(length[:])
	b.WriteString(value)
}

func digestMessages(messages []message) string {
	sort.Slice(messages, func(i, j int) bool {
		return messages[i].sender < messages[j].sender
	})
	hash := sha256.New()
	for _, msg := range messages {
		_, _ = hash.Write(canonical(msg))
		_, _ = hash.Write(msg.signature)
	}
	return fmt.Sprintf("%x", hash.Sum(nil))
}
