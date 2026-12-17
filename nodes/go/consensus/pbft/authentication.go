package pbft

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Dominios de firma: separan mensajes de réplicas y respuestas a clientes.
const (
	msgDomain   = "SENTINEL-PBFT/1"
	replyDomain = "SENTINEL-PBFT-REPLY/1"
)

// Keyring guarda la clave privada propia y las públicas de todas las réplicas.
type Keyring struct {
	Self string
	priv ed25519.PrivateKey
	pubs map[string]ed25519.PublicKey
}

// GenerateKeys crea una clave distinta por réplica (<id>.key privada, <id>.pub pública).
func GenerateKeys(dir string, ids []string, force bool) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	for _, id := range ids {
		kp := filepath.Join(dir, id+".key")
		if _, err := os.Stat(kp); err == nil && !force {
			return fmt.Errorf("ya existe %s (use -force para regenerar)", kp)
		}
	}
	for _, id := range ids {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, id+".key"), []byte(hex.EncodeToString(priv.Seed())+"\n"), 0o600); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, id+".pub"), []byte(hex.EncodeToString(pub)+"\n"), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func readHex(path string, size int) ([]byte, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	raw, err := hex.DecodeString(strings.TrimSpace(string(b)))
	if err != nil || len(raw) != size {
		return nil, fmt.Errorf("%s: clave inválida", path)
	}
	return raw, nil
}

// LoadKeyring lee las públicas de todos y, si self no está vacío, la privada propia.
func LoadKeyring(dir, self string, ids []string) (*Keyring, error) {
	k := &Keyring{Self: self, pubs: map[string]ed25519.PublicKey{}}
	for _, id := range ids {
		pub, err := readHex(filepath.Join(dir, id+".pub"), ed25519.PublicKeySize)
		if err != nil {
			return nil, err
		}
		k.pubs[id] = ed25519.PublicKey(pub)
	}
	if self != "" {
		seed, err := readHex(filepath.Join(dir, self+".key"), ed25519.SeedSize)
		if err != nil {
			return nil, err
		}
		k.priv = ed25519.NewKeyFromSeed(seed)
		// La privada debe corresponder a la pública publicada para este id.
		if !k.priv.Public().(ed25519.PublicKey).Equal(k.pubs[self]) {
			return nil, errors.New("la clave privada no corresponde a " + self + ".pub")
		}
	}
	return k, nil
}

// MsgBytes son los bytes firmados de un mensaje entre réplicas.
func MsgBytes(cluster, typ string, view, seq int64, digest, sender string) []byte {
	return []byte(msgDomain + "\n" + cluster + "\n" + typ + "\n" + strconv.FormatInt(view, 10) + "\n" +
		strconv.FormatInt(seq, 10) + "\n" + digest + "\n" + sender)
}

// ReplyBytes son los bytes firmados de una respuesta a un cliente.
func ReplyBytes(cluster, replica string, view, seq, index int64, eid, hash string) []byte {
	return []byte(replyDomain + "\n" + cluster + "\n" + replica + "\n" + strconv.FormatInt(view, 10) + "\n" +
		strconv.FormatInt(seq, 10) + "\n" + strconv.FormatInt(index, 10) + "\n" + eid + "\n" + hash)
}

// Sign firma con la clave propia.
func (k *Keyring) Sign(b []byte) []byte { return ed25519.Sign(k.priv, b) }

// Verify comprueba la firma de una réplica conocida.
func (k *Keyring) Verify(sender string, b, sig []byte) bool {
	pub, ok := k.pubs[sender]
	return ok && len(sig) == ed25519.SignatureSize && ed25519.Verify(pub, b, sig)
}
