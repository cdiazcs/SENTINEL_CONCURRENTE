package pbft

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"sentinel-concurrent/nodes/go/protocol"
)

// Tipos de mensaje firmados entre réplicas.
const (
	TRequest    = "REQUEST"
	TPrePrepare = "PRE_PREPARE"
	TPrepare    = "PREPARE"
	TCommit     = "COMMIT"
	TCheckpoint = "CHECKPOINT"
	TViewChange = "VIEW_CHANGE"
	TNewView    = "NEW_VIEW"
)

// MaxFrame es el límite de las tramas del proyecto.
const MaxFrame = 65536

// NoopBody es el lote nulo que llena huecos en una vista nueva.
const NoopBody = "NOOP"

var wireTypes = map[string]bool{TRequest: true, TPrePrepare: true, TPrepare: true, TCommit: true,
	TCheckpoint: true, TViewChange: true, TNewView: true}

// NoopDigest es el resumen del lote nulo.
var NoopDigest = Digest(NoopBody)

// Msg es un mensaje firmado; si lleva cuerpo, Digest = SHA-256(cuerpo).
type Msg struct {
	Type    string
	Cluster string
	View    int64
	Seq     int64
	Digest  string
	Sender  string
	Body    string
	Sig     []byte
}

// Digest es SHA-256 en hex minúscula.
func Digest(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

func isHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// SignedBytes devuelve lo que cubre la firma.
func (m *Msg) SignedBytes() []byte {
	return MsgBytes(m.Cluster, m.Type, m.View, m.Seq, m.Digest, m.Sender)
}

// Encode serializa el mensaje en una línea.
func (m *Msg) Encode() string {
	body := "-"
	if m.Body != "" {
		body = base64.StdEncoding.EncodeToString([]byte(m.Body))
	}
	return "PBFT/1 t=" + m.Type + " c=" + m.Cluster + " v=" + strconv.FormatInt(m.View, 10) +
		" n=" + strconv.FormatInt(m.Seq, 10) + " d=" + m.Digest + " s=" + m.Sender + " b=" + body +
		" g=" + base64.StdEncoding.EncodeToString(m.Sig)
}

// DecodeMsg valida la sintaxis; la firma se comprueba aparte.
func DecodeMsg(line string) (*Msg, error) {
	parts := strings.Split(line, " ")
	if len(parts) != 9 || parts[0] != "PBFT/1" {
		return nil, errors.New("mensaje PBFT mal formado")
	}
	keys := []string{"t", "c", "v", "n", "d", "s", "b", "g"}
	vals := make([]string, 8)
	for i, k := range keys {
		p := parts[i+1]
		if !strings.HasPrefix(p, k+"=") || len(p) == len(k)+1 {
			return nil, errors.New("campo esperado: " + k)
		}
		vals[i] = p[len(k)+1:]
	}
	m := &Msg{Type: vals[0], Cluster: vals[1], Digest: vals[4], Sender: vals[5]}
	if !wireTypes[m.Type] || !protocol.IsID(m.Cluster) || !protocol.IsID(m.Sender) || !isHex64(m.Digest) {
		return nil, errors.New("tipo, clúster, emisor o resumen inválido")
	}
	var ok bool
	if m.View, ok = protocol.ParseUnsigned(vals[2], 0, 1<<62); !ok {
		return nil, errors.New("vista inválida")
	}
	if m.Seq, ok = protocol.ParseUnsigned(vals[3], 0, 1<<62); !ok {
		return nil, errors.New("secuencia inválida")
	}
	if vals[6] != "-" {
		b, err := base64.StdEncoding.DecodeString(vals[6])
		if err != nil || len(b) == 0 {
			return nil, errors.New("cuerpo inválido")
		}
		m.Body = string(b)
		// El resumen del mensaje debe ser el del cuerpo.
		if Digest(m.Body) != m.Digest {
			return nil, errors.New("el resumen no corresponde al cuerpo")
		}
	}
	sig, err := base64.StdEncoding.DecodeString(vals[7])
	if err != nil {
		return nil, errors.New("firma inválida")
	}
	m.Sig = sig
	return m, nil
}

// Request es una solicitud de cliente dentro de un lote.
type Request struct {
	RID   string
	Event *protocol.Event
}

// Key identifica la solicitud: eid, hash y rid.
func (r Request) Key() string { return r.Event.EID + " " + r.Event.SHA256() + " " + r.RID }

// EncodeBatch arma el cuerpo de un lote: una línea "rid evento" por solicitud.
func EncodeBatch(reqs []Request) string {
	if len(reqs) == 0 {
		return NoopBody
	}
	lines := make([]string, len(reqs))
	for i, r := range reqs {
		lines[i] = r.RID + " " + r.Event.Canonical()
	}
	return strings.Join(lines, "\n")
}

// DecodeBatch valida cada evento con el decodificador estricto v0.2.
func DecodeBatch(body string) ([]Request, error) {
	if body == NoopBody {
		return nil, nil
	}
	lines := strings.Split(body, "\n")
	out := make([]Request, 0, len(lines))
	for _, l := range lines {
		sp := strings.IndexByte(l, ' ')
		if sp <= 0 || !protocol.IsID(l[:sp]) {
			return nil, errors.New("solicitud sin rid válido")
		}
		ev, err := protocol.DecodeEvent(l[sp+1:])
		if err != nil {
			return nil, fmt.Errorf("evento inválido en el lote: %v", err)
		}
		out = append(out, Request{RID: l[:sp], Event: ev})
	}
	return out, nil
}

// Cert es una lista compacta de firmas: "p1:firma,p2:firma".
type Cert map[string][]byte

// Encode serializa en orden de id.
func (c Cert) Encode() string {
	ids := make([]string, 0, len(c))
	for id := range c {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = id + ":" + base64.StdEncoding.EncodeToString(c[id])
	}
	return strings.Join(parts, ",")
}

// DecodeCert rechaza firmantes repetidos.
func DecodeCert(s string) (Cert, error) {
	c := Cert{}
	if s == "" || s == "-" {
		return c, nil
	}
	for _, p := range strings.Split(s, ",") {
		i := strings.IndexByte(p, ':')
		if i <= 0 {
			return nil, errors.New("certificado mal formado")
		}
		id := p[:i]
		if _, dup := c[id]; dup {
			return nil, errors.New("firmante repetido en el certificado")
		}
		sig, err := base64.StdEncoding.DecodeString(p[i+1:])
		if err != nil {
			return nil, errors.New("firma mal formada en el certificado")
		}
		c[id] = sig
	}
	return c, nil
}

// VerifyCert exige need firmas válidas de miembros distintos sobre el mismo (tipo, vista, seq, resumen).
func VerifyCert(cfg *Config, kr *Keyring, typ string, view, seq int64, digest string, c Cert, need int) error {
	valid := 0
	for id, sig := range c {
		if !cfg.IsMember(id) {
			return errors.New("firmante ajeno al clúster: " + id)
		}
		if !kr.Verify(id, MsgBytes(cfg.Cluster, typ, view, seq, digest, id), sig) {
			return errors.New("firma inválida de " + id)
		}
		valid++
	}
	if valid < need {
		return fmt.Errorf("certificado con %d firmas, se necesitan %d", valid, need)
	}
	return nil
}

// VerifyPrepared exige el PRE_PREPARE del primario de la vista y 2f PREPARE de respaldos distintos.
func VerifyPrepared(cfg *Config, kr *Keyring, view, seq int64, digest string, c Cert) error {
	primary := cfg.Primary(view)
	sig, ok := c[primary]
	if !ok || !kr.Verify(primary, MsgBytes(cfg.Cluster, TPrePrepare, view, seq, digest, primary), sig) {
		return errors.New("falta el PRE_PREPARE firmado por el primario")
	}
	backups := 0
	for id, s := range c {
		if id == primary {
			continue
		}
		if !cfg.IsMember(id) || !kr.Verify(id, MsgBytes(cfg.Cluster, TPrepare, view, seq, digest, id), s) {
			return errors.New("PREPARE inválido de " + id)
		}
		backups++
	}
	if backups < 2*cfg.F {
		return fmt.Errorf("certificado preparado con %d PREPARE, se necesitan %d", backups, 2*cfg.F)
	}
	return nil
}

// PEntry es un certificado preparado dentro de un VIEW_CHANGE.
type PEntry struct {
	Seq, View int64
	Digest    string
	Cert      Cert
}

// VCInfo es el contenido de un VIEW_CHANGE.
type VCInfo struct {
	Sender  string
	H       int64
	HDigest string
	HCert   Cert
	P       map[int64]PEntry
}

// EncodeVC arma el cuerpo de un VIEW_CHANGE.
func EncodeVC(h int64, hDigest string, hCert Cert, p []PEntry) string {
	var sb strings.Builder
	sb.WriteString("C " + strconv.FormatInt(h, 10) + " " + hDigest + " " + orDash(hCert.Encode()))
	sort.Slice(p, func(i, j int) bool { return p[i].Seq < p[j].Seq })
	for _, e := range p {
		sb.WriteString("\nP " + strconv.FormatInt(e.Seq, 10) + " " + strconv.FormatInt(e.View, 10) + " " + e.Digest + " " + e.Cert.Encode())
	}
	return sb.String()
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// ParseVC valida un VIEW_CHANGE ya autenticado: checkpoint y certificados preparados.
func ParseVC(cfg *Config, kr *Keyring, m *Msg) (*VCInfo, error) {
	if m.Type != TViewChange || m.Body == "" {
		return nil, errors.New("no es un VIEW_CHANGE")
	}
	info := &VCInfo{Sender: m.Sender, P: map[int64]PEntry{}}
	lines := strings.Split(m.Body, "\n")
	c := strings.Split(lines[0], " ")
	if len(c) != 4 || c[0] != "C" {
		return nil, errors.New("VIEW_CHANGE sin checkpoint")
	}
	var ok bool
	if info.H, ok = protocol.ParseUnsigned(c[1], 0, 1<<62); !ok || info.H != m.Seq {
		return nil, errors.New("checkpoint inválido")
	}
	info.HDigest = c[2]
	if info.H > 0 {
		cert, err := DecodeCert(c[3])
		if err != nil {
			return nil, err
		}
		if err := VerifyCert(cfg, kr, TCheckpoint, 0, info.H, info.HDigest, cert, cfg.Quorum()); err != nil {
			return nil, fmt.Errorf("checkpoint sin prueba: %v", err)
		}
		info.HCert = cert
	}
	for _, l := range lines[1:] {
		f := strings.Split(l, " ")
		if len(f) != 5 || f[0] != "P" {
			return nil, errors.New("entrada P mal formada")
		}
		seq, ok1 := protocol.ParseUnsigned(f[1], 1, 1<<62)
		view, ok2 := protocol.ParseUnsigned(f[2], 0, 1<<62)
		if !ok1 || !ok2 || !isHex64(f[3]) || seq <= info.H || seq > info.H+cfg.Window || view >= m.View {
			return nil, errors.New("entrada P fuera de rango")
		}
		if _, dup := info.P[seq]; dup {
			return nil, errors.New("entrada P repetida")
		}
		cert, err := DecodeCert(f[4])
		if err != nil {
			return nil, err
		}
		if err := VerifyPrepared(cfg, kr, view, seq, f[3], cert); err != nil {
			return nil, err
		}
		info.P[seq] = PEntry{Seq: seq, View: view, Digest: f[3], Cert: cert}
	}
	return info, nil
}

// NewViewPlan es el resultado determinista de un conjunto de VIEW_CHANGE.
type NewViewPlan struct {
	MinS    int64
	MinSDig string
	O       map[int64]string
	MaxS    int64
}

// ComputeNewView aplica la regla de PBFT: el certificado de mayor vista gana; los huecos son NOOP.
func ComputeNewView(vcs []*VCInfo) NewViewPlan {
	plan := NewViewPlan{O: map[int64]string{}}
	for _, v := range vcs {
		if v.H > plan.MinS {
			plan.MinS, plan.MinSDig = v.H, v.HDigest
		}
	}
	plan.MaxS = plan.MinS
	for _, v := range vcs {
		for s := range v.P {
			if s > plan.MaxS {
				plan.MaxS = s
			}
		}
	}
	for n := plan.MinS + 1; n <= plan.MaxS; n++ {
		best := PEntry{View: -1}
		for _, v := range vcs {
			if e, ok := v.P[n]; ok && e.View > best.View {
				best = e
			}
		}
		if best.View >= 0 {
			plan.O[n] = best.Digest
		} else {
			plan.O[n] = NoopDigest
		}
	}
	return plan
}

// EncodeNV arma el cuerpo del NEW_VIEW: checkpoint elegido, VIEW_CHANGE usados y O.
func EncodeNV(plan NewViewPlan, vcDigests map[string]string) string {
	var sb strings.Builder
	sb.WriteString("S " + strconv.FormatInt(plan.MinS, 10) + " " + orDash(plan.MinSDig))
	ids := make([]string, 0, len(vcDigests))
	for id := range vcDigests {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		sb.WriteString("\nV " + id + " " + vcDigests[id])
	}
	for n := plan.MinS + 1; n <= plan.MaxS; n++ {
		sb.WriteString("\nO " + strconv.FormatInt(n, 10) + " " + plan.O[n])
	}
	return sb.String()
}

// ParsedNV es un NEW_VIEW sin verificar todavía contra los VIEW_CHANGE.
type ParsedNV struct {
	Plan NewViewPlan
	VC   map[string]string
}

// ParseNV solo valida la sintaxis.
func ParseNV(body string) (*ParsedNV, error) {
	out := &ParsedNV{VC: map[string]string{}, Plan: NewViewPlan{O: map[int64]string{}}}
	lines := strings.Split(body, "\n")
	s := strings.Split(lines[0], " ")
	if len(s) != 3 || s[0] != "S" {
		return nil, errors.New("NEW_VIEW sin checkpoint")
	}
	var ok bool
	if out.Plan.MinS, ok = protocol.ParseUnsigned(s[1], 0, 1<<62); !ok {
		return nil, errors.New("checkpoint inválido en NEW_VIEW")
	}
	if s[2] != "-" {
		out.Plan.MinSDig = s[2]
	}
	out.Plan.MaxS = out.Plan.MinS
	for _, l := range lines[1:] {
		f := strings.Split(l, " ")
		switch {
		case len(f) == 3 && f[0] == "V" && isHex64(f[2]):
			if _, dup := out.VC[f[1]]; dup {
				return nil, errors.New("VIEW_CHANGE repetido en NEW_VIEW")
			}
			out.VC[f[1]] = f[2]
		case len(f) == 3 && f[0] == "O" && isHex64(f[2]):
			n, ok := protocol.ParseUnsigned(f[1], 1, 1<<62)
			if !ok || n != out.Plan.MaxS+1 {
				return nil, errors.New("O no es continuo")
			}
			out.Plan.O[n] = f[2]
			out.Plan.MaxS = n
		default:
			return nil, errors.New("línea inválida en NEW_VIEW")
		}
	}
	return out, nil
}

// SamePlan compara dos planes.
func SamePlan(a, b NewViewPlan) bool {
	if a.MinS != b.MinS || a.MaxS != b.MaxS || (a.MinS > 0 && a.MinSDig != b.MinSDig) || len(a.O) != len(b.O) {
		return false
	}
	for n, d := range a.O {
		if b.O[n] != d {
			return false
		}
	}
	return true
}
