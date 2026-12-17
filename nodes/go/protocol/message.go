package protocol

import (
	"crypto/rand"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

type kind int

const (
	kindID kind = iota
	kindUint
	kindSHA256
	kindEvent
	kindEventList
	kindErrorCode
	kindText512
	kindAddr
	kindAlgo
	kindRole
	kindProto
)

type fieldSpec struct {
	required bool
	kind     kind
	lo, hi   int64
}

type typeSpec struct {
	request bool
	write   bool
	fields  map[string]fieldSpec
}

func req(k kind) fieldSpec { return fieldSpec{required: true, kind: k} }

func opt(k kind) fieldSpec { return fieldSpec{required: false, kind: k} }

func uintField(required bool, lo, hi int64) fieldSpec {
	return fieldSpec{required: required, kind: kindUint, lo: lo, hi: hi}
}

var messageTypes = map[string]typeSpec{
	"PING":         {request: true},
	"GET_STATUS":   {request: true},
	"GET_METRICS":  {request: true},
	"SUBMIT_EVENT": {request: true, write: true, fields: map[string]fieldSpec{"event": req(kindEvent)}},
	"GET_EVENTS": {request: true, fields: map[string]fieldSpec{
		"from": uintField(true, 0, int63Max), "limit": uintField(true, 1, 100)}},
	"PONG": {},
	"STATUS": {fields: map[string]fieldSpec{
		"algo": req(kindAlgo), "leader": opt(kindID), "proto": req(kindProto), "role": req(kindRole),
		"term": uintField(false, 0, int63Max), "uptime_ms": uintField(true, 0, int63Max)}},
	"METRICS":     {fields: metricsFields()},
	"ACK_PENDING": {fields: map[string]fieldSpec{"eid": req(kindID), "hash": req(kindSHA256)}},
	"ACK_COMMITTED": {fields: map[string]fieldSpec{
		"eid": req(kindID), "hash": req(kindSHA256), "index": uintField(true, 1, int63Max)}},
	"EVENTS": {fields: map[string]fieldSpec{
		"count": uintField(true, 0, MaxListEvents), "events": opt(kindEventList), "next": uintField(true, 0, int63Max)}},
	"NOT_LEADER": {fields: map[string]fieldSpec{"leader": opt(kindID), "leader_addr": opt(kindAddr)}},
	"ERROR":      {fields: map[string]fieldSpec{"code": req(kindErrorCode), "msg": opt(kindText512)}},
	"ERROR_BUSY": {fields: map[string]fieldSpec{"retry_after_ms": uintField(false, 0, 600000)}},
}

// MetricNames son los contadores obligatorios de METRICS, en orden canónico.
var MetricNames = []string{"accepted", "busy", "completed", "discarded", "open", "queued", "rejected_limit",
	"rejected_queue", "v1_requests", "v2_errors", "v2_requests"}

func metricsFields() map[string]fieldSpec {
	m := make(map[string]fieldSpec, len(MetricNames))
	for _, n := range MetricNames {
		m[n] = uintField(true, 0, int63Max)
	}
	return m
}

var algos = map[string]bool{"none": true, "raft": true, "multipaxos": true, "pbft": true, "hashgraph": true}
var roles = map[string]bool{"standalone": true, "follower": true, "candidate": true, "leader": true, "replica": true}

// IsKnownType indica si el tipo existe en el contrato.
func IsKnownType(t string) bool {
	_, ok := messageTypes[t]
	return ok
}

// IsRequest indica si el tipo es una petición.
func IsRequest(t string) bool { return messageTypes[t].request }

// IsWrite indica si la petición es una escritura (nunca se reintenta automáticamente).
func IsWrite(t string) bool { return messageTypes[t].write }

// IsIdempotent indica si la petición puede reintentarse con el mismo rid.
func IsIdempotent(t string) bool {
	s := messageTypes[t]
	return s.request && !s.write
}

// AllowedResponses: ERROR y ERROR_BUSY para toda petición; NOT_LEADER solo para escrituras.
func AllowedResponses(t string) map[string]bool {
	out := map[string]bool{}
	if !IsRequest(t) {
		return out
	}
	out["ERROR"], out["ERROR_BUSY"] = true, true
	switch t {
	case "PING":
		out["PONG"] = true
	case "GET_STATUS":
		out["STATUS"] = true
	case "GET_METRICS":
		out["METRICS"] = true
	case "SUBMIT_EVENT":
		out["ACK_PENDING"], out["ACK_COMMITTED"], out["NOT_LEADER"] = true, true, true
	case "GET_EVENTS":
		out["EVENTS"] = true
	}
	return out
}

// Envelope es un mensaje v0.2 con valores ya decodificados. RID vacío solo se admite en ERROR.
type Envelope struct {
	Type   string
	RID    string
	SID    string
	Fields map[string]string
}

// NewEnvelope valida las invariantes estructurales (la semántica la valida Encode).
func NewEnvelope(t, rid, sid string, fields map[string]string) (*Envelope, error) {
	if !IsKnownType(t) {
		return nil, fmt.Errorf("tipo desconocido: %q", t)
	}
	if rid == "" && t != "ERROR" {
		return nil, fmt.Errorf("rid obligatorio para %s", t)
	}
	if rid != "" && !IsID(rid) {
		return nil, fmt.Errorf("rid inválido: %q", rid)
	}
	if !IsID(sid) {
		return nil, fmt.Errorf("sid inválido: %q", sid)
	}
	copied := make(map[string]string, len(fields))
	for k, v := range fields {
		if !IsKey(k) || k == "type" || k == "rid" || k == "sid" {
			return nil, fmt.Errorf("clave inválida: %q", k)
		}
		if v == "" {
			return nil, fmt.Errorf("valor vacío para %s", k)
		}
		copied[k] = v
	}
	return &Envelope{Type: t, RID: rid, SID: sid, Fields: copied}, nil
}

// MustEnvelope es NewEnvelope para valores constantes del propio programa (entra en pánico ante un defecto).
func MustEnvelope(t, rid, sid string, fields map[string]string) *Envelope {
	e, err := NewEnvelope(t, rid, sid, fields)
	if err != nil {
		panic(err)
	}
	return e
}

// Reply crea una respuesta correlacionada (mismo rid).
func (e *Envelope) Reply(t, responder string, fields map[string]string) *Envelope {
	return MustEnvelope(t, e.RID, responder, fields)
}

// NewRequestID devuelve un UUID v4 en minúsculas.
func NewRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// IsV2 indica si un cuerpo es (o intenta ser) v0.2.
func IsV2(body string) bool { return strings.HasPrefix(body, Magic) }

func isAddr(v string) bool {
	if len(v) < 3 || len(v) > 255 {
		return false
	}
	for i := 0; i < len(v); i++ {
		if v[i] < 0x21 || v[i] > 0x7E {
			return false
		}
	}
	idx := strings.LastIndexByte(v, ':')
	if idx <= 0 {
		return false
	}
	_, ok := ParseUnsigned(v[idx+1:], 1, 65535)
	return ok
}

func checkValue(key string, f fieldSpec, v string) *Error {
	ok := false
	switch f.kind {
	case kindID:
		ok = IsID(v)
	case kindUint:
		_, ok = ParseUnsigned(v, f.lo, f.hi)
	case kindSHA256:
		ok = len(v) == 64
		for i := 0; ok && i < len(v); i++ {
			c := v[i]
			ok = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
		}
	case kindErrorCode:
		ok = errorCodes[v]
	case kindText512:
		ok = len(v) >= 1 && len(v) <= 512
	case kindAddr:
		ok = isAddr(v)
	case kindAlgo:
		ok = algos[v]
	case kindRole:
		ok = roles[v]
	case kindProto:
		ok = v == Version
	case kindEvent:
		if _, err := DecodeEvent(v); err != nil {
			return invalid("campo '" + key + "': evento inválido (" + err.Error() + ")")
		}
		ok = true
	case kindEventList:
		events, err := DecodeEventList(v)
		if err != nil {
			return invalid("campo '" + key + "': lista de eventos inválida (" + err.Error() + ")")
		}
		ok = len(events) <= MaxListEvents
	}
	if !ok {
		return invalid("valor inválido para '" + key + "'")
	}
	return nil
}

// ValidateFields es la etapa C: UNKNOWN_FIELD, MISSING_FIELD, INVALID_FIELD en orden ascendente; luego reglas cruzadas.
func ValidateFields(t string, fields map[string]string) *Error {
	spec := messageTypes[t].fields
	keys := sortedKeys(fields)
	for _, k := range keys {
		if _, ok := spec[k]; !ok && !strings.HasPrefix(k, ExtensionPrefix) {
			return newErr(UnknownField, "campo desconocido para "+t+": "+k)
		}
	}
	specKeys := make(map[string]string, len(spec))
	for k := range spec {
		specKeys[k] = ""
	}
	for _, k := range sortedKeys(specKeys) {
		if _, present := fields[k]; spec[k].required && !present {
			return newErr(MissingField, "falta el campo obligatorio de "+t+": "+k)
		}
	}
	for _, k := range keys {
		if f, ok := spec[k]; ok {
			if err := checkValue(k, f, fields[k]); err != nil {
				return err
			}
		}
	}
	if t == "EVENTS" {
		count, _ := strconv.ParseInt(fields["count"], 10, 64)
		actual := int64(0)
		if list, ok := fields["events"]; ok {
			actual = int64(len(strings.Split(list, "\n")))
		}
		if count != actual {
			return invalid("count no coincide con el número de eventos")
		}
	}
	return nil
}

// Encode valida y serializa un mensaje en su forma canónica.
func Encode(e *Envelope) (string, *Error) {
	if err := ValidateFields(e.Type, e.Fields); err != nil {
		return "", err
	}
	var sb strings.Builder
	sb.WriteString(VersionToken)
	sb.WriteString(" type=")
	sb.WriteString(e.Type)
	if e.RID != "" {
		sb.WriteString(" rid=")
		sb.WriteString(e.RID)
	}
	sb.WriteString(" sid=")
	sb.WriteString(e.SID)
	for _, k := range sortedKeys(e.Fields) {
		v, err := PercentEncode(e.Fields[k])
		if err != nil {
			return "", err
		}
		sb.WriteByte(' ')
		sb.WriteString(k)
		sb.WriteByte('=')
		sb.WriteString(v)
	}
	body := sb.String()
	if len(body) > MaxBodyBytes {
		return "", &Error{Code: TooLarge, Detail: "el mensaje supera 65536 bytes", RequestID: e.RID}
	}
	return body, nil
}

func isVersionToken(token string) bool {
	v := token[len(Magic):]
	dot := strings.IndexByte(v, '.')
	if dot <= 0 || dot >= len(v)-1 || len(v) > 16 {
		return false
	}
	for i := 0; i < len(v); i++ {
		if i != dot && (v[i] < '0' || v[i] > '9') {
			return false
		}
	}
	return true
}

// BestEffortRequestID: rid para un ERROR si hay exactamente un token rid=<ID válido>.
func BestEffortRequestID(body string) string {
	if !IsV2(body) {
		return ""
	}
	found, n := "", 0
	for _, token := range strings.Split(body, " ") {
		if strings.HasPrefix(token, "rid=") {
			n++
			found = token[4:]
		}
	}
	if n != 1 || !IsID(found) {
		return ""
	}
	return found
}

func decodeStages(body string) (*Envelope, *Error) {
	if len(body) > MaxBodyBytes {
		return nil, newErr(TooLarge, "cuerpo mayor que 65536 bytes")
	}
	sp := strings.IndexByte(body, ' ')
	version := body
	if sp >= 0 {
		version = body[:sp]
	}
	if version != VersionToken {
		if strings.HasPrefix(version, Magic) && isVersionToken(version) {
			return nil, newErr(UnsupportedVersion, "versión no soportada")
		}
		return nil, newErr(Malformed, "prefijo de versión inválido")
	}
	if sp < 0 {
		return nil, newErr(Malformed, "mensaje sin campos")
	}
	rest := body[sp+1:]
	if rest == "" {
		return nil, newErr(Malformed, "token vacío (espacio final) tras la versión")
	}
	pairs, err := tokenize(rest)
	if err != nil {
		return nil, err
	}
	if dup := firstDuplicate(pairs); dup != "" {
		return nil, newErr(DuplicateField, "clave repetida: "+dup)
	}
	if pairs[0].key != "type" {
		return nil, newErr(Malformed, "el primer campo debe ser 'type'")
	}
	i := 1
	if i < len(pairs) && pairs[i].key == "rid" {
		i++
	}
	if i < len(pairs) && pairs[i].key == "sid" {
		i++
	}
	prev := ""
	for j := i; j < len(pairs); j++ {
		k := pairs[j].key
		if k == "type" || k == "rid" || k == "sid" {
			return nil, newErr(NonCanonical, "cabecera '"+k+"' fuera de su posición")
		}
		if j > i && prev > k {
			return nil, newErr(NonCanonical, "campos no ascendentes")
		}
		prev = k
	}
	fields := make(map[string]string, len(pairs))
	for _, p := range pairs {
		fields[p.key] = p.value
	}
	t := fields["type"]
	delete(fields, "type")
	if !IsKnownType(t) {
		return nil, newErr(UnknownType, "tipo desconocido")
	}
	rid, hasRID := fields["rid"]
	sid, hasSID := fields["sid"]
	delete(fields, "rid")
	delete(fields, "sid")
	if !hasRID && t != "ERROR" {
		return nil, newErr(MissingField, "falta rid")
	}
	if !hasSID {
		return nil, newErr(MissingField, "falta sid")
	}
	if hasRID && !IsID(rid) {
		return nil, newErr(InvalidField, "rid inválido")
	}
	if !IsID(sid) {
		return nil, newErr(InvalidField, "sid inválido")
	}
	if verr := ValidateFields(t, fields); verr != nil {
		return nil, verr.withRequestID(rid)
	}
	return &Envelope{Type: t, RID: rid, SID: sid, Fields: fields}, nil
}

// Decode aplica las etapas A, B y C de §6.1; el error lleva el rid recuperable si existe.
func Decode(body string) (*Envelope, *Error) {
	env, err := decodeStages(body)
	if err != nil {
		return nil, err.withRequestID(BestEffortRequestID(body))
	}
	return env, nil
}

// TruncateUTF8 recorta a max bytes sin partir un carácter.
func TruncateUTF8(s string, max int) string {
	if len(s) <= max {
		return s
	}
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if (r == utf8.RuneError && size == 1) || i+size > max {
			return s[:i]
		}
		i += size
	}
	return s
}

// NewError crea una respuesta ERROR (msg truncado a 512 bytes).
func NewError(rid, responder string, code ErrorCode, msg string) *Envelope {
	f := map[string]string{"code": string(code)}
	if m := TruncateUTF8(msg, 512); m != "" {
		f["msg"] = m
	}
	return MustEnvelope("ERROR", rid, responder, f)
}

// ErrorFor convierte un error de decodificación en la respuesta ERROR correspondiente.
func ErrorFor(err *Error, responder string) *Envelope {
	return NewError(err.RequestID, responder, err.Code, err.Detail)
}

// Veredictos de correlación (§8.1).
const (
	OK             = "OK"
	PeerV1Only     = "PEER_V1_ONLY"
	NotV2          = "NOT_V2"
	Invalid        = "INVALID"
	RIDMismatch    = "RID_MISMATCH"
	TypeNotAllowed = "TYPE_NOT_ALLOWED"
)

// V1UnknownCommand es la respuesta de un par que solo habla v0.1.
const V1UnknownCommand = "ERROR UNKNOWN_COMMAND"

// Correlate decide si reply es una respuesta aceptable para request (función pura).
func Correlate(request *Envelope, reply string) (string, *Envelope, string) {
	if !IsV2(reply) {
		if reply == V1UnknownCommand {
			return PeerV1Only, nil, "el par no implementa v0.2 (respondió ERROR UNKNOWN_COMMAND de v0.1)"
		}
		return NotV2, nil, "respuesta no v0.2"
	}
	env, err := Decode(reply)
	if err != nil {
		return Invalid, nil, "respuesta v0.2 inválida: " + err.Error()
	}
	if env.RID != request.RID {
		return RIDMismatch, env, "rid no correlacionado: se esperaba " + request.RID + " y llegó " + env.RID
	}
	if !AllowedResponses(request.Type)[env.Type] {
		return TypeNotAllowed, env, "tipo de respuesta " + env.Type + " no permitido para " + request.Type
	}
	return OK, env, ""
}
