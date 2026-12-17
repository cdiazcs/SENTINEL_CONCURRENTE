package protocol

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Límites y constantes del evento, esquema 1 (§7).
const (
	SupportedSchema      = 1
	MaxTimestampMs       = int64(253402300799999)
	MaxEventBytes        = 8192
	MaxPayloadBytes      = 4096
	MaxPayloadEntries    = 32
	MaxPayloadValueBytes = 1024
	EventDomainPrefix    = "SENTINEL-EVENT/1\n"
)

// Event es un evento genérico del contrato común; se construye con NewEvent o DecodeEvent.
type Event struct {
	EID       string
	Src       string
	TS        int64
	EType     string
	Schema    int
	Payload   map[string]string
	canonical string
}

func invalid(detail string) *Error { return newErr(InvalidField, detail) }

func validatePayload(payload map[string]string) *Error {
	if len(payload) > MaxPayloadEntries {
		return invalid("payload con demasiadas entradas")
	}
	for _, k := range sortedKeys(payload) {
		v := payload[k]
		if !IsKey(k) {
			return invalid("clave de payload inválida: " + k)
		}
		if v == "" {
			return invalid("valor de payload vacío: " + k)
		}
		if !utf8.ValidString(v) {
			return invalid("valor de payload no es UTF-8 válido: " + k)
		}
		if len(v) > MaxPayloadValueBytes {
			return invalid("valor de payload demasiado largo: " + k)
		}
	}
	if len(payload) > 0 {
		line, err := JoinCanonical(payload)
		if err != nil {
			return invalid("payload no codificable")
		}
		if len(line) > MaxPayloadBytes {
			return invalid("payload canónico supera 4096 bytes")
		}
	}
	return nil
}

func validateEventFields(eid, src string, ts int64, etype string, schema int, payload map[string]string) *Error {
	if !IsID(eid) {
		return invalid("eid inválido")
	}
	if !IsName(etype) {
		return invalid("etype inválido")
	}
	if err := validatePayload(payload); err != nil {
		return err
	}
	if schema != SupportedSchema {
		return invalid("schema no soportado")
	}
	if !IsID(src) {
		return invalid("src inválido")
	}
	if ts < 0 || ts > MaxTimestampMs {
		return invalid("ts fuera de rango")
	}
	return nil
}

// NewEvent valida los campos y calcula la forma canónica.
func NewEvent(eid, src string, ts int64, etype string, payload map[string]string) (*Event, *Error) {
	return newEventSchema(eid, src, ts, etype, SupportedSchema, payload)
}

func newEventSchema(eid, src string, ts int64, etype string, schema int, payload map[string]string) (*Event, *Error) {
	copied := make(map[string]string, len(payload))
	for k, v := range payload {
		copied[k] = v
	}
	if err := validateEventFields(eid, src, ts, etype, schema, copied); err != nil {
		return nil, err
	}
	fields := map[string]string{
		"eid": eid, "etype": etype, "schema": strconv.Itoa(schema), "src": src,
		"ts": strconv.FormatInt(ts, 10),
	}
	if len(copied) > 0 {
		line, err := JoinCanonical(copied)
		if err != nil {
			return nil, err
		}
		fields["payload"] = line
	}
	text, err := JoinCanonical(fields)
	if err != nil {
		return nil, err
	}
	if len(text) > MaxEventBytes {
		return nil, invalid("evento canónico supera 8192 bytes")
	}
	return &Event{EID: eid, Src: src, TS: ts, EType: etype, Schema: schema, Payload: copied, canonical: text}, nil
}

// Canonical devuelve la forma canónica (igualdad de eventos = igualdad de esta cadena).
func (e *Event) Canonical() string { return e.canonical }

// SHA256 devuelve el hash con separación de dominio de la forma canónica.
func (e *Event) SHA256() string { return EventHash(e.canonical) }

// EventHash = SHA-256(UTF-8("SENTINEL-EVENT/1\n" + canónico)) en hex minúscula; no es firma ni prueba de consenso.
func EventHash(canonical string) string {
	sum := sha256.Sum256([]byte(EventDomainPrefix + canonical))
	return hex.EncodeToString(sum[:])
}

var eventKeys = map[string]bool{"eid": true, "etype": true, "payload": true, "schema": true, "src": true, "ts": true}
var eventRequired = []string{"eid", "etype", "schema", "src", "ts"}

func decodePayload(line string) (map[string]string, *Error) {
	if len(line) > MaxPayloadBytes {
		return nil, invalid("payload supera 4096 bytes")
	}
	pairs, err := tokenize(line)
	if err != nil {
		return nil, invalid("payload: " + err.Error())
	}
	if len(pairs) == 0 {
		return nil, invalid("payload vacío")
	}
	out := make(map[string]string, len(pairs))
	prev := ""
	for i, p := range pairs {
		if i > 0 && prev >= p.key {
			return nil, invalid("payload: claves repetidas o no ascendentes")
		}
		prev = p.key
		out[p.key] = p.value
	}
	if verr := validatePayload(out); verr != nil {
		return nil, verr
	}
	return out, nil
}

// DecodeEvent aplica la decodificación estricta de §7.3; gana el primer defecto.
func DecodeEvent(text string) (*Event, *Error) {
	if len(text) > MaxEventBytes {
		return nil, invalid("evento supera 8192 bytes")
	}
	pairs, err := tokenize(text)
	if err != nil {
		return nil, err
	}
	if dup := firstDuplicate(pairs); dup != "" {
		return nil, newErr(DuplicateField, "clave repetida en el evento: "+dup)
	}
	for i := 1; i < len(pairs); i++ {
		if pairs[i-1].key >= pairs[i].key {
			return nil, newErr(NonCanonical, "claves del evento no ascendentes")
		}
	}
	fields := make(map[string]string, len(pairs))
	for _, p := range pairs {
		if !eventKeys[p.key] {
			return nil, newErr(UnknownField, "campo desconocido en el evento: "+p.key)
		}
		fields[p.key] = p.value
	}
	for _, k := range eventRequired {
		if _, ok := fields[k]; !ok {
			return nil, newErr(MissingField, "falta el campo del evento: "+k)
		}
	}
	if !IsID(fields["eid"]) {
		return nil, invalid("eid inválido")
	}
	if !IsName(fields["etype"]) {
		return nil, invalid("etype inválido")
	}
	payload := map[string]string{}
	if raw, ok := fields["payload"]; ok {
		decoded, perr := decodePayload(raw)
		if perr != nil {
			return nil, perr
		}
		payload = decoded
	}
	schema, ok := ParseUnsigned(fields["schema"], 1, 1000)
	if !ok {
		return nil, invalid("schema no es un entero 1..1000 canónico")
	}
	if schema != SupportedSchema {
		return nil, invalid("schema no soportado")
	}
	if !IsID(fields["src"]) {
		return nil, invalid("src inválido")
	}
	ts, ok := ParseUnsigned(fields["ts"], 0, MaxTimestampMs)
	if !ok {
		return nil, invalid("ts no es un entero canónico en rango")
	}
	ev, nerr := newEventSchema(fields["eid"], fields["src"], ts, fields["etype"], int(schema), payload)
	if nerr != nil {
		return nil, nerr
	}
	if ev.canonical != text {
		return nil, newErr(NonCanonical, "el evento no está en forma canónica")
	}
	return ev, nil
}

// DecodeEventList decodifica eventos canónicos separados por LF.
func DecodeEventList(value string) ([]*Event, *Error) {
	parts := strings.Split(value, "\n")
	out := make([]*Event, 0, len(parts))
	for _, part := range parts {
		ev, err := DecodeEvent(part)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, nil
}

// JoinEventList une eventos canónicos con LF (campo events de EVENTS).
func JoinEventList(events []*Event) string {
	parts := make([]string, len(events))
	for i, e := range events {
		parts[i] = e.canonical
	}
	return strings.Join(parts, "\n")
}
