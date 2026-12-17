// Package protocol implementa el borrador SENTINEL-D v0.2 (common/PROTOCOL-V02-DRAFT.md) solo con la biblioteca estándar.
// Es equivalente a nodes/java/src/sentinel/protocol/v2 y a nodes/python/protocol_v02.py; los tres se verifican con common/test-vectors/v02-draft.
// Todas las funciones son puras y seguras entre goroutines.
package protocol

import (
	"sort"
	"strings"
	"unicode/utf8"
)

// Constantes del contrato.
const (
	Magic           = "SENTINEL/"
	Version         = "0.2"
	VersionToken    = Magic + Version
	MaxBodyBytes    = 65536
	MaxKeyLength    = 32
	MaxIDLength     = 64
	MaxListEvents   = 100
	ExtensionPrefix = "x_"
	int63Max        = int64(9223372036854775807)
)

// ErrorCode es un código de error del contrato (§6.2).
type ErrorCode string

// Códigos de error, en el mismo orden que ErrorCode.java.
const (
	Malformed          ErrorCode = "MALFORMED"
	NonCanonical       ErrorCode = "NON_CANONICAL"
	UnsupportedVersion ErrorCode = "UNSUPPORTED_VERSION"
	DuplicateField     ErrorCode = "DUPLICATE_FIELD"
	UnknownType        ErrorCode = "UNKNOWN_TYPE"
	UnknownField       ErrorCode = "UNKNOWN_FIELD"
	MissingField       ErrorCode = "MISSING_FIELD"
	InvalidField       ErrorCode = "INVALID_FIELD"
	UnexpectedType     ErrorCode = "UNEXPECTED_TYPE"
	NotImplemented     ErrorCode = "NOT_IMPLEMENTED"
	TooLarge           ErrorCode = "TOO_LARGE"
	Internal           ErrorCode = "INTERNAL"
)

var errorCodes = map[string]bool{
	"MALFORMED": true, "NON_CANONICAL": true, "UNSUPPORTED_VERSION": true, "DUPLICATE_FIELD": true,
	"UNKNOWN_TYPE": true, "UNKNOWN_FIELD": true, "MISSING_FIELD": true, "INVALID_FIELD": true,
	"UNEXPECTED_TYPE": true, "NOT_IMPLEMENTED": true, "TOO_LARGE": true, "INTERNAL": true,
}

// Error es un mensaje o evento rechazado; RequestID vacío significa que no se pudo correlacionar.
type Error struct {
	Code      ErrorCode
	Detail    string
	RequestID string
}

func (e *Error) Error() string { return string(e.Code) + ": " + e.Detail }

func newErr(code ErrorCode, detail string) *Error { return &Error{Code: code, Detail: detail} }

func (e *Error) withRequestID(rid string) *Error {
	if rid == "" || e.RequestID != "" {
		return e
	}
	return &Error{Code: e.Code, Detail: e.Detail, RequestID: rid}
}

const hexUpper = "0123456789ABCDEF"

func isUnreserved(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') ||
		b == '-' || b == '.' || b == '_' || b == '~'
}

func hexValue(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'A' && c <= 'F':
		return int(c-'A') + 10
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	}
	return -1
}

func isUpperHex(c byte) bool { return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'F') }

// PercentEncode codifica los bytes UTF-8 del texto en forma canónica (hex en mayúsculas).
func PercentEncode(text string) (string, *Error) {
	if !utf8.ValidString(text) {
		return "", newErr(InvalidField, "texto no representable en UTF-8")
	}
	var sb strings.Builder
	sb.Grow(len(text) * 3)
	for i := 0; i < len(text); i++ {
		b := text[i]
		if isUnreserved(b) {
			sb.WriteByte(b)
		} else {
			sb.WriteByte('%')
			sb.WriteByte(hexUpper[b>>4])
			sb.WriteByte(hexUpper[b&0x0F])
		}
	}
	return sb.String(), nil
}

// PercentDecode decodifica de forma estricta: MALFORMED o NON_CANONICAL, primer defecto de izquierda a derecha.
func PercentDecode(value string) (string, *Error) {
	if value == "" {
		return "", newErr(Malformed, "valor vacío")
	}
	out := make([]byte, 0, len(value))
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c == '%' {
			if i+2 >= len(value) {
				return "", newErr(Malformed, "'%' incompleto")
			}
			hi, lo := hexValue(value[i+1]), hexValue(value[i+2])
			if hi < 0 || lo < 0 {
				return "", newErr(Malformed, "'%' seguido de no-hexadecimal")
			}
			if !isUpperHex(value[i+1]) || !isUpperHex(value[i+2]) {
				return "", newErr(NonCanonical, "hex en minúscula")
			}
			b := byte(hi<<4 | lo)
			if isUnreserved(b) {
				return "", newErr(NonCanonical, "carácter no reservado codificado")
			}
			out = append(out, b)
			i += 2
		} else if c < 0x80 && isUnreserved(c) {
			out = append(out, c)
		} else {
			return "", newErr(Malformed, "carácter no permitido sin codificar")
		}
	}
	if !utf8.Valid(out) {
		return "", newErr(Malformed, "los bytes decodificados no son UTF-8 válido")
	}
	return string(out), nil
}

// IsKey comprueba [a-z][a-z0-9_]{0,31}.
func IsKey(k string) bool {
	if len(k) == 0 || len(k) > MaxKeyLength || k[0] < 'a' || k[0] > 'z' {
		return false
	}
	for i := 1; i < len(k); i++ {
		c := k[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}

func isASCIIAlnum(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
}

// IsID comprueba [A-Za-z0-9][A-Za-z0-9._-]{0,63}.
func IsID(s string) bool {
	if len(s) == 0 || len(s) > MaxIDLength || !isASCIIAlnum(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if !(isASCIIAlnum(c) || c == '.' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// IsName comprueba [a-z][a-z0-9._-]{0,31}.
func IsName(s string) bool {
	if len(s) == 0 || len(s) > 32 || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// ParseUnsigned acepta un decimal canónico (sin signo ni ceros a la izquierda) en [lo, hi].
func ParseUnsigned(s string, lo, hi int64) (int64, bool) {
	if len(s) == 0 || len(s) > 19 || (len(s) > 1 && s[0] == '0') {
		return 0, false
	}
	var v int64
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := int64(c - '0')
		if v > (int63Max-d)/10 {
			return 0, false
		}
		v = v*10 + d
	}
	if v < lo || v > hi {
		return 0, false
	}
	return v, true
}

type pair struct {
	key, value string
}

// tokenize es la etapa A: tokens separados por exactamente un espacio -> pares (clave, valor decodificado).
func tokenize(line string) ([]pair, *Error) {
	var pairs []pair
	if line == "" {
		return pairs, nil
	}
	start := 0
	for {
		sp := strings.IndexByte(line[start:], ' ')
		var token string
		if sp < 0 {
			token = line[start:]
		} else {
			token = line[start : start+sp]
		}
		if token == "" {
			return nil, newErr(Malformed, "token vacío (espacio inicial, final o doble)")
		}
		eq := strings.IndexByte(token, '=')
		if eq < 0 {
			return nil, newErr(Malformed, "token sin '='")
		}
		key := token[:eq]
		if !IsKey(key) {
			return nil, newErr(Malformed, "clave inválida")
		}
		value, err := PercentDecode(token[eq+1:])
		if err != nil {
			return nil, newErr(err.Code, "campo '"+key+"': "+err.Detail)
		}
		pairs = append(pairs, pair{key, value})
		if sp < 0 {
			return pairs, nil
		}
		start += sp + 1
	}
}

func firstDuplicate(pairs []pair) string {
	seen := make(map[string]bool, len(pairs))
	for _, p := range pairs {
		if seen[p.key] {
			return p.key
		}
		seen[p.key] = true
	}
	return ""
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// JoinCanonical une k=v con claves ascendentes y valores en percent-encoding canónico.
func JoinCanonical(fields map[string]string) (string, *Error) {
	parts := make([]string, 0, len(fields))
	for _, k := range sortedKeys(fields) {
		v, err := PercentEncode(fields[k])
		if err != nil {
			return "", err
		}
		parts = append(parts, k+"="+v)
	}
	return strings.Join(parts, " "), nil
}
