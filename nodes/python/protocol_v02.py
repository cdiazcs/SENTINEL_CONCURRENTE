"""Codec del protocolo SENTINEL-D v0.2 (borrador) para Python, solo biblioteca estándar.

Contrato: common/PROTOCOL-V02-DRAFT.md. Equivalente a nodes/java/src/sentinel/protocol/v2
y verificado contra common/test-vectors/v02-draft (tests/python/test_protocol_v02.py).
El oráculo de esa carpeta es una implementación independiente y no se importa aquí.

Sin estado global mutable: todas las funciones son seguras entre hilos.
"""
import hashlib
import uuid
from types import MappingProxyType

MAGIC = "SENTINEL/"
VERSION = "0.2"
VERSION_TOKEN = MAGIC + VERSION
MAX_BODY_BYTES = 65536
MAX_KEY_LENGTH = 32
MAX_ID_LENGTH = 64
MAX_LIST_EVENTS = 100
EXTENSION_PREFIX = "x_"

SUPPORTED_SCHEMA = 1
MAX_TIMESTAMP_MS = 253402300799999
MAX_EVENT_BYTES = 8192
MAX_PAYLOAD_BYTES = 4096
MAX_PAYLOAD_ENTRIES = 32
MAX_PAYLOAD_VALUE_BYTES = 1024
EVENT_DOMAIN_PREFIX = "SENTINEL-EVENT/1\n"
INT63_MAX = 9223372036854775807

_UNRESERVED = frozenset(b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~")
_HEX_UPPER = "0123456789ABCDEF"
_DIGITS = frozenset("0123456789")

# Códigos de error (§6.2), en el mismo orden que ErrorCode.java.
MALFORMED = "MALFORMED"
NON_CANONICAL = "NON_CANONICAL"
UNSUPPORTED_VERSION = "UNSUPPORTED_VERSION"
DUPLICATE_FIELD = "DUPLICATE_FIELD"
UNKNOWN_TYPE = "UNKNOWN_TYPE"
UNKNOWN_FIELD = "UNKNOWN_FIELD"
MISSING_FIELD = "MISSING_FIELD"
INVALID_FIELD = "INVALID_FIELD"
UNEXPECTED_TYPE = "UNEXPECTED_TYPE"
NOT_IMPLEMENTED = "NOT_IMPLEMENTED"
TOO_LARGE = "TOO_LARGE"
INTERNAL = "INTERNAL"
ERROR_CODES = (MALFORMED, NON_CANONICAL, UNSUPPORTED_VERSION, DUPLICATE_FIELD, UNKNOWN_TYPE, UNKNOWN_FIELD,
               MISSING_FIELD, INVALID_FIELD, UNEXPECTED_TYPE, NOT_IMPLEMENTED, TOO_LARGE, INTERNAL)

ALGOS = frozenset({"none", "raft", "multipaxos", "pbft", "hashgraph"})
ROLES = frozenset({"standalone", "follower", "candidate", "leader", "replica"})


class ProtocolError(Exception):
    """Mensaje o evento rechazado: lleva el código del contrato y, si se conoce, el rid."""

    def __init__(self, code, detail="", request_id=None):
        super().__init__(code + ": " + detail)
        self.code = code
        self.detail = detail
        self.request_id = request_id

    def with_request_id(self, rid):
        if rid is None or self.request_id is not None:
            return self
        return ProtocolError(self.code, self.detail, rid)


# ------------------------------------------------------------------ esquema de mensajes (§5)

# kind: "ID", "SHA256", "EVENT", "EVENT_LIST", "ERROR_CODE", "TEXT512", "ADDR", "ALGO", "ROLE", "PROTO"
# o ("UINT", min, max) para enteros.
_UINT = ("UINT", 0, INT63_MAX)
_INDEX = ("UINT", 1, INT63_MAX)
_LIMIT = ("UINT", 1, 100)
_COUNT = ("UINT", 0, MAX_LIST_EVENTS)
_RETRY = ("UINT", 0, 600000)

# tipo -> (es_peticion, es_escritura, {clave: (obligatoria, formato)})
MESSAGE_TYPES = {
    "PING": (True, False, {}),
    "GET_STATUS": (True, False, {}),
    "GET_METRICS": (True, False, {}),
    "SUBMIT_EVENT": (True, True, {"event": (True, "EVENT")}),
    "GET_EVENTS": (True, False, {"from": (True, _UINT), "limit": (True, _LIMIT)}),
    "PONG": (False, False, {}),
    "STATUS": (False, False, {"algo": (True, "ALGO"), "leader": (False, "ID"), "proto": (True, "PROTO"),
                              "role": (True, "ROLE"), "term": (False, _UINT), "uptime_ms": (True, _UINT)}),
    "METRICS": (False, False, {k: (True, _UINT) for k in (
        "accepted", "busy", "completed", "discarded", "open", "queued", "rejected_limit", "rejected_queue",
        "v1_requests", "v2_errors", "v2_requests")}),
    "ACK_PENDING": (False, False, {"eid": (True, "ID"), "hash": (True, "SHA256")}),
    "ACK_COMMITTED": (False, False, {"eid": (True, "ID"), "hash": (True, "SHA256"), "index": (True, _INDEX)}),
    "EVENTS": (False, False, {"count": (True, _COUNT), "events": (False, "EVENT_LIST"), "next": (True, _UINT)}),
    "NOT_LEADER": (False, False, {"leader": (False, "ID"), "leader_addr": (False, "ADDR")}),
    "ERROR": (False, False, {"code": (True, "ERROR_CODE"), "msg": (False, "TEXT512")}),
    "ERROR_BUSY": (False, False, {"retry_after_ms": (False, _RETRY)}),
}

_ALLOWED_EXTRA = {
    "PING": {"PONG"}, "GET_STATUS": {"STATUS"}, "GET_METRICS": {"METRICS"},
    "SUBMIT_EVENT": {"ACK_PENDING", "ACK_COMMITTED", "NOT_LEADER"}, "GET_EVENTS": {"EVENTS"},
}


def is_request(mtype):
    return MESSAGE_TYPES[mtype][0]


def is_write(mtype):
    return MESSAGE_TYPES[mtype][1]


def is_idempotent(mtype):
    return is_request(mtype) and not is_write(mtype)


def allowed_responses(mtype):
    """ERROR y ERROR_BUSY valen para toda petición; NOT_LEADER solo para escrituras."""
    if not is_request(mtype):
        return frozenset()
    return frozenset(_ALLOWED_EXTRA[mtype] | {"ERROR", "ERROR_BUSY"})


# ------------------------------------------------------------------ gramática (§3, §4)

def utf8_strict(text):
    try:
        return text.encode("utf-8", "strict")
    except UnicodeEncodeError:
        raise ProtocolError(INVALID_FIELD, "texto no representable en UTF-8 (surrogate suelto)")


def utf8_length(text):
    return len(text.encode("utf-8", "surrogatepass"))


def percent_encode(text):
    out = []
    for b in utf8_strict(text):
        if b in _UNRESERVED:
            out.append(chr(b))
        else:
            out.append("%" + _HEX_UPPER[b >> 4] + _HEX_UPPER[b & 0x0F])
    return "".join(out)


def _hex_value(c):
    if "0" <= c <= "9":
        return ord(c) - 48
    if "A" <= c <= "F":
        return ord(c) - 55
    if "a" <= c <= "f":
        return ord(c) - 87
    return -1


def percent_decode(value):
    """Decodificación estricta: MALFORMED o NON_CANONICAL, primer defecto de izquierda a derecha."""
    if value == "":
        raise ProtocolError(MALFORMED, "valor vacío")
    out = bytearray()
    i = 0
    n = len(value)
    while i < n:
        c = value[i]
        if c == "%":
            if i + 2 >= n:
                raise ProtocolError(MALFORMED, "'%%' incompleto en la posición %d" % i)
            hi = _hex_value(value[i + 1])
            lo = _hex_value(value[i + 2])
            if hi < 0 or lo < 0:
                raise ProtocolError(MALFORMED, "'%%' seguido de no-hexadecimal en la posición %d" % i)
            if value[i + 1] not in _HEX_UPPER or value[i + 2] not in _HEX_UPPER:
                raise ProtocolError(NON_CANONICAL, "hex en minúscula en la posición %d" % i)
            b = (hi << 4) | lo
            if b in _UNRESERVED:
                raise ProtocolError(NON_CANONICAL, "carácter no reservado codificado en la posición %d" % i)
            out.append(b)
            i += 3
        elif ord(c) < 0x80 and ord(c) in _UNRESERVED:
            out.append(ord(c))
            i += 1
        else:
            raise ProtocolError(MALFORMED, "carácter no permitido sin codificar (U+%04X) en la posición %d" % (ord(c), i))
    try:
        return bytes(out).decode("utf-8", "strict")
    except UnicodeDecodeError:
        raise ProtocolError(MALFORMED, "los bytes decodificados no son UTF-8 válido")


def is_key(k):
    if not 1 <= len(k) <= MAX_KEY_LENGTH or not ("a" <= k[0] <= "z"):
        return False
    return all(("a" <= c <= "z") or ("0" <= c <= "9") or c == "_" for c in k[1:])


def _is_ascii_alnum(c):
    return ("A" <= c <= "Z") or ("a" <= c <= "z") or ("0" <= c <= "9")


def is_id(s):
    if not isinstance(s, str) or not 1 <= len(s) <= MAX_ID_LENGTH:
        return False
    if not _is_ascii_alnum(s[0]):
        return False
    return all(_is_ascii_alnum(c) or c in "._-" for c in s[1:])


def is_name(s):
    if not isinstance(s, str) or not 1 <= len(s) <= 32 or not ("a" <= s[0] <= "z"):
        return False
    return all(("a" <= c <= "z") or ("0" <= c <= "9") or c in "._-" for c in s[1:])


def parse_unsigned(s, lo, hi):
    """Entero decimal canónico en [lo, hi]; None si no cumple."""
    if not isinstance(s, str) or not 1 <= len(s) <= 19 or any(c not in _DIGITS for c in s):
        return None
    if len(s) > 1 and s[0] == "0":
        return None
    v = int(s)
    if v > INT63_MAX or v < lo or v > hi:
        return None
    return v


def tokenize(line):
    """Etapa A: tokens separados por exactamente un espacio -> [(clave, valor_decodificado)]."""
    pairs = []
    if line == "":
        return pairs
    start = 0
    while True:
        sp = line.find(" ", start)
        token = line[start:] if sp < 0 else line[start:sp]
        if token == "":
            raise ProtocolError(MALFORMED, "token vacío (espacio inicial, final o doble) en la posición %d" % start)
        eq = token.find("=")
        if eq < 0:
            raise ProtocolError(MALFORMED, "token sin '='")
        key = token[:eq]
        if not is_key(key):
            raise ProtocolError(MALFORMED, "clave inválida: " + key[:40])
        try:
            value = percent_decode(token[eq + 1:])
        except ProtocolError as e:
            raise ProtocolError(e.code, "campo '%s': %s" % (key, e.detail))
        pairs.append((key, value))
        if sp < 0:
            return pairs
        start = sp + 1


def first_duplicate(pairs):
    seen = set()
    for k, _ in pairs:
        if k in seen:
            return k
        seen.add(k)
    return None


def join_canonical(fields):
    return " ".join(k + "=" + percent_encode(fields[k]) for k in sorted(fields))


# ------------------------------------------------------------------ eventos (§7)

class Event:
    """Evento genérico, esquema 1. Inmutable; igualdad = forma canónica idéntica."""

    __slots__ = ("eid", "src", "ts", "etype", "schema", "payload", "_canonical")

    def __init__(self, eid, src, ts, etype, payload=None, schema=SUPPORTED_SCHEMA):
        payload = dict(payload or {})
        validate_event_fields(eid, src, ts, etype, schema, payload)
        object.__setattr__(self, "eid", eid)
        object.__setattr__(self, "src", src)
        object.__setattr__(self, "ts", ts)
        object.__setattr__(self, "etype", etype)
        object.__setattr__(self, "schema", schema)
        # Exponemos una vista de solo lectura para que nadie cambie el payload sin cambiar su forma canónica.
        object.__setattr__(self, "payload", MappingProxyType(payload))
        object.__setattr__(self, "_canonical", _event_canonical(eid, etype, payload, schema, src, ts))

    def __setattr__(self, name, value):
        raise AttributeError("Event es inmutable")

    def __delattr__(self, name):
        raise AttributeError("Event es inmutable")

    def canonical(self):
        return self._canonical

    def sha256(self):
        return event_hash(self._canonical)

    def __eq__(self, other):
        return isinstance(other, Event) and other._canonical == self._canonical

    def __hash__(self):
        return hash(self._canonical)

    def __repr__(self):
        return "Event(%s)" % self._canonical


def _invalid(detail):
    return ProtocolError(INVALID_FIELD, detail)


def _validate_payload(payload):
    if len(payload) > MAX_PAYLOAD_ENTRIES:
        raise _invalid("payload con más de %d entradas" % MAX_PAYLOAD_ENTRIES)
    for k in sorted(payload):
        v = payload[k]
        if not isinstance(k, str) or not is_key(k):
            raise _invalid("clave de payload inválida: %r" % (k,))
        if not isinstance(v, str) or v == "":
            raise _invalid("valor de payload vacío o no textual: " + k)
        try:
            raw = v.encode("utf-8", "strict")
        except UnicodeEncodeError:
            raise _invalid("valor de payload no es UTF-8 válido: " + k)
        if len(raw) > MAX_PAYLOAD_VALUE_BYTES:
            raise _invalid("valor de payload '%s' supera %d bytes" % (k, MAX_PAYLOAD_VALUE_BYTES))
    if payload and utf8_length(join_canonical(payload)) > MAX_PAYLOAD_BYTES:
        raise _invalid("payload canónico supera %d bytes" % MAX_PAYLOAD_BYTES)


def validate_event_fields(eid, src, ts, etype, schema, payload):
    """Orden de clave canónico: eid, etype, payload, schema, src, ts (todo INVALID_FIELD)."""
    if not is_id(eid):
        raise _invalid("eid inválido")
    if not is_name(etype):
        raise _invalid("etype inválido")
    _validate_payload(payload)
    if schema != SUPPORTED_SCHEMA or isinstance(schema, bool):
        raise _invalid("schema no soportado: %r" % (schema,))
    if not is_id(src):
        raise _invalid("src inválido")
    if not isinstance(ts, int) or isinstance(ts, bool) or not 0 <= ts <= MAX_TIMESTAMP_MS:
        raise _invalid("ts fuera de rango")


def _event_canonical(eid, etype, payload, schema, src, ts):
    fields = {"eid": eid, "etype": etype, "schema": str(schema), "src": src, "ts": str(ts)}
    if payload:
        fields["payload"] = join_canonical(payload)
    text = join_canonical(fields)
    if utf8_length(text) > MAX_EVENT_BYTES:
        raise _invalid("evento canónico supera %d bytes" % MAX_EVENT_BYTES)
    return text


_EVENT_KEYS = frozenset({"eid", "etype", "payload", "schema", "src", "ts"})
_EVENT_REQUIRED = ("eid", "etype", "schema", "src", "ts")


def _decode_payload(line):
    if utf8_length(line) > MAX_PAYLOAD_BYTES:
        raise _invalid("payload supera %d bytes" % MAX_PAYLOAD_BYTES)
    try:
        pairs = tokenize(line)
    except ProtocolError as e:
        raise _invalid("payload: " + str(e))
    if not pairs:
        raise _invalid("payload vacío (omita el campo)")
    out = {}
    prev = None
    for k, v in pairs:
        if prev is not None and prev >= k:
            raise _invalid("payload: claves repetidas o no ascendentes (%s)" % k)
        prev = k
        out[k] = v
    _validate_payload(out)
    return out


def decode_event(text):
    """Decodificación estricta (§7.3); primer defecto gana."""
    if utf8_length(text) > MAX_EVENT_BYTES:
        raise _invalid("evento supera %d bytes" % MAX_EVENT_BYTES)
    pairs = tokenize(text)
    dup = first_duplicate(pairs)
    if dup is not None:
        raise ProtocolError(DUPLICATE_FIELD, "clave repetida en el evento: " + dup)
    for a, b in zip(pairs, pairs[1:]):
        if a[0] >= b[0]:
            raise ProtocolError(NON_CANONICAL, "claves del evento no ascendentes: %s antes de %s" % (a[0], b[0]))
    fields = dict(pairs)
    for k, _ in pairs:
        if k not in _EVENT_KEYS:
            raise ProtocolError(UNKNOWN_FIELD, "campo desconocido en el evento: " + k)
    for k in _EVENT_REQUIRED:
        if k not in fields:
            raise ProtocolError(MISSING_FIELD, "falta el campo del evento: " + k)
    if not is_id(fields["eid"]):
        raise _invalid("eid inválido")
    if not is_name(fields["etype"]):
        raise _invalid("etype inválido")
    payload = _decode_payload(fields["payload"]) if "payload" in fields else {}
    schema = parse_unsigned(fields["schema"], 1, 1000)
    if schema is None:
        raise _invalid("schema no es un entero 1..1000 canónico")
    if schema != SUPPORTED_SCHEMA:
        raise _invalid("schema no soportado: %d" % schema)
    if not is_id(fields["src"]):
        raise _invalid("src inválido")
    ts = parse_unsigned(fields["ts"], 0, MAX_TIMESTAMP_MS)
    if ts is None:
        raise _invalid("ts no es un entero canónico en rango")
    ev = Event(fields["eid"], fields["src"], ts, fields["etype"], payload, schema)
    if ev.canonical() != text:
        raise ProtocolError(NON_CANONICAL, "el evento no está en forma canónica")
    return ev


def decode_event_list(value):
    return [decode_event(part) for part in value.split("\n")]


def join_event_list(events):
    return "\n".join(e.canonical() for e in events)


def event_hash(canonical):
    """SHA-256(UTF-8("SENTINEL-EVENT/1\\n" + canónico)) en hex minúscula. No es firma ni prueba de consenso."""
    return hashlib.sha256((EVENT_DOMAIN_PREFIX + canonical).encode("utf-8")).hexdigest()


# ------------------------------------------------------------------ mensajes

class Envelope:
    """Mensaje v0.2 inmutable con valores ya decodificados. rid = solicitud lógica; sid = emisor declarado."""

    __slots__ = ("type", "rid", "sid", "fields")

    def __init__(self, mtype, rid, sid, fields=None):
        if mtype not in MESSAGE_TYPES:
            raise ValueError("tipo desconocido: %r" % (mtype,))
        if rid is None:
            if mtype != "ERROR":
                raise ValueError("rid obligatorio para " + mtype)
        elif not is_id(rid):
            raise ValueError("rid inválido: %r" % (rid,))
        if not is_id(sid):
            raise ValueError("sid inválido: %r" % (sid,))
        copy = {}
        for k, v in (fields or {}).items():
            if not isinstance(k, str) or not is_key(k) or k in ("type", "rid", "sid"):
                raise ValueError("clave inválida: %r" % (k,))
            if not isinstance(v, str) or v == "":
                raise ValueError("valor vacío o no textual para " + k)
            copy[k] = v
        object.__setattr__(self, "type", mtype)
        object.__setattr__(self, "rid", rid)
        object.__setattr__(self, "sid", sid)
        # Igual que en Event: los campos quedan en una vista de solo lectura sobre una copia privada.
        object.__setattr__(self, "fields", MappingProxyType(copy))

    def __setattr__(self, name, value):
        raise AttributeError("Envelope es inmutable")

    def __delattr__(self, name):
        raise AttributeError("Envelope es inmutable")

    def get(self, key, default=None):
        return self.fields.get(key, default)

    def reply(self, mtype, responder_id, fields=None):
        return Envelope(mtype, self.rid, responder_id, fields)

    def __eq__(self, other):
        return (isinstance(other, Envelope) and (self.type, self.rid, self.sid, self.fields)
                == (other.type, other.rid, other.sid, other.fields))

    def __repr__(self):
        return "Envelope(%s, rid=%s, sid=%s, %r)" % (self.type, self.rid, self.sid, self.fields)


def new_request_id():
    """rid nuevo para una solicitud lógica nueva (UUID v4 en minúsculas)."""
    return str(uuid.uuid4())


def is_v2(body):
    return body.startswith(MAGIC)


def _check_value(kind, v, key):
    if isinstance(kind, tuple):
        return parse_unsigned(v, kind[1], kind[2]) is not None
    if kind == "ID":
        return is_id(v)
    if kind == "SHA256":
        return len(v) == 64 and all(c in "0123456789abcdef" for c in v)
    if kind == "ERROR_CODE":
        return v in ERROR_CODES
    if kind == "TEXT512":
        return 1 <= utf8_length(v) <= 512
    if kind == "ADDR":
        if not 3 <= len(v) <= 255 or any(not (0x21 <= ord(c) <= 0x7E) for c in v):
            return False
        idx = v.rfind(":")
        return idx > 0 and parse_unsigned(v[idx + 1:], 1, 65535) is not None
    if kind == "ALGO":
        return v in ALGOS
    if kind == "ROLE":
        return v in ROLES
    if kind == "PROTO":
        return v == VERSION
    if kind == "EVENT":
        try:
            decode_event(v)
        except ProtocolError as e:
            raise _invalid("campo '%s': evento inválido (%s)" % (key, e))
        return True
    if kind == "EVENT_LIST":
        try:
            events = decode_event_list(v)
        except ProtocolError as e:
            raise _invalid("campo '%s': lista de eventos inválida (%s)" % (key, e))
        return len(events) <= MAX_LIST_EVENTS
    raise AssertionError(kind)


def validate_fields(mtype, fields):
    """Etapa C: UNKNOWN_FIELD, MISSING_FIELD, INVALID_FIELD en orden ascendente de clave; luego reglas cruzadas."""
    spec = MESSAGE_TYPES[mtype][2]
    for k in sorted(fields):
        if k not in spec and not k.startswith(EXTENSION_PREFIX):
            raise ProtocolError(UNKNOWN_FIELD, "campo desconocido para %s: %s" % (mtype, k))
    for k in sorted(spec):
        if spec[k][0] and k not in fields:
            raise ProtocolError(MISSING_FIELD, "falta el campo obligatorio de %s: %s" % (mtype, k))
    for k in sorted(fields):
        if k in spec and not _check_value(spec[k][1], fields[k], k):
            raise _invalid("valor inválido para '%s'" % k)
    if mtype == "EVENTS":
        actual = len(fields["events"].split("\n")) if "events" in fields else 0
        if int(fields["count"]) != actual:
            raise _invalid("count=%s no coincide con el número de eventos (%d)" % (fields["count"], actual))


def encode(env):
    validate_fields(env.type, env.fields)
    parts = [VERSION_TOKEN, "type=" + env.type]
    if env.rid is not None:
        parts.append("rid=" + env.rid)
    parts.append("sid=" + env.sid)
    for k in sorted(env.fields):
        parts.append(k + "=" + percent_encode(env.fields[k]))
    body = " ".join(parts)
    size = utf8_length(body)
    if size > MAX_BODY_BYTES:
        raise ProtocolError(TOO_LARGE, "el mensaje ocupa %d bytes (máximo %d)" % (size, MAX_BODY_BYTES), env.rid)
    return body


def _is_version_token(token):
    v = token[len(MAGIC):]
    dot = v.find(".")
    if dot <= 0 or dot >= len(v) - 1 or len(v) > 16:
        return False
    return all(c in _DIGITS for c in v[:dot]) and all(c in _DIGITS for c in v[dot + 1:])


def best_effort_request_id(body):
    """rid para un ERROR cuando el mensaje no se pudo decodificar: exactamente un token rid=<ID válido>."""
    if not is_v2(body):
        return None
    found = None
    for token in body.split(" "):
        if token.startswith("rid="):
            if found is not None:
                return None
            found = token[4:]
    return found if found is not None and is_id(found) else None


def _decode_stages(body):
    if utf8_length(body) > MAX_BODY_BYTES:
        raise ProtocolError(TOO_LARGE, "cuerpo mayor que %d bytes" % MAX_BODY_BYTES)
    sp = body.find(" ")
    version = body if sp < 0 else body[:sp]
    if version != VERSION_TOKEN:
        if version.startswith(MAGIC) and _is_version_token(version):
            raise ProtocolError(UNSUPPORTED_VERSION, "versión no soportada: " + version[:40])
        raise ProtocolError(MALFORMED, "prefijo de versión inválido: " + version[:40])
    if sp < 0:
        raise ProtocolError(MALFORMED, "mensaje sin campos")
    rest = body[sp + 1:]
    if rest == "":
        raise ProtocolError(MALFORMED, "token vacío (espacio final) tras la versión")
    pairs = tokenize(rest)
    dup = first_duplicate(pairs)
    if dup is not None:
        raise ProtocolError(DUPLICATE_FIELD, "clave repetida: " + dup)
    if pairs[0][0] != "type":
        raise ProtocolError(MALFORMED, "el primer campo debe ser 'type'")
    i = 1
    if i < len(pairs) and pairs[i][0] == "rid":
        i += 1
    if i < len(pairs) and pairs[i][0] == "sid":
        i += 1
    prev = None
    for k, _ in pairs[i:]:
        if k in ("type", "rid", "sid"):
            raise ProtocolError(NON_CANONICAL, "cabecera '%s' fuera de su posición" % k)
        if prev is not None and prev > k:
            raise ProtocolError(NON_CANONICAL, "campos no ascendentes: %s antes de %s" % (prev, k))
        prev = k
    fields = dict(pairs)
    mtype = fields.pop("type")
    if mtype not in MESSAGE_TYPES:
        raise ProtocolError(UNKNOWN_TYPE, "tipo desconocido: " + mtype[:40])
    rid = fields.pop("rid", None)
    sid = fields.pop("sid", None)
    if rid is None and mtype != "ERROR":
        raise ProtocolError(MISSING_FIELD, "falta rid")
    if sid is None:
        raise ProtocolError(MISSING_FIELD, "falta sid")
    if rid is not None and not is_id(rid):
        raise ProtocolError(INVALID_FIELD, "rid inválido")
    if not is_id(sid):
        raise ProtocolError(INVALID_FIELD, "sid inválido")
    try:
        validate_fields(mtype, fields)
    except ProtocolError as e:
        raise e.with_request_id(rid)
    return Envelope(mtype, rid, sid, fields)


def decode(body):
    """Decodifica un cuerpo v0.2 completo (etapas A, B, C de §6.1)."""
    try:
        return _decode_stages(body)
    except ProtocolError as e:
        raise e.with_request_id(best_effort_request_id(body))


def truncate_utf8(s, max_bytes):
    out = []
    used = 0
    for ch in s:
        n = len(ch.encode("utf-8", "surrogatepass"))
        if 0xD800 <= ord(ch) <= 0xDFFF or used + n > max_bytes:
            break
        out.append(ch)
        used += n
    return "".join(out)


def error(rid, responder_id, code, msg=None):
    fields = {"code": code}
    m = truncate_utf8(msg or "", 512)
    if m:
        fields["msg"] = m
    return Envelope("ERROR", rid, responder_id, fields)


def error_for(exc, responder_id):
    return error(exc.request_id, responder_id, exc.code, exc.detail)


# ------------------------------------------------------------------ correlación (§8.1)

OK = "OK"
PEER_V1_ONLY = "PEER_V1_ONLY"
NOT_V2 = "NOT_V2"
INVALID = "INVALID"
RID_MISMATCH = "RID_MISMATCH"
TYPE_NOT_ALLOWED = "TYPE_NOT_ALLOWED"
V1_UNKNOWN_COMMAND = "ERROR UNKNOWN_COMMAND"


def correlate(request, reply_body):
    """Devuelve (veredicto, Envelope o None, detalle). Función pura."""
    if not is_v2(reply_body):
        if reply_body == V1_UNKNOWN_COMMAND:
            return PEER_V1_ONLY, None, "el par no implementa v0.2 (respondió ERROR UNKNOWN_COMMAND de v0.1)"
        return NOT_V2, None, "respuesta no v0.2: " + reply_body[:40]
    try:
        env = decode(reply_body)
    except ProtocolError as e:
        return INVALID, None, "respuesta v0.2 inválida: " + str(e)
    if env.rid != request.rid:
        return RID_MISMATCH, env, "rid no correlacionado: se esperaba %s y llegó %s" % (request.rid, env.rid)
    if env.type not in allowed_responses(request.type):
        return TYPE_NOT_ALLOWED, env, "tipo de respuesta %s no permitido para %s" % (env.type, request.type)
    return OK, env, ""
